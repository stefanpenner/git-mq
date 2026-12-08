use anyhow::{anyhow, bail, Result};
use serde::Serialize;
use std::fs;
use std::time::{Duration, Instant};

use crate::cli::{Command, DrainArgs, HookAction, SubmitArgs, WtAction};
use crate::core::failure::CARD_KIND_ABANDONED_WORKTREE;
use crate::core::state::{ItemState, Priority};
use crate::engine::config::{load_trusted_target_config, render_default_config};
use crate::engine::daemon::{
    cancel_item, claim_failure, has_active_claim, latest_target_sha, load_failures, load_state,
    maybe_spawn_auto_drain, now_unix, retry_item, run_daemon_loop, set_queue_paused, submit_item,
    sync_worktree, PreflightConflictError, SubmitOptions,
};
use crate::engine::drain::{drain_once, effective_queue_remote, DrainOptions};
use crate::engine::git::GitRepo;
use crate::engine::hook::{
    install_pre_push_hook, pre_push_hook_path, pre_push_hook_status, run_pre_push_from_stdin,
    uninstall_pre_push_hook, PrePushDecision,
};
use crate::engine::lock::MqPaths;
use crate::engine::wt::{
    self, format_dag_human, wt_adopt_scan, wt_adopt_single, wt_dag, wt_new, wt_renew, wt_rm,
    WtNewOptions,
};

pub fn dispatch(cmd: Command, json: bool) -> Result<i32> {
    let cwd = std::env::current_dir()?;
    let repo = GitRepo::discover(&cwd)?;
    let paths = MqPaths::from_common_dir(repo.common_dir());

    match cmd {
        Command::Init { verify_cmd, force } => cmd_init(&repo, verify_cmd.as_deref(), force, json),
        Command::Submit(args) => cmd_submit(&repo, &paths, args, json),
        Command::Drain(args) => cmd_drain(&repo, &paths, args, json),
        Command::Status => cmd_status(&repo, &paths, json),
        Command::Sync { local_only } => cmd_sync(&repo, local_only, json),
        Command::Stats => cmd_stats(&repo, &paths, json),
        Command::Failures { latest, id, all } => {
            cmd_failures(&repo, &paths, latest, id.as_deref(), all, json)
        }
        Command::Claim {
            id,
            next: _,
            owner,
            session,
            ttl,
            local_only,
        } => {
            let session = session
                .or_else(|| std::env::var("MQ_SESSION").ok().filter(|v| !v.trim().is_empty()));
            cmd_claim(
                &repo,
                &paths,
                id.as_deref(),
                &owner,
                session.as_deref(),
                ttl,
                local_only,
                json,
            )
        }
        Command::Retry { id, local_only } => {
            let item = retry_item(&repo, &paths, &id, local_only)?;
            emit(&item, json, || format!("re-enqueued {} ({})", item.id, item.sha))?;
            Ok(0)
        }
        Command::Cancel { id, local_only } => {
            let item = cancel_item(&repo, &paths, &id, local_only)?;
            emit(&item, json, || format!("cancelled {}", item.id))?;
            Ok(0)
        }
        Command::Watch {
            id,
            poll_ms,
            timeout_secs,
        } => cmd_watch(&repo, &paths, &id, poll_ms, timeout_secs, json),
        Command::Pause => {
            let st = set_queue_paused(&repo, &paths, true)?;
            emit(
                &serde_json::json!({"paused": true, "next_action": st.next_action()}),
                json,
                || "queue paused".into(),
            )?;
            Ok(0)
        }
        Command::Resume => {
            let st = set_queue_paused(&repo, &paths, false)?;
            emit(
                &serde_json::json!({"paused": false, "next_action": st.next_action()}),
                json,
                || "queue resumed".into(),
            )?;
            Ok(0)
        }
        Command::Doctor => cmd_doctor(&repo, &paths, json),
        Command::Hook { action } => cmd_hook(&repo, &paths, action, json),
        Command::Worktree { action } => cmd_wt(&repo, &paths, action, json),
        Command::Mcp => {
            crate::cli::mcp::serve_stdio(&repo, &paths)?;
            Ok(0)
        }
        #[cfg(feature = "tui")]
        Command::Ui => {
            crate::tui::run_tui(&repo, &paths)?;
            Ok(0)
        }
    }
}

fn cmd_init(repo: &GitRepo, verify_cmd: Option<&str>, force: bool, json: bool) -> Result<i32> {
    let dest = repo.root().join(".mq.toml");
    if dest.exists() && !force {
        bail!(".mq.toml already exists (pass --force to overwrite)");
    }
    fs::write(&dest, render_default_config(verify_cmd))?;
    let payload = serde_json::json!({
        "created": dest.display().to_string(),
        "next_action": "Commit .mq.toml on your target branch, then run `git mq submit`."
    });
    emit(&payload, json, || format!("wrote {}", dest.display()))?;
    Ok(0)
}

fn cmd_submit(repo: &GitRepo, paths: &MqPaths, args: SubmitArgs, json: bool) -> Result<i32> {
    let priority = Priority::parse_str(&args.priority)
        .ok_or_else(|| anyhow!("invalid priority '{}' (use low|normal|high|urgent)", args.priority))?;
    let owner = args
        .owner
        .or_else(|| std::env::var("MQ_OWNER").ok().filter(|v| !v.trim().is_empty()));
    let session = args
        .session
        .or_else(|| std::env::var("MQ_SESSION").ok().filter(|v| !v.trim().is_empty()));
    let local_only = args.local_only;
    let force_drain = args.drain;
    let item = match submit_item(
        repo,
        paths,
        &SubmitOptions {
            branch: args.branch,
            name: args.name,
            priority,
            after: args.after,
            replaces: args.replaces,
            owner,
            session,
            local_only,
            allow_dirty: args.allow_dirty,
            no_preflight: args.no_preflight,
        },
    ) {
        Ok(it) => it,
        Err(err) => {
            if let Some(conflict) = err.downcast_ref::<PreflightConflictError>() {
                let payload = serde_json::json!({
                    "status": "preflight_conflict",
                    "target_branch": conflict.target_branch,
                    "target_sha": conflict.target_sha,
                    "conflicted_files": conflict.conflicted_files,
                    "next_action": conflict.next_action,
                });
                if json {
                    println!("{}", serde_json::to_string(&payload)?);
                } else {
                    eprintln!(
                        "preflight conflict against {} ({})\nnext: {}",
                        conflict.target_branch,
                        conflict.conflicted_files.join(", "),
                        conflict.next_action
                    );
                }
                return Ok(1);
            }
            return Err(err);
        }
    };

    let auto_drain_cfg = load_trusted_target_config(repo, local_only)
        .map(|(cfg, _, _, _)| cfg.queue.auto_drain)
        .unwrap_or(false);
    let auto_drain_spawned = if auto_drain_cfg || force_drain {
        maybe_spawn_auto_drain(repo, paths, local_only).unwrap_or(false)
    } else {
        false
    };

    let mut payload = serde_json::json!({
        "id": item.id,
        "slug": item.slug,
        "sha": item.sha,
        "ref_name": item.ref_name,
        "priority": item.priority,
        "after": item.after,
        "state": item.state,
        "next_action": format!("Run `git mq watch {}` to wait for land or quarantine.", item.id),
    });
    if auto_drain_spawned {
        payload["auto_drain_spawned"] = serde_json::json!(true);
    }
    if let Some(ref base) = item.base_sha {
        payload["base_sha"] = serde_json::json!(base);
    }
    if let Some(ref lid) = item.lease_id {
        payload["lease_id"] = serde_json::json!(lid);
    }
    emit(&payload, json, || {
        format!("submitted {} ({}) -> {}", item.id, &item.sha[..8.min(item.sha.len())], item.ref_name)
    })?;
    Ok(0)
}

fn cmd_drain(repo: &GitRepo, paths: &MqPaths, args: DrainArgs, json: bool) -> Result<i32> {
    let opts = DrainOptions {
        once: args.once,
        push: args.push,
        batch_size: args.batch_size,
        verify_cmd: args.verify_cmd,
        worktree: args.worktree,
        local_only: args.local_only,
        config_override: args.config,
    };
    if args.once && args.until_empty {
        loop {
            if paths.is_paused() {
                break;
            }
            match drain_once(repo, paths, &opts) {
                Ok(rep) => {
                    let settled = !rep.landed.is_empty() || !rep.quarantined.is_empty();
                    let _ = emit(&rep, json, || {
                        format!(
                            "batch #{}: landed={} quarantined={} verify_calls={} target={}@{}",
                            rep.batch_number,
                            rep.landed.len(),
                            rep.quarantined.len(),
                            rep.verify_calls,
                            rep.target_branch,
                            &rep.target_sha[..8.min(rep.target_sha.len())]
                        )
                    });
                    if rep.paused || rep.pending_approval || !settled {
                        break;
                    }
                }
                Err(_) => {
                    // Another drainer already holds DrainLock or transient failure; exit cleanly.
                    break;
                }
            }
        }
        Ok(0)
    } else if args.once {
        let rep = drain_once(repo, paths, &opts)?;
        emit(&rep, json, || {
            format!(
                "batch #{}: landed={} quarantined={} verify_calls={} target={}@{}",
                rep.batch_number,
                rep.landed.len(),
                rep.quarantined.len(),
                rep.verify_calls,
                rep.target_branch,
                &rep.target_sha[..8.min(rep.target_sha.len())]
            )
        })?;
        Ok(0)
    } else {
        run_daemon_loop(repo, paths, &opts)?;
        Ok(0)
    }
}

pub fn build_status_json(repo: &GitRepo, paths: &MqPaths) -> Result<serde_json::Value> {
    let (cfg, _, remote, target_branch) = load_trusted_target_config(repo, false)?;
    let _ = wt::auto_renew_if_active(repo, paths, &cfg);
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    let state = load_state(paths, repo, &target_branch, &target_sha, cfg.queue.batch_size);
    let behind_target = repo.commits_behind(&state.target_sha);
    let stats = state.compute_stats();
    let queued = state.items.iter().filter(|i| matches!(i.state, ItemState::Queued)).count();
    let testing = state.items.iter().filter(|i| matches!(i.state, ItemState::Testing)).count();
    let landed = state.items.iter().filter(|i| matches!(i.state, ItemState::Landed)).count();
    let quarantined = state
        .items
        .iter()
        .filter(|i| {
            matches!(
                i.state,
                ItemState::Quarantined(r) if r != crate::core::state::QuarantineReason::Cancelled
            )
        })
        .count();
    let next_action = if behind_target > 0 && queued == 0 && quarantined == 0 {
        format!(
            "Run `git mq sync` to rebase onto {target_branch} ({behind_target} commits behind)."
        )
    } else {
        state.next_action()
    };
    Ok(serde_json::json!({
        "repo": state.repo_name,
        "target_branch": state.target_branch,
        "target_sha": state.target_sha,
        "behind_target": behind_target,
        "paused": state.paused,
        "daemon_pid": state.daemon_pid,
        "counts": {
            "queued": queued,
            "testing": testing,
            "landed": landed,
            "quarantined": quarantined
        },
        "active_batch": state.active_batch,
        "stats": stats,
        "next_action": next_action,
        "items": state.items,
    }))
}

fn cmd_sync(repo: &GitRepo, local_only: bool, json: bool) -> Result<i32> {
    let rep = sync_worktree(repo, local_only)?;
    let code = if rep.status == "conflict" { 1 } else { 0 };
    emit(&rep, json, || match rep.status.as_str() {
        "up_to_date" => format!(
            "already up to date with {}@{}",
            rep.target_branch,
            &rep.target_sha[..8.min(rep.target_sha.len())]
        ),
        "synced" => format!(
            "synced onto {}@{} (was {} behind; HEAD={})",
            rep.target_branch,
            &rep.target_sha[..8.min(rep.target_sha.len())],
            rep.behind_before,
            &rep.head_sha[..8.min(rep.head_sha.len())]
        ),
        _ => format!(
            "conflict syncing onto {} ({}): {}",
            rep.target_branch,
            rep.conflicted_files.join(", "),
            rep.next_action
        ),
    })?;
    Ok(code)
}

fn cmd_status(repo: &GitRepo, paths: &MqPaths, json: bool) -> Result<i32> {
    let val = build_status_json(repo, paths)?;
    emit(&val, json, || {
        let counts = &val["counts"];
        format!(
            "{} ({}) behind={} paused={} queued={} testing={} landed={} quarantined={}\nnext: {}",
            val["repo"].as_str().unwrap_or("repo"),
            val["target_branch"].as_str().unwrap_or("main"),
            val["behind_target"],
            val["paused"].as_bool().unwrap_or(false),
            counts["queued"],
            counts["testing"],
            counts["landed"],
            counts["quarantined"],
            val["next_action"].as_str().unwrap_or("")
        )
    })?;
    Ok(0)
}

fn cmd_stats(repo: &GitRepo, paths: &MqPaths, json: bool) -> Result<i32> {
    let (cfg, _, _, target_branch) = load_trusted_target_config(repo, false)?;
    let state = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
    let stats = state.compute_stats();
    emit(&stats, json, || {
        format!(
            "submitted={} landed={} quarantined={} avg_wait={:.1}s avg_verify={:.1}s fail_rate={:.1}% conflict_rate={:.1}% landed/hr={:.1}",
            stats.total_submitted,
            stats.landed,
            stats.quarantined,
            stats.avg_queue_wait_secs,
            stats.avg_verify_secs,
            stats.failure_rate * 100.0,
            stats.conflict_rate * 100.0,
            stats.landed_per_hr
        )
    })?;
    Ok(0)
}

#[allow(clippy::too_many_arguments)]
fn cmd_claim(
    repo: &GitRepo,
    paths: &MqPaths,
    id: Option<&str>,
    owner: &str,
    session: Option<&str>,
    ttl_secs: u64,
    local_only: bool,
    json: bool,
) -> Result<i32> {
    let rep = claim_failure(repo, paths, id, owner, session, ttl_secs, local_only)?;
    let code = if rep.status == "claimed" { 0 } else { 1 };
    emit(&rep, json, || match rep.status.as_str() {
        "claimed" => {
            let lid = rep.lease.as_ref().map(|l| l.item_id.as_str()).unwrap_or("");
            let wt_note = rep
                .worktree_path
                .as_deref()
                .map(|p| format!("\nworktree: {p}"))
                .unwrap_or_default();
            format!(
                "claimed {lid} (owner={owner}, ttl={ttl_secs}s){wt_note}\nnext: {}",
                rep.next_action
            )
        }
        _ => format!("{}: {}", rep.status, rep.next_action),
    })?;
    Ok(code)
}

fn cmd_failures(
    repo: &GitRepo,
    paths: &MqPaths,
    latest: bool,
    id: Option<&str>,
    show_all: bool,
    json: bool,
) -> Result<i32> {
    let (cfg, _, _, _) = load_trusted_target_config(repo, false)?;
    let remote = effective_queue_remote(repo, &cfg, false);
    let now = now_unix();
    let mut reports = load_failures(paths)?;
    if !show_all && id.is_none() {
        reports.retain(|r| !has_active_claim(repo, &cfg, remote.as_deref(), &r.item_id, now));
    }
    if let Some(target_id) = id {
        reports.retain(|r| wt::matches_card_or_lease(&r.item_id, r.lease_id.as_deref(), target_id));
    } else if latest {
        reports.truncate(1);
    }
    if latest && reports.len() == 1 {
        let rep = &reports[0];
        if json {
            println!("{}", rep.to_bounded_json());
        } else if rep.kind == CARD_KIND_ABANDONED_WORKTREE {
            println!(
                "ABANDONED {} [{}] worktree={}: {}\nnext: {}",
                rep.item_id,
                rep.kind,
                rep.worktree_path.as_deref().unwrap_or(""),
                rep.summary,
                rep.next_action
            );
        } else {
            println!(
                "FAIL {} [{}] gate={}: {}\nrepro: {}",
                rep.item_id, rep.reason, rep.gate, rep.summary, rep.retry_command
            );
        }
        return Ok(0);
    }
    emit(&reports, json, || {
        if reports.is_empty() {
            "no quarantined failures".into()
        } else {
            reports
                .iter()
                .map(|r| {
                    if r.kind == CARD_KIND_ABANDONED_WORKTREE {
                        format!(
                            "ABANDONED {} [{}] worktree={}: {}\n  next: {}",
                            r.item_id,
                            r.kind,
                            r.worktree_path.as_deref().unwrap_or(""),
                            r.summary,
                            r.next_action
                        )
                    } else {
                        format!(
                            "FAIL {} [{}] gate={}: {}\n  repro: {}",
                            r.item_id, r.reason, r.gate, r.summary, r.retry_command
                        )
                    }
                })
                .collect::<Vec<_>>()
                .join("\n")
        }
    })?;
    Ok(0)
}

fn cmd_watch(
    repo: &GitRepo,
    paths: &MqPaths,
    id: &str,
    poll_ms: u64,
    timeout_secs: Option<u64>,
    json: bool,
) -> Result<i32> {
    let start = Instant::now();
    loop {
        let state = load_state(paths, repo, "", "", 4);
        if let Some(item) = state.items.iter().find(|i| i.id == id) {
            match &item.state {
                ItemState::Landed => {
                    emit(item, json, || {
                        format!(
                            "landed {} -> {}",
                            item.id,
                            item.landed_sha.as_deref().unwrap_or("")
                        )
                    })?;
                    return Ok(0);
                }
                ItemState::Quarantined(_) => {
                    let fail_path = paths.failure_path(id);
                    if let Ok(raw) = fs::read_to_string(&fail_path) {
                        println!("{raw}");
                    } else {
                        emit(item, json, || {
                            format!(
                                "quarantined {}: {}",
                                item.id,
                                item.failure_summary.as_deref().unwrap_or("failed")
                            )
                        })?;
                    }
                    return Ok(1);
                }
                ItemState::Queued | ItemState::Testing => {}
            }
        }
        if let Some(limit) = timeout_secs {
            if start.elapsed() >= Duration::from_secs(limit) {
                bail!("watch timed out waiting for '{id}'");
            }
        }
        std::thread::sleep(Duration::from_millis(poll_ms.max(25)));
    }
}

fn cmd_doctor(repo: &GitRepo, paths: &MqPaths, json: bool) -> Result<i32> {
    let (cfg, src, remote, target_branch) = load_trusted_target_config(repo, false)?;
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    let trusted_cfg_on_target = if !target_sha.is_empty() {
        repo.show_file(&target_sha, ".mq.toml")?.is_some()
    } else {
        false
    };
    let hook_status = pre_push_hook_status(repo);
    let hook_path = pre_push_hook_path(repo);
    let report = serde_json::json!({
        "ok": true,
        "repo_root": repo.root().display().to_string(),
        "common_dir": repo.common_dir().display().to_string(),
        "remote": remote,
        "target_branch": target_branch,
        "target_sha": target_sha,
        "config_source": format!("{src:?}"),
        "trusted_config_on_target": trusted_cfg_on_target,
        "gates_count": cfg.gates.len(),
        "paused": paths.is_paused(),
        "worktree_exists": paths.default_worktree.join(".git").exists(),
        "direct_push_policy": cfg.queue.direct_push,
        "pre_push_hook": hook_status,
        "pre_push_hook_path": hook_path.display().to_string(),
    });
    emit(&report, json, || {
        format!(
            "doctor OK: repo={} target={} gates={} trusted_cfg_on_target={} pre_push_hook={} direct_push={}",
            repo.root().display(),
            target_branch,
            cfg.gates.len(),
            trusted_cfg_on_target,
            hook_status.as_str(),
            cfg.queue.direct_push.as_str()
        )
    })?;
    Ok(0)
}

fn cmd_hook(repo: &GitRepo, paths: &MqPaths, action: HookAction, json: bool) -> Result<i32> {
    match action {
        HookAction::Install { force } => {
            let rep = install_pre_push_hook(repo, force)?;
            emit(&rep, json, || format!("pre-push hook {}: {}", rep.status, rep.path))?;
            Ok(0)
        }
        HookAction::Uninstall => {
            let rep = uninstall_pre_push_hook(repo)?;
            emit(&rep, json, || format!("pre-push hook {}: {}", rep.status, rep.path))?;
            Ok(0)
        }
        HookAction::PrePush { remote, url } => {
            match run_pre_push_from_stdin(repo, paths, &remote, url.as_deref())? {
                PrePushDecision::Allow => Ok(0),
                PrePushDecision::Block(msg) => {
                    eprintln!("{msg}");
                    Ok(1)
                }
            }
        }
    }
}

fn cmd_wt(repo: &GitRepo, paths: &MqPaths, action: WtAction, json: bool) -> Result<i32> {
    match action {
        WtAction::New {
            name,
            from,
            after,
            path,
            ttl,
            owner,
            session,
            pid,
        } => {
            let rep = wt_new(
                repo,
                paths,
                &WtNewOptions {
                    name,
                    from,
                    after,
                    path,
                    ttl,
                    owner,
                    session,
                    pid,
                },
            )?;
            emit(&rep, json, || {
                format!(
                    "created lease '{}' at {} (branch={} base={} deps=[{}])\nnext: {}",
                    rep.lease.name,
                    rep.lease.path,
                    rep.lease.branch,
                    &rep.base_sha[..8.min(rep.base_sha.len())],
                    rep.lease.deps.join(", "),
                    rep.next_action
                )
            })?;
            Ok(0)
        }
        WtAction::Renew { name, ttl } => {
            let lease = wt_renew(repo, paths, name.as_deref(), ttl)?;
            emit(&lease, json, || {
                format!(
                    "renewed lease '{}' (expires_at={})",
                    lease.name, lease.expires_at
                )
            })?;
            Ok(0)
        }
        WtAction::Dag => {
            let rep = wt_dag(repo, paths)?;
            emit(&rep, json, || format_dag_human(&rep))?;
            Ok(0)
        }
        WtAction::Adopt {
            path,
            scan,
            owner,
            session,
        } => {
            if scan {
                let rep = wt_adopt_scan(repo, paths)?;
                emit(&rep, json, || {
                    format!(
                        "scan complete: pruned={} reaped={} claimable={} skipped={}",
                        rep.pruned.len(),
                        rep.reaped.len(),
                        rep.adopted_claimable.len(),
                        rep.skipped.len()
                    )
                })?;
            } else {
                let lease =
                    wt_adopt_single(repo, paths, path.as_deref(), owner.as_deref(), session.as_deref())?;
                emit(&lease, json, || {
                    format!(
                        "adopted lease '{}' at {} (branch={})",
                        lease.name, lease.path, lease.branch
                    )
                })?;
            }
            Ok(0)
        }
        WtAction::Rm {
            name,
            archive,
            force,
        } => {
            let rep = wt_rm(repo, paths, &name, archive, force)?;
            emit(&rep, json, || {
                let arch = rep
                    .archive_ref
                    .as_deref()
                    .map(|r| format!(" archived={r}"))
                    .unwrap_or_default();
                format!("removed lease '{}' (outcome={}{arch})", rep.name, rep.outcome)
            })?;
            Ok(0)
        }
    }
}

fn emit<T: Serialize, F: FnOnce() -> String>(val: &T, json: bool, human: F) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string(val)?);
    } else {
        println!("{}", human());
    }
    Ok(())
}
