use anyhow::{anyhow, bail, Result};
use serde::Serialize;
use std::fs;
use crate::cli::{BrakeAction, Command, DrainArgs, HookAction, SubmitArgs, TraceArgs, WtAction};
use crate::engine::brake::{AdmissionDenied, Brake};
use crate::core::failure::CARD_KIND_ABANDONED_WORKTREE;
use crate::core::state::Priority;
use crate::engine::app::{
    build_impact_json, build_status_json, submit_with_side_effects, watch_item, WatchOutcome,
};
use crate::engine::claim::{claim_failure, has_active_claim};
use crate::engine::config::{
    load_trusted_target_config, render_default_config, ExecutorKind, ImpactDriver, MqConfig,
};
use crate::engine::drain::{drain_once, effective_queue_remote, DrainOptions};
use crate::engine::fixer::{run_detached_fixer, run_fix, FixOptions, WatchGuard};
use crate::engine::git::GitRepo;
use crate::engine::hook::{
    evaluate_pre_commit, install_pre_commit_hook, install_pre_push_hook, pre_commit_hook_path,
    pre_commit_hook_status, pre_push_hook_path, pre_push_hook_status, run_pre_push_from_stdin,
    uninstall_pre_commit_hook, uninstall_pre_push_hook, PrePushDecision, PrePushHookStatus,
};
use crate::engine::impact::resolve_driver_binary;
use crate::engine::lock::MqPaths;
use crate::engine::metrics::{self, now_unix, MetricsEvent};
use crate::engine::queue::{
    cancel_item, lookup_who, retry_item, PreflightConflictError, SubmitOptions,
};
use crate::engine::store::{load_failures, load_state, set_queue_paused};
use crate::engine::sync::{latest_target_sha, run_daemon_loop, sync_worktree};
use crate::engine::wt::{
    self, format_dag_human, wt_adopt_scan, wt_adopt_single, wt_dag, wt_meta, wt_new, wt_renew, wt_rm,
    LeaseMeta, WtNewOptions,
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
        Command::Brake { action } => {
            let brake = match action {
                BrakeAction::Status => Brake::status(&paths)?,
                BrakeAction::Set { level, reason } => {
                    let brake = Brake { level, reason };
                    brake.set(&paths)?;
                    brake
                }
            };
            emit(&brake, json, || {
                let level = format!("{:?}", brake.level).to_lowercase();
                match &brake.reason {
                    Some(reason) => format!("{level} ({reason})"),
                    None => level,
                }
            })?;
            Ok(0)
        }
        Command::Sync { local_only } => cmd_sync(&repo, local_only, json),
        Command::Stats { global } => cmd_stats(&repo, &paths, global, json),
        Command::Fix {
            next: _,
            item,
            background,
            dry_run,
            force,
            local_only,
            internal_run,
            worktree,
            prompt_file,
            command,
        } => {
            if internal_run {
                let item_id = item.ok_or_else(|| anyhow!("missing --item for --internal-run"))?;
                let wt_dir = worktree.unwrap_or_else(|| repo.root().to_path_buf());
                let pfile = prompt_file.ok_or_else(|| anyhow!("missing --prompt-file"))?;
                let cmd_str = command.ok_or_else(|| anyhow!("missing --command"))?;
                return run_detached_fixer(&repo, &paths, &item_id, &wt_dir, &pfile, &cmd_str);
            }
            cmd_fix(&repo, &paths, item, background, dry_run, force, local_only, json)
        }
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
            let (item, cascaded) = cancel_item(&repo, &paths, &id, local_only)?;
            let mut payload = serde_json::to_value(&item)?;
            payload["cascaded"] = serde_json::json!(cascaded);
            emit(&payload, json, || {
                if cascaded.is_empty() {
                    format!("cancelled {}", item.id)
                } else {
                    format!("cancelled {} (+{} dependent(s): {})", item.id, cascaded.len(), cascaded.join(", "))
                }
            })?;
            Ok(0)
        }
        Command::Watch {
            id,
            group,
            session,
            poll_ms,
            timeout_secs,
        } => {
            use crate::engine::watch::{watch, Report, Selector};
            if let Some(id) = id {
                return cmd_watch(&repo, &paths, &id, poll_ms, json);
            }
            let selector = Selector {
                groups: group,
                session,
            };
            let report =
                watch(&repo, &paths, &selector, poll_ms, timeout_secs).unwrap_or_else(|err| {
                    eprintln!("error: {err:#}");
                    Report {
                        status: "error",
                        selector: &selector,
                        pending: 0,
                        failures: Vec::new(),
                    }
                });
            emit(&report, json, || {
                let mut summary = format!(
                    "{} ({} pending, {} failures)",
                    report.status,
                    report.pending,
                    report.failures.len()
                );
                for failure in &report.failures {
                    let id = failure
                        .id
                        .as_ref()
                        .or(failure.lease_id.as_ref())
                        .map_or("?", String::as_str);
                    let line = format!("\n{} {id}", failure.kind);
                    if summary.len() + line.len() >= 2048 {
                        break;
                    }
                    summary.push_str(&line);
                }
                summary
            })?;
            Ok(match report.status {
                "drained" => 0,
                "failed" => 1,
                _ => 2,
            })
        }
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
        Command::Doctor { strict } => cmd_doctor(&repo, &paths, strict, json),
        Command::Impact {
            ref_a,
            ref_b,
            local_only,
        } => {
            let val = build_impact_json(&repo, &paths, &ref_a, ref_b.as_deref(), local_only)?;
            emit(&val, json, || format_impact_human(&val))?;
            Ok(0)
        }
        Command::Who { rev } => cmd_who(&repo, &paths, &rev, json),
        Command::Trace(args) => cmd_trace(&paths, args, json),
        Command::Hook { action } => cmd_hook(&repo, &paths, action, json),
        Command::Worktree { action } => cmd_wt(&repo, &paths, action, json),
        Command::Mcp => {
            crate::cli::mcp::serve_stdio(&repo, &paths)?;
            Ok(0)
        }
        #[cfg(feature = "tui")]
        Command::Ui => {
            if json {
                let snap = crate::tui::build_ui_snapshot(&repo, &paths)?;
                println!("{}", serde_json::to_string_pretty(&snap)?);
                return Ok(0);
            }
            crate::tui::run_tui(&repo, &paths)?;
            Ok(0)
        }
    }
}

fn cmd_who(repo: &GitRepo, paths: &MqPaths, rev: &str, json: bool) -> Result<i32> {
    let rep = lookup_who(repo, paths, rev)?;
    emit(&rep, json, || {
        let short = &rep.sha[..8.min(rep.sha.len())];
        if rep.status == "matched" {
            let mut parts = vec![format!(
                "{short} -> {} ({})",
                rep.item_id.as_deref().unwrap_or("?"),
                rep.state.as_deref().unwrap_or("?")
            )];
            if let Some(ref g) = rep.group {
                parts.push(format!("group={g}"));
            }
            if let Some(ref who) = rep.submitted_by {
                parts.push(format!("by={who}"));
            }
            if let Some(ref sess) = rep.session {
                parts.push(format!("session={sess}"));
            }
            parts.join("  ")
        } else {
            format!("{short} -> external (not recorded in git-mq state)")
        }
    })?;
    Ok(0)
}

fn cmd_init(repo: &GitRepo, verify_cmd: Option<&str>, force: bool, json: bool) -> Result<i32> {
    let dest = repo.root().join(".mq.toml");
    if dest.exists() && !force {
        bail!(".mq.toml already exists (pass --force to overwrite)");
    }
    fs::write(&dest, render_default_config(verify_cmd))?;
    let payload = serde_json::json!({
        "created": dest.display().to_string(),
        "next_action": "Commit .mq.toml on your target branch, then run `git mq submit --wait`."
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
    let res = match submit_with_side_effects(
        repo,
        paths,
        &SubmitOptions {
            author_family: args.author_family,
            author_model: args.author_model,
            branch: args.branch,
            name: args.name,
            priority,
            after: args.after,
            replaces: args.replaces,
            owner,
            session,
            task_id: args.task_id,
            group: args.group,
            local_only,
            allow_dirty: args.allow_dirty,
            no_preflight: args.no_preflight,
            register_watcher_pid: if args.wait { Some(std::process::id()) } else { None },
        },
        force_drain,
    ) {
        Ok(r) => r,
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
    let item = res.item;
    let overlaps = res.overlaps;
    let auto_drain_spawned = res.auto_drain_spawned;

    if let Some(guard) = res.watch_guard {
        if !json {
            for w in &overlaps {
                eprintln!(
                    "warn: overlaps {} item {} ({}); consider `--after {}`",
                    w.state,
                    w.item_id,
                    w.files.join(", "),
                    w.item_id
                );
            }
            eprintln!(
                "submitted {} ({}) -> {} (waiting...)",
                item.id,
                &item.sha[..8.min(item.sha.len())],
                item.ref_name
            );
        }
        return wait_for_item(
            repo,
            paths,
            &item.id,
            args.poll_ms,
            json,
            guard,
        );
    }

    let mut payload = serde_json::json!({
        "id": item.id,
        "slug": item.slug,
        "sha": item.sha,
        "ref_name": item.ref_name,
        "priority": item.priority,
        "after": item.after,
        "state": item.state,
        "next_action": format!("Watch `{id}` with `git mq watch {id}` (directly or via a watcher subagent/agent); on exit 1 (quarantined), fix the failure card and run `git mq submit --replaces {id} --wait` (or `git mq cancel {id}`).", id = item.id),
    });
    if auto_drain_spawned {
        payload["auto_drain_spawned"] = serde_json::json!(true);
    }
    if !overlaps.is_empty() {
        payload["overlaps"] = serde_json::json!(overlaps);
    }
    if let Some(ref base) = item.base_sha {
        payload["base_sha"] = serde_json::json!(base);
    }
    if let Some(ref lid) = item.lease_id {
        payload["lease_id"] = serde_json::json!(lid);
    }
    if let Some(group) = &item.group {
        payload["group"] = group.clone().into();
        payload["card"] = group.clone().into();
    }
    if let Some(session) = &item.origin_session {
        payload["origin_session"] = session.clone().into();
    }
    if let Some(ref tid) = item.task_id {
        payload["task_id"] = serde_json::json!(tid);
    }
    emit(&payload, json, || {
        let mut msg = String::new();
        for w in &overlaps {
            msg.push_str(&format!(
                "warn: overlaps {} item {} ({}); consider `--after {}`\n",
                w.state,
                w.item_id,
                w.files.join(", "),
                w.item_id
            ));
        }
        msg.push_str(&format!(
            "submitted {} ({}) -> {}\nnext: git mq watch {}",
            item.id,
            &item.sha[..8.min(item.sha.len())],
            item.ref_name,
            item.id
        ));
        msg
    })?;
    Ok(0)
}

fn cmd_drain(repo: &GitRepo, paths: &MqPaths, args: DrainArgs, json: bool) -> Result<i32> {
    let opts = DrainOptions {
        once: args.once,
        allow_coalesce: !args.once || args.until_empty,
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
                    if !rep.should_continue_until_empty() {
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

fn format_impact_stats_line(r: &metrics::MetricsRollup) -> String {
    let mode_total = r.scoped_batches + r.full_batches;
    let scoped_pct = if mode_total > 0 {
        r.scoped_batches as f64 / mode_total as f64 * 100.0
    } else {
        0.0
    };
    let eff = if r.batches > 0 {
        r.total_verify_calls as f64 / r.batches as f64
    } else {
        0.0
    };
    let mut line = format!(
        "Impact      scoped={:.0}% ({}/{}, avg {:.1} tgts)  query_p50={:.1}s  gate_p50={:.1}s  barrier_err={}  calls/batch={:.2} (fast_q={})  retries={}  coalesce={}/{}",
        scoped_pct,
        r.scoped_batches,
        mode_total,
        r.avg_scoped_targets,
        r.impact_latency.p50_secs,
        r.gate_latency.p50_secs,
        r.barrier_error_or_timeout,
        eff,
        r.scope_quarantines,
        r.gate_retries,
        r.coalesce_hits,
        r.coalesce_waits,
    );
    let snap_total = r.bazel_delta_snapshot_hits + r.bazel_delta_snapshot_misses;
    if snap_total > 0 {
        let hit_pct = r.bazel_delta_snapshot_hits as f64 / snap_total as f64 * 100.0;
        line.push_str(&format!(
            "  delta_snap={:.0}% ({} hit / {} miss)",
            hit_pct, r.bazel_delta_snapshot_hits, r.bazel_delta_snapshot_misses,
        ));
    }
    line
}

fn cmd_stats(repo: &GitRepo, paths: &MqPaths, global: bool, json: bool) -> Result<i32> {
    if global {
        let rollup = metrics::global_metrics_path()
            .map(|p| metrics::summarize_log(&p))
            .unwrap_or_default();
        let resolved = rollup.landed + rollup.quarantined;
        let fail_rate = if resolved > 0 { rollup.quarantined as f64 / resolved as f64 * 100.0 } else { 0.0 };
        let conflict_rate = if resolved > 0 { rollup.conflicts as f64 / resolved as f64 * 100.0 } else { 0.0 };
        let avg_batch = if rollup.batches > 0 { resolved as f64 / rollup.batches as f64 } else { 0.0 };
        emit(&rollup, json, || {
            format!(
                "Global ({} repos)\nTraffic     submits={} (stacked={})  landed={}  batches={} (avg {:.1}/batch)  peak_1h={}/hr\nLatency     verify: min={:.1}s p50={:.1}s p95={:.1}s p99={:.1}s max={:.1}s\nErrors      fail_rate={:.1}% (quarantined={} conflict={} [{:.1}%])  bisects={}  fixes={}/{} ({} failed)\nWorktrees   created={} (stacked={})  pruned={}  archived={}  claims={}\n{}",
                rollup.repos_count,
                rollup.submits,
                rollup.stacked_submits,
                rollup.landed,
                rollup.batches,
                avg_batch,
                rollup.peak_1h_landed,
                rollup.verify_latency.min_secs,
                rollup.verify_latency.p50_secs,
                rollup.verify_latency.p95_secs,
                rollup.verify_latency.p99_secs,
                rollup.verify_latency.max_secs,
                fail_rate,
                rollup.quarantined,
                rollup.conflicts,
                conflict_rate,
                rollup.bisects,
                rollup.fixes_completed,
                rollup.fixes_dispatched,
                rollup.fixes_failed,
                rollup.wt_created,
                rollup.wt_stacked,
                rollup.wt_pruned,
                rollup.wt_archived,
                rollup.claims,
                format_impact_stats_line(&rollup),
            )
        })?;
        return Ok(0);
    }

    let (cfg, _, _, target_branch) = load_trusted_target_config(repo, false)?;
    let state = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
    let stats = state.compute_stats();
    let history = metrics::summarize_log(&metrics::repo_metrics_path(&paths.root));
    let ledger_sre = crate::engine::ledger_io::ledger_golden_signals(paths).ok();
    let mode_total = history.scoped_batches + history.full_batches;
    let scoped_rate = if mode_total > 0 {
        history.scoped_batches as f64 / mode_total as f64
    } else {
        0.0
    };
    let bisect_efficiency = if history.batches > 0 {
        history.total_verify_calls as f64 / history.batches as f64
    } else {
        0.0
    };
    let coalesce_hit_rate = if history.coalesce_waits > 0 {
        history.coalesce_hits as f64 / history.coalesce_waits as f64
    } else {
        0.0
    };
    let mut payload = serde_json::to_value(&stats)?;
    if let Some(obj) = payload.as_object_mut() {
        obj.insert(
            "golden_signals".into(),
            serde_json::json!({
                "traffic": {
                    "total_submitted": stats.total_submitted,
                    "landed": stats.landed,
                    "batches": stats.batches_total,
                    "avg_batch_size": stats.avg_batch_size,
                    "peak_1h_landed": stats.peak_1h_landed,
                    "active_landed_per_hr": stats.active_landed_per_hr,
                    "landed_per_hr": stats.landed_per_hr,
                },
                "latency": {
                    "verify_secs": stats.verify_latency,
                    "queue_wait_secs": stats.wait_latency,
                    "impact_secs": history.impact_latency,
                    "gate_secs": history.gate_latency,
                },
                "errors": {
                    "failure_rate": stats.failure_rate,
                    "quarantined": stats.quarantined,
                    "gate_failure_count": stats.gate_failure_count,
                    "gate_failure_rate": stats.gate_failure_rate,
                    "conflict_count": stats.conflict_count,
                    "conflict_rate": stats.conflict_rate,
                    "bisects": history.bisects,
                    "fixes_dispatched": history.fixes_dispatched,
                    "fixes_completed": history.fixes_completed,
                    "fixes_failed": history.fixes_failed,
                },
                "saturation": {
                    "queue_depth": stats.queue_depth,
                    "queued": stats.queued,
                    "testing": stats.testing,
                    "effective_batch_size": stats.effective_batch_size,
                    "consecutive_failures": stats.consecutive_failures,
                },
                "impact": {
                    "scoped_batches": history.scoped_batches,
                    "full_batches": history.full_batches,
                    "scoped_rate": scoped_rate,
                    "avg_scoped_targets": history.avg_scoped_targets,
                    "barrier_classes": {
                        "structural": history.barrier_structural,
                        "mq_barrier_tag": history.barrier_mq_tag,
                        "module_ref": history.barrier_module_ref,
                        "untracked": history.barrier_untracked,
                        "error_or_timeout": history.barrier_error_or_timeout,
                    },
                    "verify_calls": history.total_verify_calls,
                    "bisect_efficiency": bisect_efficiency,
                    "scope_quarantines": history.scope_quarantines,
                    "gate_retries": history.gate_retries,
                    "coalesce_waits": history.coalesce_waits,
                    "coalesce_hits": history.coalesce_hits,
                    "coalesce_hit_rate": coalesce_hit_rate,
                },
                "ledger": ledger_sre,
            }),
        );
        obj.insert("history".into(), serde_json::to_value(&history)?);
    }
    let ledger_line = match &ledger_sre {
        Some(l) => format!(
            "\nLedger      log={}B ({:.0}%)  live_wt={}  tombstones={}  apply_p99={}us  read_p99={}us  torn_tails={}  stale_main={}",
            l.saturation.log_bytes,
            l.saturation.log_fill_ratio * 100.0,
            l.saturation.live_wt_leases,
            l.saturation.reaped_tombstones,
            l.latency.apply_us.p99_us,
            l.latency.read_us.p99_us,
            l.errors.torn_tails_repaired,
            l.errors.main_stale_leases,
        ),
        None => String::new(),
    };
    emit(&payload, json, || {
        format!(
            "Traffic     submitted={}  landed={}  batches={} (avg {:.1}/batch)  peak_1h={}/hr  active={:.1}/hr  overall={:.1}/hr\nLatency     verify: p50={:.1}s p95={:.1}s p99={:.1}s max={:.1}s | wait: p50={:.1}s p95={:.1}s p99={:.1}s max={:.1}s\nErrors      fail_rate={:.1}% (gate={} [{:.1}%]  conflict={} [{:.1}%])  bisects={}  fixes={}/{} ({} failed)\nSaturation  queue_depth={} (queued={} testing={})  batch_size={}  consecutive_failures={}\nWorktrees   created={} (stacked={})  pruned={}  archived={}  claims={}\n{}{}",
            stats.total_submitted,
            stats.landed,
            stats.batches_total,
            stats.avg_batch_size,
            stats.peak_1h_landed,
            stats.active_landed_per_hr,
            stats.landed_per_hr,
            stats.verify_latency.p50_secs,
            stats.verify_latency.p95_secs,
            stats.verify_latency.p99_secs,
            stats.verify_latency.max_secs,
            stats.wait_latency.p50_secs,
            stats.wait_latency.p95_secs,
            stats.wait_latency.p99_secs,
            stats.wait_latency.max_secs,
            stats.failure_rate * 100.0,
            stats.gate_failure_count,
            stats.gate_failure_rate * 100.0,
            stats.conflict_count,
            stats.conflict_rate * 100.0,
            history.bisects,
            history.fixes_completed,
            history.fixes_dispatched,
            history.fixes_failed,
            stats.queue_depth,
            stats.queued,
            stats.testing,
            stats.effective_batch_size,
            stats.consecutive_failures,
            history.wt_created,
            history.wt_stacked,
            history.wt_pruned,
            history.wt_archived,
            history.claims,
            format_impact_stats_line(&history),
            ledger_line,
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
    let code = if rep.status == "claimed" {
        metrics::record(
            &metrics::repo_metrics_path(&paths.root),
            &MetricsEvent::Claim {
                ts: metrics::now_unix(),
                repo: repo.repo_name(),
            },
        );
        0
    } else {
        1
    };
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

#[allow(clippy::too_many_arguments)]
fn cmd_fix(
    repo: &GitRepo,
    paths: &MqPaths,
    item_id: Option<String>,
    background: bool,
    dry_run: bool,
    force: bool,
    local_only: bool,
    json: bool,
) -> Result<i32> {
    let rep = run_fix(
        repo,
        paths,
        &FixOptions {
            item_id,
            background,
            dry_run,
            force,
            local_only,
        },
    )?;
    let code = if rep.status == "failed" { 1 } else { 0 };
    emit(&rep, json, || {
        format!(
            "fix [{}] item={} attempt={} {}",
            rep.status,
            rep.item_id.as_deref().unwrap_or("-"),
            rep.attempt,
            rep.next_action
        )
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
            let tail = rep.tail.trim();
            if !tail.is_empty() {
                println!("tail:\n{tail}");
            }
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
    json: bool,
) -> Result<i32> {
    let guard = WatchGuard::acquire(&paths.root, id);
    wait_for_item(repo, paths, id, poll_ms, json, guard)
}

fn wait_for_item(
    repo: &GitRepo,
    paths: &MqPaths,
    id: &str,
    poll_ms: u64,
    json: bool,
    watch_guard: WatchGuard,
) -> Result<i32> {
    match watch_item(
        repo,
        paths,
        id,
        poll_ms,
        watch_guard,
        |by, owner_label, expires_at| {
            if !json {
                eprintln!(
                    "blocked: '{id}' waits on quarantined '{by}' (owner {owner_label}, window until unix {expires_at}); it lands automatically once '{by}' is fixed"
                );
            }
        },
    )? {
        WatchOutcome::Landed(item) => {
            emit(&*item, json, || {
                format!(
                    "landed {} -> {}",
                    item.id,
                    item.landed_sha.as_deref().unwrap_or("")
                )
            })?;
            Ok(0)
        }
        WatchOutcome::Quarantined {
            item,
            failure_card_json,
        } => {
            if let Some(raw) = failure_card_json {
                println!("{raw}");
            } else {
                emit(&*item, json, || {
                    format!(
                        "quarantined {}: {}",
                        item.id,
                        item.failure_summary.as_deref().unwrap_or("failed")
                    )
                })?;
            }
            Ok(1)
        }
    }
}

fn cmd_doctor(repo: &GitRepo, paths: &MqPaths, strict: bool, json: bool) -> Result<i32> {
    let mut errors: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();

    // 1. Strictly validate working-tree `.mq.toml` (if present) AND trusted target `.mq.toml`.
    let local_cfg_path = repo.root().join(".mq.toml");
    let local_cfg_exists = local_cfg_path.is_file();
    if local_cfg_exists {
        match fs::read_to_string(&local_cfg_path) {
            Ok(raw) => {
                if let Err(e) = MqConfig::parse_toml(&raw) {
                    errors.push(format!(
                        "invalid working-tree {}: {e:#}",
                        local_cfg_path.display()
                    ));
                }
            }
            Err(e) => errors.push(format!(
                "failed reading working-tree {}: {e}",
                local_cfg_path.display()
            )),
        }
    }

    let (cfg, src_label, remote, target_branch) = match load_trusted_target_config(repo, false) {
        Ok((c, s, r, tb)) => (c, format!("{s:?}"), r, tb),
        Err(e) => {
            if !strict {
                return Err(e);
            }
            errors.push(format!("trusted config error: {e:#}"));
            let tb = repo
                .detect_target_branch(None, "auto")
                .unwrap_or_else(|_| "main".into());
            (MqConfig::default(), "Invalid".into(), None, tb)
        }
    };

    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    let trusted_cfg_on_target = if !target_sha.is_empty() {
        match repo.show_file(&target_sha, ".mq.toml")? {
            Some(raw) => {
                if let Err(e) = MqConfig::parse_toml(&raw) {
                    errors.push(format!(
                        "invalid .mq.toml on target {target_branch}@{target_sha}: {e:#}"
                    ));
                }
                true
            }
            None => false,
        }
    } else {
        false
    };

    if strict && !trusted_cfg_on_target && !local_cfg_exists {
        errors.push("no .mq.toml found on target branch or working tree".into());
    }

    // 2. Verify configured impact driver / executor binaries are resolvable and executable.
    let mut impact_driver_name: Option<String> = None;
    let mut driver_binary_path: Option<String> = None;
    let mut driver_binary_ok: Option<bool> = None;
    let mut bazel_binary_path: Option<String> = None;
    let mut bazel_binary_ok: Option<bool> = None;

    if let Some(ref imp) = cfg.impact {
        match imp.driver {
            Some(ImpactDriver::BazelDelta) => {
                impact_driver_name = Some("bazel-delta".into());
                match resolve_driver_binary(
                    imp.bazel_delta_bin.as_deref(),
                    &["MQ_BAZEL_DELTA_BIN", "GIT_MQ_BAZEL_DELTA_BIN"],
                    "bazel-delta",
                    true,
                ) {
                    Ok(p) => {
                        driver_binary_path = Some(p.display().to_string());
                        driver_binary_ok = Some(true);
                    }
                    Err(msg) => {
                        driver_binary_ok = Some(false);
                        errors.push(format!("[impact] driver = \"bazel-delta\": {msg}"));
                    }
                }
                match resolve_driver_binary(imp.bazel_bin.as_deref(), &[], "bazel", true) {
                    Ok(p) => {
                        bazel_binary_path = Some(p.display().to_string());
                        bazel_binary_ok = Some(true);
                    }
                    Err(msg) => {
                        bazel_binary_ok = Some(false);
                        if imp.bazel_bin.is_some() {
                            errors.push(format!("[impact] bazel_bin: {msg}"));
                        } else {
                            warnings.push(format!("optional bazel fallback binary: {msg}"));
                        }
                    }
                }
            }
            Some(ImpactDriver::Bazel) => {
                impact_driver_name = Some("bazel".into());
                match resolve_driver_binary(imp.bazel_bin.as_deref(), &[], "bazel", true) {
                    Ok(p) => {
                        let s = p.display().to_string();
                        driver_binary_path = Some(s.clone());
                        bazel_binary_path = Some(s);
                        driver_binary_ok = Some(true);
                        bazel_binary_ok = Some(true);
                    }
                    Err(msg) => {
                        driver_binary_ok = Some(false);
                        bazel_binary_ok = Some(false);
                        errors.push(format!("[impact] driver = \"bazel\": {msg}"));
                    }
                }
            }
            None => {
                if imp.cmd.as_deref().map(str::trim).is_some_and(|s| !s.is_empty()) {
                    impact_driver_name = Some("cmd".into());
                    driver_binary_ok = Some(true);
                }
            }
        }
    }

    if cfg.executor.kind == ExecutorKind::Cmd {
        if let Some(cmd_str) = cfg.executor.cmd.as_deref().map(str::trim) {
            if let Some(first_tok) = cmd_str.split_whitespace().next() {
                if first_tok.contains('/') && !crate::engine::impact::is_executable_file(std::path::Path::new(first_tok)) {
                    errors.push(format!(
                        "[executor] cmd binary '{first_tok}' does not exist or is not executable"
                    ));
                }
            }
        }
    }

    // 3. Inspect SKR1 & BDLT cache readiness (100% read-only; never mutates `.git/mq`).
    let mut cache_corrupt = false;
    let latest_baselines_dir = paths.cache_dir.join("baselines").join("latest");
    if latest_baselines_dir.is_dir() {
        if let Ok(entries) = fs::read_dir(&latest_baselines_dir) {
            for ent in entries.flatten() {
                let p = ent.path();
                if fs::symlink_metadata(&p).is_ok() && !p.exists() {
                    cache_corrupt = true;
                    errors.push(format!(
                        "dangling SKR1 baseline symlink: {}",
                        p.display()
                    ));
                }
            }
        }
    }

    let skr1_path_buf = paths.latest_skr1_path();
    let mut skr1_bytes: Option<u64> = None;
    let mut skr1_manifest_ok: Option<bool> = None;
    let skr1_ready = if let Some(ref sp) = skr1_path_buf {
        match fs::metadata(sp) {
            Ok(m) if m.len() > 0 => {
                skr1_bytes = Some(m.len());
                if let Some(parent) = sp.parent() {
                    let manifest = parent.join("manifest.json");
                    if manifest.is_file() {
                        match fs::read_to_string(&manifest)
                            .ok()
                            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
                        {
                            Some(_) => skr1_manifest_ok = Some(true),
                            None => {
                                skr1_manifest_ok = Some(false);
                                cache_corrupt = true;
                                errors.push(format!(
                                    "corrupt SKR1 manifest JSON at {}",
                                    manifest.display()
                                ));
                            }
                        }
                    }
                }
                !cache_corrupt
            }
            Ok(_) => {
                cache_corrupt = true;
                errors.push(format!("empty 0-byte SKR1 index at {}", sp.display()));
                false
            }
            Err(e) => {
                cache_corrupt = true;
                errors.push(format!("unreadable SKR1 index at {}: {e}", sp.display()));
                false
            }
        }
    } else {
        false
    };

    let mut bdlt_snapshots_count = 0usize;
    if let Ok(entries) = fs::read_dir(&paths.local_blob_dir) {
        for ent in entries.flatten() {
            if ent.path().join("bazel-delta.bdlt").is_file() {
                bdlt_snapshots_count += 1;
            }
        }
    }
    if let Ok(entries) = fs::read_dir(&paths.snapshots_dir) {
        for ent in entries.flatten() {
            if ent.path().extension().and_then(|e| e.to_str()) == Some("bdlt") {
                bdlt_snapshots_count += 1;
            }
        }
    }
    let bdlt_target_snapshot = (!target_sha.is_empty()).then(|| {
        let blob_cand = paths.local_blob_sha_dir(&target_sha).join("bazel-delta.bdlt");
        if blob_cand.is_file() {
            Some(blob_cand)
        } else {
            let snap_cand = paths.snapshots_dir.join(format!("{target_sha}.bdlt"));
            snap_cand.is_file().then_some(snap_cand)
        }
    }).flatten();
    let bdlt_ready = bdlt_target_snapshot.is_some();

    let cache_readiness = if cache_corrupt {
        "corrupt"
    } else if skr1_ready || bdlt_ready {
        "warm"
    } else if bdlt_snapshots_count > 0 {
        "seeded"
    } else {
        "cold"
    };

    let hook_status = pre_push_hook_status(repo);
    let hook_path = pre_push_hook_path(repo);
    let pre_commit_status = pre_commit_hook_status(repo);
    let pre_commit_path = pre_commit_hook_path(repo);
    let ledger_sre = crate::engine::ledger_io::ledger_golden_signals(paths).ok();
    if let Some(ref l) = ledger_sre {
        if l.errors.torn_tails_repaired > 0 {
            warnings.push(format!(
                "ledger.log repaired {} torn tail frame(s) after prior crash",
                l.errors.torn_tails_repaired
            ));
        }
    }
    let ok = errors.is_empty();
    let paused = paths.is_paused();
    let needs_hooks = cfg.queue.direct_push != crate::engine::config::DirectPushPolicy::Allow;
    let has_config_err = errors
        .iter()
        .any(|e| e.contains(".mq.toml") || e.contains("trusted config"));
    let mut next_actions: Vec<String> = Vec::new();
    if !trusted_cfg_on_target && !local_cfg_exists {
        next_actions.push("git mq init".into());
    } else if has_config_err {
        next_actions.push(format!(
            "Fix .mq.toml on `{target_branch}` and re-run: git mq doctor --strict"
        ));
    } else if !trusted_cfg_on_target && local_cfg_exists {
        next_actions.push(format!(
            "Commit .mq.toml to `{target_branch}` so gates are trusted."
        ));
    }
    if needs_hooks {
        let any_unmanaged = hook_status == PrePushHookStatus::Unmanaged
            || pre_commit_status == PrePushHookStatus::Unmanaged;
        let any_missing = hook_status == PrePushHookStatus::Missing
            || pre_commit_status == PrePushHookStatus::Missing;
        if any_unmanaged {
            next_actions.push("git mq hook install --force".into());
        } else if any_missing {
            next_actions.push("git mq hook install".into());
        }
    }
    if driver_binary_ok == Some(false) {
        next_actions.push(format!(
            "Install `{}` or update [impact] in .mq.toml.",
            impact_driver_name.as_deref().unwrap_or("impact driver")
        ));
    }
    if cache_corrupt {
        next_actions.push(format!(
            "Remove corrupt cache under {} and re-prime.",
            paths.cache_dir.display()
        ));
    }
    if paused {
        next_actions.push("git mq resume".into());
    }

    let report = serde_json::json!({
        "ok": ok,
        "strict": strict,
        "repo_root": repo.root().display().to_string(),
        "common_dir": repo.common_dir().display().to_string(),
        "remote": remote,
        "target_branch": target_branch,
        "target_sha": target_sha,
        "config_source": src_label,
        "trusted_config_on_target": trusted_cfg_on_target,
        "policy_digest": cfg.verify_policy_digest(),
        "gates_count": cfg.gates.len(),
        "paused": paused,
        "worktree_exists": paths.default_worktree.join(".git").exists(),
        "direct_push_policy": cfg.queue.direct_push,
        "pre_push_hook": hook_status,
        "pre_push_hook_path": hook_path.display().to_string(),
        "pre_commit_hook": pre_commit_status,
        "pre_commit_hook_path": pre_commit_path.display().to_string(),
        "impact": {
            "driver": impact_driver_name,
            "driver_binary": driver_binary_path,
            "driver_binary_ok": driver_binary_ok,
            "bazel_binary": bazel_binary_path,
            "bazel_binary_ok": bazel_binary_ok,
        },
        "cache": {
            "readiness": cache_readiness,
            "skr1_ready": skr1_ready,
            "skr1_path": skr1_path_buf.as_ref().map(|p| p.display().to_string()),
            "skr1_bytes": skr1_bytes,
            "skr1_manifest_ok": skr1_manifest_ok,
            "bdlt_ready": bdlt_ready,
            "bdlt_target_snapshot": bdlt_target_snapshot.as_ref().map(|p| p.display().to_string()),
            "bdlt_snapshots_count": bdlt_snapshots_count,
        },
        "ledger": ledger_sre,
        "errors": errors,
        "warnings": warnings,
        "next_actions": next_actions,
    });
    emit(&report, json, || {
        crate::cli::doctor_fmt::format_doctor_human(&crate::cli::doctor_fmt::DoctorSummaryView {
            repo_name: &repo.repo_name(),
            target_branch: &target_branch,
            strict,
            ok,
            gates_count: cfg.gates.len(),
            trusted_cfg_on_target,
            local_cfg_exists,
            has_config_err,
            impact_driver: impact_driver_name.as_deref(),
            driver_binary_ok,
            cache_readiness,
            cache_corrupt,
            skr1_bytes,
            bdlt_snapshots_count,
            direct_push: cfg.queue.direct_push,
            pre_push_hook: hook_status,
            pre_commit_hook: pre_commit_status,
            paused,
            ledger: ledger_sre.as_ref(),
            errors: &errors,
            warnings: &warnings,
            next_actions: &next_actions,
        })
    })?;
    Ok(if strict && !ok { 1 } else { 0 })
}

fn cmd_hook(repo: &GitRepo, paths: &MqPaths, action: HookAction, json: bool) -> Result<i32> {
    match action {
        HookAction::Install { force } => {
            if !force && pre_push_hook_status(repo) != PrePushHookStatus::Unmanaged && pre_commit_hook_status(repo) == PrePushHookStatus::Unmanaged {
                anyhow::bail!(
                    "pre-commit hook already exists at {} and is not managed by git-mq (pass --force to overwrite)",
                    pre_commit_hook_path(repo).display()
                );
            }
            let rep = install_pre_push_hook(repo, force)?;
            let pre_commit = install_pre_commit_hook(repo, force)?;
            let out = serde_json::json!({
                "status": rep.status,
                "path": rep.path,
                "pre_commit_status": pre_commit.status,
                "pre_commit_path": pre_commit.path,
            });
            emit(&out, json, || {
                format!(
                    "pre-push hook {}: {}; pre-commit hook {}: {}",
                    rep.status, rep.path, pre_commit.status, pre_commit.path
                )
            })?;
            Ok(0)
        }
        HookAction::Uninstall => {
            if pre_push_hook_status(repo) != PrePushHookStatus::Unmanaged && pre_commit_hook_status(repo) == PrePushHookStatus::Unmanaged {
                anyhow::bail!(
                    "refusing to remove pre-commit hook at {}: not managed by git-mq",
                    pre_commit_hook_path(repo).display()
                );
            }
            let rep = uninstall_pre_push_hook(repo)?;
            let pre_commit = uninstall_pre_commit_hook(repo)?;
            let out = serde_json::json!({
                "status": rep.status,
                "path": rep.path,
                "pre_commit_status": pre_commit.status,
                "pre_commit_path": pre_commit.path,
            });
            emit(&out, json, || {
                format!(
                    "pre-push hook {}: {}; pre-commit hook {}: {}",
                    rep.status, rep.path, pre_commit.status, pre_commit.path
                )
            })?;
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
        HookAction::PreCommit => match evaluate_pre_commit(repo)? {
            PrePushDecision::Allow => Ok(0),
            PrePushDecision::Block(msg) => {
                eprintln!("{msg}");
                Ok(1)
            }
        },
    }
}

fn cmd_wt(repo: &GitRepo, paths: &MqPaths, action: WtAction, json: bool) -> Result<i32> {
    match action {
        WtAction::New {
            kind,
            name,
            from,
            after,
            lock,
            path,
            ttl,
            owner,
            session,
            pid,
            group,
            goal,
            acceptance,
            activity_log,
        } => {
            let rep = match wt_new(
                repo,
                paths,
                &WtNewOptions {
                    kind,
                    name,
                    from,
                    after,
                    locks: lock,
                    path,
                    ttl,
                    owner,
                    session,
                    pid,
                    meta: LeaseMeta {
                        group,
                        goal,
                        acceptance,
                        activity_log,
                    },
                },
            ) {
                Ok(rep) => rep,
                Err(err) => {
                    if let Some(denied) = err.downcast_ref::<AdmissionDenied>() {
                        emit(denied, json, || denied.to_string())?;
                        return Ok(1);
                    }
                    return Err(err);
                }
            };
            emit(&rep, json, || {
                let slot_note = rep
                    .lease
                    .slot
                    .as_deref()
                    .map(|s| format!("slot={s} "))
                    .unwrap_or_default();
                format!(
                    "created lease '{}' at {} ({}branch={} base={} deps=[{}])\nnext: {}",
                    rep.lease.name,
                    rep.lease.display_path(),
                    slot_note,
                    rep.lease.branch,
                    &rep.base_sha[..8.min(rep.base_sha.len())],
                    rep.lease.deps.join(", "),
                    rep.next_action
                )
            })?;
            Ok(0)
        }
        WtAction::Meta {
            pid,
            name,
            group,
            goal,
            owner,
            acceptance,
            activity_log,
        } => {
            let update = LeaseMeta {
                group,
                goal,
                acceptance,
                activity_log,
            };
            let lease = wt_meta(repo, paths, name.as_deref(), &update, owner.as_deref(), pid)?;
            emit(&lease, json, || {
                let m = &lease.meta;
                format!(
                    "lease '{}': owner={} group={} goal={} activity_log={}",
                    lease.name,
                    lease.owner.as_deref().unwrap_or("-"),
                    m.group.as_deref().unwrap_or("-"),
                    m.goal.as_deref().unwrap_or("-"),
                    m.activity_log.as_deref().unwrap_or("-")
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

fn format_impact_human(val: &serde_json::Value) -> String {
    let mut lines = Vec::new();
    let branch = val["target_branch"].as_str().unwrap_or("main");
    let base = val["base_sha"].as_str().unwrap_or("");
    let short_base = &base[..8.min(base.len())];

    for key in ["a", "b"] {
        let entry = &val[key];
        if entry.is_null() {
            continue;
        }
        let r = entry["ref"].as_str().unwrap_or(key);
        let sha = entry["sha"].as_str().unwrap_or("");
        let short_sha = &sha[..8.min(sha.len())];
        let imp = &entry["impact"];
        let mode = imp["mode"].as_str().unwrap_or("barrier");
        let aff = imp["affected"].as_array().map_or(0, Vec::len);
        let ver = imp["verify"].as_array().map_or(0, Vec::len);
        let reason = imp["reason"]
            .as_str()
            .map(|s| format!(" ({s})"))
            .unwrap_or_default();
        lines.push(format!(
            "{r} ({short_sha} vs {branch}@{short_base}): mode={mode}{reason} affected={aff} verify={ver}"
        ));
    }

    if let Some(indep) = val.get("independent").and_then(|v| v.as_bool()) {
        if indep {
            lines.push("independent: YES (0 overlapping paths, 0 overlapping affected targets)".into());
        } else {
            let op: Vec<&str> = val["overlapping_paths"]
                .as_array()
                .map(|a| a.iter().filter_map(|x| x.as_str()).collect())
                .unwrap_or_default();
            let oa: Vec<&str> = val["overlapping_affected"]
                .as_array()
                .map(|a| a.iter().filter_map(|x| x.as_str()).collect())
                .unwrap_or_default();
            let bar = val["barrier_involved"].as_bool().unwrap_or(false);
            lines.push(format!(
                "independent: NO (barrier={bar}, overlapping_paths={}, overlapping_affected={})",
                op.len(),
                oa.len()
            ));
        }
    }
    lines.join("\n")
}

fn cmd_trace(paths: &MqPaths, args: TraceArgs, json: bool) -> Result<i32> {
    use crate::engine::otel::{
        collect_batch_trace_files, collect_recent_trace_files, list_traced_batches,
        prev_traced_batch, primary_diff_trace_file, resolve_trace_viewer,
    };

    let viewer = resolve_trace_viewer();

    // Mode 1: Semantic diff between two batches (`git mq trace 1980 --diff 1975` or `--diff 0` for prev).
    if let Some(other) = args.diff {
        let after_b = match args.batch {
            Some(b) => b,
            None => list_traced_batches(paths)
                .last()
                .copied()
                .ok_or_else(|| anyhow!("no batch traces found in {}", paths.logs_dir.display()))?,
        };
        let before_b = if other == 0 {
            prev_traced_batch(paths, after_b)
                .ok_or_else(|| anyhow!("no traced batch earlier than batch #{after_b}"))?
        } else {
            other
        };
        let before_f = primary_diff_trace_file(paths, before_b)
            .ok_or_else(|| anyhow!("no trace files found for batch #{before_b}"))?;
        let after_f = primary_diff_trace_file(paths, after_b)
            .ok_or_else(|| anyhow!("no trace files found for batch #{after_b}"))?;

        if args.files {
            println!("{}", before_f.display());
            println!("{}", after_f.display());
            return Ok(0);
        }
        if args.open {
            let v = viewer.ok_or_else(|| {
                anyhow!("no trace viewer found (install otel-explorer/ote or set $MQ_TRACE_VIEWER)")
            })?;
            return launch_viewer_cli(
                &v,
                &[
                    "diff".into(),
                    before_f.to_string_lossy().into_owned(),
                    after_f.to_string_lossy().into_owned(),
                ],
            );
        }
        if json {
            if let Some(ref v) = viewer {
                let out = std::process::Command::new(v)
                    .args([
                        "diff",
                        &before_f.to_string_lossy(),
                        &after_f.to_string_lossy(),
                        "--output=json",
                    ])
                    .output()?;
                if out.status.success() {
                    print!("{}", String::from_utf8_lossy(&out.stdout));
                    return Ok(0);
                }
            }
            println!(
                "{}",
                serde_json::json!({
                    "before_batch": before_b,
                    "after_batch": after_b,
                    "before_file": before_f.display().to_string(),
                    "after_file": after_f.display().to_string(),
                    "viewer": viewer,
                })
            );
            return Ok(0);
        }
        println!(
            "diff batch #{before_b} -> batch #{after_b}:\n  before: {}\n  after : {}",
            before_f.display(),
            after_f.display()
        );
        if let Some(v) = viewer {
            println!("  open  : {v} diff {} {}", before_f.display(), after_f.display());
        }
        return Ok(0);
    }

    // Mode 2: Multi-batch timeline (`--last N`) or single batch (explicit or latest).
    let (batches, files) = if let Some(n) = args.last {
        collect_recent_trace_files(paths, n)
    } else {
        let bn = match args.batch {
            Some(b) => b,
            None => list_traced_batches(paths)
                .last()
                .copied()
                .ok_or_else(|| anyhow!("no batch traces found in {}", paths.logs_dir.display()))?,
        };
        (vec![bn], collect_batch_trace_files(paths, bn))
    };

    if files.is_empty() {
        bail!(
            "no trace files found for batch(es) {:?} in {}",
            batches,
            paths.logs_dir.display()
        );
    }

    let file_strs: Vec<String> = files
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();

    if args.files {
        for f in &file_strs {
            println!("{f}");
        }
        return Ok(0);
    }

    if args.open {
        let v = viewer.ok_or_else(|| {
            anyhow!("no trace viewer found (install otel-explorer/ote or set $MQ_TRACE_VIEWER)")
        })?;
        return launch_viewer_cli(&v, &file_strs);
    }

    if json {
        if let Some(ref v) = viewer {
            let mut cmd_args = file_strs.clone();
            cmd_args.push("--no-tui".into());
            cmd_args.push("--output=json".into());
            let out = std::process::Command::new(v).args(&cmd_args).output()?;
            if out.status.success() {
                print!("{}", String::from_utf8_lossy(&out.stdout));
                return Ok(0);
            }
        }
        println!(
            "{}",
            serde_json::json!({
                "batches": batches,
                "files": file_strs,
                "viewer": viewer,
            })
        );
        return Ok(0);
    }

    println!("trace batch(es) {:?} ({} file(s)):", batches, file_strs.len());
    for f in &file_strs {
        println!("  {f}");
    }
    if let Some(v) = viewer {
        println!("  open: {v} {}", file_strs.join(" "));
    }
    Ok(0)
}

fn launch_viewer_cli(viewer: &str, args: &[String]) -> Result<i32> {
    if let Ok(block) = std::env::var("REX_BLOCK") {
        let mut rex_args = vec![
            "split".to_string(),
            "-b".into(),
            block,
            "--split=below".into(),
            "--".into(),
            viewer.to_string(),
        ];
        rex_args.extend(args.iter().cloned());
        std::process::Command::new("rex")
            .args(&rex_args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()?;
        return Ok(0);
    }
    let status = std::process::Command::new(viewer).args(args).status()?;
    Ok(status.code().unwrap_or(1))
}
