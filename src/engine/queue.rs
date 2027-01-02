use anyhow::{anyhow, bail, Context, Result};
use std::fs::{self, OpenOptions};
use std::process::{Command, Stdio};

use crate::core::failure::{FailureReport, CARD_KIND_QUARANTINED};
use crate::core::scheduler::{
    unlanded_descendants, DepBlocker, DepResolution, DepResolver, LeaseDepContext,
    MissingDepReason,
};
use crate::core::state::{EventRecord, ItemState, Priority, QuarantineReason, QueueItem, QueueState};
use crate::engine::config::{load_trusted_config, load_trusted_target_config, MqConfig};
use crate::engine::drain::{effective_queue_remote, effective_remote, BatchFailDetail};
use crate::engine::executor::GateAuthor;
use crate::engine::git::{GitRepo, PreflightResult};
use crate::engine::lock::{write_atomic, DrainLock, FastLaneLock, MqPaths};
use crate::engine::metrics::now_unix;
use crate::engine::store::{append_event, load_state, update_state};
use crate::engine::sync::{latest_target_sha, run_hook};
use crate::engine::wt;

/// Options for `git mq submit`.
#[derive(Debug, Clone)]
pub struct SubmitOptions {
    pub author_family: Option<crate::core::state::AuthorFamily>,
    pub author_model: Option<String>,
    pub branch: Option<String>,
    pub name: Option<String>,
    pub priority: Priority,
    pub after: Vec<String>,
    pub replaces: Option<String>,
    pub owner: Option<String>,
    pub session: Option<String>,
    pub task_id: Option<String>,
    pub group: Option<String>,
    pub local_only: bool,
    pub allow_dirty: bool,
    pub no_preflight: bool,
    pub register_watcher_pid: Option<u32>,
}

/// Structured error returned when `git mq submit` rejects a conflicting branch during preflight.
#[derive(Debug, Clone, thiserror::Error, serde::Serialize)]
#[error("{}", self.format_message())]
pub struct PreflightConflictError {
    pub target_branch: String,
    pub target_sha: String,
    pub conflicted_files: Vec<String>,
    pub next_action: String,
}

impl PreflightConflictError {
    fn format_message(&self) -> String {
        if self.conflicted_files.is_empty() {
            format!(
                "preflight merge conflict against {}: {}",
                self.target_branch, self.next_action
            )
        } else {
            format!(
                "preflight merge conflict against {} in {}: {}",
                self.target_branch,
                self.conflicted_files.join(", "),
                self.next_action
            )
        }
    }
}

/// On-demand commit attribution result returned by `git mq who <rev>`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct WhoReport {
    pub status: String,
    pub sha: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slug: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_session: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<u64>,
}

/// Resolve `rev` to a commit SHA and look up the matching `git-mq` queue item in `state.json`.
/// Returns `status = "external"` if no recorded item matches `rev`.
pub fn lookup_who(repo: &GitRepo, paths: &MqPaths, rev: &str) -> Result<WhoReport> {
    let sha = repo
        .rev_parse(rev)
        .with_context(|| format!("cannot resolve commit '{rev}'"))?;
    let state = load_state(paths, repo, "", "", 4);
    let matched = state
        .items
        .iter()
        .rev()
        .find(|it| it.landed_sha.as_deref() == Some(sha.as_str()))
        .or_else(|| state.items.iter().rev().find(|it| it.sha == sha));
    if let Some(it) = matched {
        Ok(WhoReport {
            status: "matched".into(),
            sha,
            item_id: Some(it.id.clone()),
            slug: Some(it.slug.clone()),
            state: Some(it.state.label().into()),
            branch: Some(it.branch.clone()),
            group: it.group.clone(),
            submitted_by: it.submitted_by.clone(),
            session: it.session.clone(),
            origin_session: it.origin_session.clone(),
            after: it.after.clone(),
            finished_at: it.finished_at,
        })
    } else {
        Ok(WhoReport {
            status: "external".into(),
            sha,
            item_id: None,
            slug: None,
            state: None,
            branch: None,
            group: None,
            submitted_by: None,
            session: None,
            origin_session: None,
            after: Vec::new(),
            finished_at: None,
        })
    }
}

/// Advisory warning when a submitted commit edits files also touched by an in-flight item.
#[derive(Debug, Clone, serde::Serialize)]
pub struct OverlapWarning {
    pub item_id: String,
    pub state: String,
    pub files: Vec<String>,
}

/// Check if `item` edits any files touched by other active `Queued` or `Testing` items.
pub fn detect_inflight_overlaps(
    repo: &GitRepo,
    paths: &MqPaths,
    target_branch: &str,
    batch_size: usize,
    item: &QueueItem,
) -> Vec<OverlapWarning> {
    use std::collections::BTreeSet;

    let state = load_state(paths, repo, target_branch, "", batch_size);
    let my_base = item
        .base_sha
        .as_deref()
        .filter(|s| !s.is_empty())
        .or_else(|| (!state.target_sha.is_empty()).then_some(state.target_sha.as_str()));
    let my_files: BTreeSet<String> = repo
        .changed_files_between(my_base, &item.sha)
        .into_iter()
        .collect();
    if my_files.is_empty() {
        return Vec::new();
    }

    let mut warnings = Vec::new();
    for other in &state.items {
        if other.id == item.id || item.after.contains(&other.id) {
            continue;
        }
        let state_label = match other.state {
            ItemState::Queued => "queued",
            ItemState::Testing => "testing",
            _ => continue,
        };
        let other_base = other
            .base_sha
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| (!state.target_sha.is_empty()).then_some(state.target_sha.as_str()));
        let shared: Vec<String> = repo
            .changed_files_between(other_base, &other.sha)
            .into_iter()
            .filter(|f| my_files.contains(f))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if !shared.is_empty() {
            warnings.push(OverlapWarning {
                item_id: other.id.clone(),
                state: state_label.into(),
                files: shared,
            });
        }
    }
    warnings
}

fn publish_item(repo: &GitRepo, remote: Option<&str>, item: &QueueItem) -> Result<()> {
    if remote.is_some() && (item.author_family.is_some() || item.author_model.is_some()) {
        let metadata = serde_json::to_string(&GateAuthor::from(item))?;
        let tag = repo.create_queue_tag(&item.sha, &metadata)?;
        repo.publish_queue_ref(remote, &item.ref_name, &tag)
    } else {
        repo.publish_queue_ref(remote, &item.ref_name, &item.sha)
    }
}

/// Decode only our annotated queue tags. Plain commit refs carry no author metadata.
pub(super) fn resolve_queue_object(repo: &GitRepo, oid: String) -> Result<(String, GateAuthor)> {
    let sha = repo.rev_parse(&format!("{oid}^{{commit}}"))?;
    if oid == sha {
        return Ok((oid, GateAuthor::default()));
    }
    let tag = GitRepo::run_git(repo.root(), &["cat-file", "tag", &oid])?;
    let (header, body) = tag.split_once("\n\n").context("invalid queue tag")?;
    let author = if header.lines().any(|line| line == super::git::QUEUE_AUTHOR_TAG) {
        serde_json::from_str(body).context("invalid queue author metadata")?
    } else {
        GateAuthor::default()
    };
    Ok((sha, author))
}

/// Enqueue a commit (default HEAD) into `refs/mq/queue/<id>` and the ledger.
pub fn submit_item(repo: &GitRepo, paths: &MqPaths, opts: &SubmitOptions) -> Result<QueueItem> {
    paths.ensure_dirs()?;
    let (cfg, _, target_remote, target_branch) =
        load_trusted_target_config(repo, opts.local_only)?;

    if !opts.allow_dirty && !repo.is_worktree_clean()? {
        bail!("working tree has uncommitted changes (commit first or pass --allow-dirty)");
    }

    let spec = opts.branch.as_deref().unwrap_or("HEAD");
    let sha = repo
        .rev_parse(&format!("{spec}^{{commit}}"))
        .with_context(|| format!("cannot resolve branch/commit '{spec}'"))?;
    let branch_name = match &opts.branch {
        Some(b) => b.clone(),
        None => repo.current_branch().unwrap_or_else(|_| "HEAD".into()),
    };

    // If running inside a managed leased worktree, validate base ancestry + linearity and inherit metadata.
    let leased_meta = wt::prepare_leased_submit(repo, paths, &sha, opts.branch.as_deref())?;

    let mut effective_after: Vec<String> = Vec::new();
    if let Some(ref meta) = leased_meta {
        for dep in &meta.deps {
            if !effective_after.contains(dep) {
                effective_after.push(dep.clone());
            }
        }
    }
    for dep in &opts.after {
        if !effective_after.contains(dep) {
            effective_after.push(dep.clone());
        }
    }

    let queue_remote = effective_queue_remote(repo, &cfg, opts.local_only);
    let target_sha = latest_target_sha(repo, target_remote.as_deref(), &target_branch);

    let raw_after = effective_after;
    let preflight_state = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
    let preflight_lease_ctx = wt::build_lease_dep_context_for_state(paths, &preflight_state);
    // Fail fast on unknown, cancelled, or cyclic `--after` targets before pre_submit / ref creation.
    let _ = validate_and_canonicalize_after(
        &preflight_state.items,
        &preflight_lease_ctx,
        &raw_after,
        None,
    )?;
    let has_unlanded = has_unlanded_deps_in_state(&preflight_state, &preflight_lease_ctx, &raw_after);

    // Pure-Git ~50 ms conflict preflight when there are no unlanded --after dependencies.
    if !opts.no_preflight && !target_sha.is_empty() && !has_unlanded {
        if let PreflightResult::Conflict { files } = repo.preflight_merge_clean(
            &target_sha,
            &sha,
            leased_meta.as_ref().map(|m| m.base_sha.as_str()),
        )? {
            return Err(anyhow::Error::new(PreflightConflictError {
                next_action: format!(
                    "Run git mq sync to rebase onto {target_branch} and resolve conflicts"
                ),
                target_branch,
                target_sha,
                conflicted_files: files,
            }));
        }
    }

    let raw_slug = opts.name.clone().unwrap_or_else(|| {
        if let Some(ref meta) = leased_meta {
            meta.lease_name.clone()
        } else if branch_name == "HEAD" {
            format!("commit-{}", &sha[..8.min(sha.len())])
        } else {
            branch_name.clone()
        }
    });
    let slug = sanitize_slug(&raw_slug);
    let short_sha = &sha[..8.min(sha.len())];
    let ts = now_unix();
    let id = format!("{slug}-{short_sha}");
    let ref_name = format!("{}{id}", cfg.queue.normalized_ref_prefix());

    if !cfg.hooks.pre_submit.trim().is_empty() {
        run_hook(&cfg.hooks.pre_submit, repo.root(), "MQ_SUBMIT_SHA", &sha)?;
    }

    let effective_replaces = opts.replaces.clone().or_else(|| {
        leased_meta
            .as_ref()
            .and_then(|m| m.replaces_failure_id.clone())
    });

    let effective_owner = opts
        .owner
        .clone()
        .or_else(|| leased_meta.as_ref().and_then(|m| m.owner.clone()));
    let effective_session = opts
        .session
        .clone()
        .or_else(|| leased_meta.as_ref().and_then(|m| m.session.clone()));

    let mut item = QueueItem {
        id: id.clone(),
        slug: slug.clone(),
        sha: sha.clone(),
        branch: branch_name,
        ref_name,
        priority: opts.priority,
        after: raw_after.clone(),
        submitted_at: ts,
        state: ItemState::Queued,
        landed_sha: None,
        finished_at: None,
        verify_secs: None,
        failure_summary: None,
        repro_cmd: None,
        submitted_by: effective_owner,
        author_family: opts.author_family,
        author_model: opts.author_model.clone(),
        session: effective_session,
        base_sha: leased_meta.as_ref().map(|m| m.base_sha.clone()),
        lease_id: leased_meta.as_ref().map(|m| m.lease_name.clone()),
        task_id: opts.task_id.clone().filter(|v| !v.trim().is_empty()),
        title: repo.commit_title_and_body(&sha).0,
        impact: None,
        owner: None,
        owner_expires_at: None,
        owner_transfers: 0,
        group: opts.group.clone(),
        origin_session: opts.session.clone(),
        lease_generation: None,
        dispatch_until: None,
        replaced_by: None,
        traceparent: crate::engine::otel::current_env_traceparent(),
    };

    // Prepare the entire handoff before creating the ref. StateLock acquisition
    // replays an interrupted publication before any subsequent writer can run.
    let lock = crate::engine::lock::StateLock::acquire_blocking(paths)?;
    let mut state = crate::engine::store::strict_state(
        paths,
        repo,
        &target_branch,
        &target_sha,
        cfg.queue.batch_size,
    )?;
    let leases = wt::lease::strict_leases(paths)?;
    if state.items.iter().any(|i| i.id == id)
        || state.replacements.contains_key(&id)
        || state
            .failure_receipts
            .iter()
            .any(|r| r.id.as_ref() == Some(&id))
        || repo.rev_parse_opt(&item.ref_name).is_some()
    {
        bail!("queue item '{id}' already exists; use a unique name");
    }
    let submitting = if let Some(meta) = &leased_meta {
        let lease = leases
            .iter()
            .find(|l| l.name == meta.lease_name)
            .context("lease disappeared during submission")?;
        if lease.generation != meta.generation
            || lease.state != wt::LeaseState::Active
            || lease.failure_id != meta.replaces_failure_id
            || lease.worker_dead()
            || lease.owner != meta.owner
        {
            bail!("lease changed or expired during submission");
        }
        if lease.meta.group.is_some() && item.group.is_some() && lease.meta.group != item.group {
            bail!("cannot override the enrolled group");
        }
        item.group = lease.meta.group.clone().or(item.group);
        item.origin_session = lease.origin_session.clone();
        Some(lease)
    } else {
        None
    };

    let mut removed = Vec::new();
    let mut cancelled = Vec::new();
    let mut deps = raw_after;
    let mut predecessor = None;
    if let Some(old_id) = effective_replaces.as_ref() {
        let old = state
            .items
            .iter()
            .find(|i| i.id == *old_id)
            .with_context(|| format!("unknown or superseded replacement target '{old_id}'"))?
            .clone();
        if !matches!(old.state, ItemState::Queued) && !old.state.is_active_failure() {
            bail!("cannot replace '{old_id}' while {}", old.state.label());
        }
        item.author_family = item.author_family.or(old.author_family);
        if item.author_model.is_none() {
            item.author_model.clone_from(&old.author_model);
        }
        if old.state.is_active_failure()
            && old.owner_expires_at.is_some()
            && !old.owner_alive(now_unix())
        {
            // StackOwnership: expiry starts a fresh submission, never a revival.
            let ctx = wt::build_lease_dep_context_for_state(paths, &state);
            let mut plan = vec![(
                old_id.clone(),
                QuarantineReason::Abandoned,
                format!("owner window expired; superseded by fresh submission {id}"),
            )];
            for d in unlanded_descendants(&state.items, old_id, &ctx) {
                plan.push((
                    d,
                    QuarantineReason::Cancelled,
                    format!("parent {old_id} abandoned: owner window expired"),
                ));
            }
            cancelled = stage_cancellations(&mut state, &plan, ts);
            removed.clone_from(&cancelled);
        } else {
            predecessor = Some(old_id);
            item.group.clone_from(&old.group);
            item.origin_session.clone_from(&old.origin_session);
            item.lease_id.clone_from(&old.lease_id);
            deps.extend(old.after.iter().cloned());
            for dep in &mut state.items {
                if dep.id == *old_id {
                    dep.state = ItemState::Quarantined(QuarantineReason::Cancelled);
                    dep.finished_at = Some(ts);
                    dep.failure_summary = Some(format!("replaced by {id}"));
                    dep.replaced_by = Some(id.clone());
                    dep.owner_expires_at = None;
                    dep.dispatch_until = None;
                } else if !matches!(dep.state, ItemState::Landed) && dep.after.contains(old_id) {
                    dep.after.retain(|d| d != old_id);
                    if !dep.after.contains(&id) {
                        dep.after.push(id.clone());
                    }
                }
            }
            state.replacements.insert(old_id.clone(), id.clone());
            removed.push(old);
        }
    }
    let ctx = wt::build_lease_dep_context_for_state(paths, &state);
    item.after = validate_and_canonicalize_after(&state.items, &ctx, &deps, Some(&id))?;

    let mut submitted = Vec::new();
    for lease in &leases {
        let original = item.lease_id.as_ref() == Some(&lease.name);
        let follows = predecessor.is_some() && lease.submitted_item_id.as_ref() == predecessor;
        if !original && !follows && submitting != Some(lease) {
            continue;
        }
        if original {
            if submitting != Some(lease)
                && (lease.state == wt::LeaseState::Reaped
                    || (lease.submitted_item_id != effective_replaces
                        && lease.failure_id != effective_replaces))
            {
                bail!("replacement lease changed during submission");
            }
            item.lease_generation = Some(lease.generation);
        }
        let mut next = lease.clone();
        if original {
            next.meta.group.clone_from(&item.group);
        }
        next.state = wt::LeaseState::Submitted;
        next.owner = None;
        next.pid = None;
        next.pid_start = None;
        next.submitted_item_id = Some(id.clone());
        // Cross-worktree replacements do not move the original worktree HEAD.
        if submitting == Some(lease) || !follows {
            next.submitted_sha = Some(sha.clone());
        }
        next.failure_id = None;
        next.updated_at = ts;
        submitted.push(next);
    }
    state.items.push(item.clone());
    state.updated_at = ts;
    state.prune_cancelled_items(|id| {
        crate::engine::fixer::active_watcher_pid(&paths.root, id).is_some()
    });
    let mut obsolete_refs = Vec::new();
    let mut cards = Vec::new();
    for old in &removed {
        obsolete_refs.push(old.ref_name.clone());
        obsolete_refs.push(format!(
            "{}{}",
            cfg.queue.normalized_failed_prefix(),
            old.id
        ));
        cards.push(old.id.clone());
    }
    cards.extend(submitted.iter().map(|l| wt::wt_card_id(&l.name)));
    obsolete_refs.extend(
        cards
            .iter()
            .map(|c| format!("{}{c}", cfg.queue.normalized_claimed_prefix())),
    );
    let remove_claims = cards.clone();
    publish_item(repo, queue_remote.as_deref(), &item)?;
    if let Some(pid) = opts.register_watcher_pid {
        crate::engine::fixer::write_watcher_pid(&paths.root, &id, pid);
    }
    for name in &obsolete_refs {
        let _ = GitRepo::run_git(repo.root(), &["update-ref", "-d", name]);
    }
    crate::engine::ledger_io::commit_submit_locked(
        paths,
        &state,
        submitted,
        cards,
        remove_claims,
    )?;
    drop(lock);
    if let Some(remote) = queue_remote {
        for name in &obsolete_refs {
            let _ = GitRepo::run_git(repo.root(), &["push", &remote, &format!(":{name}")]);
        }
    }
    for it in &cancelled {
        let _ = wt::on_item_cancelled(paths, &cfg, it);
    }
    let post_submit = append_event(
        paths,
        &EventRecord {
            ts,
            kind: "submitted".into(),
            item_id: Some(id.clone()),
            slug: Some(item.slug.clone()),
            task_id: item.task_id.clone(),
            state: Some(item.state.label().into()),
            batch_number: None,
            sha: Some(sha),
            duration_secs: None,
            detail: Some(format!("priority={}", opts.priority)),
        },
    );
    if let Err(err) = post_submit {
        if opts.register_watcher_pid.is_some() {
            let _ = fs::remove_file(crate::engine::fixer::watcher_pid_path(&paths.root, &id));
        }
        return Err(err);
    }

    Ok(item)
}

const INTENT: &str = "submit-intent.json";

/// A single redo record is sufficient: the writer holds StateLock from prepare
/// through commit, and every new lock holder first resolves the previous record.
/// The last item is the new submission. Its exact Git ref is the commit marker.
#[derive(serde::Serialize, serde::Deserialize)]
struct SubmitIntent {
    state: QueueState,
    submitted: Vec<wt::WorktreeLease>,
    obsolete_refs: Vec<String>,
    cards: Vec<String>,
}

impl SubmitIntent {
    fn commit(&self, paths: &MqPaths) -> Result<()> {
        for lease in &self.submitted {
            wt::validate_lease_name(&lease.name)?;
        }
        let repo_root = paths
            .root
            .parent()
            .ok_or_else(|| anyhow!("mq root '{}' has no parent directory", paths.root.display()))?;
        for name in &self.obsolete_refs {
            GitRepo::run_git(repo_root, &["update-ref", "-d", name])?;
        }
        for card in &self.cards {
            let _ = fs::remove_file(paths.failure_path(card));
        }
        crate::engine::ledger_io::commit_submit_locked(
            paths,
            &self.state,
            self.submitted.clone(),
            self.cards.clone(),
            self.cards.clone(),
        )?;
        fs::remove_file(paths.root.join(INTENT))?;
        Ok(())
    }
}

pub(super) fn recover_submit(paths: &MqPaths) -> Result<()> {
    let path = paths.root.join(INTENT);
    if !path.try_exists()? {
        return Ok(());
    }
    let intent: SubmitIntent = serde_json::from_slice(&fs::read(&path)?)?;
    let item = intent.state.items.last().context("empty submit intent")?;
    let repo_root = paths
        .root
        .parent()
        .ok_or_else(|| anyhow!("mq root '{}' has no parent directory", paths.root.display()))?;
    let refs = GitRepo::run_git(
        repo_root,
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname)",
            &item.ref_name,
        ],
    )?;
    if refs.trim().is_empty() {
        // The writer lost the lock before publishing. Leave the lease untouched.
        fs::remove_file(path)?;
    } else if refs.trim() == format!("{} {}", item.ref_name, item.sha) {
        intent.commit(paths)?;
    } else {
        bail!("queue ref mismatch for pending submission {}", item.id);
    }
    Ok(())
}

/// Validate and canonicalize raw `after` entries using the unified [`DepResolver`]:
/// - Rejects cycles (`DepResolution::Cycle`) and missing/cancelled targets (`DepResolution::Missing`).
/// - Drops already-satisfied (`Landed`) dependencies and direct self/replacement-target tokens.
/// - Rewrites superseded item IDs (`replaced_by` / `state.replacements`) onto their canonical
///   active replacement while preserving live worktree lease names.
fn validate_and_canonicalize_after(
    items: &[QueueItem],
    lease_ctx: &LeaseDepContext,
    raw_after: &[String],
    self_id: Option<&str>,
) -> Result<Vec<String>> {
    if raw_after.is_empty() {
        return Ok(Vec::new());
    }
    let resolver = DepResolver::new(items, lease_ctx);
    let landed = resolver.landed_set(None);
    let mut out = Vec::with_capacity(raw_after.len());

    for raw in raw_after {
        let dep = raw.trim();
        if dep.is_empty() {
            continue;
        }
        if self_id.is_some_and(|sid| sid == dep || resolver.canonical_token(dep) == sid) {
            continue;
        }
        match resolver.resolve_dep(self_id, dep, &landed, None) {
            DepResolution::Satisfied { .. } => {
                // Already landed on target branch; no runtime ordering edge needed.
            }
            DepResolution::Pending {
                canonical_id,
                blocker,
            } => {
                let token = if matches!(blocker, DepBlocker::PendingLease)
                    || lease_ctx.pending_leases.contains(dep)
                    || lease_ctx.lease_to_item.contains_key(dep)
                {
                    dep
                } else {
                    canonical_id.as_str()
                };
                if self_id.is_none_or(|sid| sid != token)
                    && !out.iter().any(|existing: &String| existing == token)
                {
                    out.push(token.to_string());
                }
            }
            DepResolution::Missing {
                reason: MissingDepReason::Cancelled(anc),
                ..
            } => {
                bail!(
                    "cannot submit with `--after {dep}`: dependency '{anc}' was cancelled or abandoned without replacement"
                );
            }
            DepResolution::Missing {
                reason: MissingDepReason::Unknown(missing),
                ..
            } => {
                bail!(
                    "unknown `--after {dep}` dependency ('{missing}' is not a known queue item, replacement, or worktree lease)"
                );
            }
            DepResolution::Cycle { canonical_id } => {
                bail!(
                    "dependency cycle detected in `--after {dep}` (cycles through '{canonical_id}')"
                );
            }
        }
    }
    Ok(out)
}

/// True when any dependency in `deps` is not yet `Satisfied` under the unified [`DepResolver`].
fn has_unlanded_deps_in_state(
    state: &QueueState,
    lease_ctx: &LeaseDepContext,
    deps: &[String],
) -> bool {
    if deps.is_empty() {
        return false;
    }
    let resolver = DepResolver::new(&state.items, lease_ctx);
    let landed = resolver.landed_set(None);
    deps.iter()
        .any(|dep| !resolver.resolve_dep(None, dep, &landed, None).is_satisfied())
}

/// Non-blocking background auto-drain: spawns a detached `drain --once --until-empty` process if unlocked.
pub fn maybe_spawn_auto_drain(repo: &GitRepo, paths: &MqPaths, local_only: bool) -> Result<bool> {
    if paths.is_paused() {
        return Ok(false);
    }
    if DrainLock::is_held(paths) {
        let impact_enabled = load_trusted_config(repo, None, None, None)
            .ok()
            .and_then(|(c, _)| c.impact)
            .is_some();
        if !impact_enabled || FastLaneLock::is_held(paths) {
            return Ok(false);
        }
    }
    paths.ensure_dirs()?;
    let exe = std::env::current_exe().context("cannot locate current git-mq executable")?;
    let log_path = paths.logs_dir.join("auto-drain.log");
    let stdout_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .with_context(|| format!("failed to open {}", log_path.display()))?;
    let stderr_file = stdout_file.try_clone()?;

    let mut cmd = Command::new(exe);
    cmd.current_dir(repo.main_root())
        .args(["drain", "--once", "--until-empty"])
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file));
    if local_only {
        cmd.arg("--local-only");
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
    }
    let _child = cmd
        .spawn()
        .context("failed to spawn detached background git-mq drain")?;
    Ok(true)
}

/// Re-enqueue a quarantined item back to `Queued` and restore its queue ref.
pub fn retry_item(
    repo: &GitRepo,
    paths: &MqPaths,
    item_id: &str,
    local_only: bool,
) -> Result<QueueItem> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let target_remote = effective_remote(repo, &cfg, local_only);
    let queue_remote = effective_queue_remote(repo, &cfg, local_only);
    let target_branch =
        repo.detect_target_branch(target_remote.as_deref(), &cfg.queue.target_branch)?;

    let cloned = update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |state| {
        let item = state
            .items
            .iter_mut()
            .find(|i| i.id == item_id)
            .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;
        if matches!(item.state, ItemState::Testing) {
            bail!("item '{item_id}' is currently testing in an active batch");
        }
        if let ItemState::Quarantined(r) = &item.state {
            if r.is_cancellation() {
                bail!("item '{item_id}' was {r}; submit a new item instead of retrying");
            }
            if !item.owner_alive(now_unix()) && item.owner_expires_at.is_some() {
                bail!("owner window for '{item_id}' expired; ownership is never revived (submit a new item)");
            }
        }
        let failed_ref = format!("{}{}", cfg.queue.normalized_failed_prefix(), item.id);
        let claimed_ref = format!("{}{}", cfg.queue.normalized_claimed_prefix(), item.id);
        publish_item(repo, queue_remote.as_deref(), item)?;
        repo.delete_ref(queue_remote.as_deref(), &failed_ref)?;
        let _ = repo.delete_ref(queue_remote.as_deref(), &claimed_ref);
        let _ = crate::engine::ledger_io::remove_local_claim_locked(paths, &item.id);
        let _ = crate::engine::ledger_io::remove_failure_card_locked(paths, &item.id);

        item.dispatch_until = None;
        item.state = ItemState::Queued;
        item.finished_at = None;
        item.failure_summary = None;
        item.owner_expires_at = None;
        item.submitted_at = now_unix();
        Ok(item.clone())
    })?;

    append_event(
        paths,
        &EventRecord {
            ts: now_unix(),
            kind: "retried".into(),
            item_id: Some(cloned.id.clone()),
            slug: Some(cloned.slug.clone()),
            task_id: cloned.task_id.clone(),
            state: Some(cloned.state.label().into()),
            batch_number: None,
            sha: Some(cloned.sha.clone()),
            duration_secs: None,
            detail: None,
        },
    )?;
    Ok(cloned)
}

/// Cancel a queued or quarantined item AND every unlanded descendant (`CancelFrom` in
/// `formal/tla/StackOwnership.tla`), returning `(root, cascaded_descendant_ids)`.
pub fn cancel_item(
    repo: &GitRepo,
    paths: &MqPaths,
    item_id: &str,
    local_only: bool,
) -> Result<(QueueItem, Vec<String>)> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let target_remote = effective_remote(repo, &cfg, local_only);
    let queue_remote = effective_queue_remote(repo, &cfg, local_only);
    let target_branch =
        repo.detect_target_branch(target_remote.as_deref(), &cfg.queue.target_branch)?;

    let cancelled = update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |state| {
        let root = state
            .items
            .iter()
            .find(|i| i.id == item_id)
            .cloned()
            .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;
        if matches!(root.state, ItemState::Testing) {
            bail!("item '{item_id}' is currently testing in an active batch; wait for completion or pause queue");
        }
        if matches!(root.state, ItemState::Landed) {
            bail!("item '{item_id}' already landed");
        }
        let lease_ctx = wt::build_lease_dep_context_for_state(paths, state);
        let descendants = unlanded_descendants(&state.items, item_id, &lease_ctx);
        if let Some(t) = descendants.iter().find(|d| {
            state
                .items
                .iter()
                .any(|i| &i.id == *d && matches!(i.state, ItemState::Testing))
        }) {
            bail!("dependent '{t}' of '{item_id}' is currently testing; wait for completion or pause queue");
        }
        let mut plan = vec![(
            item_id.to_string(),
            QuarantineReason::Cancelled,
            "cancelled by user".to_string(),
        )];
        for d in &descendants {
            plan.push((
                d.clone(),
                QuarantineReason::Cancelled,
                format!("parent {item_id} cancelled"),
            ));
        }
        cancel_in_state(repo, paths, &cfg, queue_remote.as_deref(), state, &plan)
    })?;
    for it in &cancelled {
        let _ = wt::on_item_cancelled(paths, &cfg, it);
    }
    let root = cancelled
        .iter()
        .find(|i| i.id == item_id)
        .cloned()
        .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;
    let cascaded = cancelled
        .iter()
        .filter(|i| i.id != item_id)
        .map(|i| i.id.clone())
        .collect();
    Ok((root, cascaded))
}

/// Mark items cancelled inside an open `update_state` RMW.
pub fn cancel_in_state(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    remote: Option<&str>,
    state: &mut QueueState,
    plan: &[(String, QuarantineReason, String)],
) -> Result<Vec<QueueItem>> {
    let ts = now_unix();
    let out = stage_cancellations(state, plan, ts);
    for item in &out {
        let ItemState::Quarantined(reason) = item.state else {
            unreachable!()
        };
        let failed_ref = format!("{}{}", cfg.queue.normalized_failed_prefix(), item.id);
        let claimed_ref = format!("{}{}", cfg.queue.normalized_claimed_prefix(), item.id);
        let _ = repo.delete_ref(remote, &item.ref_name);
        let _ = repo.delete_ref(remote, &failed_ref);
        let _ = repo.delete_ref(remote, &claimed_ref);
        let _ = crate::engine::ledger_io::remove_local_claim_locked(paths, &item.id);
        let _ = crate::engine::ledger_io::remove_failure_card_locked(paths, &item.id);
        append_event(
            paths,
            &EventRecord {
                ts,
                kind: if reason == QuarantineReason::Abandoned {
                    "abandoned"
                } else {
                    "cancelled"
                }
                .into(),
                item_id: Some(item.id.clone()),
                slug: Some(item.slug.clone()),
                task_id: item.task_id.clone(),
                state: Some(item.state.label().into()),
                batch_number: None,
                sha: Some(item.sha.clone()),
                duration_secs: None,
                detail: item.failure_summary.clone(),
            },
        )?;
    }
    Ok(out)
}

fn stage_cancellations(
    state: &mut QueueState,
    plan: &[(String, QuarantineReason, String)],
    ts: u64,
) -> Vec<QueueItem> {
    let mut out = Vec::new();
    for (id, reason, summary) in plan {
        let Some(item) = state.items.iter_mut().find(|i| &i.id == id) else {
            continue;
        };
        match &item.state {
            ItemState::Landed | ItemState::Testing => continue,
            ItemState::Quarantined(r) if r.is_cancellation() => continue,
            _ => {}
        }
        item.dispatch_until = None;
        if item.group.is_some() || item.origin_session.is_some() || item.lease_id.is_some() {
            state
                .failure_receipts
                .push(crate::core::state::FailureReceipt {
                    id: Some(item.id.clone()),
                    lease_id: item.lease_id.clone(),
                    group: item.group.clone(),
                    origin_session: item.origin_session.clone(),
                    generation: item.lease_generation,
                });
        }
        item.state = ItemState::Quarantined(*reason);
        item.finished_at = Some(ts);
        item.failure_summary = Some(summary.clone());
        item.owner_expires_at = None;
        out.push(item.clone());
    }
    out
}

/// Bump an item's priority (used by TUI `[P]` control).
pub fn bump_item_priority(repo: &GitRepo, paths: &MqPaths, item_id: &str) -> Result<Priority> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let target_branch = repo.detect_target_branch(None, &cfg.queue.target_branch)?;
    update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |state| {
        let item = state
            .items
            .iter_mut()
            .find(|i| i.id == item_id)
            .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;
        item.priority = item.priority.bump();
        Ok(item.priority)
    })
}

/// Persist landed state, emit audit events, and run the `post_land` hook if configured.
#[allow(clippy::too_many_arguments)]
pub fn record_landed(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    target_branch: &str,
    batch_number: u64,
    sub: &[QueueItem],
    candidate_sha: &str,
    applied_shas: &std::collections::HashMap<String, String>,
    verify_secs: f64,
    state: &mut QueueState,
) {
    let fin = now_unix();
    state.target_sha = candidate_sha.to_string();
    for it in sub {
        let item_landed_sha = applied_shas
            .get(&it.id)
            .map(String::as_str)
            .unwrap_or(candidate_sha);
        if let Some(rec) = state.items.iter_mut().find(|x| x.id == it.id) {
            rec.state = ItemState::Landed;
            rec.landed_sha = Some(item_landed_sha.to_string());
            rec.finished_at = Some(fin);
            rec.verify_secs = Some(verify_secs);
        }
        let _ = append_event(
            paths,
            &EventRecord {
                ts: fin,
                kind: "landed".into(),
                item_id: Some(it.id.clone()),
                slug: Some(it.slug.clone()),
                task_id: it.task_id.clone(),
                state: Some(ItemState::Landed.label().into()),
                batch_number: Some(batch_number),
                sha: Some(item_landed_sha.to_string()),
                duration_secs: Some(verify_secs),
                detail: None,
            },
        );
    }
    if !cfg.hooks.post_land.trim().is_empty() || !cfg.hooks.post_land_async.trim().is_empty() {
        let payload_path = paths.root.join("last_landed.json");
        let base_ac_str = paths
            .analysis_cache_base_dir_for(target_branch)
            .display()
            .to_string();
        let payload = serde_json::json!({
            "target_branch": target_branch,
            "sha": candidate_sha,
            "items": sub.iter().map(|i| &i.id).collect::<Vec<_>>(),
            "analysis_cache_base_dir": &base_ac_str,
        });
        if let Ok(b) = serde_json::to_vec(&payload) {
            let _ = write_atomic(&payload_path, &b);
            let payload_str = payload_path.display().to_string();
            let hook_envs = [
                ("MQ_LANDED_JSON", payload_str.as_str()),
                ("MQ_LANDED_SHA", candidate_sha),
                ("MQ_TARGET_BRANCH", target_branch),
                ("MQ_ANALYSIS_CACHE_BASE_DIR", base_ac_str.as_str()),
                ("MQ_TRUST_TIER", "trusted_main"),
            ];
            let clear_envs = [
                "MQ_BASE_SHA",
                "MQ_HEAD_SHA",
                "MQ_ANALYSIS_CACHE_LOCAL_DIR",
                "MQ_SNAPSHOT_DIR",
                "MQ_LOCAL_BLOB_DIR",
                "MQ_BASE_LOCAL_BLOB_DIR",
                "MQ_HEAD_LOCAL_BLOB_DIR",
                "MQ_SKR1_PATH",
            ];
            if !cfg.hooks.post_land.trim().is_empty() {
                let _ = crate::engine::sync::run_hook_envs_clean(
                    &cfg.hooks.post_land,
                    repo.root(),
                    &hook_envs,
                    &clear_envs,
                );
            }
            if !cfg.hooks.post_land_async.trim().is_empty() {
                let _ = crate::engine::sync::spawn_hook_detached_envs_clean(
                    &cfg.hooks.post_land_async,
                    repo.root(),
                    &hook_envs,
                    &clear_envs,
                );
            }
        }
    }
}

/// Quarantine an item, write its `<=2 KB` `failure.json`, move its ref, and reserve hook dispatch.
pub(super) fn quarantine_item(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    remote: Option<&str>,
    state: &mut QueueState,
    item_id: &str,
    detail: &BatchFailDetail,
) -> Result<FailureDispatch> {
    let ts = now_unix();
    let blocked: Vec<String> = {
        let lease_ctx = wt::build_lease_dep_context_for_state(paths, state);
        unlanded_descendants(&state.items, item_id, &lease_ctx)
            .into_iter()
            .filter(|d| state.items.iter().any(|i| &i.id == d && matches!(i.state, ItemState::Queued)))
            .collect()
    };
    let item = state
        .items
        .iter_mut()
        .find(|i| i.id == item_id)
        .context("missing quarantine item")?;
    let owner = item.owner.clone().or_else(|| item.submitted_by.clone());
    let owner_expires_at = ts.saturating_add(cfg.queue.owner_ttl_secs.max(1));

    let failed_ref = format!("{}{}", cfg.queue.normalized_failed_prefix(), item.id);
    let short_sha = &item.sha[..8.min(item.sha.len())];
    let short_base = &detail.base_sha[..8.min(detail.base_sha.len())];
    let lease_info = item
        .lease_id
        .as_deref()
        .and_then(|lname| wt::read_lease_unlocked(paths, lname));
    let lease_dependents = if let Some(ref l) = lease_info {
        let all = wt::load_all_leases_unlocked(paths);
        wt::live_dependents(&all, &l.name)
    } else {
        Vec::new()
    };
    let retry_command = if let Some(ref l) = lease_info {
        format!(
            "cd {} && git mq sync && git mq submit --replaces {} --wait",
            l.path, item.id
        )
    } else {
        format!(
            "git mq wt new fix-{} --owner agent # cherry-pick {} onto {}, then: git mq submit --replaces {} --wait",
            item.slug, short_sha, short_base, item.id
        )
    };
    let what = match detail.reason {
        QuarantineReason::RebaseConflict => format!(
            "Resolve the rebase conflict on {short_base} (inspect with `git log --oneline {short_sha}..{short_base} -- <file>` and `git mq who <sha>`)"
        ),
        QuarantineReason::DepCycle => "Break the --after dependency cycle".to_string(),
        _ => format!("Fix failing gate '{}'", detail.gate),
    };
    let held = if blocked.is_empty() {
        String::new()
    } else {
        format!(" ({} blocked item(s) wait on you: {})", blocked.len(), blocked.join(", "))
    };
    let next_action = format!(
        "You own this failure until unix {owner_expires_at}{held}. {what}, then `git mq submit --replaces {id} --wait`; or `git mq cancel {id}` (cascades to blocked items). Extend with `git mq claim {id}`; if it lapses, a blocked waiter reaps it.",
        id = item.id
    );

    let report = FailureReport {
        schema_version: 1,
        kind: CARD_KIND_QUARANTINED.into(),
        item_id: item.id.clone(),
        slug: item.slug.clone(),
        sha: item.sha.clone(),
        base_sha: detail.base_sha.clone(),
        reason: detail.reason,
        gate: detail.gate.clone(),
        exit_code: detail.exit_code,
        summary: detail.summary.clone(),
        tail: detail.tail.clone(),
        retry_command: retry_command.clone(),
        next_action,
        log_path: detail.log_path.clone(),
        failed_ref: failed_ref.clone(),
        submitted_by: item.submitted_by.clone(),
        session: item.session.clone(),
        origin_session: item.origin_session.clone(),
        worktree_path: lease_info.as_ref().map(|l| l.path.clone()),
        branch: lease_info
            .as_ref()
            .map(|l| l.branch.clone())
            .or_else(|| Some(item.branch.clone())),
        lease_id: item.lease_id.clone(),
        deps: item.after.clone(),
        dependents: lease_dependents,
        commits: Vec::new(),
        diff_stat: None,
        timestamp: ts,
        owner: owner.clone(),
        owner_expires_at: Some(owner_expires_at),
        blocked: blocked.clone(),
        conflicted_files: detail.conflicted_files.clone(),
    };

    let json = report.to_bounded_json();
    crate::engine::ledger_io::save_failure_card_locked(paths, &item.id, &json)?;
    if !cfg.hooks.on_fail.trim().is_empty() {
        let fail_path = paths.failure_path(&item.id);
        let _ = write_atomic(&fail_path, json.as_bytes());
    }
    repo.move_to_failed_ref(remote, &item.ref_name, &failed_ref, &item.sha)?;

    item.state = ItemState::Quarantined(detail.reason);
    item.finished_at = Some(ts);
    item.failure_summary = Some(detail.summary.clone());
    item.repro_cmd = Some(retry_command);
    item.owner = owner;
    item.owner_expires_at = Some(owner_expires_at);

    state.lifetime_quarantined += 1;
    if detail.reason == QuarantineReason::RebaseConflict {
        state.lifetime_conflicts += 1;
    } else if matches!(detail.reason, QuarantineReason::GateFailed | QuarantineReason::Timeout) {
        state.lifetime_gate_failures += 1;
    }

    append_event(
        paths,
        &EventRecord {
            ts,
            kind: "quarantined".into(),
            item_id: Some(item.id.clone()),
            slug: Some(item.slug.clone()),
            task_id: item.task_id.clone(),
            state: Some(item.state.label().into()),
            batch_number: Some(state.batch_counter),
            sha: Some(item.sha.clone()),
            duration_secs: None,
            detail: Some(format!("{}: {}", detail.reason, detail.summary)),
        },
    )?;

    if !cfg.hooks.on_fail.trim().is_empty() {
        item.dispatch_until = Some(now_unix().saturating_add(30));
    }
    Ok(FailureDispatch {
        item: item.clone(),
        watched: crate::engine::fixer::active_watcher_pid(&paths.root, item_id).is_some(),
    })
}

pub(super) struct FailureDispatch {
    item: QueueItem,
    watched: bool,
}

/// Hooks can synchronously claim, replace or cancel. Never call them from an RMW.
pub(super) fn dispatch_failure(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    dispatch: &FailureDispatch,
    base: &str,
) -> Result<()> {
    let item = &dispatch.item;
    wt::on_item_settled(repo, paths, cfg, item, false, Some(&item.id), base)?;
    if !cfg.hooks.on_fail.trim().is_empty() {
        let fail_path = paths.failure_path(&item.id);
        let fail_path_str = fail_path.display().to_string();
        let mut envs: Vec<(&str, &str)> = vec![
            ("MQ_FAILURE_JSON", &fail_path_str),
            ("MQ_ITEM_ID", &item.id),
        ];
        if let Some(ref owner) = item.submitted_by {
            envs.push(("MQ_SUBMITTED_BY", owner));
        }
        if let Some(ref session) = item.session {
            envs.push(("MQ_SESSION", session));
        }
        // A single-ID waiter can drop its guard as soon as quarantine becomes visible.
        if dispatch.watched {
            envs.push(("MQ_WATCHED_ITEM", &item.id));
        }
        let _ = super::proc::shell_command(&cfg.hooks.on_fail)
            .current_dir(repo.root())
            .envs(envs)
            .stdout(Stdio::from(std::io::stderr()))
            .status();
        update_state(paths, repo, "", "", cfg.queue.batch_size, |state| {
            if let Some(current) = state.items.iter_mut().find(|i| i.id == item.id) {
                current.dispatch_until = None;
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn sanitize_slug(raw: &str) -> String {
    let mut out = String::new();
    for c in raw.chars() {
        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
            out.push(c.to_ascii_lowercase());
        } else if (c == '/' || c == ' ' || c == '.') && !out.ends_with('-') {
            out.push('-');
        }
    }
    let trimmed = out.trim_matches('-');
    if trimmed.is_empty() {
        "item".into()
    } else {
        trimmed.chars().take(40).collect()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::scheduler::LeaseDepContext;

    fn mk(id: &str, state: ItemState) -> QueueItem {
        QueueItem {
            id: id.into(),
            slug: id.into(),
            sha: format!("sha-{id}"),
            branch: id.into(),
            ref_name: format!("refs/mq/queue/{id}"),
            priority: Priority::Normal,
            after: Vec::new(),
            submitted_at: 1,
            state,
            landed_sha: None,
            finished_at: None,
            verify_secs: None,
            failure_summary: None,
            repro_cmd: None,
            submitted_by: None,
            session: None,
            base_sha: None,
            lease_id: None,
            task_id: None,
            title: None,
            impact: None,
            owner: None,
            owner_expires_at: None,
            owner_transfers: 0,
            group: None,
            origin_session: None,
            lease_generation: None,
            dispatch_until: None,
            replaced_by: None,
            author_family: None,
            author_model: None,
            traceparent: None,
        }
    }

    #[test]
    fn validate_and_canonicalize_after_resolves_replacements_drops_landed_and_dedups() {
        let mut p1 = mk("p-v1", ItemState::Quarantined(QuarantineReason::Cancelled));
        p1.failure_summary = Some("replaced by p-v2".into());
        let mut p2 = mk("p-v2", ItemState::Quarantined(QuarantineReason::Cancelled));
        p2.replaced_by = Some("p-v3".into());
        let mut p3 = mk("p-v3", ItemState::Queued);
        let ctx = LeaseDepContext::default();

        let raw = vec!["p-v1".into(), "p-v2".into(), "child".into()];
        let items = vec![p1.clone(), p2.clone(), p3.clone()];
        assert_eq!(
            validate_and_canonicalize_after(&items, &ctx, &raw, Some("child")).unwrap(),
            vec!["p-v3"]
        );
        let state = QueueState {
            items: items.clone(),
            ..Default::default()
        };
        assert!(has_unlanded_deps_in_state(&state, &ctx, &raw[..2]));

        p3.state = ItemState::Landed;
        let landed_items = vec![p1, p2, p3];
        assert!(
            validate_and_canonicalize_after(&landed_items, &ctx, &raw, Some("child"))
                .unwrap()
                .is_empty()
        );
        let landed_state = QueueState {
            items: landed_items,
            ..Default::default()
        };
        assert!(!has_unlanded_deps_in_state(&landed_state, &ctx, &raw[..2]));
    }
}
