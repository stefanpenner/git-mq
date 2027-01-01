//! Passive selector observer. Enrollment is closed by the coordinator before watching.
use super::claim::{reap_expired_owners, ClaimLease};
use super::config::{load_trusted_config, MqConfig};
use super::dir_watch::DirWatcher;
use super::git::GitRepo;
use super::lock::{DrainLock, MqPaths, StateLock};
use super::metrics::now_unix;
use super::queue::maybe_spawn_auto_drain;
use super::store::strict_state;
use super::wt::{lease::strict_leases, LeaseState};
use crate::core::state::ItemState;
use anyhow::Result;
use serde::Serialize;
use std::collections::HashSet;
use std::time::{Duration, Instant};

#[derive(Serialize)]
pub struct Selector {
    pub groups: Vec<String>,
    pub session: Option<String>,
}

impl Selector {
    fn matches(&self, group: &Option<String>, origin: &Option<String>) -> bool {
        group.as_ref().is_some_and(|g| self.groups.contains(g))
            || (origin.is_some() && origin == &self.session)
    }
}

#[derive(Serialize)]
pub struct Report<'a> {
    pub status: &'static str,
    pub selector: &'a Selector,
    pub pending: usize,
    pub failures: Vec<Failure>,
}

#[derive(Serialize)]
pub struct Failure {
    pub kind: &'static str,
    pub id: Option<String>,
    pub lease_id: Option<String>,
    pub blocked_by: Option<String>,
}

impl Failure {
    fn new(kind: &'static str, id: &Option<String>, lease: &Option<String>, direct: bool) -> Self {
        Self {
            kind,
            id: id.clone(),
            lease_id: lease.clone(),
            blocked_by: if direct {
                None
            } else {
                id.clone().or_else(|| lease.clone())
            },
        }
    }
}

fn has_claim(repo: &GitRepo, cfg: &MqConfig, id: &str, now: u64) -> Result<bool> {
    let paths = MqPaths::from_common_dir(repo.common_dir());
    if let Some(claim) = super::ledger_io::read_local_claim(&paths, id) {
        anyhow::ensure!(claim.item_id == id, "claim ID mismatch for {id}");
        return Ok(claim.expires_at > now && !super::fixer::crashed(repo, &claim));
    }
    let name = format!("{}{id}", cfg.queue.normalized_claimed_prefix());
    let Some((_, sha)) = repo.list_refs(&name)?.into_iter().find(|(r, _)| *r == name) else {
        return Ok(false);
    };
    let body = GitRepo::run_git(repo.root(), &["log", "-1", "--format=%B", &sha])?;
    let mut claim: ClaimLease = serde_json::from_str(&body)?;
    claim.lease_sha = sha;
    anyhow::ensure!(claim.item_id == id, "claim ID mismatch for {id}");
    Ok(claim.expires_at > now && !super::fixer::crashed(repo, &claim))
}

fn observe<'a>(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    selector: &'a Selector,
) -> Result<(Report<'a>, bool)> {
    let _lock = StateLock::acquire_blocking(paths)?;
    let state = strict_state(paths, repo, "", "", cfg.queue.batch_size)?;
    let leases = strict_leases(paths)?;
    let now = now_unix();
    let mut enrolled = false;
    let mut pending = 0;
    let mut failures = Vec::new();
    let mut queued = false;

    // Walk both graphs, including unsubmitted children and out-of-group ancestors.
    // Lease names and item IDs can overlap, so keep their visited sets separate.
    let mut names = HashSet::new();
    let mut ids = HashSet::new();
    let mut work = Vec::new();
    for l in &leases {
        if selector.matches(&l.meta.group, &l.origin_session) {
            enrolled = true;
            work.push(l.name.as_str());
        }
    }
    for i in &state.items {
        if selector.matches(&i.group, &i.origin_session) {
            enrolled = true;
            work.push(i.id.as_str());
        }
    }
    while let Some(key) = work.pop() {
        if let Some(l) = leases.iter().find(|l| l.name == key) {
            if names.insert(key) && l.state != LeaseState::Reaped {
                work.extend(l.deps.iter().map(String::as_str));
                work.extend(
                    l.submitted_item_id
                        .iter()
                        .chain(&l.failure_id)
                        .map(String::as_str),
                );
            }
        }
        if let Some(i) = state.items.iter().find(|i| i.id == key) {
            if !ids.insert(key) {
                continue;
            }
            if let Some(next) = i.replacement_id() {
                work.push(next);
            } else if !matches!(i.state, ItemState::Landed) {
                work.extend(i.after.iter().map(String::as_str));
            }
        } else if ids.insert(key) {
            if let Some(next) = state.replacements.get(key) {
                work.push(next);
            }
        }
    }

    for r in &state.failure_receipts {
        let direct = selector.matches(&r.group, &r.origin_session);
        let blocker = r.id.as_deref().is_some_and(|id| ids.contains(id))
            || leases.iter().any(|l| {
                names.contains(l.name.as_str())
                    && Some(&l.name) == r.lease_id.as_ref()
                    && r.generation == Some(l.generation)
            });
        if direct || blocker {
            enrolled = true;
            failures.push(Failure::new(
                if r.id.is_some() {
                    "cancelled"
                } else {
                    "abandoned"
                },
                &r.id,
                &r.lease_id,
                direct,
            ));
        }
    }
    for l in leases.iter().filter(|l| names.contains(l.name.as_str())) {
        let direct = selector.matches(&l.meta.group, &l.origin_session);
        let linked = state.items.iter().any(|i| {
            (Some(&i.id) == l.submitted_item_id.as_ref() || Some(&i.id) == l.failure_id.as_ref())
                && !matches!(i.state, ItemState::Landed)
        });
        match l.state {
            LeaseState::Claimable => failures.push(Failure::new(
                "claimable",
                &None,
                &Some(l.name.clone()),
                direct,
            )),
            LeaseState::Active if !linked && (l.worker_dead() || now > l.expires_at) => {
                failures.push(Failure::new(
                    "abandoned",
                    &None,
                    &Some(l.name.clone()),
                    direct,
                ));
            }
            LeaseState::Reaped if !l.landed => {
                if !failures
                    .iter()
                    .any(|f| f.lease_id.as_ref() == Some(&l.name))
                {
                    failures.push(Failure::new(
                        "abandoned",
                        &None,
                        &Some(l.name.clone()),
                        direct,
                    ));
                }
            }
            LeaseState::Active | LeaseState::Submitted if !linked => pending += 1,
            _ => {}
        }
    }
    for i in state.items.iter().filter(|i| ids.contains(i.id.as_str())) {
        match i.state {
            ItemState::Queued | ItemState::Testing => {
                queued |= i.state == ItemState::Queued;
                pending += 1;
            }
            ItemState::Quarantined(_) if i.state.is_active_failure() => {
                if i.dispatch_until.is_some_and(|t| t > now) || has_claim(repo, cfg, &i.id, now)? {
                    pending += 1;
                } else {
                    failures.push(Failure::new(
                        "quarantined",
                        &Some(i.id.clone()),
                        &i.lease_id,
                        selector.matches(&i.group, &i.origin_session),
                    ));
                }
            }
            _ => {}
        }
    }
    let status = if !enrolled {
        "unknown"
    } else if !failures.is_empty() {
        "failed"
    } else if pending == 0 {
        "drained"
    } else {
        "waiting"
    };
    Ok((
        Report {
            status,
            selector,
            pending,
            failures,
        },
        queued && !state.paused,
    ))
}

pub fn watch<'a>(
    repo: &GitRepo,
    paths: &MqPaths,
    selector: &'a Selector,
    poll_ms: u64,
    timeout_secs: Option<u64>,
) -> Result<Report<'a>> {
    let start = Instant::now();
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let mut watcher = DirWatcher::new_dirs(&[&paths.ledger_log, &paths.root]).ok();
    let poll_fallback = Duration::from_millis(poll_ms.max(25));
    let tick_interval = Duration::from_secs(3);
    let mut last_tick: Option<Instant> = None;
    loop {
        if let Some(ref mut w) = watcher {
            w.drain_pending();
        }
        let (mut report, queued) = observe(repo, paths, &cfg, selector)?;
        if report.status != "waiting" {
            return Ok(report);
        }
        if last_tick.is_none_or(|t| t.elapsed() >= tick_interval) {
            last_tick = Some(Instant::now());
            reap_expired_owners(repo, paths, false)?;
            if queued && cfg.queue.auto_drain && !DrainLock::is_held(paths) {
                maybe_spawn_auto_drain(repo, paths, false)?;
            }
        }
        let mut max_wait =
            last_tick.map_or(tick_interval, |t| tick_interval.saturating_sub(t.elapsed()));
        if let Some(limit) = timeout_secs {
            let remaining = Duration::from_secs(limit).saturating_sub(start.elapsed());
            if remaining.is_zero() {
                report.status = "timeout";
                return Ok(report);
            }
            max_wait = max_wait.min(remaining);
        }
        match watcher {
            Some(ref mut w) => {
                w.wait_or_poll(max_wait, poll_fallback);
            }
            None => std::thread::sleep(max_wait.min(poll_fallback)),
        }
    }
}
