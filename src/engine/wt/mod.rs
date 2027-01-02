use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;

pub mod gc;
pub mod lease;
pub mod ops;
pub mod pool;

pub use gc::{
    on_item_cancelled, on_item_settled, on_lease_claimed, sweep_expired_leases, wt_adopt_scan,
    wt_adopt_single,
};
pub use lease::{
    archive_ref_name, base_ref_name, build_lease_dep_context, build_lease_dep_context_for_state,
    find_lease_by_worktree, live_dependents, load_all_leases_unlocked, matches_card_or_lease,
    read_lease_unlocked, validate_lease_name, wt_card_id,
};
pub use ops::{
    auto_renew_if_active, format_dag_human, prepare_leased_submit, sync_leased_worktree, wt_dag,
    wt_meta, wt_new, wt_renew, wt_rm,
};

pub(crate) static ARCHIVE_IDX_SEQ: AtomicU64 = AtomicU64::new(0);

pub const BASE_REF_PREFIX: &str = "refs/mq/base/";
pub const ARCHIVE_REF_PREFIX: &str = "refs/mq/archived/";
pub const WT_CARD_PREFIX: &str = "wt-";
/// Grace window (5 minutes) during which recently-touched unmanaged worktrees are skipped by `wt adopt --scan`.
pub const ACTIVE_WORKTREE_GRACE_SECS: u64 = 300;

/// 4-state worktree lease lifecycle matching `formal/tla/WorktreeLease.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseState {
    Active,
    Submitted,
    Claimable,
    Reaped,
}

impl LeaseState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Submitted => "submitted",
            Self::Claimable => "claimable",
            Self::Reaped => "reaped",
        }
    }
}

/// Optional orchestrator-supplied context stamped on a lease (`git mq wt new/meta`). git-mq never
/// interprets these; the TUI/JSON surfaces them so any harness can describe its work.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseMeta {
    #[serde(flatten, with = "crate::core::state::group_keys")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceptance: Option<String>,
    /// Path to a JSONL/text activity log (generic `{ts,kind,text}` or an `agy` transcript).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_log: Option<String>,
}

impl LeaseMeta {
    pub fn is_empty(&self) -> bool {
        self.group.is_none()
            && self.goal.is_none()
            && self.acceptance.is_none()
            && self.activity_log.is_none()
    }

    /// Apply `update`: `Some("")` clears a field, `Some(v)` sets it, `None` leaves it.
    pub fn apply(&mut self, update: &LeaseMeta) {
        fn set(dst: &mut Option<String>, src: &Option<String>) {
            match src.as_deref() {
                None => {}
                Some(v) if v.trim().is_empty() => *dst = None,
                Some(v) => *dst = Some(v.to_string()),
            }
        }
        set(&mut self.group, &update.group);
        set(&mut self.goal, &update.goal);
        set(&mut self.acceptance, &update.acceptance);
        set(&mut self.activity_log, &update.activity_log);
    }
}

/// Persisted metadata for a managed worktree lease at `<git-common-dir>/mq/leases/<name>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeLease {
    pub name: String,
    pub path: String,
    pub branch: String,
    pub state: LeaseState,
    #[serde(default)]
    pub landed: bool,
    #[serde(default)]
    pub archived: bool,
    #[serde(default)]
    pub from: Vec<String>,
    #[serde(default)]
    pub deps: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub locks: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid_start: Option<u64>,
    #[serde(default)]
    pub generation: u64,
    pub created_at: u64,
    pub updated_at: u64,
    pub expires_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_path: Option<String>,
    #[serde(flatten)]
    pub meta: LeaseMeta,
}

impl WorktreeLease {
    pub fn worker_dead(&self) -> bool {
        self.pid
            .is_some_and(|pid| crate::engine::proc::pid_dead(pid, self.pid_start))
    }

    pub fn display_path(&self) -> &str {
        self.alias_path.as_deref().unwrap_or(&self.path)
    }
}

/// Options for `git mq wt new`.
#[derive(Debug, Clone)]
pub struct WtNewOptions {
    pub kind: crate::engine::brake::WorkKind,
    pub name: String,
    pub from: Vec<String>,
    pub after: Vec<String>,
    pub locks: Vec<String>,
    pub path: Option<PathBuf>,
    pub ttl: Option<u64>,
    pub owner: Option<String>,
    pub session: Option<String>,
    pub pid: Option<u32>,
    pub meta: LeaseMeta,
}

/// Structured result of `git mq wt new`.
#[derive(Debug, Clone, Serialize)]
pub struct WtNewReport {
    pub lease: WorktreeLease,
    pub base_sha: String,
    pub base_ref: String,
    pub next_action: String,
}

/// Structured result of `git mq wt rm`.
#[derive(Debug, Clone, Serialize)]
pub struct WtRmReport {
    pub name: String,
    pub outcome: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_sha: Option<String>,
}

/// Node in `git mq wt dag`.
#[derive(Debug, Clone, Serialize)]
pub struct DagNode {
    pub name: String,
    pub state: LeaseState,
    pub landed: bool,
    pub archived: bool,
    pub path: String,
    pub branch: String,
    pub from: Vec<String>,
    pub deps: Vec<String>,
    pub dependents: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub locks: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_session: Option<String>,
    pub expires_at: u64,
    pub expired: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_path: Option<String>,
    #[serde(flatten)]
    pub meta: LeaseMeta,
}

impl DagNode {
    pub fn display_path(&self) -> &str {
        self.alias_path.as_deref().unwrap_or(&self.path)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DagEdge {
    pub from: String,
    pub to: String,
}

/// Structured output of `git mq wt dag`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct DagReport {
    pub nodes: Vec<DagNode>,
    pub edges: Vec<DagEdge>,
    pub claimable: Vec<String>,
    pub ready: Vec<String>,
}

/// Structured output of `git mq wt adopt --scan`.
#[derive(Debug, Clone, Serialize)]
pub struct AdoptScanReport {
    pub pruned: Vec<String>,
    pub reaped: Vec<String>,
    pub adopted_claimable: Vec<String>,
    pub skipped: Vec<String>,
}

/// Metadata extracted for `submit` when running inside a leased worktree.
#[derive(Debug, Clone)]
pub struct LeasedSubmitMeta {
    pub generation: u64,
    pub lease_name: String,
    pub base_sha: String,
    pub deps: Vec<String>,
    pub owner: Option<String>,
    pub session: Option<String>,
    pub replaces_failure_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::LeaseMeta;

    #[test]
    fn group_compatibility_keys_must_agree() {
        for raw in [
            r#"{"card":"g"}"#,
            r#"{"group":"g"}"#,
            r#"{"group":"g","card":"g"}"#,
            r#"{"card":"g","card":"g"}"#,
        ] {
            let meta: LeaseMeta = serde_json::from_str(raw).unwrap();
            assert_eq!(meta.group.as_deref(), Some("g"));
            let json = serde_json::to_value(meta).unwrap();
            assert_eq!(json, serde_json::json!({"group":"g","card":"g"}));
        }
        for raw in [
            r#"{"card":"a","group":"b"}"#,
            r#"{"group":null,"card":"a"}"#,
        ] {
            assert!(serde_json::from_str::<LeaseMeta>(raw).is_err());
        }
    }
}
