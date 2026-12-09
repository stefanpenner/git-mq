use serde::{Deserialize, Serialize};

use crate::core::state::QuarantineReason;

/// Strict serialized JSON size limit for every failure card (2048 bytes).
pub const MAX_FAILURE_JSON_BYTES: usize = 2048;

/// Card kind for quarantined MQ failures.
pub const CARD_KIND_QUARANTINED: &str = "quarantined";
/// Card kind for abandoned leased or scanned worktrees.
pub const CARD_KIND_ABANDONED_WORKTREE: &str = "abandoned_worktree";

fn default_card_kind() -> String {
    CARD_KIND_QUARANTINED.into()
}

/// Fixed-schema v1 failure / claimable worktree card designed for zero-noise agent handoff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureReport {
    pub schema_version: u32,
    #[serde(default = "default_card_kind")]
    pub kind: String,
    pub item_id: String,
    pub slug: String,
    pub sha: String,
    pub base_sha: String,
    pub reason: QuarantineReason,
    pub gate: String,
    pub exit_code: Option<i32>,
    pub summary: String,
    pub tail: String,
    pub retry_command: String,
    pub next_action: String,
    pub log_path: String,
    pub failed_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deps: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dependents: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commits: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_stat: Option<String>,
    pub timestamp: u64,
    /// Accountable owner of a quarantined item (`formal/tla/StackOwnership.tla`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// Owner window end (unix secs); afterwards waiters blocked on the item reap it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_expires_at: Option<u64>,
    /// Queued items held (blocked) behind this failure.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocked: Vec<String>,
}

/// Truncate `s` to at most `max_bytes` on a valid UTF-8 character boundary.
/// 1:1 mirror of `GitMq.truncateUtf8` in `formal/lean/MergeQueue.lean`.
pub fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    let mut out = String::new();
    for ch in s.chars() {
        let next = out.len() + ch.len_utf8();
        if next <= max_bytes {
            out.push(ch);
        } else {
            break;
        }
    }
    out
}

/// Keep the trailing UTF-8 bytes of `s` within `max_bytes` on a valid character boundary.
pub fn tail_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let start = s.len().saturating_sub(max_bytes);
    let mut idx = start;
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    s[idx..].to_string()
}

impl FailureReport {
    /// Serialize the failure/claimable card as compact JSON guaranteed `<= MAX_FAILURE_JSON_BYTES` (2048 bytes).
    pub fn to_bounded_json(&self) -> String {
        let mut report = self.clone();
        report.schema_version = 1;
        if report.kind.is_empty() {
            report.kind = default_card_kind();
        }

        // First cap long free-text fields generously, keeping next_action untruncated unless
        // even a stripped card exceeds MAX_FAILURE_JSON_BYTES.
        // Tuple: (summary_lim, tail_lim, action_lim, diff_stat_lim, max_commits, commit_line_lim)
        let budgets: &[(usize, usize, usize, usize, usize, usize)] = &[
            (280, 900, usize::MAX, 320, 8, 80),
            (200, 600, usize::MAX, 220, 6, 72),
            (160, 350, usize::MAX, 160, 5, 64),
            (120, 180, usize::MAX, 120, 4, 56),
            (96, 80, usize::MAX, 80, 3, 48),
            (64, 0, usize::MAX, 48, 2, 40),
            (48, 0, usize::MAX, 0, 0, 0),
            (32, 0, 96, 0, 0, 0),
        ];

        for &(sum_lim, tail_lim, act_lim, diff_lim, max_commits, commit_lim) in budgets {
            report.summary = truncate_utf8(&self.summary, sum_lim);
            report.tail = tail_utf8(&self.tail, tail_lim);
            report.next_action = truncate_utf8(&self.next_action, act_lim);
            report.diff_stat = if diff_lim == 0 {
                None
            } else {
                self.diff_stat.as_deref().map(|d| truncate_utf8(d, diff_lim))
            };
            report.commits = if max_commits == 0 {
                Vec::new()
            } else {
                self.commits
                    .iter()
                    .take(max_commits)
                    .map(|c| truncate_utf8(c, commit_lim))
                    .collect()
            };
            if let Ok(json) = serde_json::to_string(&report) {
                if json.len() <= MAX_FAILURE_JSON_BYTES {
                    return json;
                }
            }
        }

        // Extreme fallback if paths/IDs themselves are huge: trim all string fields proportionally.
        report.tail.clear();
        report.diff_stat = None;
        report.commits.clear();
        report.deps.truncate(4);
        report.dependents.truncate(4);
        report.blocked.truncate(4);
        report.summary = truncate_utf8(&self.summary, 48);
        report.next_action = truncate_utf8(&self.next_action, 48);
        report.retry_command = truncate_utf8(&self.retry_command, 160);
        report.log_path = truncate_utf8(&self.log_path, 160);
        report.failed_ref = truncate_utf8(&self.failed_ref, 120);
        report.item_id = truncate_utf8(&self.item_id, 64);
        report.slug = truncate_utf8(&self.slug, 64);
        report.gate = truncate_utf8(&self.gate, 48);
        report.submitted_by = self.submitted_by.as_deref().map(|s| truncate_utf8(s, 64));
        report.session = self.session.as_deref().map(|s| truncate_utf8(s, 160));
        report.origin_session = self.origin_session.as_deref().map(|s| truncate_utf8(s, 160));
        report.worktree_path = self.worktree_path.as_deref().map(|s| truncate_utf8(s, 160));
        report.branch = self.branch.as_deref().map(|s| truncate_utf8(s, 64));
        report.lease_id = self.lease_id.as_deref().map(|s| truncate_utf8(s, 64));
        if let Ok(json) = serde_json::to_string(&report) {
            if json.len() <= MAX_FAILURE_JSON_BYTES {
                return json;
            }
        }
        report.deps.clear();
        report.dependents.clear();
        report.blocked.clear();
        serde_json::to_string(&report).unwrap_or_else(|_| {
            r#"{"schema_version":1,"kind":"quarantined","reason":"unknown","summary":"failure report truncated"}"#.into()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_utf8_respects_multibyte_boundaries() {
        let s = "hello 🚀 世界 café";
        for max in 0..=s.len() + 4 {
            let t = truncate_utf8(s, max);
            assert!(t.len() <= max);
            assert!(s.starts_with(&t));
        }
    }

    #[test]
    fn failure_json_never_exceeds_2048_bytes() {
        let long_session = format!(
            "conversation://{}",
            "7d972308-18a9-428c-8624-de22973849e3-extra-url-segment-for-uri-length-check"
        );
        let huge = FailureReport {
            schema_version: 1,
            kind: CARD_KIND_QUARANTINED.into(),
            item_id: "item-001".into(),
            slug: "fix-auth".into(),
            sha: "0123456789abcdef0123456789abcdef01234567".into(),
            base_sha: "fedcba9876543210fedcba9876543210fedcba98".into(),
            reason: QuarantineReason::GateFailed,
            gate: "test".into(),
            exit_code: Some(1),
            summary: "💥 ".repeat(500),
            tail: "error line 🚀\n".repeat(1000),
            retry_command: "git checkout -B fix-auth 01234567 && git rebase fedcba98 && git mq submit --name fix-auth".into(),
            next_action: "Fix the failing gate and re-submit.".into(),
            log_path: "/tmp/very/long/log/path.log".into(),
            failed_ref: "refs/mq/failed/item-001".into(),
            submitted_by: Some("worker-1".into()),
            session: Some(long_session.clone()),
            origin_session: Some(long_session.clone()),
            worktree_path: Some("/repo/.worktrees/fix-auth".into()),
            branch: Some("wt/fix-auth".into()),
            lease_id: Some("fix-auth".into()),
            deps: vec!["base-auth".into()],
            dependents: vec!["ui-auth".into()],
            commits: (0..20).map(|i| format!("deadbee commit number {i} with long description")).collect(),
            diff_stat: Some("src/auth.rs | 100 ++++\n".repeat(40)),
            timestamp: 1_700_000_000,
            owner: None,
            owner_expires_at: None,
            blocked: Vec::new(),
        };
        let json = huge.to_bounded_json();
        assert!(json.len() <= MAX_FAILURE_JSON_BYTES, "len was {}", json.len());
        let parsed: FailureReport = serde_json::from_str(&json).expect("valid json");
        assert_eq!(parsed.schema_version, 1);
        assert_eq!(parsed.kind, CARD_KIND_QUARANTINED);
        assert_eq!(parsed.item_id, "item-001");
        assert_eq!(parsed.session.as_deref(), Some(long_session.as_str()));
        assert_eq!(parsed.origin_session.as_deref(), Some(long_session.as_str()));
    }

    #[test]
    fn next_action_stays_untruncated_when_tail_can_absorb_budget() {
        let long_action = "Run `git mq claim wt-port-codex-compiler --owner <agent>`, resume in /Users/example/src/repo/.worktrees/port-codex-compiler, and run `git mq submit --wait` (or `git mq wt rm port-codex-compiler --archive`).";
        assert!(long_action.len() > 180);
        let card = FailureReport {
            schema_version: 1,
            kind: CARD_KIND_ABANDONED_WORKTREE.into(),
            item_id: "wt-port-codex-compiler".into(),
            slug: "port-codex-compiler".into(),
            sha: "0123456789abcdef".into(),
            base_sha: "fedcba9876543210".into(),
            reason: QuarantineReason::Abandoned,
            gate: "worktree".into(),
            exit_code: None,
            summary: "lease expired with unlanded work".into(),
            tail: "log line\n".repeat(400),
            retry_command: "cd /repo/.worktrees/port-codex-compiler && git mq submit".into(),
            next_action: long_action.into(),
            log_path: "/repo/.git/mq/logs/wt.log".into(),
            failed_ref: "refs/mq/failed/wt-port-codex-compiler".into(),
            submitted_by: None,
            session: None,
            origin_session: None,
            worktree_path: Some("/repo/.worktrees/port-codex-compiler".into()),
            branch: Some("wt/port-codex-compiler".into()),
            lease_id: Some("port-codex-compiler".into()),
            deps: Vec::new(),
            dependents: Vec::new(),
            commits: Vec::new(),
            diff_stat: None,
            timestamp: 1_700_000_000,
            owner: None,
            owner_expires_at: None,
            blocked: Vec::new(),
        };
        let json = card.to_bounded_json();
        assert!(json.len() <= MAX_FAILURE_JSON_BYTES);
        let parsed: FailureReport = serde_json::from_str(&json).expect("valid json");
        assert_eq!(parsed.next_action, long_action);
    }
}
