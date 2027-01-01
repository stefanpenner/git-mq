//! Pure, scannable, actionable human formatter for `git mq doctor`.

use std::fmt::Write as _;

use crate::core::ledger_types::LedgerGoldenSignals;
use crate::engine::config::DirectPushPolicy;
use crate::engine::hook::PrePushHookStatus;

pub struct DoctorSummaryView<'a> {
    pub repo_name: &'a str,
    pub target_branch: &'a str,
    pub strict: bool,
    pub ok: bool,
    pub gates_count: usize,
    pub trusted_cfg_on_target: bool,
    pub local_cfg_exists: bool,
    pub has_config_err: bool,
    pub impact_driver: Option<&'a str>,
    pub driver_binary_ok: Option<bool>,
    pub cache_readiness: &'a str,
    pub cache_corrupt: bool,
    pub skr1_bytes: Option<u64>,
    pub bdlt_snapshots_count: usize,
    pub direct_push: DirectPushPolicy,
    pub pre_push_hook: PrePushHookStatus,
    pub pre_commit_hook: PrePushHookStatus,
    pub paused: bool,
    pub ledger: Option<&'a LedgerGoldenSignals>,
    pub errors: &'a [String],
    pub warnings: &'a [String],
    pub next_actions: &'a [String],
}

fn fmt_bytes_short(bytes: u64) -> String {
    if bytes >= 1_048_576 {
        format!("{:.2} MB", bytes as f64 / 1_048_576.0)
    } else if bytes >= 1024 {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    } else {
        format!("{bytes} B")
    }
}

fn config_row(v: &DoctorSummaryView<'_>) -> (&'static str, String, bool) {
    let gate_word = if v.gates_count == 1 { "gate" } else { "gates" };
    if v.has_config_err {
        (
            "fail",
            format!("invalid .mq.toml on {}", v.target_branch),
            false,
        )
    } else if !v.trusted_cfg_on_target && !v.local_cfg_exists {
        ("fail", "no .mq.toml found".into(), false)
    } else if !v.trusted_cfg_on_target {
        (
            "warn",
            format!(
                "{} {gate_word}, local .mq.toml not committed to {}",
                v.gates_count, v.target_branch
            ),
            true,
        )
    } else {
        (
            "ok",
            format!(
                "{} {gate_word} on {} (.mq.toml trusted)",
                v.gates_count, v.target_branch
            ),
            false,
        )
    }
}

fn impact_row(v: &DoctorSummaryView<'_>) -> Option<(&'static str, String)> {
    if v.impact_driver.is_none() && !v.cache_corrupt && v.cache_readiness == "cold" {
        return None;
    }
    let drv = v.impact_driver.unwrap_or("none");
    let badge = if v.driver_binary_ok == Some(false) || v.cache_corrupt {
        "fail"
    } else {
        "ok"
    };
    let mut detail = format!("{drv} driver (cache {}", v.cache_readiness);
    if let Some(b) = v.skr1_bytes {
        let _ = write!(detail, ", SKR1 {}", fmt_bytes_short(b));
    }
    if v.bdlt_snapshots_count > 0 {
        let _ = write!(detail, ", {} bdlt", v.bdlt_snapshots_count);
    }
    detail.push(')');
    Some((badge, detail))
}

fn hooks_row(v: &DoctorSummaryView<'_>) -> (&'static str, String, bool) {
    let hooks_required = v.direct_push != DirectPushPolicy::Allow;
    if v.pre_push_hook == PrePushHookStatus::Installed
        && v.pre_commit_hook == PrePushHookStatus::Installed
    {
        (
            "ok",
            format!(
                "pre-push + pre-commit installed (direct_push={})",
                v.direct_push.as_str()
            ),
            false,
        )
    } else if !hooks_required {
        (
            "ok",
            format!("not required (direct_push={})", v.direct_push.as_str()),
            false,
        )
    } else {
        (
            "warn",
            format!(
                "pre-push {}, pre-commit {} (direct_push={})",
                v.pre_push_hook.as_str(),
                v.pre_commit_hook.as_str(),
                v.direct_push.as_str()
            ),
            true,
        )
    }
}

fn ledger_row(l: &LedgerGoldenSignals) -> (&'static str, String, bool) {
    if l.saturation.log_bytes == 0 {
        return ("ok", "clean (no writes yet)".into(), false);
    }
    let pct = (l.saturation.log_fill_ratio * 100.0).round() as u64;
    let warn = l.errors.torn_tails_repaired > 0 || l.saturation.log_fill_ratio > 1.5;
    let badge = if warn { "warn" } else { "ok" };
    let p50_ms = l.latency.apply_us.p50_us as f64 / 1000.0;
    let detail = format!(
        "{} ({pct}% cap, p50 {p50_ms:.2} ms, {} torn tails)",
        fmt_bytes_short(l.saturation.log_bytes),
        l.errors.torn_tails_repaired
    );
    (badge, detail, warn)
}

pub fn format_doctor_human(v: &DoctorSummaryView<'_>) -> String {
    let mut rows: Vec<(&'static str, &'static str, String)> = Vec::with_capacity(5);
    let mut has_warn = !v.warnings.is_empty();

    let (b, d, w) = config_row(v);
    has_warn |= w;
    rows.push((b, "Config", d));

    if let Some((b, d)) = impact_row(v) {
        rows.push((b, "Impact", d));
    }

    let (b, d, w) = hooks_row(v);
    has_warn |= w;
    rows.push((b, "Hooks", d));

    if let Some(l) = v.ledger {
        let (b, d, w) = ledger_row(l);
        has_warn |= w;
        rows.push((b, "Ledger", d));
    }

    if v.paused {
        has_warn = true;
        rows.push(("warn", "Queue", "paused".into()));
    }

    let strict_tag = if v.strict { " --strict" } else { "" };
    let mut out = String::with_capacity(256);
    if !v.ok {
        let word = if v.errors.len() == 1 { "error" } else { "errors" };
        let _ = writeln!(
            out,
            "git mq doctor{strict_tag}: FAIL ({} {word}) ({} -> {})",
            v.errors.len(),
            v.repo_name,
            v.target_branch
        );
    } else if has_warn {
        let _ = writeln!(
            out,
            "git mq doctor{strict_tag}: WARN ({} -> {})",
            v.repo_name, v.target_branch
        );
    } else {
        let _ = writeln!(
            out,
            "git mq doctor{strict_tag}: OK ({} -> {})",
            v.repo_name, v.target_branch
        );
    }

    for (badge, label, detail) in &rows {
        let tag = match *badge {
            "ok" => "[ok]  ",
            "warn" => "[warn]",
            _ => "[fail]",
        };
        let _ = write!(out, "\n  {tag} {label:<8} {detail}");
    }
    if !v.errors.is_empty() {
        out.push_str("\n\nErrors:");
        for err in v.errors {
            let _ = write!(out, "\n  - {err}");
        }
    }
    if !v.warnings.is_empty() {
        out.push_str("\n\nWarnings:");
        for w in v.warnings {
            let _ = write!(out, "\n  - {w}");
        }
    }
    if !v.next_actions.is_empty() {
        out.push_str("\n\nNext:");
        for act in v.next_actions {
            let _ = write!(out, "\n  {act}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_hooks_shows_warn_hides_unused_impact_and_prints_next_command() {
        let next = vec!["git mq hook install".to_string()];
        let out = format_doctor_human(&DoctorSummaryView {
            repo_name: "spacetime",
            target_branch: "main",
            strict: true,
            ok: true,
            gates_count: 1,
            trusted_cfg_on_target: true,
            local_cfg_exists: true,
            has_config_err: false,
            impact_driver: None,
            driver_binary_ok: None,
            cache_readiness: "cold",
            cache_corrupt: false,
            skr1_bytes: None,
            bdlt_snapshots_count: 0,
            direct_push: DirectPushPolicy::Block,
            pre_push_hook: PrePushHookStatus::Missing,
            pre_commit_hook: PrePushHookStatus::Missing,
            paused: false,
            ledger: None,
            errors: &[],
            warnings: &[],
            next_actions: &next,
        });
        assert!(out.contains("git mq doctor --strict: WARN (spacetime -> main)"));
        assert!(out.contains("[warn] Hooks"));
        assert!(out.contains("Next:\n  git mq hook install"));
        assert!(!out.contains("Impact"), "must hide unused impact row: {out}");
        assert!(!out.contains("skr1"), "must hide unused skr1 jargon: {out}");
    }

    #[test]
    fn healthy_repo_shows_ok_and_no_next_section() {
        let out = format_doctor_human(&DoctorSummaryView {
            repo_name: "starlift",
            target_branch: "master",
            strict: false,
            ok: true,
            gates_count: 1,
            trusted_cfg_on_target: true,
            local_cfg_exists: true,
            has_config_err: false,
            impact_driver: Some("cmd"),
            driver_binary_ok: Some(true),
            cache_readiness: "warm",
            cache_corrupt: false,
            skr1_bytes: Some(10_900_000),
            bdlt_snapshots_count: 0,
            direct_push: DirectPushPolicy::Block,
            pre_push_hook: PrePushHookStatus::Installed,
            pre_commit_hook: PrePushHookStatus::Installed,
            paused: false,
            ledger: None,
            errors: &[],
            warnings: &[],
            next_actions: &[],
        });
        assert!(out.contains("git mq doctor: OK (starlift -> master)"));
        assert!(out.contains("[ok]   Impact   cmd driver (cache warm, SKR1 10.40 MB)"));
        assert!(!out.contains("Next:"));
    }
}
