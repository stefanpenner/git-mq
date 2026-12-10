use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};

/// Scope classification for a single commit/item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ImpactMode {
    Scoped,
    #[default]
    Barrier,
}

impl ImpactMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Scoped => "scoped",
            Self::Barrier => "barrier",
        }
    }
}

/// Low-cardinality cause classification whenever an item falls back to `ImpactMode::Barrier`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum BarrierClass {
    #[default]
    None,
    Structural,
    MqBarrierTag,
    ModuleRef,
    Untracked,
    ErrorOrTimeout,
}

impl BarrierClass {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Structural => "structural",
            Self::MqBarrierTag => "mq_barrier_tag",
            Self::ModuleRef => "module_ref",
            Self::Untracked => "untracked",
            Self::ErrorOrTimeout => "error_or_timeout",
        }
    }
}

/// Full impact result for one candidate change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ItemImpact {
    pub mode: ImpactMode,
    #[serde(default)]
    pub barrier_class: BarrierClass,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Targets coupled through the build DAG (excluding universal sinks such as legal audits).
    #[serde(default)]
    pub affected: Vec<String>,
    /// Targets that must build/test for this change.
    #[serde(default)]
    pub verify: Vec<String>,
}

impl ItemImpact {
    pub fn barrier(reason: impl Into<String>) -> Self {
        Self::barrier_with(BarrierClass::Structural, reason)
    }

    pub fn barrier_with(class: BarrierClass, reason: impl Into<String>) -> Self {
        Self {
            mode: ImpactMode::Barrier,
            barrier_class: class,
            reason: Some(reason.into()),
            affected: Vec::new(),
            verify: Vec::new(),
        }
    }

    pub fn summary(&self) -> ImpactSummary {
        ImpactSummary {
            mode: self.mode,
            affected_count: self.affected.len(),
            verify_count: self.verify.len(),
        }
    }
}

/// Compact per-item impact metadata persisted in `state.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImpactSummary {
    pub mode: ImpactMode,
    pub affected_count: usize,
    pub verify_count: usize,
}

/// Concrete overlap between two candidate changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverlapDetail {
    pub independent: bool,
    pub barrier_involved: bool,
    pub overlapping_paths: Vec<String>,
    pub overlapping_affected: Vec<String>,
}

/// Return true iff changes A and B are both `Scoped` and share zero changed paths and zero
/// coupled `affected` build targets.
pub fn are_independent(
    a_paths: &[String],
    a_impact: &ItemImpact,
    b_paths: &[String],
    b_impact: &ItemImpact,
) -> bool {
    overlap_detail(a_paths, a_impact, b_paths, b_impact).independent
}

/// Compute exact path and build-graph overlap between two candidate changes.
pub fn overlap_detail(
    a_paths: &[String],
    a_impact: &ItemImpact,
    b_paths: &[String],
    b_impact: &ItemImpact,
) -> OverlapDetail {
    let ap: HashSet<&str> = a_paths.iter().map(String::as_str).collect();
    let overlapping_paths: Vec<String> = b_paths
        .iter()
        .filter(|p| ap.contains(p.as_str()))
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let aa: HashSet<&str> = a_impact.affected.iter().map(String::as_str).collect();
    let overlapping_affected: Vec<String> = b_impact
        .affected
        .iter()
        .filter(|t| aa.contains(t.as_str()))
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let barrier_involved =
        a_impact.mode == ImpactMode::Barrier || b_impact.mode == ImpactMode::Barrier;
    let independent =
        !barrier_involved && overlapping_paths.is_empty() && overlapping_affected.is_empty();

    OverlapDetail {
        independent,
        barrier_involved,
        overlapping_paths,
        overlapping_affected,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independence_detects_disjoint_vs_overlapping_vs_barrier() {
        let site = ItemImpact {
            mode: ImpactMode::Scoped,
            barrier_class: BarrierClass::None,
            reason: None,
            affected: vec!["//site:site_bundle".into(), "//site:smoke_test".into()],
            verify: vec![
                "//site:site_bundle".into(),
                "//site:smoke_test".into(),
                "//crates/starlift-audit:repo_legal_audit_test".into(),
            ],
        };
        let win32 = ItemImpact {
            mode: ImpactMode::Scoped,
            barrier_class: BarrierClass::None,
            reason: None,
            affected: vec!["//crates/win32-host:win32_host_test".into()],
            verify: vec![
                "//crates/win32-host:win32_host_test".into(),
                "//crates/starlift-audit:repo_legal_audit_test".into(),
            ],
        };
        // Universal audit is only in `verify`, NOT `affected`, so site vs win32 are independent!
        assert!(are_independent(
            &["site/index.html".into()],
            &site,
            &["crates/win32-host/src/gdi.rs".into()],
            &win32,
        ));

        // Same file edit => not independent even if affected sets were artificially empty.
        assert!(!are_independent(
            &["site/index.html".into()],
            &site,
            &["site/index.html".into()],
            &win32,
        ));

        // Shared affected target => coupled.
        let common = ItemImpact {
            mode: ImpactMode::Scoped,
            barrier_class: BarrierClass::None,
            reason: None,
            affected: vec![
                "//crates/starlift-common:starlift_common".into(),
                "//crates/win32-host:win32_host_test".into(),
            ],
            verify: vec![],
        };
        let d = overlap_detail(
            &["crates/common/src/lib.rs".into()],
            &common,
            &["crates/win32-host/src/gdi.rs".into()],
            &win32,
        );
        assert!(!d.independent);
        assert_eq!(d.overlapping_affected, vec!["//crates/win32-host:win32_host_test"]);

        // Barrier => never independent.
        let bar = ItemImpact::barrier("BUILD.bazel changed");
        assert!(!are_independent(&["a".into()], &bar, &["b".into()], &site));
    }
}
