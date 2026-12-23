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

/// Non-empty, deduplicated, sorted target set (`len() >= 1`).
///
/// Makes an empty `Scoped` verification plan unconstructable ("parse, don't validate").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<String>", into = "Vec<String>")]
pub struct NonEmptyTargets(Vec<String>);

impl NonEmptyTargets {
    /// Parse and deduplicate non-empty trimmed target labels; returns `None` if empty.
    pub fn try_new<I, S>(iter: I) -> Option<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut set = BTreeSet::new();
        for raw in iter {
            let trimmed = raw.as_ref().trim();
            if !trimmed.is_empty() {
                set.insert(trimmed.to_string());
            }
        }
        if set.is_empty() {
            None
        } else {
            Some(Self(set.into_iter().collect()))
        }
    }

    pub fn as_slice(&self) -> &[String] {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        false
    }

    pub fn into_vec(self) -> Vec<String> {
        self.0
    }
}

impl TryFrom<Vec<String>> for NonEmptyTargets {
    type Error = &'static str;

    fn try_from(value: Vec<String>) -> Result<Self, Self::Error> {
        Self::try_new(value).ok_or("NonEmptyTargets requires at least one non-empty target")
    }
}

impl From<NonEmptyTargets> for Vec<String> {
    fn from(value: NonEmptyTargets) -> Self {
        value.0
    }
}

/// Explicit reason why a `VerifyPlan` resolved or escalated to `Full` verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum FullVerifyReason {
    NoImpactConfig,
    EmptyBatch,
    MissingItemImpact,
    Barrier(BarrierClass),
    /// Scoped impact produced zero verify targets; escalated to `Full` so gates are never skipped.
    EmptyScopedTargets,
}

/// Mode & target payload of an immutable [`VerifyPlan`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum VerifyPlanMode {
    Full {
        reason: FullVerifyReason,
        universe: Option<NonEmptyTargets>,
    },
    Scoped {
        targets: NonEmptyTargets,
        universe: Option<NonEmptyTargets>,
    },
}

/// Immutable verification plan bound to `(base_sha, head_sha, policy_digest)`.
///
/// Any rebase onto a new `base_sha` or `head_sha` (such as a `StaleLease` retry) or any change
/// in trusted `.mq.toml` gate/impact policy (`policy_digest`) invalidates this plan and requires
/// fresh gate execution before pushing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyPlan {
    base_sha: String,
    head_sha: String,
    policy_digest: String,
    mode: VerifyPlanMode,
}

impl VerifyPlan {
    pub fn new(
        base_sha: impl Into<String>,
        head_sha: impl Into<String>,
        policy_digest: impl Into<String>,
        mode: VerifyPlanMode,
    ) -> Self {
        Self {
            base_sha: base_sha.into(),
            head_sha: head_sha.into(),
            policy_digest: policy_digest.into(),
            mode,
        }
    }

    pub fn base_sha(&self) -> &str {
        &self.base_sha
    }

    pub fn head_sha(&self) -> &str {
        &self.head_sha
    }

    pub fn policy_digest(&self) -> &str {
        &self.policy_digest
    }

    pub fn mode(&self) -> &VerifyPlanMode {
        &self.mode
    }

    pub fn verify_mode_str(&self) -> &'static str {
        match &self.mode {
            VerifyPlanMode::Full { .. } => "full",
            VerifyPlanMode::Scoped { .. } => "scoped",
        }
    }

    pub fn scoped_targets(&self) -> Option<&NonEmptyTargets> {
        match &self.mode {
            VerifyPlanMode::Scoped { targets, .. } => Some(targets),
            VerifyPlanMode::Full { .. } => None,
        }
    }

    pub fn universe_targets(&self) -> Option<&[String]> {
        match &self.mode {
            VerifyPlanMode::Full { universe, .. } | VerifyPlanMode::Scoped { universe, .. } => {
                universe.as_ref().map(NonEmptyTargets::as_slice)
            }
        }
    }

    pub fn scoped_target_count(&self) -> usize {
        self.scoped_targets().map_or(0, NonEmptyTargets::len)
    }

    /// True iff this plan is still valid for `(base_sha, head_sha, policy_digest)`.
    pub fn is_valid_for(&self, base_sha: &str, head_sha: &str, policy_digest: &str) -> bool {
        self.base_sha == base_sha
            && self.head_sha == head_sha
            && self.policy_digest == policy_digest
    }

    /// Enforce that `(base_sha, head_sha, policy_digest)` exactly match this verified plan.
    pub fn ensure_valid_for(
        &self,
        base_sha: &str,
        head_sha: &str,
        policy_digest: &str,
    ) -> anyhow::Result<()> {
        if self.base_sha != base_sha {
            anyhow::bail!(
                "VerifyPlan invalidated: verified base_sha '{}' != push base_sha '{}'",
                self.base_sha,
                base_sha
            );
        }
        if self.head_sha != head_sha {
            anyhow::bail!(
                "VerifyPlan invalidated: verified head_sha '{}' != push head_sha '{}'",
                self.head_sha,
                head_sha
            );
        }
        if self.policy_digest != policy_digest {
            anyhow::bail!(
                "VerifyPlan invalidated: verified policy_digest '{}' != push policy_digest '{}'",
                self.policy_digest,
                policy_digest
            );
        }
        Ok(())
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
