use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;

pub use crate::core::impact::{
    are_independent, overlap_detail, BarrierClass, ImpactMode, ImpactSummary, ItemImpact,
    OverlapDetail,
};
use crate::engine::config::ImpactConfig;
use crate::engine::proc::run_json_plugin;

pub use crate::engine::bazel::extract_module_bazel_paths;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImpactFileChange {
    pub status: String,
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactChange {
    pub id: String,
    pub paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_changes: Vec<ImpactFileChange>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactRequest {
    pub schema_version: u32,
    pub base_sha: String,
    pub changes: Vec<ImpactChange>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactResponse {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub results: HashMap<String, ItemImpact>,
}

fn default_schema_version() -> u32 {
    1
}

/// Pluggable build-graph impact analyzer (`cmd`, `bazel`, or fail-closed `barrier`).
pub trait ImpactAnalyzer: Send + Sync {
    fn name(&self) -> &'static str;
    fn analyze_batch(
        &self,
        worktree: &Path,
        base_sha: &str,
        changes: &[(String, Vec<String>)],
    ) -> HashMap<String, ItemImpact>;

    fn analyze_batch_changes(
        &self,
        worktree: &Path,
        base_sha: &str,
        changes: &[ImpactChange],
    ) -> HashMap<String, ItemImpact> {
        let pairs: Vec<(String, Vec<String>)> = changes
            .iter()
            .map(|c| (c.id.clone(), c.paths.clone()))
            .collect();
        self.analyze_batch(worktree, base_sha, &pairs)
    }
}

/// External JSON stdin/stdout `[impact] cmd` analyzer plugin.
#[derive(Debug, Clone)]
pub struct CommandImpactAnalyzer {
    cmd: String,
    timeout_secs: u64,
}

impl ImpactAnalyzer for CommandImpactAnalyzer {
    fn name(&self) -> &'static str {
        "cmd"
    }

    fn analyze_batch(
        &self,
        worktree: &Path,
        base_sha: &str,
        changes: &[(String, Vec<String>)],
    ) -> HashMap<String, ItemImpact> {
        if changes.is_empty() {
            return HashMap::new();
        }
        match run_external_cmd(
            &self.cmd,
            self.timeout_secs.max(1),
            worktree,
            base_sha,
            changes,
        ) {
            Ok(mut map) => {
                for (id, _) in changes {
                    let entry = map.entry(id.clone()).or_insert_with(|| {
                        ItemImpact::barrier_with(
                            BarrierClass::ErrorOrTimeout,
                            "missing impact result",
                        )
                    });
                    if entry.mode == ImpactMode::Barrier
                        && entry.barrier_class == BarrierClass::None
                    {
                        entry.barrier_class = BarrierClass::Structural;
                    }
                }
                map
            }
            Err(err) => barrier_all(
                changes,
                BarrierClass::ErrorOrTimeout,
                format!("impact cmd failed: {err}"),
            ),
        }
    }
}

/// Fail-closed fallback analyzer returning `Barrier` for every item.
#[derive(Debug, Clone)]
pub struct BarrierOnlyAnalyzer {
    reason: String,
}

impl ImpactAnalyzer for BarrierOnlyAnalyzer {
    fn name(&self) -> &'static str {
        "barrier"
    }

    fn analyze_batch(
        &self,
        _worktree: &Path,
        _base_sha: &str,
        changes: &[(String, Vec<String>)],
    ) -> HashMap<String, ItemImpact> {
        if changes.is_empty() {
            return HashMap::new();
        }
        barrier_all(changes, BarrierClass::ErrorOrTimeout, &self.reason)
    }
}

/// Construct the configured `ImpactAnalyzer` (`cmd` > `bazel` > fail-closed `barrier`).
pub fn build_impact_analyzer(cfg: &ImpactConfig) -> Box<dyn ImpactAnalyzer> {
    if let Some(cmd) = cfg.cmd.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        return Box::new(CommandImpactAnalyzer {
            cmd: cmd.to_string(),
            timeout_secs: cfg.timeout_secs.max(1),
        });
    }
    if cfg
        .driver
        .as_deref()
        .is_some_and(|d| d.trim().eq_ignore_ascii_case("bazel-delta"))
    {
        return Box::new(crate::engine::bazel::BazelImpactAnalyzer::bazel_delta(
            cfg.clone(),
        ));
    }
    if cfg
        .driver
        .as_deref()
        .is_some_and(|d| d.trim().eq_ignore_ascii_case("bazel"))
    {
        return Box::new(crate::engine::bazel::BazelImpactAnalyzer::new(cfg.clone()));
    }
    Box::new(BarrierOnlyAnalyzer {
        reason: "no [impact] driver or cmd configured".into(),
    })
}

/// Analyze a batch of candidate changes on the clean `base_sha` checkout in `worktree`.
///
/// Always fails closed: any analyzer error, timeout, or invalid payload returns `Barrier`
/// so verification safely runs the full configured gate set.
pub fn analyze_batch(
    cfg: &ImpactConfig,
    worktree: &Path,
    base_sha: &str,
    changes: &[(String, Vec<String>)],
) -> HashMap<String, ItemImpact> {
    if changes.is_empty() {
        return HashMap::new();
    }
    build_impact_analyzer(cfg).analyze_batch(worktree, base_sha, changes)
}

/// Analyze a batch of candidate changes carrying explicit Git statuses (`M`/`A`/`D`/`R`).
pub fn analyze_batch_changes(
    cfg: &ImpactConfig,
    worktree: &Path,
    base_sha: &str,
    changes: &[ImpactChange],
) -> HashMap<String, ItemImpact> {
    if changes.is_empty() {
        return HashMap::new();
    }
    build_impact_analyzer(cfg).analyze_batch_changes(worktree, base_sha, changes)
}

pub(crate) fn barrier_all(
    changes: &[(String, Vec<String>)],
    class: BarrierClass,
    reason: impl Into<String>,
) -> HashMap<String, ItemImpact> {
    let reason = reason.into();
    changes
        .iter()
        .map(|(id, _)| (id.clone(), ItemImpact::barrier_with(class, reason.clone())))
        .collect()
}

fn run_external_cmd(
    cmd: &str,
    timeout_secs: u64,
    worktree: &Path,
    base_sha: &str,
    changes: &[(String, Vec<String>)],
) -> Result<HashMap<String, ItemImpact>> {
    let req = ImpactRequest {
        schema_version: 1,
        base_sha: base_sha.to_string(),
        changes: changes
            .iter()
            .map(|(id, paths)| ImpactChange {
                id: id.clone(),
                paths: paths.clone(),
                file_changes: Vec::new(),
            })
            .collect(),
    };
    let stem = std::env::temp_dir().join(format!("git-mq-impact-{}", std::process::id()));
    let resp: ImpactResponse = run_json_plugin(cmd, worktree, &stem, timeout_secs, &req)?;
    if resp.schema_version != 1 {
        bail!("unsupported impact schema_version {}", resp.schema_version);
    }
    Ok(resp.results)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_impact_analyzer_selects_cmd_bazel_or_barrier() {
        assert_eq!(build_impact_analyzer(&ImpactConfig::default()).name(), "barrier");
        assert_eq!(
            build_impact_analyzer(&ImpactConfig {
                driver: Some("bazel".into()),
                ..Default::default()
            })
            .name(),
            "bazel"
        );
        assert_eq!(
            build_impact_analyzer(&ImpactConfig {
                driver: Some("bazel".into()),
                cmd: Some("impact-plugin".into()),
                ..Default::default()
            })
            .name(),
            "cmd"
        );
    }

    #[cfg(unix)]
    #[test]
    fn external_cmd_fails_closed_on_error_and_timeout() {
        let tmp = tempfile::tempdir().unwrap();
        let changes = vec![("a".into(), vec!["src/lib.rs".into()])];
        let fail_cfg = ImpactConfig {
            cmd: Some("exit 2".into()),
            ..Default::default()
        };
        let res = analyze_batch(&fail_cfg, tmp.path(), "deadbeef", &changes);
        assert_eq!(res["a"].mode, ImpactMode::Barrier);
        assert_eq!(res["a"].barrier_class, BarrierClass::ErrorOrTimeout);

        let timeout_cfg = ImpactConfig {
            cmd: Some("sleep 3".into()),
            timeout_secs: 1,
            ..Default::default()
        };
        let res2 = analyze_batch(&timeout_cfg, tmp.path(), "deadbeef", &changes);
        assert_eq!(res2["a"].mode, ImpactMode::Barrier);
        assert_eq!(res2["a"].barrier_class, BarrierClass::ErrorOrTimeout);
    }
}
