use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::process::Command;

pub use crate::core::impact::{
    are_independent, overlap_detail, BarrierClass, ImpactMode, ImpactSummary, ItemImpact,
    OverlapDetail,
};
use crate::engine::config::ImpactConfig;
use crate::engine::proc::{run_isolated, run_json_plugin};

pub use crate::engine::bazel::extract_module_bazel_paths;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactChange {
    pub id: String,
    pub paths: Vec<String>,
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

/// Built-in single-query `bazel-delta mq-impact` driver (`driver = "bazel-delta"`).
///
/// Replaces multi-call `bazel query` impact resolution with one streaming `bazel-delta mq-impact`
/// invocation (granular `BUILD.bazel`/`.bzl` tracking + `<2 ms` CSR `rdeps`), failing closed to
/// `Barrier` on error or timeout.
#[derive(Debug, Clone)]
pub struct BazelDeltaImpactAnalyzer {
    cfg: ImpactConfig,
}

impl BazelDeltaImpactAnalyzer {
    pub fn new(cfg: ImpactConfig) -> Self {
        Self { cfg }
    }

    fn build_command(&self, worktree: &Path) -> Command {
        let mut cmd = Command::new(self.cfg.effective_bazel_delta_bin());
        cmd.arg("mq-impact")
            .arg("--workspacePath")
            .arg(worktree)
            .arg("--bazelPath")
            .arg(self.cfg.effective_bazel_bin());
        if let Some(q) = self
            .cfg
            .bazel_delta_query
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            cmd.arg("--query").arg(q);
        }
        for u in self.cfg.effective_universe() {
            let trimmed = u.trim();
            if !trimmed.is_empty() {
                cmd.arg("--universe").arg(trimmed);
            }
        }
        for t in &self.cfg.always_verify {
            let trimmed = t.trim();
            if !trimmed.is_empty() {
                cmd.arg("--always-verify").arg(trimmed);
            }
        }
        for t in &self.cfg.exclude_affected {
            let trimmed = t.trim();
            if !trimmed.is_empty() {
                cmd.arg("--exclude-affected").arg(trimmed);
            }
        }
        for b in &self.cfg.barrier_paths {
            let trimmed = b.trim();
            if !trimmed.is_empty() {
                cmd.arg("--barrier-path").arg(trimmed);
            }
        }
        cmd.current_dir(worktree);
        cmd
    }
}

impl ImpactAnalyzer for BazelDeltaImpactAnalyzer {
    fn name(&self) -> &'static str {
        "bazel-delta"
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
        match run_bazel_delta(self, worktree, base_sha, changes) {
            Ok(mut map) => normalize_plugin_results(&mut map, changes),
            Err(err) => barrier_all(
                changes,
                BarrierClass::ErrorOrTimeout,
                format!("bazel-delta mq-impact failed: {err}"),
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

/// Construct the configured `ImpactAnalyzer` (`cmd` > `bazel-delta` > `bazel` > fail-closed `barrier`).
pub fn build_impact_analyzer(cfg: &ImpactConfig) -> Box<dyn ImpactAnalyzer> {
    if let Some(cmd) = cfg.cmd.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        return Box::new(CommandImpactAnalyzer {
            cmd: cmd.to_string(),
            timeout_secs: cfg.timeout_secs.max(1),
        });
    }
    if let Some(driver) = cfg.driver.as_deref().map(str::trim) {
        if driver.eq_ignore_ascii_case("bazel-delta") || driver.eq_ignore_ascii_case("bazel_delta") {
            return Box::new(BazelDeltaImpactAnalyzer::new(cfg.clone()));
        }
        if driver.eq_ignore_ascii_case("bazel") {
            return Box::new(crate::engine::bazel::BazelImpactAnalyzer::new(cfg.clone()));
        }
    }
    Box::new(BarrierOnlyAnalyzer {
        reason: "no [impact] driver or cmd configured".into(),
    })
}

fn normalize_plugin_results(
    map: &mut HashMap<String, ItemImpact>,
    changes: &[(String, Vec<String>)],
) -> HashMap<String, ItemImpact> {
    for (id, _) in changes {
        let entry = map.entry(id.clone()).or_insert_with(|| {
            ItemImpact::barrier_with(BarrierClass::ErrorOrTimeout, "missing impact result")
        });
        if entry.mode == ImpactMode::Barrier && entry.barrier_class == BarrierClass::None {
            entry.barrier_class = BarrierClass::Structural;
        }
    }
    std::mem::take(map)
}

fn run_bazel_delta(
    analyzer: &BazelDeltaImpactAnalyzer,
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
            })
            .collect(),
    };
    let payload = serde_json::to_vec(&req)?;
    let stem = std::env::temp_dir().join(format!("git-mq-bazel-delta-{}", std::process::id()));
    let timeout_secs = analyzer.cfg.timeout_secs.max(1);
    let mut cmd = analyzer.build_command(worktree);
    let out = run_isolated(&mut cmd, &stem, Some(&payload), timeout_secs, false).with_context(
        || {
            format!(
                "failed executing '{} mq-impact'",
                analyzer.cfg.effective_bazel_delta_bin()
            )
        },
    )?;

    if out.timed_out {
        let err_s = String::from_utf8_lossy(&out.stderr);
        bail!(
            "bazel-delta mq-impact timed out after {}s (stderr={})",
            timeout_secs,
            err_s.trim()
        );
    }
    if out.exit_code != Some(0) {
        let err_s = String::from_utf8_lossy(&out.stderr);
        let out_s = String::from_utf8_lossy(&out.stdout);
        bail!(
            "bazel-delta mq-impact exited with {:?}: stderr='{}' stdout='{}'",
            out.exit_code,
            err_s.trim(),
            out_s.trim()
        );
    }

    let resp: ImpactResponse = serde_json::from_slice(&out.stdout).with_context(|| {
        let out_s = String::from_utf8_lossy(&out.stdout);
        let err_s = String::from_utf8_lossy(&out.stderr);
        format!(
            "invalid JSON response from bazel-delta mq-impact: stdout='{}' stderr='{}'",
            out_s.trim(),
            err_s.trim()
        )
    })?;
    if resp.schema_version != 1 {
        bail!("unsupported impact schema_version {}", resp.schema_version);
    }
    Ok(resp.results)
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
                driver: Some("bazel-delta".into()),
                ..Default::default()
            })
            .name(),
            "bazel-delta"
        );
        assert_eq!(
            build_impact_analyzer(&ImpactConfig {
                driver: Some("bazel_delta".into()),
                ..Default::default()
            })
            .name(),
            "bazel-delta"
        );
        assert_eq!(
            build_impact_analyzer(&ImpactConfig {
                driver: Some("bazel-delta".into()),
                cmd: Some("impact-plugin".into()),
                ..Default::default()
            })
            .name(),
            "cmd"
        );
    }

    #[cfg(unix)]
    #[test]
    fn bazel_delta_driver_forwards_flags_parses_v1_and_fails_closed() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let fake_bin = tmp.path().join("fake-bazel-delta");
        let args_dump = tmp.path().join("args.txt");
        let script = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{}\"\ncat > /dev/null\nprintf '{{\"schema_version\":1,\"results\":{{\"a\":{{\"mode\":\"scoped\",\"barrier_class\":\"none\",\"affected\":[\"//pkg:a\"],\"verify\":[\"//pkg:a_test\",\"//audit:all\"]}}}}}}\\n'\n",
            args_dump.display()
        );
        std::fs::write(&fake_bin, script).unwrap();
        std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let cfg = ImpactConfig {
            driver: Some("bazel-delta".into()),
            bazel_bin: Some("/usr/local/bin/bazel".into()),
            bazel_delta_bin: Some(fake_bin.to_string_lossy().into_owned()),
            bazel_delta_query: Some("//...:*".into()),
            universe: vec!["//...".into(), "//rbe:verify_matrix".into()],
            always_verify: vec!["//audit:all".into()],
            exclude_affected: vec!["//site:deploy".into()],
            barrier_paths: vec!["rbe/*.sh".into()],
            ..Default::default()
        };
        let changes = vec![
            ("a".into(), vec!["pkg/lib.rs".into()]),
            ("missing".into(), vec!["other/lib.rs".into()]),
        ];
        let res = analyze_batch(&cfg, tmp.path(), "deadbeef", &changes);
        assert_eq!(res["a"].mode, ImpactMode::Scoped);
        assert_eq!(res["a"].affected, vec!["//pkg:a"]);
        assert_eq!(res["a"].verify, vec!["//pkg:a_test", "//audit:all"]);
        // Missing items fail closed to Barrier(ErrorOrTimeout).
        assert_eq!(res["missing"].mode, ImpactMode::Barrier);
        assert_eq!(res["missing"].barrier_class, BarrierClass::ErrorOrTimeout);

        let recorded = std::fs::read_to_string(&args_dump).unwrap();
        let argv: Vec<&str> = recorded.lines().collect();
        assert_eq!(argv[0], "mq-impact");
        assert!(argv.windows(2).any(|w| w == ["--bazelPath", "/usr/local/bin/bazel"]));
        assert!(argv.windows(2).any(|w| w == ["--query", "//...:*"]));
        assert!(argv.windows(2).any(|w| w == ["--universe", "//..."]));
        assert!(argv.windows(2).any(|w| w == ["--universe", "//rbe:verify_matrix"]));
        assert!(argv.windows(2).any(|w| w == ["--always-verify", "//audit:all"]));
        assert!(argv.windows(2).any(|w| w == ["--exclude-affected", "//site:deploy"]));
        assert!(argv.windows(2).any(|w| w == ["--barrier-path", "rbe/*.sh"]));

        // Non-existent binary fails closed to Barrier(ErrorOrTimeout).
        let broken_cfg = ImpactConfig {
            driver: Some("bazel-delta".into()),
            bazel_delta_bin: Some("/nonexistent/bazel-delta-missing".into()),
            ..Default::default()
        };
        let res_err = analyze_batch(&broken_cfg, tmp.path(), "deadbeef", &changes);
        assert_eq!(res_err["a"].mode, ImpactMode::Barrier);
        assert_eq!(res_err["a"].barrier_class, BarrierClass::ErrorOrTimeout);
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
