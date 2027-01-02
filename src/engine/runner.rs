use anyhow::{bail, Context, Result};
use globset::{Glob, GlobSetBuilder};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::core::impact::VerifyPlan;
use crate::engine::config::{GateConfig, GateScope, SummaryFormat};
use crate::engine::executor::{
    ExecAttestation, ExecutorRequestV1, GateExecutor, TrustTier,
};

/// Result of running a single gate.
#[derive(Debug, Clone, Default)]
pub struct GateOutcome {
    pub name: String,
    pub passed: bool,
    pub skipped: bool,
    pub timed_out: bool,
    pub exit_code: Option<i32>,
    pub attempts: u32,
    pub elapsed_secs: f64,
    pub log_path: PathBuf,
    pub summary: String,
    pub tail: String,
    pub failed_targets: Vec<String>,
    pub passed_targets: Vec<String>,
    pub attestation: Option<ExecAttestation>,
    pub metrics: BTreeMap<String, serde_json::Value>,
}

/// Shared execution context passed to `run_gates_with_context` / `run_gates_with_executor`.
#[derive(Debug, Clone, Default)]
pub struct GateRunContext<'a> {
    pub author: crate::engine::executor::GateAuthor,
    pub batch_number: u64,
    pub changed_paths: &'a [String],
    /// Optional immutable [`VerifyPlan`] bound to `(base_sha, head_sha, policy_digest)`.
    /// When present, overrides stringly `verify_mode` / `scoped_targets` / `full_targets`.
    pub verify_plan: Option<&'a VerifyPlan>,
    /// `"full"` or `"scoped"`.
    pub verify_mode: &'a str,
    /// Deduped union of `verify` targets when `verify_mode == "scoped"`.
    pub scoped_targets: Option<&'a [String]>,
    /// Optional per-target Bazel/build tags used by `GateConfig::{include_tags, exclude_tags}`.
    pub target_tags: Option<&'a HashMap<String, Vec<String>>>,
    /// Universe target patterns when `verify_mode == "full"`.
    pub full_targets: Option<&'a [String]>,
    pub base_sha: Option<&'a str>,
    pub candidate_sha: Option<&'a str>,
    pub snapshot_dir: Option<&'a Path>,
    pub local_blob_dir: Option<&'a Path>,
    pub analysis_cache_base_dir: Option<&'a Path>,
    pub analysis_cache_local_dir: Option<&'a Path>,
    pub trust_tier: TrustTier,
    /// Optional cancellation flag checked before retries and during gate execution.
    pub cancel: Option<&'a AtomicBool>,
    /// Optional batch OTel tracer for recording gate stage spans & propagating `TRACEPARENT`.
    pub otel_tracer: Option<&'a crate::engine::otel::BatchTracer>,
}

/// Terminal verdict of running a gate DAG.
#[derive(Debug, Clone)]
pub enum DagVerdict {
    Passed,
    Failed(Box<GateOutcome>),
}

/// Overall outcome of running the configured gate DAG.
#[derive(Debug, Clone)]
pub struct DagOutcome {
    pub verdict: DagVerdict,
    pub results: Vec<GateOutcome>,
    pub total_secs: f64,
}

impl DagOutcome {
    pub fn passed(&self) -> bool {
        matches!(self.verdict, DagVerdict::Passed)
    }
}

/// Execute all configured `[[gates]]` in topological DAG waves via `executor`.
pub fn run_gates(
    gates: &[GateConfig],
    worktree: &Path,
    logs_dir: &Path,
    current_log: &Path,
    ctx: &GateRunContext<'_>,
    executor: &dyn GateExecutor,
) -> Result<DagOutcome> {
    let start = Instant::now();
    if gates.is_empty() {
        return Ok(DagOutcome {
            verdict: DagVerdict::Passed,
            results: Vec::new(),
            total_secs: 0.0,
        });
    }

    fs::create_dir_all(logs_dir)?;
    let _ = fs::write(current_log, b"");

    let waves = topo_waves(gates)?;
    let by_name: HashMap<&str, &GateConfig> =
        gates.iter().map(|g| (g.name.as_str(), g)).collect();

    let mut all_results: Vec<GateOutcome> = Vec::new();
    let mut failed_gate: Option<GateOutcome> = None;

    for wave in waves {
        // Run all gates in this wave in parallel using scoped threads.
        let wave_outcomes: Vec<Result<GateOutcome>> = std::thread::scope(|s| {
            let mut handles = Vec::with_capacity(wave.len());
            for gate_name in &wave {
                let Some(&gate) = by_name.get(gate_name.as_str()) else {
                    continue;
                };
                handles.push(s.spawn(move || {
                    run_single_gate(gate, worktree, logs_dir, current_log, ctx, executor)
                }));
            }
            handles
                .into_iter()
                .map(|h| match h.join() {
                    Ok(res) => res,
                    Err(_) => bail!("gate worker thread panicked"),
                })
                .collect()
        });

        let mut wave_failed = false;
        for res in wave_outcomes {
            let outcome = res?;
            if !outcome.passed && !outcome.skipped && failed_gate.is_none() {
                failed_gate = Some(outcome.clone());
                wave_failed = true;
            }
            all_results.push(outcome);
        }

        // Stop before running downstream waves if any gate in this wave failed!
        if wave_failed {
            break;
        }
    }

    let verdict = match failed_gate {
        Some(fg) => DagVerdict::Failed(Box::new(fg)),
        None => DagVerdict::Passed,
    };
    Ok(DagOutcome {
        verdict,
        results: all_results,
        total_secs: start.elapsed().as_secs_f64(),
    })
}

/// Topologically group gates into parallel waves; rejects missing dependencies or cycles.
pub fn topo_waves(gates: &[GateConfig]) -> Result<Vec<Vec<String>>> {
    let known: HashSet<&str> = gates.iter().map(|g| g.name.as_str()).collect();
    for g in gates {
        for need in &g.needs {
            if !known.contains(need.as_str()) {
                bail!("gate '{}' depends on unknown gate '{}'", g.name, need);
            }
        }
    }

    let mut remaining: HashSet<&str> = known.clone();
    let mut done: HashSet<&str> = HashSet::new();
    let mut waves: Vec<Vec<String>> = Vec::new();

    while !remaining.is_empty() {
        let mut wave: Vec<String> = gates
            .iter()
            .filter(|g| {
                remaining.contains(g.name.as_str())
                    && g.needs.iter().all(|n| done.contains(n.as_str()))
            })
            .map(|g| g.name.clone())
            .collect();

        if wave.is_empty() {
            bail!("cycle detected in [[gates]] needs dependencies");
        }
        wave.sort();
        for name in &wave {
            if let Some(g) = gates.iter().find(|g| &g.name == name) {
                remaining.remove(g.name.as_str());
                done.insert(g.name.as_str());
            }
        }
        waves.push(wave);
    }
    Ok(waves)
}

/// Check if a gate's `paths` globs match any of the changed files. Empty `paths` matches all.
pub fn gate_matches_paths(patterns: &[String], changed_paths: &[String]) -> Result<bool> {
    if patterns.is_empty() || changed_paths.is_empty() {
        return Ok(true);
    }
    let mut builder = GlobSetBuilder::new();
    for pat in patterns {
        builder.add(Glob::new(pat).with_context(|| format!("invalid path glob '{pat}'"))?);
    }
    let set = builder.build()?;
    Ok(changed_paths.iter().any(|p| set.is_match(p)))
}

fn gate_summary_path(logs_dir: &Path, batch: u64, name: &str, review: bool) -> PathBuf {
    // Parallel gates can share a sanitized name. Never accept a sibling's review.
    if review {
        let (pid, seq) = crate::engine::proc::next_capture_id();
        logs_dir.join(format!("batch-{batch}-{name}.review-{pid}-{seq}.summary.json"))
    } else {
        logs_dir.join(format!("batch-{batch}-{name}.summary.json"))
    }
}

fn run_single_gate(
    gate: &GateConfig,
    worktree: &Path,
    logs_dir: &Path,
    current_log: &Path,
    ctx: &GateRunContext<'_>,
    executor: &dyn GateExecutor,
) -> Result<GateOutcome> {
    let batch_number = ctx.batch_number;
    let safe_name: String = gate
        .name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    let log_path = logs_dir.join(format!("batch-{batch_number}-{safe_name}.log"));

    if !gate_matches_paths(&gate.paths, ctx.changed_paths)? {
        let msg = format!("[git-mq] skipped gate '{}' (no matching changed paths)\n", gate.name);
        let _ = fs::write(&log_path, &msg);
        append_log(current_log, &msg);
        return Ok(GateOutcome {
            name: gate.name.clone(),
            passed: true,
            skipped: true,
            timed_out: false,
            exit_code: Some(0),
            attempts: 0,
            elapsed_secs: 0.0,
            log_path,
            summary: "skipped (paths unchanged)".to_string(),
            tail: String::new(),
            failed_targets: Vec::new(),
            passed_targets: Vec::new(),
            attestation: None,
            metrics: Default::default(),
        });
    }

    let (raw_mode, raw_scoped, raw_full) = if let Some(plan) = ctx.verify_plan {
        (
            plan.verify_mode_str(),
            plan.scoped_targets().map(|t| t.as_slice()),
            plan.universe_targets(),
        )
    } else {
        (
            if ctx.verify_mode.is_empty() {
                "full"
            } else {
                ctx.verify_mode
            },
            ctx.scoped_targets,
            ctx.full_targets,
        )
    };

    // P0.3 invariant: an empty scoped target set can NEVER skip a gate! If a caller constructs
    // a legacy `GateRunContext` with `verify_mode == "scoped"` and empty `scoped_targets`,
    // immediately escalate to `"full"` verification.
    let base_scoped: &[String] = raw_scoped.unwrap_or(&[]);
    let mut verify_mode = raw_mode;
    if verify_mode == "scoped" && base_scoped.is_empty() {
        let note = format!(
            "[git-mq] empty scoped target set for gate '{}'; escalating to full verification\n",
            gate.name
        );
        append_log(&log_path, &note);
        append_log(current_log, &note);
        verify_mode = "full";
    }

    let mut targets_file: Option<PathBuf> = None;
    let has_tag_filter =
        (!gate.include_tags.is_empty() || !gate.exclude_tags.is_empty()) && ctx.target_tags.is_some();
    let filtered_scoped: Vec<String> = if verify_mode == "scoped" {
        filter_targets_by_tags(
            base_scoped,
            ctx.target_tags,
            &gate.include_tags,
            &gate.exclude_tags,
        )
    } else {
        Vec::new()
    };
    let verify_targets: &[String] = if verify_mode == "scoped" {
        &filtered_scoped
    } else {
        raw_full.unwrap_or(&[])
    };
    if gate.scope == GateScope::Impact {
        if verify_mode == "scoped" {
            let list = &filtered_scoped;
            if list.is_empty() {
                if has_tag_filter {
                    let msg = format!(
                        "[git-mq] skipped gate '{}' (no tag-matching verify targets)\n",
                        gate.name
                    );
                    let _ = fs::write(&log_path, &msg);
                    append_log(current_log, &msg);
                    return Ok(GateOutcome {
                        name: gate.name.clone(),
                        passed: true,
                        skipped: true,
                        timed_out: false,
                        exit_code: Some(0),
                        attempts: 0,
                        elapsed_secs: 0.0,
                        log_path,
                        summary: "skipped (no tag-matching verify targets)".to_string(),
                        tail: String::new(),
                        failed_targets: Vec::new(),
                        passed_targets: Vec::new(),
                        attestation: None,
                        metrics: Default::default(),
                    });
                }
                // Defense-in-depth: never skip an untagged gate on empty targets; run full.
                verify_mode = "full";
                if let Some(full_list) = raw_full.filter(|l| !l.is_empty()) {
                    let path = logs_dir.join(format!("batch-{batch_number}-{safe_name}-targets.txt"));
                    fs::write(&path, format!("{}\n", full_list.join("\n")))?;
                    targets_file = Some(path);
                }
            } else {
                let path = logs_dir.join(format!("batch-{batch_number}-{safe_name}-targets.txt"));
                fs::write(&path, format!("{}\n", list.join("\n")))?;
                targets_file = Some(path);
            }
        } else if let Some(full_list) = raw_full.filter(|l| !l.is_empty()) {
            let path = logs_dir.join(format!("batch-{batch_number}-{safe_name}-targets.txt"));
            fs::write(&path, format!("{}\n", full_list.join("\n")))?;
            targets_file = Some(path);
        }
    }

    let summary_env_key = gate
        .summary_env
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("MQ_SUMMARY_JSON");
    let required_author = if gate.require_distinct_family {
        let Some(family) = ctx.author.author_family else {
            let summary = "missing author_family for review gate. Submit with --author-family".to_string();
            let message = format!("[git-mq] {summary}\n");
            append_log(&log_path, &message);
            append_log(current_log, &message);
            return Ok(GateOutcome {
                name: gate.name.clone(),
                log_path,
                summary,
                passed: false,
                ..Default::default()
            });
        };
        Some(family)
    } else {
        None
    };
    let summary_path = gate_summary_path(logs_dir, batch_number, &safe_name, required_author.is_some());

    let total_start = Instant::now();
    let max_attempts = gate.max_retries.saturating_add(1);
    let mut last_code: Option<i32> = None;
    let mut timed_out = false;
    let mut attempts = 0u32;
    let mut last_attestation: Option<ExecAttestation> = None;

    let mut gate_span = ctx.otel_tracer.map(|t| {
        t.start_stage(
            format!("gate:{}", gate.name),
            vec![
                ("git_mq.gate".into(), gate.name.clone()),
                ("git_mq.verify_mode".into(), verify_mode.to_string()),
                ("git_mq.executor".into(), executor.name().to_string()),
            ],
        )
    });
    let otel_env = gate_span
        .as_ref()
        .map(|s| s.child_env(ctx.candidate_sha))
        .unwrap_or_default();

    for attempt in 1..=max_attempts {
        if ctx.cancel.is_some_and(|c| c.load(Ordering::Acquire)) {
            break;
        }
        attempts = attempt;
        if let Err(err) = fs::remove_file(&summary_path) {
            if err.kind() != std::io::ErrorKind::NotFound {
                return Err(err).context("cannot clear previous gate summary");
            }
        }
        let header = format!(
            "[git-mq] gate '{}' attempt {attempt}/{max_attempts} (executor={}, mode={verify_mode}): {}\n",
            gate.name,
            executor.name(),
            gate.run
        );
        append_log(&log_path, &header);
        append_log(current_log, &header);

        let eff_base_sha = ctx
            .verify_plan
            .map(VerifyPlan::base_sha)
            .or(ctx.base_sha);
        let eff_cand_sha = ctx
            .verify_plan
            .map(VerifyPlan::head_sha)
            .or(ctx.candidate_sha);
        let skr1_path = crate::engine::bazel::discover_skr1_for_worktree(worktree)
            .map(|p| p.display().to_string());

        let exec_out = executor.execute_cancellable(
            &ExecutorRequestV1 {
                author: ctx.author.clone(),
                schema_version: 1,
                gate_name: gate.name.clone(),
                cmd: gate.run.clone(),
                worktree: worktree.display().to_string(),
                base_sha: eff_base_sha.map(ToOwned::to_owned),
                candidate_sha: eff_cand_sha.map(ToOwned::to_owned),
                analysis_cache_base_dir: ctx
                    .analysis_cache_base_dir
                    .map(|p| p.display().to_string()),
                analysis_cache_local_dir: ctx
                    .analysis_cache_local_dir
                    .map(|p| p.display().to_string()),
                snapshot_dir: ctx.snapshot_dir.map(|p| p.display().to_string()),
                local_blob_dir: ctx.local_blob_dir.map(|p| p.display().to_string()),
                skr1_path,
                timeout_secs: gate.timeout_secs.max(1),
                summary_env_key: summary_env_key.to_string(),
                summary_path: summary_path.display().to_string(),
                workers: gate.workers,
                batch_number,
                verify_mode: verify_mode.to_string(),
                targets_file: targets_file.as_ref().map(|p| p.display().to_string()),
                verify_targets: if verify_mode == "scoped" {
                    verify_targets.to_vec()
                } else {
                    raw_full.unwrap_or(&[]).to_vec()
                },
                changed_paths: ctx.changed_paths.to_vec(),
                trust_tier: ctx.trust_tier,
                otel_env: otel_env.clone(),
            },
            ctx.cancel,
        )?;
        if let Some(ref json_str) = exec_out.summary_json {
            fs::write(&summary_path, json_str.as_bytes()).context("cannot write gate summary")?;
        }
        append_log(&log_path, &exec_out.output);
        append_log(current_log, &exec_out.output);

        last_code = exec_out.exit_code;
        timed_out = exec_out.timed_out;
        last_attestation = exec_out.attestation;

        if !timed_out && last_code == Some(0) {
            let harvested = harvest_summary(&summary_path, gate.summary_format);
            let rejection = required_author.and_then(|a| harvested.review_rejection(a.as_str()));
            if let Some(reason) = &rejection {
                let message = format!("[git-mq] {reason}\n");
                append_log(&log_path, &message);
                append_log(current_log, &message);
            }
            if let Some(sp) = gate_span.take() {
                sp.finish(
                    rejection.is_none(),
                    vec![
                        ("git_mq.attempts".into(), attempts.to_string()),
                        ("git_mq.exit_code".into(), "0".into()),
                    ],
                );
            }
            return Ok(GateOutcome {
                name: gate.name.clone(),
                passed: rejection.is_none(),
                skipped: false,
                timed_out: false,
                exit_code: Some(0),
                attempts,
                elapsed_secs: total_start.elapsed().as_secs_f64(),
                log_path,
                summary: rejection.unwrap_or_else(|| format!("passed in {:.1}s", total_start.elapsed().as_secs_f64())),
                tail: String::new(),
                failed_targets: Vec::new(),
                passed_targets: harvested.passed_targets,
                attestation: last_attestation,
                metrics: harvested.metrics,
            });
        }

        let retry_reason: Option<String> = if !timed_out && attempt < max_attempts {
            if let Some(code) = last_code.filter(|c| gate.retry_exit_codes.contains(c)) {
                Some(format!("exit_code={code}"))
            } else {
                matched_retry_pattern(&gate.retry_patterns, &exec_out.output)
                    .map(|pat| format!("pattern={pat:?}"))
            }
        } else {
            None
        };

        if let Some(reason) = retry_reason {
            // Capped exponential backoff: 200ms, 400ms, 800ms, ... capped at 5000ms.
            let backoff_ms = (200u64 << (attempt - 1).min(5)).min(5000);
            let note = format!(
                "[git-mq] gate '{}' hit transient failure ({reason}, exit {:?}); retrying in {}ms\n",
                gate.name, last_code, backoff_ms
            );
            append_log(&log_path, &note);
            append_log(current_log, &note);
            std::thread::sleep(Duration::from_millis(backoff_ms));
            continue;
        }
        break;
    }

    if let Some(sp) = gate_span.take() {
        sp.finish(
            false,
            vec![
                ("git_mq.attempts".into(), attempts.to_string()),
                (
                    "git_mq.exit_code".into(),
                    last_code
                        .map(|c| c.to_string())
                        .unwrap_or_else(|| "none".into()),
                ),
                ("git_mq.timed_out".into(), timed_out.to_string()),
            ],
        );
    }

    let full_log = fs::read_to_string(&log_path).unwrap_or_default();
    let harvested = harvest_summary(&summary_path, gate.summary_format);
    let summary = harvested.summary.unwrap_or_else(|| {
        if timed_out {
            format!("gate '{}' timed out after {}s", gate.name, gate.timeout_secs)
        } else {
            format!(
                "gate '{}' failed with exit code {}",
                gate.name,
                last_code.map_or_else(|| "signal".into(), |c| c.to_string())
            )
        }
    });

    Ok(GateOutcome {
        name: gate.name.clone(),
        passed: false,
        skipped: false,
        timed_out,
        exit_code: last_code,
        attempts,
        elapsed_secs: total_start.elapsed().as_secs_f64(),
        log_path,
        summary,
        tail: full_log,
        failed_targets: harvested.failed_targets,
        passed_targets: harvested.passed_targets,
        attestation: last_attestation,
        metrics: harvested.metrics,
    })
}

fn filter_targets_by_tags(
    targets: &[String],
    target_tags: Option<&HashMap<String, Vec<String>>>,
    include_tags: &[String],
    exclude_tags: &[String],
) -> Vec<String> {
    if include_tags.is_empty() && exclude_tags.is_empty() {
        return targets.to_vec();
    }
    let Some(tag_map) = target_tags else {
        return targets.to_vec();
    };
    targets
        .iter()
        .filter(|lbl| {
            let tags = tag_map.get(lbl.as_str()).map(Vec::as_slice).unwrap_or(&[]);
            let included = include_tags.is_empty()
                || include_tags.iter().any(|want| tags.iter().any(|t| t == want));
            let excluded = exclude_tags
                .iter()
                .any(|ban| tags.iter().any(|t| t == ban));
            included && !excluded
        })
        .cloned()
        .collect()
}

fn matched_retry_pattern<'a>(patterns: &'a [String], output: &str) -> Option<&'a str> {
    if patterns.is_empty() || output.is_empty() {
        return None;
    }
    let lower = output.to_ascii_lowercase();
    patterns.iter().find_map(|p| {
        let needle = p.trim();
        (!needle.is_empty() && lower.contains(&needle.to_ascii_lowercase())).then_some(needle)
    })
}

#[derive(Debug, Default)]
pub(crate) struct HarvestedSummary {
    pub(crate) reviewer_family: Option<String>,
    pub(crate) summary: Option<String>,
    pub(crate) failed_targets: Vec<String>,
    pub(crate) passed_targets: Vec<String>,
    pub(crate) metrics: BTreeMap<String, serde_json::Value>,
}

impl HarvestedSummary {
    fn review_rejection(&self, family: &str) -> Option<String> {
        match self.reviewer_family.as_deref().map(str::trim) {
            None | Some("") => Some(format!(
                "missing reviewer_family in gate summary (author_family={family})"
            )),
            Some(reviewer) if reviewer.eq_ignore_ascii_case(family) => Some(format!(
                "reviewer_family must differ from author_family ({family})"
            )),
            Some(_) => None,
        }
    }
}

fn harvest_summary(summary_path: &Path, format: SummaryFormat) -> HarvestedSummary {
    let mut harvested = match format {
        SummaryFormat::Json => harvest_json_summary(summary_path),
        SummaryFormat::BazelBep => crate::engine::bazel::harvest_bep_summary(summary_path),
    };
    harvest_sidecar_metrics(summary_path, &mut harvested.metrics);
    harvested
}

fn harvest_sidecar_metrics(
    summary_path: &Path,
    out: &mut BTreeMap<String, serde_json::Value>,
) {
    let s = summary_path.to_string_lossy();
    let Some(prefix) = s.strip_suffix(".summary.json") else {
        return;
    };
    let delta_path = PathBuf::from(format!("{prefix}-delta.json"));
    let Ok(raw) = fs::read_to_string(&delta_path) else {
        return;
    };
    let Ok(val) = serde_json::from_str::<serde_json::Value>(raw.trim()) else {
        return;
    };
    if let Some(obj) = val.get("metrics").and_then(|v| v.as_object()) {
        for (k, v) in obj {
            out.insert(k.clone(), v.clone());
        }
    }
}

fn harvest_json_summary(summary_path: &Path) -> HarvestedSummary {
    let Ok(raw) = fs::read_to_string(summary_path) else {
        return HarvestedSummary::default();
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return HarvestedSummary::default();
    }
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) {
        let summary = val
            .get("summary")
            .and_then(|v| v.as_str())
            .or_else(|| val.get("message").and_then(|v| v.as_str()))
            .map(ToOwned::to_owned);
        let extract_list = |key: &str| -> Vec<String> {
            val.get(key)
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(ToOwned::to_owned))
                        .collect()
                })
                .unwrap_or_default()
        };
        let metrics = val
            .get("metrics")
            .and_then(|v| v.as_object())
            .map(|obj| obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();
        return HarvestedSummary {
            reviewer_family: val.get("reviewer_family").and_then(|v| v.as_str()).map(str::to_owned),
            summary,
            failed_targets: extract_list("failed_targets"),
            passed_targets: extract_list("passed_targets"),
            metrics,
        };
    }
    HarvestedSummary {
        summary: Some(trimmed.to_string()),
        ..Default::default()
    }
}

fn append_log(path: &Path, text: &str) {
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = f.write_all(text.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn review_requires_both_families_only_for_opted_in_gates() {
        use crate::core::state::AuthorFamily;
        use crate::engine::executor::{GateAuthor, LocalShellExecutor};

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let run = |required: bool, author_family, summary: &str| {
            let mut gate: GateConfig = toml::from_str("name = 'review'\nrun = 'true'").unwrap();
            gate.require_distinct_family = required;
            if !summary.is_empty() {
                gate.run = format!(r#"printf '%s' '{summary}' > "$MQ_SUMMARY_JSON""#);
            }
            let ctx = GateRunContext {
                author: GateAuthor { author_family, author_model: None },
                ..Default::default()
            };
            run_gates(&[gate], root, root, &root.join("current"), &ctx, &LocalShellExecutor).unwrap()
        };
        let author = Some(AuthorFamily::Openai);
        let same = r#"{"reviewer_family":"openai"}"#;
        for summary in [
            same, "", "{}", "malformed", r#"{"reviewer_family":" OpenAI "}"#,
            r#"{"reviewer_family":" "}"#, r#"{"reviewer_family":123}"#,
        ] {
            let result = run(true, author, summary);
            assert!(!result.passed(), "{summary}");
            assert!(result.results[0].summary.contains("reviewer_family"));
        }
        assert!(run(true, author, r#"{"reviewer_family":"google"}"#).passed());
        assert!(run(false, author, same).passed());
        assert!(run(false, None, "").passed());
        for summary in ["", same] {
            let result = run(true, None, summary);
            assert!(!result.passed());
            assert!(result.results[0].summary.contains("author_family"));
            assert_eq!(result.results[0].attempts, 0);
        }
    }

    #[test]
    fn topo_waves_orders_dag_and_rejects_cycle() {
        let g = |name: &str, needs: &[&str]| GateConfig {
            name: name.into(),
            run: "true".into(),
            needs: needs.iter().map(|s| (*s).to_string()).collect(),
            paths: Vec::new(),
            scope: GateScope::Full,
            include_tags: Vec::new(),
            exclude_tags: Vec::new(),
            summary_format: SummaryFormat::Json,
            workers: 1,
            timeout_secs: 60,
            require_distinct_family: false,
            summary_env: None,
            retry_exit_codes: Vec::new(),
            retry_patterns: Vec::new(),
            max_retries: 0,
        };
        let waves = topo_waves(&[g("lint", &[]), g("fmt", &[]), g("test", &["lint", "fmt"])])
            .expect("valid dag");
        assert_eq!(waves, vec![vec!["fmt", "lint"], vec!["test"]]);

        let cyc = topo_waves(&[g("a", &["b"]), g("b", &["a"])]);
        assert!(cyc.is_err());
    }

    #[test]
    fn glob_path_filtering() {
        assert!(gate_matches_paths(&["src/**".into()], &["src/lib.rs".into()]).unwrap());
        assert!(!gate_matches_paths(&["src/**".into()], &["README.md".into()]).unwrap());
        assert!(gate_matches_paths(&[], &["README.md".into()]).unwrap());
    }

    #[test]
    fn tag_filtering_supports_exclusion_and_multi_gate_overlap() {
        let targets = vec![
            "//a:linux_only".to_string(),
            "//b:win_only".to_string(),
            "//c:cross_plat".to_string(),
        ];
        let mut tags = HashMap::new();
        tags.insert("//a:linux_only".into(), vec!["linux".into()]);
        tags.insert("//b:win_only".into(), vec!["windows".into()]);
        tags.insert(
            "//c:cross_plat".into(),
            vec!["linux".into(), "windows".into()],
        );

        let linux_exclusive = filter_targets_by_tags(&targets, Some(&tags), &[], &["windows".into()]);
        assert_eq!(linux_exclusive, vec!["//a:linux_only"]);

        let linux_inclusive = filter_targets_by_tags(&targets, Some(&tags), &["linux".into()], &[]);
        assert_eq!(linux_inclusive, vec!["//a:linux_only", "//c:cross_plat"]);

        let windows_gate = filter_targets_by_tags(&targets, Some(&tags), &["windows".into()], &[]);
        assert_eq!(windows_gate, vec!["//b:win_only", "//c:cross_plat"]);
    }

    #[test]
    fn bazel_bep_harvests_test_and_build_failures() {
        let tmp = tempfile::tempdir().unwrap();
        let bep = tmp.path().join("bep.json");
        fs::write(
            &bep,
            concat!(
                r#"{"id":{"targetCompleted":{"label":"//site:smoke_test"}},"completed":{"success":true}}"#, "\n",
                r#"{"id":{"testSummary":{"label":"//site:smoke_test"}},"testSummary":{"overallStatus":"PASSED"}}"#, "\n",
                r#"{"id":{"testSummary":{"label":"//crates/win32-host:win32_host_test"}},"testSummary":{"overallStatus":"FAILED"}}"#, "\n",
                r#"{"id":{"targetCompleted":{"label":"//crates/common:common"}},"completed":{"success":false}}"#, "\n"
            ),
        )
        .unwrap();
        let h = harvest_summary(&bep, SummaryFormat::BazelBep);
        assert_eq!(
            h.failed_targets,
            vec!["//crates/common:common", "//crates/win32-host:win32_host_test"]
        );
        assert_eq!(h.passed_targets, vec!["//site:smoke_test"]);
        assert!(h.summary.unwrap().contains("//crates/win32-host:win32_host_test"));
    }

    #[test]
    fn retry_patterns_and_targets_file_work() {
        let tmp = tempfile::tempdir().unwrap();
        let wt = tmp.path().join("wt");
        let logs = tmp.path().join("logs");
        fs::create_dir_all(&wt).unwrap();
        fs::create_dir_all(&logs).unwrap();
        let marker = wt.join("attempts.txt");
        let gate = GateConfig {
            name: "verify".into(),
            run: format!(
                "c=$(cat {} 2>/dev/null || echo 0); c=$((c+1)); echo $c > {}; cat \"$MQ_VERIFY_TARGETS_FILE\" > targets_seen.txt; if [ $c -eq 1 ]; then echo 'warning: spurious network error'; exit 1; fi",
                marker.display(),
                marker.display()
            ),
            needs: Vec::new(),
            paths: Vec::new(),
            scope: GateScope::Impact,
            include_tags: Vec::new(),
            exclude_tags: Vec::new(),
            summary_format: SummaryFormat::Json,
            workers: 1,
            timeout_secs: 30,
            require_distinct_family: false,
            summary_env: None,
            retry_exit_codes: vec![34],
            retry_patterns: vec!["spurious network error".into()],
            max_retries: 1,
        };
        let targets = vec!["//site:smoke_test".to_string()];
        let dag = run_gates(
            &[gate],
            &wt,
            &logs,
            &logs.join("current.log"),
            &GateRunContext {
                batch_number: 7,
                changed_paths: &["site/index.html".into()],
                verify_plan: None,
                verify_mode: "scoped",
                scoped_targets: Some(&targets),
                target_tags: None,
                full_targets: None,
                base_sha: None,
                candidate_sha: None,
                snapshot_dir: None,
                local_blob_dir: None,
                analysis_cache_base_dir: None,
                analysis_cache_local_dir: None,
                trust_tier: TrustTier::Speculative,
                cancel: None,
                otel_tracer: None,
                author: Default::default(),
            },
            &crate::engine::executor::LocalShellExecutor,
        )
        .unwrap();
        assert!(dag.passed());
        assert_eq!(dag.results[0].attempts, 2);
        assert_eq!(fs::read_to_string(wt.join("targets_seen.txt")).unwrap(), "//site:smoke_test\n");
    }

    #[test]
    fn empty_scoped_targets_cannot_skip_gate_and_escalate_to_full() {
        let tmp = tempfile::tempdir().unwrap();
        let wt = tmp.path().join("wt");
        let logs = tmp.path().join("logs");
        fs::create_dir_all(&wt).unwrap();
        fs::create_dir_all(&logs).unwrap();

        let gate = GateConfig {
            name: "verify".into(),
            run: "printf '%s' \"$MQ_VERIFY_MODE\" > mode_seen.txt && exit 1".into(),
            needs: Vec::new(),
            paths: Vec::new(),
            scope: GateScope::Impact,
            include_tags: Vec::new(),
            exclude_tags: Vec::new(),
            summary_format: SummaryFormat::Json,
            workers: 1,
            timeout_secs: 30,
            require_distinct_family: false,
            summary_env: None,
            retry_exit_codes: Vec::new(),
            retry_patterns: Vec::new(),
            max_retries: 0,
        };
        let empty: Vec<String> = Vec::new();
        let universe = vec!["//...".to_string()];
        let dag = run_gates(
            &[gate],
            &wt,
            &logs,
            &logs.join("current.log"),
            &GateRunContext {
                batch_number: 8,
                changed_paths: &["docs/notes.md".into()],
                verify_plan: None,
                verify_mode: "scoped",
                scoped_targets: Some(&empty),
                target_tags: None,
                full_targets: Some(&universe),
                base_sha: None,
                candidate_sha: None,
                snapshot_dir: None,
                local_blob_dir: None,
                analysis_cache_base_dir: None,
                analysis_cache_local_dir: None,
                trust_tier: TrustTier::Speculative,
                cancel: None,
                otel_tracer: None,
                author: Default::default(),
            },
            &crate::engine::executor::LocalShellExecutor,
        )
        .unwrap();
        assert!(
            !dag.passed(),
            "empty scoped plan MUST execute gate in full mode instead of skipping!"
        );
        assert!(!dag.results[0].skipped);
        assert_eq!(dag.results[0].attempts, 1);
        assert_eq!(fs::read_to_string(wt.join("mode_seen.txt")).unwrap(), "full");
    }
}
