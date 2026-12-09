use anyhow::{bail, Context, Result};
use globset::{Glob, GlobSetBuilder};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::engine::config::{GateConfig, GateScope, SummaryFormat};

/// Result of running a single gate.
#[derive(Debug, Clone)]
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
}

/// Shared execution context passed to `run_gates_with_context`.
#[derive(Debug, Clone, Default)]
pub struct GateRunContext<'a> {
    pub batch_number: u64,
    pub changed_paths: &'a [String],
    /// `"full"` or `"scoped"`.
    pub verify_mode: &'a str,
    /// Deduped union of `verify` targets when `verify_mode == "scoped"`.
    pub scoped_targets: Option<&'a [String]>,
    /// Universe target patterns when `verify_mode == "full"`.
    pub full_targets: Option<&'a [String]>,
}

/// Overall outcome of running the configured gate DAG.
#[derive(Debug, Clone)]
pub struct DagOutcome {
    pub passed: bool,
    pub results: Vec<GateOutcome>,
    pub failed_gate: Option<GateOutcome>,
    pub total_secs: f64,
}

/// Execute all configured `[[gates]]` in topological DAG waves with parallel wave execution,
/// path-glob filtering, process-group isolation, and transient retries.
pub fn run_gates(
    gates: &[GateConfig],
    worktree: &Path,
    logs_dir: &Path,
    current_log: &Path,
    batch_number: u64,
    changed_paths: &[String],
) -> Result<DagOutcome> {
    run_gates_with_context(
        gates,
        worktree,
        logs_dir,
        current_log,
        &GateRunContext {
            batch_number,
            changed_paths,
            verify_mode: "full",
            scoped_targets: None,
            full_targets: None,
        },
    )
}

/// Execute all configured `[[gates]]` with optional `[impact]` scoping metadata.
pub fn run_gates_with_context(
    gates: &[GateConfig],
    worktree: &Path,
    logs_dir: &Path,
    current_log: &Path,
    ctx: &GateRunContext<'_>,
) -> Result<DagOutcome> {
    let start = Instant::now();
    if gates.is_empty() {
        return Ok(DagOutcome {
            passed: true,
            results: Vec::new(),
            failed_gate: None,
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
                let gate = *by_name.get(gate_name.as_str()).expect("validated gate");
                handles.push(s.spawn(move || {
                    run_single_gate(gate, worktree, logs_dir, current_log, ctx)
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().expect("gate worker thread panicked"))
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

    Ok(DagOutcome {
        passed: failed_gate.is_none(),
        results: all_results,
        failed_gate,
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

fn run_single_gate(
    gate: &GateConfig,
    worktree: &Path,
    logs_dir: &Path,
    current_log: &Path,
    ctx: &GateRunContext<'_>,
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
        });
    }

    let verify_mode = if ctx.verify_mode.is_empty() {
        "full"
    } else {
        ctx.verify_mode
    };
    let mut targets_file: Option<PathBuf> = None;
    if gate.scope == GateScope::Impact {
        if verify_mode == "scoped" {
            let list = ctx.scoped_targets.unwrap_or(&[]);
            if list.is_empty() {
                let msg = format!(
                    "[git-mq] skipped gate '{}' (no affected verify targets)\n",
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
                    summary: "skipped (no affected verify targets)".to_string(),
                    tail: String::new(),
                    failed_targets: Vec::new(),
                    passed_targets: Vec::new(),
                });
            }
            let path = logs_dir.join(format!("batch-{batch_number}-{safe_name}-targets.txt"));
            fs::write(&path, format!("{}\n", list.join("\n")))?;
            targets_file = Some(path);
        } else if let Some(full_list) = ctx.full_targets.filter(|l| !l.is_empty()) {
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
    let summary_path = logs_dir.join(format!("batch-{batch_number}-{safe_name}.summary.json"));

    let total_start = Instant::now();
    let max_attempts = gate.max_retries.saturating_add(1);
    let mut last_code: Option<i32> = None;
    let mut timed_out = false;
    let mut attempts = 0u32;

    for attempt in 1..=max_attempts {
        attempts = attempt;
        let _ = fs::remove_file(&summary_path);
        let header = format!(
            "[git-mq] gate '{}' attempt {attempt}/{max_attempts} (mode={verify_mode}): {}\n",
            gate.name, gate.run
        );
        append_log(&log_path, &header);
        append_log(current_log, &header);

        let (code, is_timeout, output_bytes) = exec_shell_isolated(
            &gate.run,
            worktree,
            gate.timeout_secs.max(1),
            summary_env_key,
            &summary_path,
            gate.workers,
            batch_number,
            verify_mode,
            targets_file.as_deref(),
        )?;
        let out_str = String::from_utf8_lossy(&output_bytes);
        append_log(&log_path, &out_str);
        append_log(current_log, &out_str);

        last_code = code;
        timed_out = is_timeout;

        if !is_timeout && code == Some(0) {
            let harvested = harvest_summary(&summary_path, gate.summary_format);
            return Ok(GateOutcome {
                name: gate.name.clone(),
                passed: true,
                skipped: false,
                timed_out: false,
                exit_code: Some(0),
                attempts,
                elapsed_secs: total_start.elapsed().as_secs_f64(),
                log_path,
                summary: format!("passed in {:.1}s", total_start.elapsed().as_secs_f64()),
                tail: String::new(),
                failed_targets: Vec::new(),
                passed_targets: harvested.passed_targets,
            });
        }

        let is_transient = !is_timeout
            && attempt < max_attempts
            && (code.is_some_and(|c| gate.retry_exit_codes.contains(&c))
                || matches_retry_pattern(&gate.retry_patterns, &out_str));

        if is_transient {
            // Capped exponential backoff: 200ms, 400ms, 800ms, ... capped at 5000ms.
            let backoff_ms = (200u64 << (attempt - 1).min(5)).min(5000);
            let note = format!(
                "[git-mq] gate '{}' hit transient failure (exit {:?}); retrying in {}ms\n",
                gate.name, code, backoff_ms
            );
            append_log(&log_path, &note);
            append_log(current_log, &note);
            std::thread::sleep(Duration::from_millis(backoff_ms));
            continue;
        }
        break;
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
    })
}

fn matches_retry_pattern(patterns: &[String], output: &str) -> bool {
    if patterns.is_empty() || output.is_empty() {
        return false;
    }
    let lower = output.to_ascii_lowercase();
    patterns.iter().any(|p| {
        let needle = p.trim().to_ascii_lowercase();
        !needle.is_empty() && lower.contains(&needle)
    })
}

#[derive(Debug, Default)]
struct HarvestedSummary {
    summary: Option<String>,
    failed_targets: Vec<String>,
    passed_targets: Vec<String>,
}

fn harvest_summary(summary_path: &Path, format: SummaryFormat) -> HarvestedSummary {
    match format {
        SummaryFormat::Json => harvest_json_summary(summary_path),
        SummaryFormat::BazelBep => harvest_bazel_bep_summary(summary_path),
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
        return HarvestedSummary {
            summary,
            failed_targets: extract_list("failed_targets"),
            passed_targets: extract_list("passed_targets"),
        };
    }
    HarvestedSummary {
        summary: Some(trimmed.to_string()),
        ..Default::default()
    }
}

fn harvest_bazel_bep_summary(summary_path: &Path) -> HarvestedSummary {
    use std::collections::BTreeSet;
    use std::io::{BufRead, BufReader};

    let Ok(file) = File::open(summary_path) else {
        return HarvestedSummary::default();
    };
    let reader = BufReader::new(file);
    let mut failed: BTreeSet<String> = BTreeSet::new();
    let mut passed: BTreeSet<String> = BTreeSet::new();

    for line in reader.lines().map_while(Result::ok) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            continue;
        };
        if let Some(label) = val
            .get("id")
            .and_then(|id| id.get("testSummary"))
            .and_then(|ts| ts.get("label"))
            .and_then(|l| l.as_str())
        {
            match val
                .get("testSummary")
                .and_then(|ts| ts.get("overallStatus"))
                .and_then(|s| s.as_str())
            {
                Some("PASSED") => {
                    passed.insert(label.to_string());
                }
                Some("FAILED") | Some("TIMEOUT") | Some("FLAKY") | Some("FAILED_TO_BUILD") => {
                    failed.insert(label.to_string());
                }
                _ => {}
            }
        } else if let Some(label) = val
            .get("id")
            .and_then(|id| id.get("targetCompleted"))
            .and_then(|tc| tc.get("label"))
            .and_then(|l| l.as_str())
        {
            if let Some(ok) = val
                .get("completed")
                .and_then(|c| c.get("success"))
                .and_then(|s| s.as_bool())
            {
                if ok {
                    passed.insert(label.to_string());
                } else {
                    failed.insert(label.to_string());
                }
            }
        }
    }

    let failed_vec: Vec<String> = failed.iter().cloned().collect();
    let passed_vec: Vec<String> = passed.difference(&failed).cloned().collect();
    let summary = if !failed_vec.is_empty() {
        let preview: Vec<&str> = failed_vec.iter().take(5).map(String::as_str).collect();
        let extra = if failed_vec.len() > 5 {
            format!(" (+{} more)", failed_vec.len() - 5)
        } else {
            String::new()
        };
        Some(format!(
            "{} target(s) failed: {}{}",
            failed_vec.len(),
            preview.join(", "),
            extra
        ))
    } else {
        None
    };

    HarvestedSummary {
        summary,
        failed_targets: failed_vec,
        passed_targets: passed_vec,
    }
}

fn append_log(path: &Path, text: &str) {
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = f.write_all(text.as_bytes());
    }
}

/// Run a shell command in its own process group so timeout kills the entire child tree cleanly.
#[allow(clippy::too_many_arguments)]
fn exec_shell_isolated(
    cmd: &str,
    worktree: &Path,
    timeout_secs: u64,
    summary_env_key: &str,
    summary_path: &Path,
    workers: usize,
    batch_number: u64,
    verify_mode: &str,
    targets_file: Option<&Path>,
) -> Result<(Option<i32>, bool, Vec<u8>)> {
    let capture_path = summary_path.with_extension("out");
    let out_file = File::create(&capture_path)?;
    let err_file = out_file.try_clone()?;

    let mut command = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.args(["/C", cmd]);
        c
    } else {
        let mut c = Command::new("sh");
        c.args(["-c", cmd]);
        c
    };

    command
        .current_dir(worktree)
        .env(summary_env_key, summary_path)
        .env("MQ_WORKERS", workers.to_string())
        .env("MQ_BATCH_ID", batch_number.to_string())
        .env("MQ_VERIFY_MODE", verify_mode)
        .stdin(Stdio::null())
        .stdout(Stdio::from(out_file))
        .stderr(Stdio::from(err_file));

    if let Some(path) = targets_file {
        command.env("MQ_VERIFY_TARGETS_FILE", path);
    } else {
        command.env_remove("MQ_VERIFY_TARGETS_FILE");
    }

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            command.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
    }

    let mut child = command.spawn().with_context(|| format!("failed to spawn gate: {cmd}"))?;
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    let mut timed_out = false;
    let mut exit_code = None;

    loop {
        if let Some(status) = child.try_wait()? {
            exit_code = status.code();
            break;
        }
        if Instant::now() >= deadline {
            timed_out = true;
            kill_process_group(&mut child);
            let _ = child.wait();
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }

    let bytes = fs::read(&capture_path).unwrap_or_default();
    let _ = fs::remove_file(&capture_path);
    Ok((exit_code, timed_out, bytes))
}

#[cfg(unix)]
fn kill_process_group(child: &mut std::process::Child) {
    let pgid = child.id() as libc::pid_t;
    unsafe {
        libc::kill(-pgid, libc::SIGTERM);
    }
    std::thread::sleep(Duration::from_millis(150));
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
    }
}

#[cfg(not(unix))]
fn kill_process_group(child: &mut std::process::Child) {
    let _ = child.kill();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topo_waves_orders_dag_and_rejects_cycle() {
        let g = |name: &str, needs: &[&str]| GateConfig {
            name: name.into(),
            run: "true".into(),
            needs: needs.iter().map(|s| (*s).to_string()).collect(),
            paths: Vec::new(),
            scope: GateScope::Full,
            summary_format: SummaryFormat::Json,
            workers: 1,
            timeout_secs: 60,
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
            summary_format: SummaryFormat::Json,
            workers: 1,
            timeout_secs: 30,
            summary_env: None,
            retry_exit_codes: vec![34],
            retry_patterns: vec!["spurious network error".into()],
            max_retries: 1,
        };
        let targets = vec!["//site:smoke_test".to_string()];
        let dag = run_gates_with_context(
            &[gate],
            &wt,
            &logs,
            &logs.join("current.log"),
            &GateRunContext {
                batch_number: 7,
                changed_paths: &["site/index.html".into()],
                verify_mode: "scoped",
                scoped_targets: Some(&targets),
                full_targets: None,
            },
        )
        .unwrap();
        assert!(dag.passed);
        assert_eq!(dag.results[0].attempts, 2);
        assert_eq!(fs::read_to_string(wt.join("targets_seen.txt")).unwrap(), "//site:smoke_test\n");
    }
}
