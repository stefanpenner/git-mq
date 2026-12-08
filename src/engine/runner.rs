use anyhow::{bail, Context, Result};
use globset::{Glob, GlobSetBuilder};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::engine::config::GateConfig;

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
/// path-glob filtering, process-group isolation, and transient exit-code retries.
pub fn run_gates(
    gates: &[GateConfig],
    worktree: &Path,
    logs_dir: &Path,
    current_log: &Path,
    batch_number: u64,
    changed_paths: &[String],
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
                    run_single_gate(
                        gate,
                        worktree,
                        logs_dir,
                        current_log,
                        batch_number,
                        changed_paths,
                    )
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
    batch_number: u64,
    changed_paths: &[String],
) -> Result<GateOutcome> {
    let safe_name: String = gate
        .name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    let log_path = logs_dir.join(format!("batch-{batch_number}-{safe_name}.log"));

    if !gate_matches_paths(&gate.paths, changed_paths)? {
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
        });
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
            "[git-mq] gate '{}' attempt {attempt}/{max_attempts}: {}\n",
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
        )?;
        let out_str = String::from_utf8_lossy(&output_bytes);
        append_log(&log_path, &out_str);
        append_log(current_log, &out_str);

        last_code = code;
        timed_out = is_timeout;

        if !is_timeout && code == Some(0) {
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
            });
        }

        let is_transient = !is_timeout
            && code.is_some_and(|c| gate.retry_exit_codes.contains(&c))
            && attempt < max_attempts;

        if is_transient {
            // Capped exponential backoff: 200ms, 400ms, 800ms, ... capped at 5000ms.
            let backoff_ms = (200u64 << (attempt - 1).min(5)).min(5000);
            let note = format!(
                "[git-mq] gate '{}' exited with transient code {:?}; retrying in {}ms\n",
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
    let harvested = harvest_summary(&summary_path);
    let summary = harvested.unwrap_or_else(|| {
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
    })
}

fn harvest_summary(summary_path: &Path) -> Option<String> {
    let raw = fs::read_to_string(summary_path).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) {
        if let Some(s) = val.get("summary").and_then(|v| v.as_str()) {
            return Some(s.to_string());
        }
        if let Some(s) = val.get("message").and_then(|v| v.as_str()) {
            return Some(s.to_string());
        }
    }
    Some(trimmed.to_string())
}

fn append_log(path: &Path, text: &str) {
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = f.write_all(text.as_bytes());
    }
}

/// Run a shell command in its own process group so timeout kills the entire child tree cleanly.
fn exec_shell_isolated(
    cmd: &str,
    worktree: &Path,
    timeout_secs: u64,
    summary_env_key: &str,
    summary_path: &Path,
    workers: usize,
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
        .stdin(Stdio::null())
        .stdout(Stdio::from(out_file))
        .stderr(Stdio::from(err_file));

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
            workers: 1,
            timeout_secs: 60,
            summary_env: None,
            retry_exit_codes: Vec::new(),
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
}
