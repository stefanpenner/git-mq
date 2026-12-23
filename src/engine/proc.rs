use anyhow::{bail, Context, Result};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Upper bound enforced when reading captured subprocess stdout/stderr (64 MiB).
pub const MAX_CAPTURED_BYTES: u64 = 64 * 1024 * 1024;

static CAPTURE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Removes a temporary capture file on drop so errors never leak artifacts.
pub struct TempFileGuard(pub PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Captured output from an isolated subprocess execution.
#[derive(Debug, Clone)]
pub struct IsolatedOutput {
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// Build a platform shell command (`sh -c` on Unix, `cmd /C` on Windows).
pub fn shell_command(cmd: &str) -> Command {
    if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.args(["/C", cmd]);
        c
    } else {
        let mut c = Command::new("sh");
        c.args(["-c", cmd]);
        c
    }
}

/// Read up to `max_bytes` from `path`, failing closed if the captured stream exceeded the limit.
pub fn read_bounded(path: &Path, max_bytes: u64, label: &str) -> Result<Vec<u8>> {
    let meta = fs::metadata(path)?;
    if meta.len() > max_bytes {
        bail!(
            "{label} exceeded {} byte limit (got {} bytes)",
            max_bytes,
            meta.len()
        );
    }
    Ok(fs::read(path)?)
}

/// Return true if a PID currently refers to a live OS process.
#[cfg(unix)]
pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(not(unix))]
pub fn is_pid_alive(_pid: u32) -> bool {
    false
}

/// Terminate a child and its entire Unix process group on timeout or cancellation.
/// Sends `SIGINT` first so Bazel clients cleanly cancel in-flight server RPCs and release
/// the Bazel server lock instead of leaving orphaned queries behind, then escalates to
/// `SIGTERM` -> `SIGKILL`.
#[cfg(unix)]
pub fn kill_process_group(child: &mut Child) {
    let pgid = child.id() as libc::pid_t;
    let wait_up_to = |child: &mut Child, max: Duration| -> bool {
        let deadline = Instant::now() + max;
        loop {
            if matches!(child.try_wait(), Ok(Some(_))) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    };

    unsafe {
        libc::kill(-pgid, libc::SIGINT);
    }
    if wait_up_to(child, Duration::from_millis(1500)) {
        return;
    }
    unsafe {
        libc::kill(-pgid, libc::SIGTERM);
    }
    if wait_up_to(child, Duration::from_millis(250)) {
        return;
    }
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
    }
}

#[cfg(not(unix))]
pub fn kill_process_group(child: &mut Child) {
    let _ = child.kill();
}

/// Run `cmd` in its own process group, capturing output into RAII-guarded files (no pipe deadlock)
/// bounded by `MAX_CAPTURED_BYTES` and killing the process group cleanly on `timeout_secs`.
pub fn run_isolated(
    cmd: &mut Command,
    capture_stem: &Path,
    stdin_bytes: Option<&[u8]>,
    timeout_secs: u64,
    combine_stderr: bool,
) -> Result<IsolatedOutput> {
    run_isolated_with_cancel(cmd, capture_stem, stdin_bytes, timeout_secs, combine_stderr, None)
}

/// Same as [`run_isolated`], additionally aborting and killing the process group within ~20 ms
/// if `cancel` becomes `true`.
pub fn run_isolated_with_cancel(
    cmd: &mut Command,
    capture_stem: &Path,
    stdin_bytes: Option<&[u8]>,
    timeout_secs: u64,
    combine_stderr: bool,
    cancel: Option<&AtomicBool>,
) -> Result<IsolatedOutput> {
    let seq = CAPTURE_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let out_path = capture_stem.with_extension(format!("proc.{pid}.{seq}.out"));
    let err_path = capture_stem.with_extension(format!("proc.{pid}.{seq}.err"));
    if let Some(parent) = out_path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let _out_guard = TempFileGuard(out_path.clone());
    let _err_guard = TempFileGuard(err_path.clone());

    let out_file = File::create(&out_path)?;
    let err_file = if combine_stderr {
        out_file.try_clone()?
    } else {
        File::create(&err_path)?
    };

    cmd.stdin(if stdin_bytes.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    })
    .stdout(Stdio::from(out_file))
    .stderr(Stdio::from(err_file));

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
    }

    let mut child = cmd.spawn().context("failed spawning isolated subprocess")?;
    if let Some(bytes) = stdin_bytes {
        if let Some(mut stdin) = child.stdin.take() {
            if let Err(e) = stdin.write_all(bytes) {
                if e.kind() != std::io::ErrorKind::BrokenPipe {
                    return Err(e).context("failed writing request to subprocess stdin");
                }
            }
        }
    }

    let deadline = Instant::now() + Duration::from_secs(timeout_secs.max(1));
    let mut timed_out = false;
    let mut exit_code = None;
    loop {
        if let Some(status) = child.try_wait()? {
            exit_code = status.code();
            break;
        }
        if cancel.is_some_and(|c| c.load(Ordering::Acquire)) {
            kill_process_group(&mut child);
            let _ = child.wait();
            break;
        }
        if Instant::now() >= deadline {
            timed_out = true;
            kill_process_group(&mut child);
            let _ = child.wait();
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let stdout = read_bounded(&out_path, MAX_CAPTURED_BYTES, "subprocess stdout")?;
    let stderr = if combine_stderr {
        Vec::new()
    } else {
        read_bounded(&err_path, MAX_CAPTURED_BYTES, "subprocess stderr").unwrap_or_default()
    };

    Ok(IsolatedOutput {
        exit_code,
        timed_out,
        stdout,
        stderr,
    })
}

/// Shared hardened stdin/stdout JSON plugin runner used by `[executor] kind = "cmd"` and `[impact] cmd`.
pub fn run_json_plugin<Req: Serialize, Resp: DeserializeOwned>(
    cmd_str: &str,
    cwd: &Path,
    capture_stem: &Path,
    timeout_secs: u64,
    req: &Req,
) -> Result<Resp> {
    let payload = serde_json::to_vec(req)?;
    let mut cmd = shell_command(cmd_str);
    cmd.current_dir(cwd);
    let out = run_isolated(&mut cmd, capture_stem, Some(&payload), timeout_secs, false)
        .with_context(|| format!("failed executing external command '{cmd_str}'"))?;

    if out.timed_out {
        let err_s = String::from_utf8_lossy(&out.stderr);
        bail!(
            "external command '{}' timed out after {}s (stderr={})",
            cmd_str,
            timeout_secs.max(1),
            err_s.trim()
        );
    }
    if out.exit_code != Some(0) {
        let err_s = String::from_utf8_lossy(&out.stderr);
        let out_s = String::from_utf8_lossy(&out.stdout);
        bail!(
            "external command '{}' exited with {:?}: stderr='{}' stdout='{}'",
            cmd_str,
            out.exit_code,
            err_s.trim(),
            out_s.trim()
        );
    }

    serde_json::from_slice(&out.stdout).with_context(|| {
        let out_s = String::from_utf8_lossy(&out.stdout);
        let err_s = String::from_utf8_lossy(&out.stderr);
        format!(
            "invalid JSON response from '{}': stdout='{}' stderr='{}'",
            cmd_str,
            out_s.trim(),
            err_s.trim()
        )
    })
}
