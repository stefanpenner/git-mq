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

/// Unique across concurrent processes and captures within a process.
pub(crate) fn next_capture_id() -> (u32, u64) {
    (std::process::id(), CAPTURE_SEQ.fetch_add(1, Ordering::Relaxed))
}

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

/// Only a definite death (including PID reuse) overrides the lease TTL.
pub fn pid_dead(pid: u32, birth: Option<u64>) -> bool {
    if pid == 0 || pid > i32::MAX as u32 {
        return true;
    }
    if let Some((start, zombie)) = process_info(pid) {
        return zombie || birth.is_some_and(|old| old != start);
    }
    #[cfg(unix)]
    {
        // SAFETY: signal zero probes existence without sending a signal.
        (unsafe { libc::kill(pid as i32, 0) != 0 })
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    }
    #[cfg(not(unix))]
    false
}

pub fn is_pid_alive(pid: u32) -> bool {
    !pid_dead(pid, None)
}

pub fn pid_start(pid: u32) -> Result<Option<u64>> {
    if pid == 0 || pid > i32::MAX as u32 {
        bail!("expected a positive process ID");
    }
    Ok(process_info(pid).map(|(start, _)| start))
}

#[cfg(target_os = "macos")]
fn process_info(pid: u32) -> Option<(u64, bool)> {
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
    let size = std::mem::size_of_val(&info) as i32;
    // SAFETY: proc_pidinfo fills the entire BSD record on a full-size return.
    let info = unsafe {
        if libc::proc_pidinfo(
            pid as i32,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        ) != size
        {
            return None;
        }
        info.assume_init()
    };
    Some((
        info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec,
        info.pbi_status == 5,
    ))
}

#[cfg(target_os = "linux")]
fn process_info(pid: u32) -> Option<(u64, bool)> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // Fields 3 (state) and 22 (starttime) follow a parenthesized, arbitrary comm.
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
    let zombie = fields.next()? == "Z";
    Some((fields.nth(18)?.parse().ok()?, zombie))
}

#[cfg(all(unix, not(any(target_os = "macos", target_os = "linux"))))]
fn process_info(pid: u32) -> Option<(u64, bool)> {
    use std::hash::{Hash, Hasher};
    let out = Command::new("ps")
        .env("LC_ALL", "C")
        .args(["-p", &pid.to_string(), "-o", "stat=", "-o", "lstart="])
        .output()
        .ok()?;
    let line = std::str::from_utf8(&out.stdout).ok()?.trim();
    let (state, start) = line.split_once(' ')?;
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    start.trim().hash(&mut hash);
    Some((hash.finish(), state.starts_with('Z')))
}

#[cfg(not(unix))]
fn process_info(_: u32) -> Option<(u64, bool)> {
    None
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
    let (pid, seq) = next_capture_id();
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
    let out = run_json_plugin_raw(cmd_str, cwd, capture_stem, timeout_secs, &payload)?;
    serde_json::from_slice(&out.stdout).with_context(|| invalid_plugin_response(cmd_str, &out))
}

fn run_json_plugin_raw(
    cmd_str: &str,
    cwd: &Path,
    capture_stem: &Path,
    timeout_secs: u64,
    payload: &[u8],
) -> Result<IsolatedOutput> {
    let mut cmd = shell_command(cmd_str);
    cmd.current_dir(cwd);
    let out = run_isolated(&mut cmd, capture_stem, Some(payload), timeout_secs, false)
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

    Ok(out)
}

fn invalid_plugin_response(cmd_str: &str, out: &IsolatedOutput) -> String {
    let out_s = String::from_utf8_lossy(&out.stdout);
    let err_s = String::from_utf8_lossy(&out.stderr);
    format!(
        "invalid JSON response from '{}': stdout='{}' stderr='{}'",
        cmd_str,
        out_s.trim(),
        err_s.trim()
    )
}

#[cfg(all(test, unix))]
#[test]
fn rejects_reused_pid() {
    let pid = std::process::id();
    let start = pid_start(pid).unwrap().unwrap();
    assert!(!pid_dead(pid, Some(start)));
    assert!(pid_dead(pid, Some(start.wrapping_add(1))));
    assert!(pid_start(0).is_err());
}
