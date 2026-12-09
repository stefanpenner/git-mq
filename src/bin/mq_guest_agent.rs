#[cfg(target_os = "linux")]
mod linux_agent {
    use anyhow::{bail, Context, Result};
    use git_mq::engine::firecracker::{
        execute_guest_control_request, read_framed_json, write_framed_json, VsockControlRequest,
    };
    use std::ffi::CString;
    use std::fs::{self, File, OpenOptions};
    use std::io::{self, ErrorKind, Read, Write};
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::os::fd::{FromRawFd, RawFd};
    use std::path::Path;
    use std::process::Command;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    fn parse_control_port() -> (u32, bool) {
        let mut port = 5200u32;
        let mut init_mode = unsafe { libc::getpid() == 1 };
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            if arg == "--init" {
                init_mode = true;
            } else if arg == "--port" {
                if let Some(val) = args.next() {
                    if let Ok(p) = val.parse::<u32>() {
                        port = p;
                    }
                }
            }
        }
        (port, init_mode)
    }

    fn mount_fs(source: &str, target: &str, fstype: &str) {
        let _ = fs::create_dir_all(target);
        let Ok(src_c) = CString::new(source) else {
            return;
        };
        let Ok(tgt_c) = CString::new(target) else {
            return;
        };
        let Ok(fs_c) = CString::new(fstype) else {
            return;
        };
        unsafe {
            libc::mount(
                src_c.as_ptr(),
                tgt_c.as_ptr(),
                fs_c.as_ptr(),
                0,
                std::ptr::null(),
            );
        }
    }

    fn init_guest_environment() {
        std::env::set_var(
            "PATH",
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        );
        mount_fs("proc", "/proc", "proc");
        mount_fs("sysfs", "/sys", "sysfs");
        mount_fs("devtmpfs", "/dev", "devtmpfs");
        mount_fs("devpts", "/dev/pts", "devpts");
        mount_fs("tmpfs", "/tmp", "tmpfs");

        // Bring up loopback so in-guest tools can connect to 127.0.0.1:<rbe_proxy_port>.
        let _ = Command::new("ip").args(["link", "set", "lo", "up"]).status();
        let _ = Command::new("ip")
            .args(["addr", "add", "127.0.0.1/8", "dev", "lo"])
            .status();
    }

    fn open_vsock_listener(port: u32) -> Result<RawFd> {
        let fd = unsafe { libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
        if fd < 0 {
            bail!("socket(AF_VSOCK) failed: {}", io::Error::last_os_error());
        }
        let mut addr: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
        addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
        addr.svm_cid = libc::VMADDR_CID_ANY;
        addr.svm_port = port;

        let bind_rc = unsafe {
            libc::bind(
                fd,
                (&addr as *const libc::sockaddr_vm).cast::<libc::sockaddr>(),
                std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
            )
        };
        if bind_rc < 0 {
            let err = io::Error::last_os_error();
            unsafe { libc::close(fd) };
            bail!("bind(AF_VSOCK port={port}) failed: {err}");
        }
        let listen_rc = unsafe { libc::listen(fd, 16) };
        if listen_rc < 0 {
            let err = io::Error::last_os_error();
            unsafe { libc::close(fd) };
            bail!("listen(AF_VSOCK port={port}) failed: {err}");
        }
        Ok(fd)
    }

    fn connect_host_vsock(port: u32) -> Result<File> {
        let fd = unsafe { libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
        if fd < 0 {
            bail!("socket(AF_VSOCK) client failed: {}", io::Error::last_os_error());
        }
        let mut addr: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
        addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
        addr.svm_cid = libc::VMADDR_CID_HOST;
        addr.svm_port = port;

        let rc = unsafe {
            libc::connect(
                fd,
                (&addr as *const libc::sockaddr_vm).cast::<libc::sockaddr>(),
                std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
            )
        };
        if rc < 0 {
            let err = io::Error::last_os_error();
            unsafe { libc::close(fd) };
            bail!("connect(AF_VSOCK CID=2 port={port}) failed: {err}");
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }

    fn decode_hex(s: &str) -> Vec<u8> {
        let bytes = s.as_bytes();
        let mut out = Vec::with_capacity(bytes.len() / 2);
        for pair in bytes.as_chunks::<2>().0 {
            if let Ok(hex_str) = std::str::from_utf8(pair) {
                if let Ok(b) = u8::from_str_radix(hex_str, 16) {
                    out.push(b);
                }
            }
        }
        out
    }

    fn apply_post_restore_hygiene(req: &VsockControlRequest) {
        if let Some(ref seed_hex) = req.entropy_seed_hex {
            let seed = decode_hex(seed_hex);
            if !seed.is_empty() {
                if let Ok(mut f) = OpenOptions::new().write(true).open("/dev/urandom") {
                    let _ = f.write_all(&seed);
                }
            }
        }
        if req.wall_clock_unix_secs > 0 {
            let mut ts: libc::timespec = unsafe { std::mem::zeroed() };
            ts.tv_sec = req.wall_clock_unix_secs as _;
            unsafe {
                libc::clock_settime(libc::CLOCK_REALTIME, &ts);
            }
        }
    }

    struct GuestRbeBridge {
        stop: Arc<AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl GuestRbeBridge {
        fn start(port: u16) -> Result<Self> {
            let listener = TcpListener::bind(("127.0.0.1", port))
                .with_context(|| format!("failed to bind guest RBE bridge on 127.0.0.1:{port}"))?;
            listener.set_nonblocking(true)?;
            let stop = Arc::new(AtomicBool::new(false));
            let stop_c = Arc::clone(&stop);
            let vsock_port = u32::from(port);

            let handle = std::thread::spawn(move || {
                while !stop_c.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((tcp, _)) => {
                            std::thread::spawn(move || forward_tcp_to_vsock(tcp, vsock_port));
                        }
                        Err(e) if e.kind() == ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(10));
                        }
                        Err(_) => break,
                    }
                }
            });
            Ok(Self {
                stop,
                handle: Some(handle),
            })
        }
    }

    impl Drop for GuestRbeBridge {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    fn forward_tcp_to_vsock(mut tcp: TcpStream, vsock_port: u32) {
        let _ = tcp.set_nonblocking(false);
        let Ok(mut vsock_w) = connect_host_vsock(vsock_port) else {
            let _ = tcp.shutdown(Shutdown::Both);
            return;
        };
        let Ok(mut vsock_r) = vsock_w.try_clone() else {
            return;
        };
        let Ok(mut tcp_r) = tcp.try_clone() else {
            return;
        };

        std::thread::scope(|s| {
            let t1 = s.spawn(move || {
                let mut buf = [0u8; 8192];
                while let Ok(n) = tcp_r.read(&mut buf) {
                    if n == 0 {
                        break;
                    }
                    if vsock_w.write_all(&buf[..n]).is_err() {
                        break;
                    }
                }
                let _ = vsock_w.flush();
                // Signal write-side EOF across AF_VSOCK so upstream sees request completion.
                use std::os::fd::AsRawFd;
                unsafe {
                    libc::shutdown(vsock_w.as_raw_fd(), libc::SHUT_WR);
                }
            });

            let mut buf = [0u8; 8192];
            while let Ok(n) = vsock_r.read(&mut buf) {
                if n == 0 {
                    break;
                }
                if tcp.write_all(&buf[..n]).is_err() {
                    break;
                }
            }
            let _ = tcp.flush();
            let _ = tcp.shutdown(Shutdown::Both);
            let _ = t1.join();
        });
    }

    pub fn run() -> Result<()> {
        let (port, init_mode) = parse_control_port();
        if init_mode {
            init_guest_environment();
        }
        let listen_fd = open_vsock_listener(port)?;
        eprintln!("[mq-guest-agent] listening on AF_VSOCK port {port} (init={init_mode})");

        loop {
            let mut peer_addr: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
            let mut peer_len = std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;
            let conn_fd = unsafe {
                libc::accept(
                    listen_fd,
                    (&mut peer_addr as *mut libc::sockaddr_vm).cast::<libc::sockaddr>(),
                    &mut peer_len,
                )
            };
            if conn_fd < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == ErrorKind::Interrupted {
                    continue;
                }
                eprintln!("[mq-guest-agent] accept error: {err}");
                std::thread::sleep(Duration::from_millis(50));
                continue;
            }

            let mut stream = unsafe { File::from_raw_fd(conn_fd) };
            let req: VsockControlRequest = match read_framed_json(&mut stream) {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("[mq-guest-agent] control read error: {e}");
                    continue;
                }
            };

            apply_post_restore_hygiene(&req);
            let _bridge = req
                .rbe_proxy_port
                .and_then(|p| u16::try_from(p).ok())
                .and_then(|p| match GuestRbeBridge::start(p) {
                    Ok(b) => Some(b),
                    Err(e) => {
                        eprintln!("[mq-guest-agent] RBE bridge bind failed on 127.0.0.1:{p}: {e}");
                        None
                    }
                });

            let ws = Path::new(&req.guest_workspace);
            let _ = fs::create_dir_all(ws);
            let resp = execute_guest_control_request(&req, ws);
            if let Err(e) = write_framed_json(&mut stream, &resp) {
                eprintln!("[mq-guest-agent] control write error: {e}");
            }
        }
    }
}

fn main() {
    #[cfg(target_os = "linux")]
    if let Err(e) = linux_agent::run() {
        eprintln!("mq-guest-agent error: {e:#}");
        std::process::exit(1);
    }

    #[cfg(not(target_os = "linux"))]
    {
        eprintln!("mq-guest-agent requires a Linux guest kernel with AF_VSOCK");
        std::process::exit(1);
    }
}
