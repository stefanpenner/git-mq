#[cfg(unix)]
mod unix_tests {
    use git_mq::engine::executor::{
        ExecutorRequestV1, ExecutorResponseV1, GateExecutor, TrustTier,
    };
    use git_mq_firecracker::{
        execute_guest_control_request, firecracker_put_unix, payload_contains_ac_update,
        read_framed_json, write_framed_json, AcWritePolicy, FirecrackerConfig,
        FirecrackerVmGuard, FirecrackerVsockExecutor, RbeVsockProxy, VsockControlRequest,
        VsockControlResponse,
    };
    use serde_json::Value;
    use std::fs;
    use std::io::{ErrorKind, Read, Write};
    use std::net::{Shutdown, TcpListener};
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::path::{Path, PathBuf};
    use std::process::{Command, Stdio};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    fn short_tmp() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("mqfc")
            .tempdir_in("/tmp")
            .expect("create short /tmp dir")
    }

    fn read_connect_line(stream: &mut UnixStream) -> String {
        let mut line = Vec::new();
        let mut b = [0u8; 1];
        while stream.read(&mut b).unwrap_or(0) == 1 {
            if b[0] == b'\n' {
                break;
            }
            line.push(b[0]);
        }
        String::from_utf8(line).unwrap()
    }

    fn fc_executor_bin() -> PathBuf {
        PathBuf::from(env!("CARGO_BIN_EXE_mq-fc-executor"))
    }

    fn git_mq_bin() -> PathBuf {
        let sibling = fc_executor_bin().parent().unwrap().join("git-mq");
        if sibling.exists() {
            sibling
        } else {
            PathBuf::from("git-mq")
        }
    }

    fn git(cwd: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .current_dir(cwd)
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {:?} failed:\nstdout={}\nstderr={}",
            args,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    #[test]
    fn vsock_connect_handshake_and_framed_roundtrip() {
        let dir = short_tmp();
        let uds = dir.path().join("v.sock");
        let listener = UnixListener::bind(&uds).unwrap();
        let repo_dir = dir.path().join("repo");
        fs::create_dir_all(&repo_dir).unwrap();
        git(&repo_dir, &["init"]);
        git(&repo_dir, &["config", "user.email", "test@example.com"]);
        git(&repo_dir, &["config", "user.name", "Test"]);
        fs::write(repo_dir.join("a.txt"), "one\n").unwrap();
        git(&repo_dir, &["add", "a.txt"]);
        git(&repo_dir, &["commit", "-m", "base"]);
        let base_sha = git(&repo_dir, &["rev-parse", "HEAD"]);
        fs::write(repo_dir.join("a.txt"), "two\n").unwrap();
        git(&repo_dir, &["commit", "-am", "cand"]);
        let cand_sha = git(&repo_dir, &["rev-parse", "HEAD"]);

        let server = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let hs = read_connect_line(&mut conn);
            assert_eq!(hs, "CONNECT 5200");
            conn.write_all(b"OK 10007\n").unwrap();
            conn.flush().unwrap();

            let req: VsockControlRequest = read_framed_json(&mut conn).unwrap();
            assert_eq!(req.verify_mode, "scoped");
            assert_eq!(req.verify_targets, vec!["//site:smoke_test"]);
            assert!(!req.patch_diff.is_empty());
            assert!(req.entropy_seed_hex.as_ref().is_some_and(|s| s.len() == 64));

            let resp = VsockControlResponse {
                schema_version: 1,
                exit_code: Some(0),
                timed_out: false,
                output: "guest ok\n".into(),
                summary_json: Some(r#"{"passed_targets":["//site:smoke_test"]}"#.into()),
                reseeded_entropy: true,
            };
            write_framed_json(&mut conn, &resp).unwrap();
        });

        let cfg = FirecrackerConfig {
            vsock_uds_path: Some(uds.display().to_string()),
            control_port: 5200,
            reseed_entropy: true,
            ..Default::default()
        };
        let exec = FirecrackerVsockExecutor::new(cfg);
        let summary_path = dir.path().join("summary.json");
        let targets = vec!["//site:smoke_test".to_string()];
        let out = exec
            .execute(&ExecutorRequestV1 {
                schema_version: 1,
                gate_name: "verify".into(),
                cmd: "echo hi".into(),
                worktree: repo_dir.display().to_string(),
                base_sha: Some(base_sha.clone()),
                candidate_sha: Some(cand_sha),
                analysis_cache_base_dir: None,
                analysis_cache_local_dir: None,
                snapshot_dir: None,
                local_blob_dir: None,
                skr1_path: None,
                timeout_secs: 10,
                author: Default::default(),
                summary_env_key: "MQ_SUMMARY_JSON".into(),
                summary_path: summary_path.display().to_string(),
                workers: 2,
                batch_number: 42,
                verify_mode: "scoped".into(),
                targets_file: None,
                verify_targets: targets,
                changed_paths: Vec::new(),
                trust_tier: TrustTier::Speculative,
                otel_env: Vec::new(),
            })
            .unwrap();

        server.join().unwrap();
        assert_eq!(out.exit_code, Some(0));
        assert!(!out.timed_out);
        assert_eq!(out.output, "guest ok\n");
        assert_eq!(
            out.summary_json.as_deref(),
            Some(r#"{"passed_targets":["//site:smoke_test"]}"#)
        );
        let att = out.attestation.unwrap();
        assert_eq!(att.executor, "firecracker_vsock");
        assert_eq!(att.trust_tier, TrustTier::Speculative);
        assert_eq!(att.base_sha.as_deref(), Some(base_sha.as_str()));
    }

    #[test]
    fn rbe_vsock_proxy_blocks_speculative_ac_writes_and_allows_reads() {
        let dir = short_tmp();
        let uds = dir.path().join("v.sock");
        let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
        let up_addr = upstream.local_addr().unwrap();

        let up_hits = Arc::new(AtomicUsize::new(0));
        let up_hits_c = Arc::clone(&up_hits);
        let up_thread = std::thread::spawn(move || {
            if let Ok((mut s, _)) = upstream.accept() {
                up_hits_c.fetch_add(1, Ordering::Relaxed);
                let mut buf = [0u8; 256];
                let n = s.read(&mut buf).unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                assert!(req.contains("GetActionResult"));
                let _ = s.write_all(b"UPSTREAM_READ_OK");
            }
        });

        let proxy = RbeVsockProxy::start(
            &uds,
            5201,
            Some(up_addr.to_string()),
            TrustTier::Speculative,
            AcWritePolicy::Block,
        )
        .unwrap();
        let proxy_sock = dir.path().join("v.sock_5201");

        let mut s_write = UnixStream::connect(&proxy_sock).unwrap();
        s_write
            .write_all(
                b"POST /build.bazel.remote.execution.v2.ActionCache/UpdateActionResult HTTP/2\r\n",
            )
            .unwrap();
        let mut reply_w = Vec::new();
        let _ = s_write.read_to_end(&mut reply_w);
        assert!(reply_w.is_empty());

        let mut s_read = UnixStream::connect(&proxy_sock).unwrap();
        s_read
            .write_all(
                b"POST /build.bazel.remote.execution.v2.ActionCache/GetActionResult HTTP/2\r\n",
            )
            .unwrap();
        let _ = s_read.shutdown(Shutdown::Write);
        let mut reply_r = Vec::new();
        s_read.read_to_end(&mut reply_r).unwrap();
        assert_eq!(reply_r, b"UPSTREAM_READ_OK");

        up_thread.join().unwrap();
        assert_eq!(proxy.blocked_ac_writes(), 1);
        assert_eq!(up_hits.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn rbe_vsock_proxy_allows_trusted_main_ac_writes() {
        let dir = short_tmp();
        let uds = dir.path().join("v.sock");
        let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
        let up_addr = upstream.local_addr().unwrap();

        let up_thread = std::thread::spawn(move || {
            let (mut s, _) = upstream.accept().unwrap();
            let mut buf = [0u8; 256];
            let n = s.read(&mut buf).unwrap();
            assert!(payload_contains_ac_update(&buf[..n]));
            let _ = s.write_all(b"TRUSTED_WRITE_OK");
        });

        let proxy = RbeVsockProxy::start(
            &uds,
            5201,
            Some(up_addr.to_string()),
            TrustTier::TrustedMain,
            AcWritePolicy::Block,
        )
        .unwrap();
        let proxy_sock = dir.path().join("v.sock_5201");

        let mut s_write = UnixStream::connect(&proxy_sock).unwrap();
        s_write
            .write_all(
                b"POST /build.bazel.remote.execution.v2.ActionCache/UpdateActionResult HTTP/2\r\n",
            )
            .unwrap();
        let _ = s_write.shutdown(Shutdown::Write);
        let mut reply = Vec::new();
        s_write.read_to_end(&mut reply).unwrap();
        assert_eq!(reply, b"TRUSTED_WRITE_OK");
        assert_eq!(proxy.blocked_ac_writes(), 0);
        up_thread.join().unwrap();
    }

    #[test]
    fn firecracker_snapshot_load_http_over_uds_and_raii_cleanup() {
        let dir = short_tmp();
        let api_sock = dir.path().join("a.sock");
        let listener = UnixListener::bind(&api_sock).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

        let srv = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let mut buf = [0u8; 2048];
            let n = conn.read(&mut buf).unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            assert!(req.starts_with("PUT /snapshot/load HTTP/1.1\r\n"), "{req}");
            assert!(req.contains(r#""resume_vm":true"#), "{req}");
            assert!(req.contains(r#""snapshot_path":"/snap""#), "{req}");
            assert!(req.contains(r#""backend_path":"/mem""#), "{req}");
            assert!(req.contains(r#""backend_type":"File""#), "{req}");
            conn.write_all(b"HTTP/1.1 204 No Content\r\nServer: Firecracker\r\n\r\n")
                .unwrap();
            let _ = done_rx.recv_timeout(Duration::from_secs(5));
        });

        let body = serde_json::json!({
            "snapshot_path": "/snap",
            "mem_backend": {
                "backend_path": "/mem",
                "backend_type": "File"
            },
            "enable_diff_snapshots": false,
            "resume_vm": true
        })
        .to_string();
        firecracker_put_unix(&api_sock, "/snapshot/load", &body).unwrap();
        let _ = done_tx.send(());
        srv.join().unwrap();

        let owned_dir = dir.path().join("vm-cleanup");
        fs::create_dir_all(&owned_dir).unwrap();
        {
            let _guard = FirecrackerVmGuard {
                child: None,
                vm_dir: Some(owned_dir.clone()),
                proxy: None,
                vsock_uds_path: owned_dir.join("v.sock"),
                cleanup_vsock_uds: false,
                vm_id: "vm-cleanup".into(),
            };
            assert!(owned_dir.exists());
        }
        assert!(!owned_dir.exists());
    }

    #[test]
    fn mq_fc_executor_cli_roundtrip_over_stdin_stdout() {
        let dir = short_tmp();
        let uds = dir.path().join("v.sock");
        let listener = UnixListener::bind(&uds).unwrap();

        let srv = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            assert_eq!(read_connect_line(&mut conn), "CONNECT 5200");
            conn.write_all(b"OK 10002\n").unwrap();
            conn.flush().unwrap();

            let req: VsockControlRequest = read_framed_json(&mut conn).unwrap();
            assert_eq!(req.gate_name, "verify");
            let resp = execute_guest_control_request(&req, dir.path());
            write_framed_json(&mut conn, &resp).unwrap();
        });

        let cfg_path = short_tmp().path().to_path_buf();
        fs::create_dir_all(&cfg_path).unwrap();
        let cfg_file = cfg_path.join("fc.toml");
        fs::write(
            &cfg_file,
            format!(
                "vsock_uds_path = \"{}\"\ncontrol_port = 5200\nreseed_entropy = true\n",
                uds.display()
            ),
        )
        .unwrap();

        let req_json = serde_json::to_vec(&ExecutorRequestV1 {
            schema_version: 1,
            gate_name: "verify".into(),
            cmd: "printf 'hello-cli\\n'; printf '{\"ok\":true}' > \"$MQ_SUMMARY_JSON\"".into(),
            worktree: cfg_path.display().to_string(),
            base_sha: None,
            candidate_sha: None,
            analysis_cache_base_dir: None,
            analysis_cache_local_dir: None,
            snapshot_dir: None,
            local_blob_dir: None,
            skr1_path: None,
            timeout_secs: 10,
            author: Default::default(),
            summary_env_key: "MQ_SUMMARY_JSON".into(),
            summary_path: cfg_path.join("unused.json").display().to_string(),
            workers: 1,
            batch_number: 9,
            verify_mode: "full".into(),
            targets_file: None,
            verify_targets: Vec::new(),
            changed_paths: Vec::new(),
            trust_tier: TrustTier::Speculative,
            otel_env: Vec::new(),
        })
        .unwrap();

        let mut child = Command::new(fc_executor_bin())
            .args(["--config", &cfg_file.display().to_string()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(&req_json).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "mq-fc-executor failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let resp: ExecutorResponseV1 = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(resp.exit_code, Some(0));
        assert!(resp.output.contains("hello-cli"));
        assert_eq!(resp.summary_json.as_deref(), Some(r#"{"ok":true}"#));
        assert_eq!(
            resp.attestation.unwrap().executor,
            "firecracker_vsock"
        );
        srv.join().unwrap();
    }

    #[test]
    fn git_mq_drain_end_to_end_with_cmd_firecracker_executor() {
        let fc_tmp = short_tmp();
        let v_sock = fc_tmp.path().join("v.sock");
        let guest_root = fc_tmp.path().join("guest_ws");
        fs::create_dir_all(&guest_root).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_c = Arc::clone(&stop);
        let listener = UnixListener::bind(&v_sock).unwrap();
        listener.set_nonblocking(true).unwrap();

        let guest_root_c = guest_root.clone();
        let server = std::thread::spawn(move || {
            let mut req_idx = 0usize;
            while !stop_c.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut conn, _)) => {
                        let _ = conn.set_nonblocking(false);
                        assert_eq!(read_connect_line(&mut conn), "CONNECT 5200");
                        conn.write_all(b"OK 10001\n").unwrap();
                        conn.flush().unwrap();

                        let req: VsockControlRequest = read_framed_json(&mut conn).unwrap();
                        assert!(req.entropy_seed_hex.as_ref().is_some_and(|s| s.len() == 64));
                        assert!(!req.patch_diff.is_empty());
                        assert_eq!(req.verify_mode, "scoped");

                        req_idx += 1;
                        let run_ws = guest_root_c.join(format!("run-{req_idx}"));
                        fs::create_dir_all(&run_ws).unwrap();
                        assert!(!run_ws.join(".git").exists());
                        let resp = execute_guest_control_request(&req, &run_ws);
                        write_framed_json(&mut conn, &resp).unwrap();
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(15));
                    }
                    Err(_) => break,
                }
            }
        });

        let root = short_tmp();
        let origin = root.path().join("origin.git");
        let work = root.path().join("work");
        git(root.path(), &["init", "--bare", &origin.display().to_string()]);
        git(
            root.path(),
            &[
                "clone",
                &origin.display().to_string(),
                &work.display().to_string(),
            ],
        );
        git(&work, &["config", "user.email", "test@example.com"]);
        git(&work, &["config", "user.name", "Test User"]);

        let fc_cfg = work.join("firecracker.toml");
        fs::write(
            &fc_cfg,
            format!(
                "vsock_uds_path = \"{}\"\ncontrol_port = 5200\nreseed_entropy = true\n",
                v_sock.display()
            ),
        )
        .unwrap();

        let impact_script = r#"#!/usr/bin/env sh
set -eu
python3 -c '
import json, sys
req = json.load(sys.stdin)
res = {}
for ch in req["changes"]:
    cid = ch["id"]
    paths = ch["paths"]
    if any(p.startswith("bad/") for p in paths):
        res[cid] = {"mode": "scoped", "affected": ["//bad:bad_test"], "verify": ["//bad:bad_test"]}
    else:
        res[cid] = {"mode": "scoped", "affected": ["//site:smoke_test"], "verify": ["//site:smoke_test"]}
print(json.dumps({"schema_version": 1, "results": res}))
'
"#;
        let impact_path = work.join("mock_impact.sh");
        fs::write(&impact_path, impact_script).unwrap();
        let mut perms = fs::metadata(&impact_path).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&impact_path, perms).unwrap();

        let gate_cmd = concat!(
            "if [ -f bad/fail.txt ]; then ",
            "printf '{\"id\":{\"testSummary\":{\"label\":\"//bad:bad_test\"}},\"testSummary\":{\"overallStatus\":\"FAILED\"}}\\n' > \"$MQ_SUMMARY_JSON\"; ",
            "exit 1; ",
            "fi; ",
            "test -f site/ok.html; ",
            "printf '{\"id\":{\"testSummary\":{\"label\":\"//site:smoke_test\"}},\"testSummary\":{\"overallStatus\":\"PASSED\"}}\\n' > \"$MQ_SUMMARY_JSON\""
        );

        let mq_toml = format!(
            r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[impact]
cmd = "sh ./mock_impact.sh"

[executor]
kind = "cmd"
cmd = "{} --config firecracker.toml"

[[gates]]
name = "verify"
run = '''{}'''
scope = "impact"
summary_format = "bazel_bep"
"#,
            fc_executor_bin().display(),
            gate_cmd,
        );
        fs::write(work.join(".mq.toml"), mq_toml).unwrap();
        git(&work, &["checkout", "-b", "main"]);
        git(&work, &["add", "-A"]);
        git(&work, &["commit", "-m", "initial main"]);
        git(&work, &["push", "-u", "origin", "main"]);

        let bin = git_mq_bin();
        let run_mq = |args: &[&str]| -> Value {
            let out = Command::new(&bin)
                .arg("--json")
                .args(args)
                .current_dir(&work)
                .output()
                .expect("run git-mq");
            assert!(
                out.status.success(),
                "git-mq {:?} failed:\nstdout={}\nstderr={}",
                args,
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            serde_json::from_slice(&out.stdout).unwrap()
        };

        // 1. Passing change runs inside .git-free guest over vsock via `kind = "cmd"` and lands.
        git(&work, &["checkout", "-b", "site-ok", "origin/main"]);
        fs::create_dir_all(work.join("site")).unwrap();
        fs::write(work.join("site/ok.html"), "<h1>ok</h1>\n").unwrap();
        git(&work, &["add", "-A"]);
        git(&work, &["commit", "-m", "site ok"]);
        git(&work, &["checkout", "main"]);
        let s1 = run_mq(&["submit", "--branch", "site-ok", "--name", "site-ok"]);
        let ok_id = s1["id"].as_str().unwrap().to_string();
        let r1 = run_mq(&["drain", "--once"]);
        assert_eq!(r1["landed"].as_array().unwrap(), &vec![Value::String(ok_id)], "{r1}");

        // 2. Failing change harvests Bazel BEP failure over vsock and quarantines cleanly.
        git(&work, &["checkout", "-b", "bad-change", "origin/main"]);
        fs::create_dir_all(work.join("bad")).unwrap();
        fs::write(work.join("bad/fail.txt"), "boom\n").unwrap();
        git(&work, &["add", "-A"]);
        git(&work, &["commit", "-m", "bad change"]);
        git(&work, &["checkout", "main"]);
        let s2 = run_mq(&["submit", "--branch", "bad-change", "--name", "bad-change"]);
        let bad_id = s2["id"].as_str().unwrap().to_string();
        let r2 = run_mq(&["drain", "--once"]);
        assert_eq!(
            r2["quarantined"].as_array().unwrap(),
            &vec![Value::String(bad_id)],
            "{r2}"
        );
        let fail_card = run_mq(&["failures", "--latest"]);
        assert!(
            fail_card["summary"]
                .as_str()
                .unwrap()
                .contains("//bad:bad_test"),
            "{fail_card}"
        );

        stop.store(true, Ordering::Relaxed);
        server.join().unwrap();
    }

    #[test]
    fn rbe_vsock_proxy_blocks_multi_chunk_and_split_ac_updates_on_speculative() {
        let dir = short_tmp();
        let uds = dir.path().join("v.sock");
        let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
        upstream.set_nonblocking(true).unwrap();
        let up_addr = upstream.local_addr().unwrap();
        let upstream_saw_ac_update = Arc::new(AtomicUsize::new(0));
        let upstream_flag = Arc::clone(&upstream_saw_ac_update);
        let stop_up = Arc::new(AtomicBool::new(false));
        let stop_up_c = Arc::clone(&stop_up);

        let up_thread = std::thread::spawn(move || {
            let mut conns = Vec::new();
            while !stop_up_c.load(Ordering::Relaxed) {
                match upstream.accept() {
                    Ok((mut s, _)) => {
                        let flag = Arc::clone(&upstream_flag);
                        conns.push(std::thread::spawn(move || {
                            let _ = s.set_nonblocking(false);
                            let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
                            let mut head = [0u8; 1024];
                            let n = s.read(&mut head).unwrap_or(0);
                            if n == 0 {
                                return;
                            }
                            let _ = s.write_all(b"A");
                            let _ = s.flush();
                            let mut rest = Vec::new();
                            let _ = s.read_to_end(&mut rest);
                            let mut full = head[..n].to_vec();
                            full.extend_from_slice(&rest);
                            if payload_contains_ac_update(&full) {
                                flag.fetch_add(1, Ordering::Relaxed);
                            }
                            let _ = s.write_all(b"OK");
                            let _ = s.flush();
                        }));
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
            for h in conns {
                let _ = h.join();
            }
        });

        let proxy = RbeVsockProxy::start(
            &uds,
            5201,
            Some(up_addr.to_string()),
            TrustTier::Speculative,
            AcWritePolicy::Block,
        )
        .unwrap();
        let proxy_sock = dir.path().join("v.sock_5201");

        // 1. Multi-chunk: HTTP/2 preface in chunk 1 (ACKed by upstream), ActionCache write in chunk 2.
        let mut s1 = UnixStream::connect(&proxy_sock).unwrap();
        s1.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").unwrap();
        let mut ack1 = [0u8; 1];
        s1.read_exact(&mut ack1).unwrap();
        assert_eq!(&ack1, b"A");
        let _ = s1.write_all(
            b"POST /build.bazel.remote.execution.v2.ActionCache/UpdateActionResult HTTP/2\r\n",
        );
        let _ = s1.shutdown(Shutdown::Write);
        let mut r1 = Vec::new();
        let _ = s1.read_to_end(&mut r1);
        assert!(r1.is_empty(), "blocked stream must not receive OK: {r1:?}");

        // 2. Split right across the needle boundary ("ActionCache/Upd" + "ateActionResult").
        let mut s2 = UnixStream::connect(&proxy_sock).unwrap();
        s2.write_all(b"POST /build.bazel.remote.execution.v2.ActionCache/Upd")
            .unwrap();
        let mut ack2 = [0u8; 1];
        s2.read_exact(&mut ack2).unwrap();
        assert_eq!(&ack2, b"A");
        let _ = s2.write_all(b"ateActionResult HTTP/2\r\n");
        let _ = s2.shutdown(Shutdown::Write);
        let mut r2 = Vec::new();
        let _ = s2.read_to_end(&mut r2);
        assert!(r2.is_empty(), "split blocked stream must not receive OK: {r2:?}");

        assert_eq!(proxy.blocked_ac_writes(), 2);
        drop(proxy);

        // 3. TrustedMain allows the exact same multi-chunk stream.
        let trusted_uds = dir.path().join("v_trusted.sock");
        let trusted_proxy = RbeVsockProxy::start(
            &trusted_uds,
            5201,
            Some(up_addr.to_string()),
            TrustTier::TrustedMain,
            AcWritePolicy::Block,
        )
        .unwrap();
        let mut s3 = UnixStream::connect(dir.path().join("v_trusted.sock_5201")).unwrap();
        s3.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").unwrap();
        let mut ack3 = [0u8; 1];
        s3.read_exact(&mut ack3).unwrap();
        assert_eq!(&ack3, b"A");
        s3.write_all(
            b"POST /build.bazel.remote.execution.v2.ActionCache/UpdateActionResult HTTP/2\r\n",
        )
        .unwrap();
        let _ = s3.shutdown(Shutdown::Write);
        let mut r3 = Vec::new();
        s3.read_to_end(&mut r3).unwrap();
        assert_eq!(r3, b"OK");
        assert_eq!(trusted_proxy.blocked_ac_writes(), 0);
        drop(trusted_proxy);

        stop_up.store(true, Ordering::Relaxed);
        up_thread.join().unwrap();
        assert_eq!(upstream_saw_ac_update.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn guest_large_output_does_not_deadlock_pipes() {
        let dir = short_tmp();
        let req = VsockControlRequest {
            schema_version: 1,
            vm_id: "fc-large-out".into(),
            gate_name: "verify".into(),
            // Emit >256 KiB across stdout + stderr (well beyond the 64 KiB OS pipe buffer).
            cmd: "python3 -c 'import sys; chunk=\"x\"*150000; print(chunk); print(chunk, file=sys.stderr)'".into(),
            timeout_secs: 10,
            workers: 1,
            batch_number: 99,
            verify_mode: "full".into(),
            verify_targets: Vec::new(),
            author: Default::default(),
            summary_env_key: "MQ_SUMMARY_JSON".into(),
            guest_workspace: "/workspace".into(),
            base_sha: None,
            candidate_sha: None,
            patch_diff: Vec::new(),
            entropy_seed_hex: None,
            wall_clock_unix_secs: 0,
            rbe_proxy_port: None,
        };
        let resp = execute_guest_control_request(&req, dir.path());
        assert_eq!(resp.exit_code, Some(0), "output={}", resp.output);
        assert!(!resp.timed_out);
        assert!(resp.output.len() >= 300_000, "len={}", resp.output.len());
    }

    #[test]
    fn firecracker_executor_fails_closed_on_bad_git_diff() {
        let dir = short_tmp();
        git(dir.path(), &["init"]);
        let uds = dir.path().join("v.sock");
        let cfg = FirecrackerConfig {
            vsock_uds_path: Some(uds.display().to_string()),
            ..FirecrackerConfig::default()
        };
        let exec = FirecrackerVsockExecutor::new(cfg);
        let summary = dir.path().join("summary.json");
        let err = exec
            .execute(&ExecutorRequestV1 {
                schema_version: 1,
                gate_name: "verify".into(),
                cmd: "true".into(),
                worktree: dir.path().display().to_string(),
                base_sha: Some("0000000000000000000000000000000000000001".into()),
                candidate_sha: Some("0000000000000000000000000000000000000002".into()),
                analysis_cache_base_dir: None,
                analysis_cache_local_dir: None,
                snapshot_dir: None,
                local_blob_dir: None,
                skr1_path: None,
                timeout_secs: 5,
                author: Default::default(),
                summary_env_key: "MQ_SUMMARY_JSON".into(),
                summary_path: summary.display().to_string(),
                workers: 1,
                batch_number: 1,
                verify_mode: "full".into(),
                targets_file: None,
                verify_targets: Vec::new(),
                changed_paths: Vec::new(),
                trust_tier: TrustTier::Speculative,
                otel_env: Vec::new(),
            })
            .unwrap_err();
        assert!(
            err.to_string().contains("compute git diff patch")
                || format!("{err:#}").contains("git diff --binary"),
            "{err:#}"
        );
    }
}
