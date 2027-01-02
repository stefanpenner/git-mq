use anyhow::Result;
use git_mq::core::state::{ItemState, QueueItem, QueueState};
use git_mq::engine::drain::{drain_once, DrainOptions};
use git_mq::engine::git::GitRepo;
use git_mq::engine::lock::MqPaths;
use git_mq_github::bridge::Bridge;
use git_mq_github::config::BridgeConfig;
use git_mq_github::github::GitHubClient;
use git_mq_github::model::{
    AuthorPermission, AutoMergeRequest, BridgeState, CheckRunUpdate, CheckState, PullRequest,
    ReviewDecision, TrackedPr,
};
use git_mq_github::reconcile::{decide_actions, BridgeAction, STICKY_COMMENT_MARKER};
use git_mq_github::webhook::{
    bind_webhook_listener, hmac_sha256, serve_webhooks, verify_github_signature,
};
use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;

#[derive(Clone, Default)]
struct MockState {
    prs: Vec<PullRequest>,
    checks: Vec<(u64, String, CheckRunUpdate)>,
    comments: Vec<(u64, String)>,
    disabled_auto_merge: Vec<String>,
    retargeted: Vec<(u64, String)>,
}

#[derive(Clone, Default)]
struct MockGitHubClient {
    inner: Arc<Mutex<MockState>>,
}

impl MockGitHubClient {
    fn set_prs(&self, prs: Vec<PullRequest>) {
        self.inner.lock().unwrap().prs = prs;
    }

    fn snapshot(&self) -> MockState {
        self.inner.lock().unwrap().clone()
    }
}

impl GitHubClient for MockGitHubClient {
    fn list_open_prs(&self, _owner: &str, _repo: &str) -> Result<Vec<PullRequest>> {
        Ok(self.inner.lock().unwrap().prs.clone())
    }

    fn upsert_check_run(
        &self,
        _owner: &str,
        _repo: &str,
        head_sha: &str,
        update: &CheckRunUpdate,
    ) -> Result<()> {
        let mut g = self.inner.lock().unwrap();
        let pr_num = g
            .prs
            .iter()
            .find(|p| p.head_sha == head_sha)
            .map(|p| p.number)
            .unwrap_or(0);
        g.checks.push((pr_num, head_sha.to_string(), update.clone()));
        Ok(())
    }

    fn upsert_sticky_comment(
        &self,
        _owner: &str,
        _repo: &str,
        pr_number: u64,
        body: &str,
    ) -> Result<()> {
        self.inner
            .lock()
            .unwrap()
            .comments
            .push((pr_number, body.to_string()));
        Ok(())
    }

    fn disable_auto_merge(&self, node_id: &str) -> Result<()> {
        let mut g = self.inner.lock().unwrap();
        g.disabled_auto_merge.push(node_id.to_string());
        for pr in &mut g.prs {
            if pr.node_id == node_id {
                pr.auto_merge = None;
            }
        }
        Ok(())
    }

    fn retarget_pr_base(
        &self,
        _owner: &str,
        _repo: &str,
        pr_number: u64,
        new_base: &str,
    ) -> Result<()> {
        let mut g = self.inner.lock().unwrap();
        g.retargeted.push((pr_number, new_base.to_string()));
        for pr in &mut g.prs {
            if pr.number == pr_number {
                pr.base_ref = new_base.to_string();
            }
        }
        Ok(())
    }
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .output()
        .expect("spawn git");
    assert!(
        out.status.success(),
        "git {:?} in {} failed:\n{}",
        args,
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn setup_repo(tmp: &TempDir, gate_cmd: &str) -> (std::path::PathBuf, std::path::PathBuf) {
    let bare = tmp.path().join("origin.git");
    let work = tmp.path().join("repo");
    fs::create_dir_all(&bare).unwrap();
    git(&bare, &["init", "--bare", "--initial-branch=main"]);
    git(
        tmp.path(),
        &["clone", bare.to_str().unwrap(), work.to_str().unwrap()],
    );
    git(&work, &["config", "user.name", "Bridge Test"]);
    git(&work, &["config", "user.email", "bridge@example.test"]);
    git(&work, &["config", "commit.gpgsign", "false"]);
    git(&bare, &["config", "user.name", "Origin"]);
    git(&bare, &["config", "user.email", "origin@example.test"]);

    let mq_toml = format!(
        r#"[queue]
target_branch = "main"
remote = "origin"
strategy = "merge"
auto_drain = false

[[gates]]
name = "verify"
run = "{gate_cmd}"
scope = "full"
"#
    );
    fs::write(work.join(".mq.toml"), mq_toml).unwrap();
    fs::write(work.join("base.txt"), "hello\n").unwrap();
    git(&work, &["add", ".mq.toml", "base.txt"]);
    git(&work, &["commit", "-m", "initial commit"]);
    git(&work, &["push", "-u", "origin", "main"]);
    (bare, work)
}

fn create_pr_commit(
    bare: &Path,
    work: &Path,
    pr_number: u64,
    base_ref: &str,
    file: &str,
    content: &str,
    msg: &str,
) -> String {
    let tmp_branch = format!("tmp-pr-{pr_number}");
    git(work, &["checkout", "-B", &tmp_branch, base_ref]);
    fs::write(work.join(file), content).unwrap();
    git(work, &["add", file]);
    git(work, &["commit", "-m", msg]);
    let sha = git(work, &["rev-parse", "HEAD"]);
    git(
        bare,
        &[
            "fetch",
            work.to_str().unwrap(),
            &format!("{sha}:refs/pull/{pr_number}/head"),
        ],
    );
    git(work, &["checkout", "main"]);
    git(work, &["branch", "-D", &tmp_branch]);
    sha
}

fn make_pr(
    number: u64,
    sha: &str,
    head_ref: &str,
    base_ref: &str,
    approved: bool,
    enabler: Option<(&str, AuthorPermission)>,
) -> PullRequest {
    PullRequest {
        number,
        node_id: format!("PR_node_{number}"),
        head_sha: sha.to_string(),
        head_ref: head_ref.to_string(),
        base_ref: base_ref.to_string(),
        is_fork: false,
        is_draft: false,
        review_decision: if approved {
            ReviewDecision::Approved
        } else {
            ReviewDecision::ReviewRequired
        },
        auto_merge: enabler.map(|(who, perm)| AutoMergeRequest {
            merge_method: "MERGE".into(),
            enabled_by: who.into(),
            enabled_by_permission: perm,
        }),
    }
}

#[test]
fn pure_reconcile_golden_invariant_stacking_and_fork_toctou() {
    let cfg = BridgeConfig {
        owner: "org".into(),
        repo: "app".into(),
        ..Default::default()
    };
    let mq_state = QueueState {
        repo_name: "app".into(),
        target_branch: "main".into(),
        target_sha: "base".into(),
        effective_batch_size: 4,
        items: vec![QueueItem {
            id: "pr-99-aaa".into(),
            slug: "pr-99".into(),
            sha: "sha99".into(),
            branch: "refs/mq/pr/99".into(),
            ref_name: "refs/mq/queue/pr-99-aaa".into(),
            priority: git_mq::core::state::Priority::Normal,
            after: vec![],
            submitted_at: 0,
            state: ItemState::Queued,
            landed_sha: None,
            finished_at: None,
            verify_secs: None,
            failure_summary: None,
            repro_cmd: None,
            submitted_by: None,
            session: None,
            base_sha: None,
            lease_id: None,
            task_id: None,
            title: None,
            impact: None,
            owner: None,
            owner_expires_at: None,
            owner_transfers: 0,
            group: None,
            origin_session: None,
            lease_generation: None,
            dispatch_until: None,
            replaced_by: None,
            author_family: None,
            author_model: None,
            traceparent: None,
        }],
        ..Default::default()
    };

    let mut tracked = BridgeState::default();
    tracked.prs.insert(
        99,
        TrackedPr {
            pr_number: 99,
            node_id: "N99".into(),
            head_sha: "sha99".into(),
            head_ref: "b99".into(),
            base_ref: "main".into(),
            item_id: Some("pr-99-aaa".into()),
            last_check_state: Some(CheckState::InProgress),
            last_check_sha: Some("sha99".into()),
        },
    );

    // 1. PR #10 has Read permission enabler -> must NOT enqueue (TOCTOU guard), stays Queued.
    let mut pr_untrusted = make_pr(10, "sha10", "fork-feat", "main", true, Some(("outsider", AuthorPermission::Read)));
    pr_untrusted.is_fork = true;
    // 2. PR #42 approved + Write enabler; PR #43 stacked on #42.
    let pr_parent = make_pr(42, "sha42", "feat-1", "main", true, Some(("alice", AuthorPermission::Write)));
    let pr_child = make_pr(43, "sha43", "feat-2", "feat-1", true, Some(("alice", AuthorPermission::Write)));
    // 3. PR #99 disabled auto-merge while Queued -> must cancel and revert check to Queued.
    let pr_cancelled = make_pr(99, "sha99", "b99", "main", true, None);

    let actions = decide_actions(
        &[pr_child, pr_untrusted, pr_parent, pr_cancelled],
        &mq_state,
        &HashMap::new(),
        &tracked,
        &cfg,
    );

    // Golden invariant: NO CheckState::Success for any open PR!
    for a in &actions {
        if let BridgeAction::PostCheck { update, .. } = a {
            assert_ne!(
                update.state,
                CheckState::Success,
                "open PR must never receive CheckState::Success"
            );
        }
    }

    assert!(actions.iter().any(|a| matches!(a, BridgeAction::CancelPr { pr_number: 99, .. })));
    assert!(!actions.iter().any(|a| matches!(a, BridgeAction::EnqueuePr { pr_number: 10, .. })));

    let enqueue_order: Vec<(u64, Option<u64>)> = actions
        .iter()
        .filter_map(|a| match a {
            BridgeAction::EnqueuePr {
                pr_number, after_pr, ..
            } => Some((*pr_number, *after_pr)),
            _ => None,
        })
        .collect();
    assert_eq!(enqueue_order, vec![(42, None), (43, Some(42))]);
}

#[test]
fn hmac_sha256_matches_rfc_vectors_and_rejects_tampering() {
    // RFC 4231 Test Case 2: Key = "Jefe", Data = "what do ya want for nothing?"
    let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
    let hex: String = mac.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(
        hex,
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );

    let header = format!("sha256={hex}");
    assert!(verify_github_signature(b"Jefe", b"what do ya want for nothing?", &header));
    assert!(!verify_github_signature(b"Jefe", b"tampered", &header));
    assert!(!verify_github_signature(b"Jefe", b"what do ya want for nothing?", &hex));
}

#[test]
fn end_to_end_pr_approve_automerge_lands_merge_commit_and_retargets_child() {
    let tmp = TempDir::new().unwrap();
    let (bare, work) = setup_repo(&tmp, "true");
    let main_before = git(&work, &["rev-parse", "main"]);
    let sha42 = create_pr_commit(&bare, &work, 42, "main", "a.txt", "pr 42\n", "feat: pr 42");
    let sha43 = create_pr_commit(&bare, &work, 43, &sha42, "b.txt", "pr 43\n", "feat: pr 43");

    let client = MockGitHubClient::default();
    let cfg = BridgeConfig {
        owner: "org".into(),
        repo: "app".into(),
        repo_path: work.clone(),
        ..Default::default()
    };
    let bridge = Bridge::new(cfg, client.clone());

    // Pass 1: open unapproved PRs -> checks stay Queued (merge button stays locked).
    client.set_prs(vec![
        make_pr(42, &sha42, "feat/42", "main", false, None),
        make_pr(43, &sha43, "feat/43", "feat/42", false, None),
    ]);
    let rep1 = bridge.reconcile_once().unwrap();
    assert!(rep1.enqueued.is_empty());
    assert_eq!(rep1.checks_posted, 2);
    assert!(client
        .snapshot()
        .checks
        .iter()
        .all(|(_, _, u)| u.state == CheckState::Queued));

    // Pass 2: Approve + Enable auto-merge on #42 (leaving #43 waiting on approval).
    client.set_prs(vec![
        make_pr(42, &sha42, "feat/42", "main", true, Some(("alice", AuthorPermission::Write))),
        make_pr(43, &sha43, "feat/43", "feat/42", false, None),
    ]);
    let rep2 = bridge.reconcile_once().unwrap();
    assert_eq!(rep2.enqueued, vec![42]);

    // Drain git-mq: should land a `--no-ff` merge commit on origin/main whose 2nd parent == sha42.
    let repo = GitRepo::discover(&work).unwrap();
    let paths = MqPaths::from_common_dir(repo.common_dir());
    let drain = drain_once(
        &repo,
        &paths,
        &DrainOptions {
            once: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(drain.landed.len(), 1);
    let main_after = git(&bare, &["rev-parse", "main"]);
    assert_ne!(main_after, main_before);
    let p1 = git(&bare, &["rev-parse", &format!("{main_after}^1")]);
    let p2 = git(&bare, &["rev-parse", &format!("{main_after}^2")]);
    assert_eq!(p1, main_before);
    assert_eq!(p2, sha42, "exact PR head must be parent 2 so GitHub marks PR Merged");

    // Pass 3: PR #42 was closed/merged on GitHub; PR #43 remains open stacked on feat/42.
    client.set_prs(vec![make_pr(43, &sha43, "feat/43", "feat/42", false, None)]);
    let rep3 = bridge.reconcile_once().unwrap();
    assert_eq!(rep3.bases_retargeted, vec![43]);
    let snap = client.snapshot();
    assert!(snap.checks.iter().any(|(_, sha, u)| sha == &sha42 && u.state == CheckState::Success));
    assert_eq!(snap.retargeted, vec![(43, "main".to_string())]);
}

#[test]
fn end_to_end_quarantine_posts_card_and_disables_automerge() {
    let tmp = TempDir::new().unwrap();
    let (bare, work) = setup_repo(&tmp, "test ! -f broken.txt");
    let sha44 = create_pr_commit(
        &bare,
        &work,
        44,
        "main",
        "broken.txt",
        "oops\n",
        "feat: broken pr",
    );

    let client = MockGitHubClient::default();
    client.set_prs(vec![make_pr(
        44,
        &sha44,
        "feat/44",
        "main",
        true,
        Some(("alice", AuthorPermission::Maintain)),
    )]);
    let cfg = BridgeConfig {
        owner: "org".into(),
        repo: "app".into(),
        repo_path: work.clone(),
        ..Default::default()
    };
    let bridge = Bridge::new(cfg, client.clone());
    assert_eq!(bridge.reconcile_once().unwrap().enqueued, vec![44]);

    let repo = GitRepo::discover(&work).unwrap();
    let paths = MqPaths::from_common_dir(repo.common_dir());
    let drain = drain_once(
        &repo,
        &paths,
        &DrainOptions {
            once: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(drain.quarantined.len(), 1);

    let rep = bridge.reconcile_once().unwrap();
    assert_eq!(rep.failure_cards_posted, 1);
    assert_eq!(rep.auto_merges_disabled, vec![44]);
    let snap = client.snapshot();
    assert!(snap.checks.iter().any(|(_, sha, u)| sha == &sha44 && u.state == CheckState::Failure));
    assert_eq!(snap.disabled_auto_merge, vec!["PR_node_44"]);
    assert_eq!(snap.comments.len(), 1);
    assert!(snap.comments[0].1.contains(STICKY_COMMENT_MARKER));
    assert!(snap.comments[0].1.contains("pr-44"));
}

#[test]
fn end_to_end_disable_automerge_cancels_queued_pr_never_green() {
    let tmp = TempDir::new().unwrap();
    let (bare, work) = setup_repo(&tmp, "true");
    let sha45 = create_pr_commit(&bare, &work, 45, "main", "ok.txt", "hi\n", "feat: pr 45");

    let client = MockGitHubClient::default();
    let cfg = BridgeConfig {
        owner: "org".into(),
        repo: "app".into(),
        repo_path: work.clone(),
        ..Default::default()
    };
    let bridge = Bridge::new(cfg, client.clone());

    client.set_prs(vec![make_pr(
        45,
        &sha45,
        "feat/45",
        "main",
        true,
        Some(("alice", AuthorPermission::Admin)),
    )]);
    assert_eq!(bridge.reconcile_once().unwrap().enqueued, vec![45]);

    // Author disables auto-merge before drain runs.
    client.set_prs(vec![make_pr(45, &sha45, "feat/45", "main", true, None)]);
    let rep = bridge.reconcile_once().unwrap();
    assert_eq!(rep.cancelled, vec![45]);

    let checks = client.snapshot().checks;
    assert!(!checks.iter().any(|(_, _, u)| u.state == CheckState::Success));
    assert_eq!(checks.last().unwrap().2.state, CheckState::Queued);
}

#[test]
fn webhook_server_verifies_hmac_and_triggers_reconcile() {
    let tmp = TempDir::new().unwrap();
    let (bare, work) = setup_repo(&tmp, "true");
    let sha50 = create_pr_commit(&bare, &work, 50, "main", "w.txt", "ok\n", "feat: webhook pr");

    let client = MockGitHubClient::default();
    client.set_prs(vec![make_pr(
        50,
        &sha50,
        "feat/50",
        "main",
        true,
        Some(("alice", AuthorPermission::Write)),
    )]);

    let (listener, addr) = bind_webhook_listener("127.0.0.1:0").unwrap();
    let cfg = BridgeConfig {
        owner: "org".into(),
        repo: "app".into(),
        repo_path: work.clone(),
        fallback_poll_secs: 60,
        ..Default::default()
    };
    let bridge = Arc::new(Bridge::new(cfg, client.clone()));
    let stop = Arc::new(AtomicBool::new(false));
    let secret = b"top-secret".to_vec();

    let srv_bridge = Arc::clone(&bridge);
    let srv_stop = Arc::clone(&stop);
    let srv_secret = Some(secret.clone());
    let handle = std::thread::spawn(move || {
        serve_webhooks(listener, srv_bridge, srv_secret, srv_stop).unwrap();
    });

    // Wait briefly for initial startup reconcile.
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(3) {
        if !client.snapshot().checks.is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // 1. Bad signature -> 401 Unauthorized.
    let body = br#"{"action":"synchronize"}"#;
    let mut bad = TcpStream::connect(addr).unwrap();
    let req_bad = format!(
        "POST /webhook HTTP/1.1\r\nHost: localhost\r\nX-GitHub-Event: pull_request\r\nX-Hub-Signature-256: sha256={}\r\nContent-Length: {}\r\n\r\n",
        "0".repeat(64),
        body.len()
    );
    bad.write_all(req_bad.as_bytes()).unwrap();
    bad.write_all(body).unwrap();
    let mut resp_bad = String::new();
    bad.read_to_string(&mut resp_bad).unwrap();
    assert!(resp_bad.starts_with("HTTP/1.1 401"), "{resp_bad}");

    // 2. Push a new PR #51 and trigger with valid HMAC-SHA256 webhook -> 200 OK & reconciles #51.
    let sha51 = create_pr_commit(&bare, &work, 51, "main", "w2.txt", "ok\n", "feat: webhook pr 51");
    client.set_prs(vec![make_pr(
        51,
        &sha51,
        "feat/51",
        "main",
        true,
        Some(("alice", AuthorPermission::Write)),
    )]);

    let mac = hmac_sha256(&secret, body);
    let hex: String = mac.iter().map(|b| format!("{b:02x}")).collect();
    let mut ok = TcpStream::connect(addr).unwrap();
    let req_ok = format!(
        "POST /webhook HTTP/1.1\r\nHost: localhost\r\nX-GitHub-Event: pull_request\r\nX-Hub-Signature-256: sha256={hex}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    ok.write_all(req_ok.as_bytes()).unwrap();
    ok.write_all(body).unwrap();
    let mut resp_ok = String::new();
    ok.read_to_string(&mut resp_ok).unwrap();
    assert!(resp_ok.starts_with("HTTP/1.1 200"), "{resp_ok}");

    let wait = Instant::now();
    let mut saw_51 = false;
    while wait.elapsed() < Duration::from_secs(3) {
        if client.snapshot().checks.iter().any(|(_, sha, _)| sha == &sha51) {
            saw_51 = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    stop.store(true, Ordering::Relaxed);
    handle.join().unwrap();
    assert!(saw_51, "webhook delivery must trigger reconcile_once immediately");
}
