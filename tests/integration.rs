use serde_json::Value;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use tempfile::TempDir;

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_git-mq"))
}

/// Hermetic `git-mq` invocation: never inherit the caller's agent identity (e.g. when the
/// suite itself runs as a merge-queue gate under `MQ_OWNER`), which would make test items owned.
fn bin_cmd() -> Command {
    let mut c = Command::new(bin());
    c.env_remove("MQ_OWNER").env_remove("MQ_SESSION");
    c
}

struct TestRepo {
    _tmp: TempDir,
    bare: PathBuf,
    work: PathBuf,
}

impl TestRepo {
    fn new(mq_toml: &str) -> Self {
        let tmp = TempDir::new().expect("tempdir");
        let bare = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        fs::create_dir_all(&bare).unwrap();
        git(&bare, &["init", "--bare", "-b", "main"]);
        git(tmp.path(), &["clone", bare.to_str().unwrap(), work.to_str().unwrap()]);
        git(&work, &["config", "user.name", "Test Bot"]);
        git(&work, &["config", "user.email", "bot@example.com"]);
        git(&work, &["config", "commit.gpgsign", "false"]);
        fs::write(work.join(".mq.toml"), mq_toml).unwrap();
        fs::write(work.join("shared.txt"), "base\n").unwrap();
        git(&work, &["add", "."]);
        git(&work, &["commit", "-m", "initial commit"]);
        git(&work, &["push", "-u", "origin", "main"]);
        git(&bare, &["symbolic-ref", "HEAD", "refs/heads/main"]);
        Self { _tmp: tmp, bare, work }
    }

    fn commit_branch(&self, branch: &str, files: &[(&str, &str)]) -> String {
        git(&self.work, &["checkout", "-B", branch, "origin/main"]);
        for (rel, content) in files {
            let p = self.work.join(rel);
            if let Some(parent) = p.parent() {
                fs::create_dir_all(parent).unwrap();
            }
            fs::write(p, content).unwrap();
        }
        git(&self.work, &["add", "."]);
        git(&self.work, &["commit", "-m", &format!("commit on {branch}")]);
        let sha = git(&self.work, &["rev-parse", "HEAD"]);
        git(&self.work, &["checkout", "main"]);
        sha
    }

    fn mq(&self, args: &[&str]) -> (i32, String, String) {
        let out = bin_cmd()
            .current_dir(&self.work)
            .args(args)
            .output()
            .expect("spawn git-mq");
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    }

    fn mq_json(&self, args: &[&str]) -> Value {
        let (code, stdout, stderr) = self.mq(args);
        assert_eq!(code, 0, "git-mq {args:?} failed:\nstdout={stdout}\nstderr={stderr}");
        serde_json::from_str(&stdout)
            .unwrap_or_else(|e| panic!("invalid json for {args:?}: {e}\nstdout={stdout}"))
    }

    fn submit(&self, branch: &str, name: &str, extra: &[&str]) -> String {
        let mut args = vec!["submit", "--branch", branch, "--name", name];
        args.extend_from_slice(extra);
        let v = self.mq_json(&args);
        v["id"].as_str().unwrap().to_string()
    }

    fn origin_files(&self) -> Vec<String> {
        let out = git(&self.bare, &["ls-tree", "-r", "--name-only", "refs/heads/main"]);
        out.lines().map(ToOwned::to_owned).collect()
    }

    fn origin_refs(&self, prefix: &str) -> Vec<String> {
        let out = git(&self.bare, &["for-each-ref", "--format=%(refname)", prefix]);
        out.lines().filter(|l| !l.is_empty()).map(ToOwned::to_owned).collect()
    }
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .env("PATH", path_with_test_bin())
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed in {}: {}",
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn admission_brake_is_shared_across_worktrees() {
    let repo = TestRepo::new("[worktrees]\npool_size = 0\nallow_overflow = false\n");
    assert_eq!(repo.mq_json(&["--json", "brake", "status"])["level"], "green");
    for level in ["red", "incident"] {
        let set = repo.mq_json(&["brake", "set", level, "--reason", "errors"]);
        assert_eq!(set["level"], level);
        assert_eq!(set["reason"], "errors");
        assert_eq!(repo.mq_json(&["brake", "status", "--json"]), set);
        let (code, out, _) = repo.mq(&["--json", "wt", "new", "feature"]);
        assert_eq!(code, 1);
        let denied: Value = serde_json::from_str(&out).unwrap();
        assert!(denied["next_action"].as_str().unwrap().contains("--kind repair"));
        assert!(!repo.work.join(".worktrees/feature").exists());
    }
    let repair = repo.mq_json(&["wt", "new", "fix", "--kind", "repair"]);
    let out = bin_cmd()
        .current_dir(repair["lease"]["path"].as_str().unwrap())
        .args(["brake", "set", "amber"])
        .output().unwrap();
    assert!(out.status.success());
    let status = repo.mq_json(&["brake", "status"]);
    assert_eq!(status["level"], "amber");
    assert!(status["reason"].is_null());
    repo.mq_json(&["wt", "new", "feature", "--kind", "feature"]);
}

#[test]
fn review_gate_checks_persisted_authors_before_landing() {
    let repo = TestRepo::new(r#"
[queue]
auto_drain = false
[[gates]]
name = "review"
require_distinct_family = true
run = '''
test "$MQ_AUTHOR_MODEL" = "model one" || exit 1
test "$MQ_AUTHOR_FAMILY" = "openai" || exit 2
printf '{"reviewer_family":"%s"}' "$(cat reviewer)" > "$MQ_SUMMARY_JSON"
'''
"#);
    assert_ne!(repo.mq(&["submit", "--author-family", "unknown"]).0, 0);
    let flags = ["--author-family", "openai", "--author-model", "model one"];
    repo.commit_branch("same", &[("reviewer", "openai")]);
    let bad = repo.submit("same", "same", &flags);
    let status = repo.mq_json(&["status"]);
    assert_eq!(status["items"][0]["author_family"], "openai");
    assert_eq!(status["items"][0]["author_model"], "model one");
    assert_eq!(repo.mq_json(&["drain", "--once"])["quarantined"][0], bad);
    let card = repo.mq_json(&["failures", "--latest"]);
    assert!(card["summary"].as_str().unwrap().contains("reviewer_family"));
    assert!(!repo.origin_files().contains(&"reviewer".into()));

    repo.commit_branch("other", &[("reviewer", "anthropic")]);
    let good = repo.submit("other", "other", &["--replaces", &bad]);
    assert_eq!(repo.mq_json(&["drain", "--once"])["landed"][0], good);
}

#[test]
fn replacements_override_author_fields_independently() {
    let repo = TestRepo::new("[queue]\nauto_drain = false\n");
    repo.commit_branch("change", &[("file", "ok")]);
    let first = repo.submit("change", "a", &["--author-family", "google", "--author-model", "one"]);
    let second = repo.submit("change", "b", &["--replaces", &first, "--author-model", "two"]);
    let item = &repo.mq_json(&["status"])["items"][0];
    assert_eq!(item["author_family"], "google");
    assert_eq!(item["author_model"], "two");
    repo.submit("change", "c", &["--replaces", &second, "--author-family", "openai"]);
    let item = &repo.mq_json(&["status"])["items"][0];
    assert_eq!(item["author_family"], "openai");
    assert_eq!(item["author_model"], "two");
}

#[test]
fn remote_review_requires_author_and_preserves_commit_and_model() {
    for (author, rejection) in [
        (None, Some("author_family")),
        (Some("openai"), Some("reviewer_family")),
        (Some("google"), None),
    ] {
        let mut repo = TestRepo::new(r#"
[queue]
auto_drain = false
queue_sync = "remote"
[[gates]]
name = "review"
require_distinct_family = true
run = '''
printf '{"reviewer_family":"openai"}' > "$MQ_SUMMARY_JSON"
'''
"#);
        let sha = repo.commit_branch("change", &[("change", "ok")]);
        let mut flags = Vec::new();
        if let Some(family) = author {
            flags.extend(["--author-family", family, "--author-model", "model one"]);
        }
        let id = repo.submit("change", "change", &flags);

        // Only the remote queue ref crosses the clone boundary.
        repo.work = repo._tmp.path().join("drainer");
        git(repo._tmp.path(), &["clone", repo.bare.to_str().unwrap(), "drainer"]);
        git(&repo.work, &["config", "user.name", "Drainer"]);
        git(&repo.work, &["config", "user.email", "drainer@example.com"]);
        git(&repo.work, &["config", "commit.gpgsign", "false"]);
        let report = repo.mq_json(&["drain", "--once"]);
        if let Some(reason) = rejection {
            assert_eq!(report["quarantined"][0], id, "{report}");
            let card = repo.mq_json(&["failures", "--latest"]);
            assert!(card["summary"].as_str().unwrap().contains(reason), "{card}");
            assert!(!repo.origin_files().contains(&"change".into()));
        } else {
            assert_eq!(report["landed"][0], id, "{report}");
            assert!(repo.origin_files().contains(&"change".into()));
        }
        let item = &repo.mq_json(&["status"])["items"][0];
        assert_eq!(item["sha"], sha);
        assert_eq!(item["author_family"].as_str(), author);
        assert_eq!(item["author_model"].as_str(), author.map(|_| "model one"));
        assert!(repo.origin_refs("refs/mq/queue/").is_empty());
    }
}

#[test]
fn fixer_creates_locked_repair_under_red_brake() {
    let repo = TestRepo::new(r#"
[queue]
auto_drain = false
[worktrees]
require_locks = true
[[gates]]
name = "broken"
run = "exit 1"
[fixer]
command = "test -f .git"
"#);
    repo.commit_branch("broken", &[("bad", "x")]);
    let id = repo.submit("broken", "broken", &[]);
    assert_eq!(repo.mq_json(&["drain", "--once"])["quarantined"][0], id);
    assert!(repo.mq_json(&["wt", "dag"])["nodes"].as_array().unwrap().is_empty());
    repo.mq_json(&["brake", "set", "red"]);
    let fix = repo.mq_json(&["fix", "--item", &id]);
    assert_eq!(fix["status"], "completed", "{fix}");
    let dag = repo.mq_json(&["wt", "dag"]);
    assert_eq!(dag["nodes"][0]["path"], fix["worktree"]);
    assert_eq!(dag["nodes"][0]["locks"][0], format!("fix:{id}"));
}

#[test]
fn strict_pool_rejects_adoption_outside_slots() {
    let repo = TestRepo::new("[worktrees]\npool_size = 1\nallow_overflow = false\n");
    repo.mq_json(&["wt", "new", "occupied"]);
    let extra = repo._tmp.path().join("extra");
    let path = extra.to_str().unwrap();
    git(&repo.work, &["worktree", "add", "--detach", path, "main"]);
    let (code, out, err) = repo.mq(&["wt", "adopt", path]);
    assert_ne!(code, 0, "{out}");
    assert!(format!("{out}{err}").contains("allow_overflow"));
    fs::write(extra.join("unsaved"), "preserve").unwrap();
    backdate_worktree_git_files(&extra, 600);
    let scan = repo.mq_json(&["wt", "adopt", "--scan"]);
    assert!(scan["adopted_claimable"].as_array().unwrap().is_empty());
    assert_eq!(fs::read_to_string(extra.join("unsaved")).unwrap(), "preserve");
    assert_eq!(repo.mq_json(&["wt", "dag"])["nodes"].as_array().unwrap().len(), 1);
}

#[test]
fn t1_speculative_4_branch_batch_lands_in_one_verify_run() {
    let tmp = TempDir::new().unwrap();
    let counter = tmp.path().join("verify_count");
    let cfg = format!(
        r#"
[queue]
queue_sync = "remote"
batch_size = 4

[[gates]]
name = "verify"
run = "n=$(cat '{c}' 2>/dev/null || echo 0); echo $((n+1)) > '{c}'"
"#,
        c = counter.display()
    );
    let repo = TestRepo::new(&cfg);

    for i in 1..=4 {
        let br = format!("feat-{i}");
        repo.commit_branch(&br, &[(&format!("f{i}.txt"), "ok\n")]);
        repo.submit(&br, &br, &[]);
    }
    assert_eq!(repo.origin_refs("refs/mq/queue/").len(), 4);

    let rep = repo.mq_json(&["drain", "--once"]);
    assert_eq!(rep["landed"].as_array().unwrap().len(), 4);
    assert_eq!(rep["quarantined"].as_array().unwrap().len(), 0);
    assert_eq!(rep["verify_calls"].as_u64().unwrap(), 1);

    let count: usize = fs::read_to_string(&counter).unwrap().trim().parse().unwrap();
    assert_eq!(count, 1, "all 4 branches must land in exactly 1 verify run");
    assert!(repo.origin_refs("refs/mq/queue/").is_empty(), "queue refs atomically deleted");

    let files = repo.origin_files();
    for i in 1..=4 {
        assert!(files.contains(&format!("f{i}.txt")));
    }
}

#[test]
fn t2_bisect_4_branch_batch_quarantines_only_poison_with_bounded_failure_json() {
    let cfg = r#"
[queue]
queue_sync = "remote"
batch_size = 4

[[gates]]
name = "check"
run = "test ! -f poison.txt"
"#;
    let repo = TestRepo::new(cfg);

    repo.commit_branch("g1", &[("g1.txt", "ok\n")]);
    repo.commit_branch("g2", &[("g2.txt", "ok\n")]);
    repo.commit_branch("bad", &[("poison.txt", "boom\n")]);
    repo.commit_branch("g4", &[("g4.txt", "ok\n")]);

    let _id1 = repo.submit("g1", "g1", &[]);
    let _id2 = repo.submit("g2", "g2", &[]);
    let bad_id = repo.submit("bad", "bad", &[]);
    let _id4 = repo.submit("g4", "g4", &[]);

    let rep = repo.mq_json(&["drain", "--once"]);
    assert_eq!(rep["landed"].as_array().unwrap().len(), 3);
    assert_eq!(rep["quarantined"].as_array().unwrap(), &vec![Value::String(bad_id.clone())]);

    let files = repo.origin_files();
    assert!(files.contains(&"g1.txt".to_string()));
    assert!(files.contains(&"g2.txt".to_string()));
    assert!(files.contains(&"g4.txt".to_string()));
    assert!(!files.contains(&"poison.txt".to_string()));

    let (code, stdout, _) = repo.mq(&["failures", "--latest"]);
    assert_eq!(code, 0);
    assert!(stdout.trim().len() <= 2048, "failure.json must be <= 2048 bytes");
    let card: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(card["schema_version"], 1);
    assert_eq!(card["item_id"], bad_id);
    assert!(!card["retry_command"].as_str().unwrap().is_empty());
    assert!(!repo.origin_refs("refs/mq/failed/").is_empty());
}

#[test]
fn t3_semantic_conflict_lands_left_quarantines_right_target_green() {
    // Non-monotonic oracle: A passes alone, B passes alone, A+B fails together!
    let cfg = r#"
[queue]
queue_sync = "remote"
batch_size = 4

[[gates]]
name = "compat"
run = "if [ -f a.txt ] && [ -f b.txt ]; then echo 'semantic conflict A+B'; exit 1; fi"
"#;
    let repo = TestRepo::new(cfg);

    repo.commit_branch("br-a", &[("a.txt", "A\n")]);
    repo.commit_branch("br-b", &[("b.txt", "B\n")]);
    let id_a = repo.submit("br-a", "a", &[]);
    let id_b = repo.submit("br-b", "b", &[]);

    let rep = repo.mq_json(&["drain", "--once"]);
    assert_eq!(rep["landed"].as_array().unwrap(), &vec![Value::String(id_a)]);
    assert_eq!(rep["quarantined"].as_array().unwrap(), &vec![Value::String(id_b)]);

    let files = repo.origin_files();
    assert!(files.contains(&"a.txt".to_string()));
    assert!(!files.contains(&"b.txt".to_string()), "target must remain green");
}

#[test]
fn t4_rebase_conflict_quarantines_culprit_lands_siblings() {
    let cfg = r#"
[queue]
queue_sync = "remote"
batch_size = 4

[[gates]]
name = "ok"
run = "true"
"#;
    let repo = TestRepo::new(cfg);

    repo.commit_branch("c1", &[("shared.txt", "from-c1\n")]);
    repo.commit_branch("c2", &[("shared.txt", "from-c2\n")]);
    repo.commit_branch("clean", &[("clean.txt", "ok\n")]);

    let id1 = repo.submit("c1", "c1", &[]);
    let id2 = repo.submit("c2", "c2", &[]);
    let id3 = repo.submit("clean", "clean", &[]);

    let rep = repo.mq_json(&["drain", "--once"]);
    let landed: Vec<&str> = rep["landed"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
    let quar: Vec<&str> = rep["quarantined"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
    assert!(landed.contains(&id1.as_str()));
    assert!(landed.contains(&id3.as_str()));
    assert_eq!(quar, vec![id2.as_str()]);

    let card = repo.mq_json(&["failures", "--latest"]);
    assert_eq!(card["reason"], "rebase_conflict");
}

#[test]
fn t5_concurrent_external_push_recovers_via_force_with_lease() {
    let tmp = TempDir::new().unwrap();
    let marker = tmp.path().join("pushed_once");
    let ext_clone = tmp.path().join("ext");

    // Placeholder config; we'll update once bare repo path is known.
    let repo = TestRepo::new("[queue]\nbatch_size = 4\n");

    git(
        tmp.path(),
        &["clone", repo.bare.to_str().unwrap(), ext_clone.to_str().unwrap()],
    );
    git(&ext_clone, &["config", "user.name", "External Human"]);
    git(&ext_clone, &["config", "commit.gpgsign", "false"]);
    git(&ext_clone, &["config", "user.email", "human@example.com"]);

    let race_script = tmp.path().join("race_verify.sh");
    fs::write(
        &race_script,
        format!(
            "#!/bin/sh\nset -e\nif [ ! -f '{m}' ]; then\n  touch '{m}'\n  cd '{e}'\n  echo external > external.txt\n  git add external.txt\n  git commit -m 'external push'\n  git push origin main\nfi\n",
            m = marker.display(),
            e = ext_clone.display()
        ),
    )
    .unwrap();

    // Commit the trusted `.mq.toml` pointing to `race_script` onto main & push.
    git(&repo.work, &["checkout", "main"]);
    fs::write(
        repo.work.join(".mq.toml"),
        format!(
            "[queue]\nbatch_size = 4\n\n[[gates]]\nname = \"race\"\nrun = \"sh '{}'\"\n",
            race_script.display()
        ),
    )
    .unwrap();
    git(&repo.work, &["add", ".mq.toml"]);
    git(&repo.work, &["commit", "-m", "add race gate"]);
    git(&repo.work, &["push", "origin", "main"]);
    git(&ext_clone, &["pull", "--ff-only", "origin", "main"]);

    repo.commit_branch("queued-feat", &[("queued.txt", "hello\n")]);
    let id = repo.submit("queued-feat", "queued-feat", &[]);

    let rep = repo.mq_json(&["drain", "--once"]);
    assert_eq!(rep["landed"].as_array().unwrap(), &vec![Value::String(id)]);
    assert!(rep["quarantined"].as_array().unwrap().is_empty());

    let files = repo.origin_files();
    assert!(files.contains(&"external.txt".to_string()), "external commit preserved");
    assert!(files.contains(&"queued.txt".to_string()), "queued commit landed cleanly");
}

#[test]
fn t6_trusted_config_blocks_candidate_gate_bypass() {
    let cfg = r#"
[queue]
queue_sync = "remote"
batch_size = 4

[[gates]]
name = "policy"
run = "test ! -f forbidden.txt"
"#;
    let repo = TestRepo::new(cfg);

    // Malicious candidate tries to overwrite `.mq.toml` with `run = "true"`!
    let evil_toml = "[queue]\nbatch_size = 4\n\n[[gates]]\nname = \"policy\"\nrun = \"true\"\n";
    repo.commit_branch(
        "evil",
        &[("forbidden.txt", "sneaky\n"), (".mq.toml", evil_toml)],
    );
    let evil_id = repo.submit("evil", "evil", &[]);

    let rep = repo.mq_json(&["drain", "--once"]);
    assert!(rep["landed"].as_array().unwrap().is_empty());
    assert_eq!(rep["quarantined"].as_array().unwrap(), &vec![Value::String(evil_id)]);
    assert!(!repo.origin_files().contains(&"forbidden.txt".to_string()));
}

#[test]
fn t7_transient_exit_code_retries_and_passes() {
    let tmp = TempDir::new().unwrap();
    let counter = tmp.path().join("attempts");
    let script = tmp.path().join("flaky.sh");
    fs::write(
        &script,
        format!(
            "#!/bin/sh\nn=$(cat '{c}' 2>/dev/null || echo 0)\nn=$((n+1))\necho $n > '{c}'\nif [ $n -eq 1 ]; then exit 75; fi\nif [ $n -eq 2 ]; then exit 34; fi\nexit 0\n",
            c = counter.display()
        ),
    )
    .unwrap();

    let cfg = format!(
        r#"
[queue]
queue_sync = "remote"
batch_size = 4

[[gates]]
name = "flaky"
run = "sh '{}'"
retry_exit_codes = [34, 75]
max_retries = 2
"#,
        script.display()
    );
    let repo = TestRepo::new(&cfg);
    repo.commit_branch("f1", &[("ok.txt", "1\n")]);
    let id = repo.submit("f1", "f1", &[]);

    let rep = repo.mq_json(&["drain", "--once"]);
    assert_eq!(rep["landed"].as_array().unwrap(), &vec![Value::String(id)]);
    assert!(rep["quarantined"].as_array().unwrap().is_empty());
    assert_eq!(fs::read_to_string(&counter).unwrap().trim(), "3");
}

#[test]
fn t8_dag_two_stage_gates_and_path_scoped_skip() {
    let tmp = TempDir::new().unwrap();
    let slow_marker = tmp.path().join("slow_ran");
    let src_marker = tmp.path().join("src_gate_ran");

    let cfg = format!(
        r#"
[queue]
queue_sync = "remote"
batch_size = 4

[[gates]]
name = "fast"
run = "test ! -f fail_fast.txt"

[[gates]]
name = "slow"
run = "touch '{slow}'"
needs = ["fast"]
paths = ["src/**"]

[[gates]]
name = "src-only"
run = "touch '{src}'"
paths = ["src/**"]
"#,
        slow = slow_marker.display(),
        src = src_marker.display()
    );
    let repo = TestRepo::new(&cfg);

    // 1. Failing `fast` gate must prevent `slow` (needs=["fast"]) from running!
    repo.commit_branch("fail-fast", &[("fail_fast.txt", "x\n"), ("src/a.rs", "fn a(){}\n")]);
    let bad_id = repo.submit("fail-fast", "fail-fast", &[]);
    let rep1 = repo.mq_json(&["drain", "--once"]);
    assert_eq!(rep1["quarantined"].as_array().unwrap(), &vec![Value::String(bad_id)]);
    assert!(!slow_marker.exists(), "slow gate must not run when fast gate fails");

    // 2. Docs-only change must skip `src/**` gates and still land!
    let _ = fs::remove_file(&src_marker);
    repo.commit_branch("docs-only", &[("README.md", "hello\n")]);
    let docs_id = repo.submit("docs-only", "docs-only", &[]);
    let rep2 = repo.mq_json(&["drain", "--once"]);
    assert_eq!(rep2["landed"].as_array().unwrap(), &vec![Value::String(docs_id)]);
    assert!(!slow_marker.exists(), "slow gate skipped for docs-only change");
    assert!(!src_marker.exists(), "src-only gate skipped for docs-only change");
}

#[test]
fn t9_priority_after_ordering_and_child_holds_behind_owned_failure() {
    let cfg = r#"
[queue]
batch_size = 1
adaptive_batch = false

[[gates]]
name = "check"
run = "test ! -f bad_parent.txt"
"#;
    let repo = TestRepo::new(cfg);

    repo.commit_branch("low-br", &[("low.txt", "1\n")]);
    repo.commit_branch("high-br", &[("high.txt", "1\n")]);
    repo.commit_branch("parent-bad", &[("bad_parent.txt", "1\n")]);
    repo.commit_branch("child-after-bad", &[("child.txt", "1\n")]);

    let low_id = repo.submit("low-br", "low", &["--priority", "low"]);
    let high_id = repo.submit("high-br", "high", &["--priority", "high"]);

    // With batch_size = 1, High priority must land before Low priority.
    let rep1 = repo.mq_json(&["drain", "--once"]);
    assert_eq!(rep1["landed"].as_array().unwrap(), &vec![Value::String(high_id)]);
    let rep2 = repo.mq_json(&["drain", "--once"]);
    assert_eq!(rep2["landed"].as_array().unwrap(), &vec![Value::String(low_id)]);

    // --after a failing parent: the child HOLDS (stays queued, blocked), it is never dep_failed.
    let p_id = repo.submit("parent-bad", "parent-bad", &["--priority", "high", "--owner", "alice"]);
    let c_id = repo.submit("child-after-bad", "child-after-bad", &["--after", &p_id]);

    let rep3 = repo.mq_json(&["drain", "--once"]);
    assert_eq!(rep3["quarantined"].as_array().unwrap(), &vec![Value::String(p_id.clone())]);
    let rep4 = repo.mq_json(&["drain", "--once"]);
    assert!(rep4["quarantined"].as_array().unwrap().is_empty(), "child must not be quarantined: {rep4}");
    assert!(rep4["landed"].as_array().unwrap().is_empty(), "child must not land without parent: {rep4}");

    let st = repo.mq_json(&["status"]);
    let child = st["items"].as_array().unwrap().iter().find(|i| i["id"] == c_id).unwrap();
    assert_eq!(child["state"]["state"], "queued");
    assert_eq!(st["blocked"][0]["item_id"], c_id);
    assert_eq!(st["blocked"][0]["blocked_by"], p_id);
    assert_eq!(st["blocked"][0]["owner"], "alice");

    // The parent's card names its accountable owner, the owner window, and who waits on it.
    let card = repo.mq_json(&["failures", "--id", &p_id]);
    let card = &card.as_array().unwrap()[0];
    assert_eq!(card["owner"], "alice");
    assert!(card["owner_expires_at"].as_u64().unwrap() > 0);
    assert_eq!(card["blocked"][0], c_id);
    assert!(card["next_action"].as_str().unwrap().contains("You own this failure"));
    let none = repo.mq_json(&["failures", "--id", &c_id]);
    assert!(none.as_array().unwrap().is_empty(), "held child has no failure card: {none}");
}

#[test]
fn t10_retry_cancel_pause_resume_watch_stats_and_mcp_smoke() {
    let tmp = TempDir::new().unwrap();
    let gate_flag = tmp.path().join("allow_pass");
    let cfg = format!(
        r#"
[queue]
queue_sync = "remote"
batch_size = 4

[[gates]]
name = "flag"
run = "test -f '{}'"
"#,
        gate_flag.display()
    );
    let repo = TestRepo::new(&cfg);

    repo.commit_branch("b1", &[("b1.txt", "1\n")]);
    repo.commit_branch("b2", &[("b2.txt", "2\n")]);
    let id1 = repo.submit("b1", "b1", &[]);
    let id2 = repo.submit("b2", "b2", &[]);

    // Pause blocks drain.
    let p = repo.mq_json(&["pause"]);
    assert_eq!(p["paused"], true);
    let dr_paused = repo.mq_json(&["drain", "--once"]);
    assert_eq!(dr_paused["paused"], true);
    assert!(dr_paused["landed"].as_array().unwrap().is_empty());

    // Cancel removes id2.
    let canc = repo.mq_json(&["cancel", &id2]);
    assert_eq!(canc["id"], id2);

    // Resume + drain -> id1 fails because gate_flag doesn't exist yet.
    repo.mq_json(&["resume"]);
    let dr_fail = repo.mq_json(&["drain", "--once"]);
    assert_eq!(dr_fail["quarantined"].as_array().unwrap(), &vec![Value::String(id1.clone())]);

    // Watch on quarantined item exits 1 and prints <=2 KB failure.json.
    let (wcode, wout, _) = repo.mq(&["watch", &id1]);
    assert_eq!(wcode, 1);
    assert!(wout.trim().len() <= 2048);

    // Fix gate condition, retry id1, drain, watch -> exits 0!
    fs::write(&gate_flag, "ok").unwrap();
    repo.mq_json(&["retry", &id1]);
    let dr_ok = repo.mq_json(&["drain", "--once"]);
    assert_eq!(dr_ok["landed"].as_array().unwrap(), &vec![Value::String(id1.clone())]);

    let (wcode2, _, _) = repo.mq(&["watch", &id1]);
    assert_eq!(wcode2, 0);

    // Stats & status check.
    let stats = repo.mq_json(&["stats"]);
    assert_eq!(stats["landed"], 1);
    assert!(stats["golden_signals"]["latency"]["verify_secs"]["p99_secs"].is_number());
    assert!(stats["history"]["batches"].as_u64().unwrap() >= 1);
    let status = repo.mq_json(&["status"]);
    assert!(status["next_action"].as_str().is_some());

    // MCP JSON-RPC 2.0 smoke test: initialize + tools/list + tools/call (mq_status).
    let mut child = bin_cmd()
        .current_dir(&repo.work)
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn git-mq mcp");
    {
        let stdin = child.stdin.as_mut().unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{}}}}"#).unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{{}}}}"#).unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{{"name":"mq_status","arguments":{{}}}}}}"#).unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let lines: Vec<Value> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0]["result"]["serverInfo"]["name"], "git-mq");
    let tools = lines[1]["result"]["tools"].as_array().unwrap();
    assert!(tools.iter().any(|t| t["name"] == "mq_submit"));
    assert!(tools.iter().any(|t| t["name"] == "mq_status"));
    let call_text = lines[2]["result"]["content"][0]["text"].as_str().unwrap();
    let status_val: Value = serde_json::from_str(call_text).unwrap();
    assert_eq!(status_val["counts"]["landed"], 1);
}

#[test]
fn t11_status_behind_target_and_sync_worktree() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );
    // Branch A lands onto origin/main.
    f.commit_branch("feat-a", &[("a.txt", "from-a\n")]);
    let _ = f.mq_json(&["submit", "--branch", "feat-a", "--name", "feat-a"]);
    let _ = f.mq_json(&["drain", "--once", "--push"]);

    // Create a linked worktree starting at the pre-land base commit (1 commit behind origin/main).
    let wt_dir = f._tmp.path().join("agent-wt");
    let wt_str = wt_dir.to_str().unwrap();
    let orig_base = git(&f.work, &["rev-parse", "origin/main~1"]);
    git(&f.work, &["worktree", "add", "-b", "feat-b", wt_str, orig_base.trim()]);
    fs::write(wt_dir.join("b.txt"), "from-b\n").unwrap();
    git(&wt_dir, &["add", "b.txt"]);
    git(&wt_dir, &["commit", "-m", "feat-b"]);

    // Status inside the linked worktree reports behind_target == 1 and recommends `git mq sync`.
    let out = bin_cmd()
        .current_dir(&wt_dir)
        .args(["--json", "status"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let st: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(st["behind_target"], 1);
    assert!(st["next_action"].as_str().unwrap_or("").contains("git mq sync"));

    // Sync rebases the clean linked worktree onto origin/main and brings behind_target to 0.
    let sync_out = bin_cmd()
        .current_dir(&wt_dir)
        .args(["--json", "sync"])
        .output()
        .unwrap();
    assert!(sync_out.status.success());
    let sync_val: Value = serde_json::from_slice(&sync_out.stdout).unwrap();
    assert_eq!(sync_val["status"], "synced");
    assert_eq!(sync_val["behind_before"], 1);
    assert!(wt_dir.join("a.txt").exists(), "landed file a.txt must now exist in synced worktree");
    assert!(wt_dir.join("b.txt").exists(), "local commit b.txt must be preserved");

    // Second sync is an instant up_to_date no-op.
    let noop = bin_cmd()
        .current_dir(&wt_dir)
        .args(["--json", "sync"])
        .output()
        .unwrap();
    assert!(noop.status.success());
    let noop_val: Value = serde_json::from_slice(&noop.stdout).unwrap();
    assert_eq!(noop_val["status"], "up_to_date");

    // Conflicting worktree reports conflict (exit 1) and aborts rebase cleanly.
    let wt_conflict = f._tmp.path().join("conflict-wt");
    git(
        &f.work,
        &["worktree", "add", "-b", "feat-c", wt_conflict.to_str().unwrap(), orig_base.trim()],
    );
    fs::write(wt_conflict.join("a.txt"), "conflicting-a\n").unwrap();
    git(&wt_conflict, &["add", "a.txt"]);
    git(&wt_conflict, &["commit", "-m", "conflict-a"]);
    let cf = bin_cmd()
        .current_dir(&wt_conflict)
        .args(["--json", "sync"])
        .output()
        .unwrap();
    assert_eq!(cf.status.code(), Some(1));
    let cf_val: Value = serde_json::from_slice(&cf.stdout).unwrap();
    assert_eq!(cf_val["status"], "conflict");
    assert!(cf_val["conflicted_files"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v.as_str() == Some("a.txt")));
}

#[test]
fn t12_atomic_claim_mutex_and_ttl_takeover() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "no-poison"
run = "test ! -f POISON"
"#,
    );
    f.commit_branch("bad-fix", &[("POISON", "boom\n")]);
    let sub = f.mq_json(&[
        "submit",
        "--branch",
        "bad-fix",
        "--name",
        "bad-fix",
        "--owner",
        "worker-alpha",
        "--session",
        "agy:sess-001",
    ]);
    let bad_id = sub["id"].as_str().unwrap().to_string();
    let _ = f.mq_json(&["drain", "--once", "--push"]);

    // The failure is OWNED by its submitter: `claim --next` never grabs it from a live owner.
    let (code, stdout, _) = f.mq(&["--json", "claim", "--next", "--owner", "agent-x"]);
    assert_eq!(code, 1, "owned failure must not be claimable via --next: {stdout}");
    let v: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(v["status"], "owned_by_submitter");

    // Spawn 6 concurrent OS threads racing an explicit hand-off claim of the failure.
    let work = f.work.clone();
    let handles: Vec<_> = (0..6)
        .map(|idx| {
            let dir = work.clone();
            let id = bad_id.clone();
            std::thread::spawn(move || {
                let owner = format!("agent-{idx}");
                let out = bin_cmd()
                    .current_dir(&dir)
                    .args(["--json", "claim", &id, "--owner", &owner, "--ttl", "1"])
                    .output()
                    .unwrap();
                let val: Value = serde_json::from_slice(&out.stdout).unwrap();
                (out.status.code().unwrap_or(-1), val)
            })
        })
        .collect();

    let results: Vec<(i32, Value)> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let winners: Vec<_> = results.iter().filter(|(code, v)| *code == 0 && v["status"] == "claimed").collect();
    let losers: Vec<_> = results.iter().filter(|(code, _)| *code == 1).collect();
    assert_eq!(winners.len(), 1, "exactly 1 concurrent agent must win CAS claim: {results:?}");
    assert_eq!(losers.len(), 5, "all 5 losing agents must exit 1: {results:?}");
    assert_eq!(winners[0].1["failure"]["item_id"], bad_id);
    assert_eq!(winners[0].1["failure"]["submitted_by"], "worker-alpha");
    assert_eq!(winners[0].1["failure"]["session"], "agy:sess-001");

    // The 1s claim lapses but the item's owner window is still open: an explicit hand-off works.
    std::thread::sleep(std::time::Duration::from_secs(2));
    let (code, stdout, stderr) = f.mq(&["--json", "claim", &bad_id, "--owner", "agent-takeover", "--ttl", "60"]);
    assert_eq!(code, 0, "hand-off within owner window must work: stdout={stdout} stderr={stderr}");
    let stolen: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(stolen["status"], "claimed");
    assert_eq!(stolen["lease"]["owner"], "agent-takeover");

    // Hand-offs are bounded (ClaimLease.tla MaxTransfers = 3): the 4th distinct hand-off is refused.
    std::thread::sleep(std::time::Duration::from_secs(1));
    let (code, stdout, _) = f.mq(&["--json", "claim", &bad_id, "--owner", "agent-takeover", "--ttl", "60"]);
    assert_eq!(code, 0, "same owner renews without counting a hand-off: {stdout}");
    let st = f.mq_json(&["status"]);
    let rec = st["items"].as_array().unwrap().iter().find(|i| i["id"] == bad_id).unwrap().clone();
    assert_eq!(rec["owner"], "agent-takeover");
    assert_eq!(rec["owner_transfers"], 2);
    // Claims are CAS on the claim ref: let agent-takeover's claim lapse, then hand off once more.
    let _ = f.mq(&["--json", "claim", &bad_id, "--owner", "agent-takeover", "--ttl", "1"]);
    std::thread::sleep(std::time::Duration::from_secs(2));
    let (code, stdout, _) = f.mq(&["--json", "claim", &bad_id, "--owner", "agent-three", "--ttl", "1"]);
    assert_eq!(code, 0, "3rd hand-off allowed: {stdout}");
    std::thread::sleep(std::time::Duration::from_secs(2));
    let (code, stdout, _) = f.mq(&["--json", "claim", &bad_id, "--owner", "agent-four", "--ttl", "60"]);
    assert_eq!(code, 1, "4th hand-off refused: {stdout}");
    assert_eq!(serde_json::from_str::<Value>(&stdout).unwrap()["status"], "handoff_limit");

    // Replacing the failed item with a fixed submit releases both claim and failure card.
    f.commit_branch("good-fix", &[("fixed.txt", "ok\n")]);
    let _ = f.mq_json(&["submit", "--branch", "good-fix", "--name", "good-fix", "--replaces", &bad_id]);
    let fails = f.mq_json(&["failures", "--all"]);
    assert_eq!(fails.as_array().unwrap().len(), 0, "replaced failure must be cleared");
}

#[test]
fn t13_nonblocking_submit_and_pause_during_active_drain_no_lost_updates() {
    let tmp_marker = TempDir::new().unwrap();
    let started = tmp_marker.path().join("gate_started");
    let release = tmp_marker.path().join("gate_release");
    let gate_cmd = format!(
        "touch {} && i=0; while [ ! -f {} ] && [ $i -lt 400 ]; do sleep 0.05; i=$((i+1)); done; test -f {}",
        started.display(),
        release.display(),
        release.display()
    );
    let cfg = format!(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "slow-gate"
run = "{gate_cmd}"
"#
    );
    let f = TestRepo::new(&cfg);
    f.commit_branch("feat-a", &[("a.txt", "from-a\n")]);
    let sub_a = f.mq_json(&["submit", "--branch", "feat-a", "--name", "feat-a"]);
    let id_a = sub_a["id"].as_str().unwrap().to_string();

    // Prepare branch B in a separate linked worktree so we can submit concurrently during drain.
    let wt_b = f._tmp.path().join("wt-b");
    git(&f.work, &["worktree", "add", "-b", "feat-b", wt_b.to_str().unwrap(), "origin/main"]);
    fs::write(wt_b.join("b.txt"), "from-b\n").unwrap();
    git(&wt_b, &["add", "b.txt"]);
    git(&wt_b, &["commit", "-m", "feat-b"]);

    // Launch drain in background thread (holds DrainLock until we write `release`).
    let drain_dir = f.work.clone();
    let drain_handle = std::thread::spawn(move || {
        bin_cmd()
            .current_dir(&drain_dir)
            .args(["--json", "drain", "--once", "--push"])
            .output()
            .expect("drain")
    });

    // Wait until the slow gate is definitely running (DrainLock is actively held).
    let wait_deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while !started.exists() {
        assert!(
            std::time::Instant::now() < wait_deadline,
            "timed out waiting for slow gate to start"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }

    // 1. Concurrent submit MUST NOT block on DrainLock (completes while drain is held at barrier).
    let sub_b_out = bin_cmd()
        .current_dir(&wt_b)
        .args([
            "--json",
            "submit",
            "--branch",
            "feat-b",
            "--name",
            "feat-b",
            "--owner",
            "worker-b",
            "--session",
            "agy:sess-b",
        ])
        .output()
        .expect("submit b");
    assert!(
        sub_b_out.status.success(),
        "concurrent submit failed: {}",
        String::from_utf8_lossy(&sub_b_out.stderr)
    );
    assert!(
        !drain_handle.is_finished(),
        "drain must still be active inside gate when concurrent submit completes"
    );
    let sub_b: Value = serde_json::from_slice(&sub_b_out.stdout).unwrap();
    let id_b = sub_b["id"].as_str().unwrap().to_string();

    // 2. Concurrent pause MUST NOT block and MUST NOT be clobbered when drain commits batch A.
    let pause_out = bin_cmd()
        .current_dir(&wt_b)
        .args(["--json", "pause"])
        .output()
        .expect("pause");
    assert!(pause_out.status.success());

    // 3. Cancelling item A while it is actively Testing MUST be rejected cleanly.
    let cancel_a = bin_cmd()
        .current_dir(&wt_b)
        .args(["--json", "cancel", &id_a])
        .output()
        .expect("cancel a");
    assert!(
        !cancel_a.status.success(),
        "cancelling an actively testing item must be refused"
    );

    // Release the gate barrier so drain A finishes landing.
    fs::write(&release, "go\n").unwrap();

    // Wait for drain A to finish landing.
    let drain_out = drain_handle.join().unwrap();
    assert!(
        drain_out.status.success(),
        "drain failed: {}",
        String::from_utf8_lossy(&drain_out.stderr)
    );

    // Verify ZERO lost updates after drain finishes:
    // - A landed on origin/main
    // - paused is STILL true in state.json / status
    // - B is STILL queued with its submitted_by & session provenance intact!
    assert!(f.origin_files().iter().any(|p| p == "a.txt"));
    let st = f.mq_json(&["status"]);
    assert_eq!(st["paused"], true, "drain clobbered concurrent pause!");
    assert_eq!(st["counts"]["queued"], 1, "drain clobbered concurrent submit B!");

    let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
    let raw_state = git_mq::engine::ledger_io::load_queue_state(&paths)
        .unwrap()
        .expect("queue state must exist in ledger.log");
    let item_b = raw_state
        .items
        .iter()
        .find(|i| i.id == id_b)
        .expect("item B must still exist in ledger.log");
    assert_eq!(item_b.submitted_by.as_deref(), Some("worker-b"));
    assert_eq!(item_b.session.as_deref(), Some("agy:sess-b"));
}

#[test]
fn t14_linked_worktree_reports_canonical_repo_name() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );
    let wt = f._tmp.path().join("ephemeral-agent-wt-42");
    git(&f.work, &["worktree", "add", "-b", "feat-x", wt.to_str().unwrap(), "origin/main"]);
    fs::write(wt.join("x.txt"), "hello\n").unwrap();
    git(&wt, &["add", "x.txt"]);
    git(&wt, &["commit", "-m", "feat-x"]);

    // Submit & inspect status from the linked worktree BEFORE anything initializes state.json from `work`.
    let sub = bin_cmd()
        .current_dir(&wt)
        .args(["--json", "submit", "--name", "feat-x"])
        .output()
        .unwrap();
    assert!(sub.status.success());

    let st_out = bin_cmd()
        .current_dir(&wt)
        .args(["--json", "status"])
        .output()
        .unwrap();
    assert!(st_out.status.success());
    let st: Value = serde_json::from_slice(&st_out.stdout).unwrap();
    assert_eq!(
        st["repo"], "work",
        "linked worktree must report canonical repo name ('work'), not worktree dir name"
    );
}

#[test]
fn t15_sigkill_orphan_testing_recovery_lands_cleanly() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );
    f.commit_branch("feat-crash", &[("recovered.txt", "ok\n")]);
    let sub = f.mq_json(&["submit", "--branch", "feat-crash", "--name", "feat-crash"]);
    let id = sub["id"].as_str().unwrap().to_string();

    // Simulate a SIGKILL mid-batch: item stuck in Testing in ledger.log while DrainLock is free.
    {
        let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
        let _lock = git_mq::engine::lock::StateLock::acquire_blocking(&paths).unwrap();
        let mut raw = git_mq::engine::ledger_io::load_queue_state(&paths)
            .unwrap()
            .unwrap();
        for it in &mut raw.items {
            if it.id == id {
                it.state = git_mq::core::state::ItemState::Testing;
            }
        }
        git_mq::engine::ledger_io::save_queue_state_locked(&paths, None, &raw, 0).unwrap();
    }

    // Next drain acquires DrainLock, recovers the orphaned Testing item -> Queued, and lands it.
    let drain = f.mq_json(&["drain", "--once", "--push"]);
    assert_eq!(drain["landed"].as_array().unwrap().len(), 1);
    assert_eq!(drain["landed"][0], id);
    assert!(f.origin_files().iter().any(|p| p == "recovered.txt"));
}

#[test]
fn t16_default_local_queue_sync_keeps_origin_clean_and_lands_main() {
    // Default config omits `queue_sync` -> defaults to "local":
    // refs/mq/* stay strictly local (~15ms submits/claims) while verified `main` still pushes to origin.
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "no-poison"
run = "test ! -f POISON"
"#,
    );

    f.commit_branch("good-1", &[("good1.txt", "ok\n")]);
    f.commit_branch("bad-1", &[("POISON", "boom\n")]);
    let _g1 = f.submit("good-1", "good-1", &[]);
    let bad_id = f.submit("bad-1", "bad-1", &[]);

    // Queue refs must NOT pollute origin under default queue_sync = "local".
    assert!(
        f.origin_refs("refs/mq/").is_empty(),
        "default queue_sync=local must not push refs/mq/* to origin"
    );

    let rep = f.mq_json(&["drain", "--once", "--push"]);
    assert_eq!(rep["landed"].as_array().unwrap().len(), 1);
    assert_eq!(rep["quarantined"].as_array().unwrap(), &vec![Value::String(bad_id.clone())]);

    // Verified `main` DID land on origin, while failed/claimed refs remain local-only.
    assert!(f.origin_files().iter().any(|p| p == "good1.txt"));
    assert!(
        f.origin_refs("refs/mq/").is_empty(),
        "default queue_sync=local must not push refs/mq/failed/* to origin"
    );

    // Local atomic git update-ref CAS still enforces single-winner mutual exclusion on claim.
    let claim = f.mq_json(&["claim", "--next", "--owner", "local-fixer", "--ttl", "60"]);
    assert_eq!(claim["status"], "claimed");
    assert_eq!(claim["failure"]["item_id"], bad_id);
    assert!(
        f.origin_refs("refs/mq/").is_empty(),
        "default queue_sync=local must not push refs/mq/claimed/* to origin"
    );
}

fn path_with_test_bin() -> std::ffi::OsString {
    let bin_dir = bin().parent().expect("bin parent dir").to_path_buf();
    let existing = std::env::var_os("PATH").unwrap_or_default();
    let mut paths = vec![bin_dir];
    paths.extend(std::env::split_paths(&existing));
    std::env::join_paths(paths).expect("join PATH")
}

fn git_raw_with_env(dir: &Path, args: &[&str], envs: &[(&str, &str)]) -> (i32, String, String) {
    let mut cmd = Command::new("git");
    cmd.current_dir(dir)
        .env("PATH", path_with_test_bin())
        .args(["-c", "commit.gpgsign=false"])
        .args(args);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let out = cmd.output().expect("run git");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn mq_with_bin_path(dir: &Path, args: &[&str]) -> (i32, String, String) {
    let out = bin_cmd()
        .current_dir(dir)
        .env("PATH", path_with_test_bin())
        .args(args)
        .output()
        .expect("spawn git-mq");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn t17_pre_push_hook_blocks_direct_push_allows_feature_mq_refs_and_drainer() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "auto"
queue_sync = "remote"
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );

    // Doctor starts with pre_push_hook = "missing".
    let doc0 = f.mq_json(&["doctor"]);
    assert_eq!(doc0["pre_push_hook"], "missing");
    assert_eq!(doc0["direct_push_policy"], "block");

    // Install pre-push hook into <git-common-dir>/hooks/pre-push.
    let inst = f.mq_json(&["hook", "install"]);
    assert_eq!(inst["status"], "installed");
    let hook_file = f.work.join(".git/hooks/pre-push");
    assert!(hook_file.exists());
    let hook_body = fs::read_to_string(&hook_file).unwrap();
    assert!(hook_body.contains("# managed-by: git-mq"));
    assert!(hook_body.contains("exec git-mq hook pre-push \"$@\""));

    let doc1 = f.mq_json(&["doctor"]);
    assert_eq!(doc1["pre_push_hook"], "installed");

    // 1. Direct `git push origin main` from root repo MUST be blocked.
    git(&f.work, &["checkout", "main"]);
    fs::write(f.work.join("direct_root.txt"), "nope\n").unwrap();
    git(&f.work, &["add", "direct_root.txt"]);
    let (commit_rc, _, commit_err) = git_raw_with_env(
        &f.work,
        &["commit", "-m", "direct push attempt from root"],
        &[("MQ_ALLOW_ROOT_COMMIT", "1")],
    );
    assert_eq!(commit_rc, 0, "setup commit failed: {commit_err}");
    let (code, _, stderr) = git_raw_with_env(&f.work, &["push", "origin", "main"], &[]);
    assert_ne!(code, 0, "direct push to origin main from root must be blocked");
    assert!(
        stderr.contains("git mq submit"),
        "rejection must recommend `git mq submit`: {stderr}"
    );
    assert!(
        stderr.contains("GIT_MQ_ALLOW_DIRECT_PUSH=1"),
        "rejection must mention idle break-glass: {stderr}"
    );
    assert!(!f.origin_files().iter().any(|p| p == "direct_root.txt"));

    // Reset root main back to origin/main.
    git(&f.work, &["reset", "--hard", "origin/main"]);

    // 2. Linked worktree automatically inherits `<git-common-dir>/hooks/pre-push` and blocks direct push to main.
    let wt = f._tmp.path().join("linked-agent-wt");
    git(&f.work, &["worktree", "add", "-b", "agent-branch", wt.to_str().unwrap(), "origin/main"]);
    fs::write(wt.join("from_wt.txt"), "hello\n").unwrap();
    git(&wt, &["add", "from_wt.txt"]);
    git(&wt, &["commit", "-m", "agent commit"]);

    let (wt_code, _, wt_err) =
        git_raw_with_env(&wt, &["push", "origin", "HEAD:refs/heads/main"], &[]);
    assert_ne!(wt_code, 0, "direct push to main from linked worktree must be blocked");
    assert!(wt_err.contains("git mq submit"), "stderr={wt_err}");

    // 3. Even while DrainLock is held, feature branch pushes and `git mq submit` (`refs/mq/*`) MUST pass,
    //    while spoofed `GIT_MQ_INTERNAL_PUSH=1` from outside the MQ worktree MUST still be blocked!
    let common_dir = f.work.join(".git");
    let paths = git_mq::engine::lock::MqPaths::from_common_dir(&common_dir);
    let drain_guard = git_mq::engine::lock::DrainLock::try_acquire(&paths)
        .unwrap()
        .expect("acquire drain lock");

    let (feat_code, _, feat_err) =
        git_raw_with_env(&wt, &["push", "origin", "agent-branch"], &[]);
    assert_eq!(feat_code, 0, "feature branch push must pass during drain: {feat_err}");

    let (sub_code, sub_out, sub_err) =
        mq_with_bin_path(&wt, &["--json", "submit", "--name", "agent-branch"]);
    assert_eq!(
        sub_code, 0,
        "git mq submit (refs/mq/* push) must pass during drain: stdout={sub_out} stderr={sub_err}"
    );
    let sub_val: Value = serde_json::from_str(&sub_out).unwrap();
    let submitted_id = sub_val["id"].as_str().unwrap().to_string();

    // Spoofed GIT_MQ_INTERNAL_PUSH=1 from linked worktree while DrainLock is held MUST be blocked.
    let (spoof_code, _, _) = git_raw_with_env(
        &wt,
        &["push", "origin", "HEAD:refs/heads/main"],
        &[("GIT_MQ_INTERNAL_PUSH", "1")],
    );
    assert_ne!(
        spoof_code, 0,
        "spoofed GIT_MQ_INTERNAL_PUSH=1 outside MQ worktree must be blocked"
    );

    drop(drain_guard);

    // 4. `git mq drain --once --push` lands cleanly through the installed `pre-push` hook!
    let (dr_code, dr_out, dr_err) = mq_with_bin_path(&f.work, &["--json", "drain", "--once", "--push"]);
    assert_eq!(dr_code, 0, "drain must pass through installed pre-push hook: stdout={dr_out} stderr={dr_err}");
    let dr: Value = serde_json::from_str(&dr_out).unwrap();
    assert_eq!(dr["landed"].as_array().unwrap(), &vec![Value::String(submitted_id)]);
    assert!(f.origin_files().iter().any(|p| p == "from_wt.txt"));
}

#[test]
fn t18_break_glass_and_force_override_respect_drain_lock() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
direct_push = "block"

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );
    f.mq_json(&["hook", "install"]);

    // 1. GIT_MQ_ALLOW_DIRECT_PUSH=1 passes when DrainLock is free (idle break-glass).
    git(&f.work, &["checkout", "main"]);
    fs::write(f.work.join("idle_bg.txt"), "1\n").unwrap();
    git(&f.work, &["add", "idle_bg.txt"]);
    let (c0, _, e0) = git_raw_with_env(&f.work, &["commit", "-m", "idle break-glass"], &[("MQ_ALLOW_ROOT_COMMIT", "1")]);
    assert_eq!(c0, 0, "setup commit failed: {e0}");
    let (code1, _, err1) = git_raw_with_env(
        &f.work,
        &["push", "origin", "main"],
        &[("GIT_MQ_ALLOW_DIRECT_PUSH", "1")],
    );
    assert_eq!(code1, 0, "idle GIT_MQ_ALLOW_DIRECT_PUSH=1 must succeed: {err1}");
    assert!(f.origin_files().iter().any(|p| p == "idle_bg.txt"));

    // 2. While DrainLock is held, GIT_MQ_ALLOW_DIRECT_PUSH=1 MUST be blocked.
    let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
    let _guard = git_mq::engine::lock::DrainLock::try_acquire(&paths)
        .unwrap()
        .expect("acquire drain lock");

    fs::write(f.work.join("during_drain.txt"), "2\n").unwrap();
    git(&f.work, &["add", "during_drain.txt"]);
    let (cd0, _, ed0) = git_raw_with_env(&f.work, &["commit", "-m", "break-glass during active drain"], &[("MQ_ALLOW_ROOT_COMMIT", "1")]);
    assert_eq!(cd0, 0, "setup commit failed: {ed0}");
    let (code2, _, err2) = git_raw_with_env(
        &f.work,
        &["push", "origin", "main"],
        &[("GIT_MQ_ALLOW_DIRECT_PUSH", "1")],
    );
    assert_ne!(code2, 0, "GIT_MQ_ALLOW_DIRECT_PUSH=1 must be blocked during active drain");
    assert!(err2.contains("DrainLock") || err2.contains("drain"), "stderr={err2}");
    assert!(err2.contains("git mq submit"), "stderr={err2}");
    assert!(!f.origin_files().iter().any(|p| p == "during_drain.txt"));

    // 3. GIT_MQ_FORCE_DIRECT_PUSH=1 overrides even while DrainLock is held.
    let (code3, _, err3) = git_raw_with_env(
        &f.work,
        &["push", "origin", "main"],
        &[("GIT_MQ_FORCE_DIRECT_PUSH", "1")],
    );
    assert_eq!(code3, 0, "GIT_MQ_FORCE_DIRECT_PUSH=1 must override active drain: {err3}");
    assert!(f.origin_files().iter().any(|p| p == "during_drain.txt"));
}

#[test]
fn t19_block_during_drain_policy_allows_idle_blocks_during_drain() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
direct_push = "block_during_drain"

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );
    f.mq_json(&["hook", "install"]);

    // 1. Idle direct push passes under direct_push = "block_during_drain".
    git(&f.work, &["checkout", "main"]);
    fs::write(f.work.join("idle_ok.txt"), "ok\n").unwrap();
    git(&f.work, &["add", "idle_ok.txt"]);
    let (ci0, _, ei0) = git_raw_with_env(&f.work, &["commit", "-m", "idle direct push"], &[("MQ_ALLOW_ROOT_COMMIT", "1")]);
    assert_eq!(ci0, 0, "setup commit failed: {ei0}");
    let (c1, _, e1) = git_raw_with_env(&f.work, &["push", "origin", "main"], &[]);
    assert_eq!(c1, 0, "idle push must succeed under block_during_drain: {e1}");
    assert!(f.origin_files().iter().any(|p| p == "idle_ok.txt"));

    // 2. While DrainLock is held, direct push is blocked!
    let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
    let _guard = git_mq::engine::lock::DrainLock::try_acquire(&paths)
        .unwrap()
        .expect("acquire drain lock");

    fs::write(f.work.join("blocked_drain.txt"), "nope\n").unwrap();
    git(&f.work, &["add", "blocked_drain.txt"]);
    let (cb0, _, eb0) = git_raw_with_env(&f.work, &["commit", "-m", "push while draining"], &[("MQ_ALLOW_ROOT_COMMIT", "1")]);
    assert_eq!(cb0, 0, "setup commit failed: {eb0}");
    let (c2, _, e2) = git_raw_with_env(&f.work, &["push", "origin", "main"], &[]);
    assert_ne!(c2, 0, "push during active drain must be blocked under block_during_drain");
    assert!(e2.contains("git mq submit"), "stderr={e2}");
    assert!(!f.origin_files().iter().any(|p| p == "blocked_drain.txt"));
}

#[test]
fn t20_hook_install_idempotency_foreign_refusal_and_uninstall_safety() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
"#,
    );
    let hook_file = f.work.join(".git/hooks/pre-push");

    // 1. Uninstall when absent is a clean no-op (exit 0).
    let un0 = f.mq_json(&["hook", "uninstall"]);
    assert_eq!(un0["status"], "not_installed");

    // 2. Install + re-install is idempotent.
    let i1 = f.mq_json(&["hook", "install"]);
    assert_eq!(i1["status"], "installed");
    let i2 = f.mq_json(&["hook", "install"]);
    assert_eq!(i2["status"], "already_installed");

    // 3. Uninstall removes managed hook cleanly.
    let un1 = f.mq_json(&["hook", "uninstall"]);
    assert_eq!(un1["status"], "uninstalled");
    assert!(!hook_file.exists());

    // 4. Write a foreign (non-git-mq) pre-push hook.
    fs::create_dir_all(hook_file.parent().unwrap()).unwrap();
    let foreign_body = "#!/bin/sh\necho custom-hook\nexit 0\n";
    fs::write(&hook_file, foreign_body).unwrap();

    let doc_unmanaged = f.mq_json(&["doctor"]);
    assert_eq!(doc_unmanaged["pre_push_hook"], "unmanaged");

    // 5. `hook install` without --force MUST refuse and preserve foreign hook.
    let (ic, _, ierr) = f.mq(&["hook", "install"]);
    assert_ne!(ic, 0, "install must refuse overwriting foreign hook without --force");
    assert!(ierr.contains("--force"), "stderr={ierr}");
    assert_eq!(fs::read_to_string(&hook_file).unwrap(), foreign_body);

    // 6. `hook uninstall` MUST refuse to delete foreign hook and preserve it.
    let (uc, _, uerr) = f.mq(&["hook", "uninstall"]);
    assert_ne!(uc, 0, "uninstall must refuse removing foreign hook");
    assert!(uerr.contains("not managed by git-mq"), "stderr={uerr}");
    assert_eq!(fs::read_to_string(&hook_file).unwrap(), foreign_body);

    // 7. `hook install --force` overwrites foreign hook with managed shim.
    let forced = f.mq_json(&["hook", "install", "--force"]);
    assert_eq!(forced["status"], "installed");
    assert!(fs::read_to_string(&hook_file).unwrap().contains("# managed-by: git-mq"));

    // 8. Now `hook uninstall` succeeds cleanly.
    let un2 = f.mq_json(&["hook", "uninstall"]);
    assert_eq!(un2["status"], "uninstalled");
    assert!(!hook_file.exists());
}

#[test]
fn t36_pre_commit_hook_blocks_agent_root_target_allows_human_and_worktrees() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "auto"
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );

    let inst = f.mq_json(&["hook", "install"]);
    assert_eq!(inst["status"], "installed");
    assert_eq!(inst["pre_commit_status"], "installed");
    let pre_commit_file = f.work.join(".git/hooks/pre-commit");
    assert!(pre_commit_file.exists());

    let doc = f.mq_json(&["doctor"]);
    assert_eq!(doc["pre_commit_hook"], "installed");

    git(&f.work, &["checkout", "main"]);
    fs::write(f.work.join("agent_root.txt"), "blocked\n").unwrap();
    git(&f.work, &["add", "agent_root.txt"]);

    // 1. Agent commit directly on target branch in primary root checkout MUST be blocked.
    let (agent_rc, _, agent_err) = git_raw_with_env(
        &f.work,
        &["commit", "-m", "agent commit on root main"],
        &[("ANTIGRAVITY_AGENT", "1")],
    );
    assert_ne!(agent_rc, 0, "agent commit on root target must be blocked");
    assert!(
        agent_err.contains("git mq wt new"),
        "rejection must suggest `git mq wt new`: {agent_err}"
    );

    // 2. Explicit MQ_ALLOW_ROOT_COMMIT=1 override succeeds.
    let (override_rc, _, override_err) = git_raw_with_env(
        &f.work,
        &["commit", "-m", "override root commit"],
        &[("ANTIGRAVITY_AGENT", "1"), ("MQ_ALLOW_ROOT_COMMIT", "1")],
    );
    assert_eq!(override_rc, 0, "override failed: {override_err}");

    // 3. Human commit (all agent env vars cleared) succeeds on root target branch.
    fs::write(f.work.join("human_root.txt"), "allowed\n").unwrap();
    git(&f.work, &["add", "human_root.txt"]);
    let mut human_cmd = Command::new("git");
    human_cmd
        .current_dir(&f.work)
        .env("PATH", path_with_test_bin())
        .args(["-c", "commit.gpgsign=false", "commit", "-m", "human commit"]);
    for var in [
        "ANTIGRAVITY_AGENT",
        "MQ_SESSION",
        "CODEX_CI",
        "CODEX_THREAD_ID",
        "CLAUDECODE",
        "CLAUDE_CODE_ENTRYPOINT",
        "GROK_CLI",
        "CURSOR_AGENT",
        "MQ_GUARD_ROOT_COMMIT",
    ] {
        human_cmd.env_remove(var);
    }
    let human_out = human_cmd.output().expect("run human git commit");
    assert!(
        human_out.status.success(),
        "human root commit should pass: {}",
        String::from_utf8_lossy(&human_out.stderr)
    );

    // 4. Agent commit in a linked worktree succeeds even with ANTIGRAVITY_AGENT=1.
    let wt = f._tmp.path().join("linked-agent-commit-wt");
    git(
        &f.work,
        &["worktree", "add", "-b", "agent-feat", wt.to_str().unwrap(), "origin/main"],
    );
    fs::write(wt.join("wt_ok.txt"), "worktree ok\n").unwrap();
    git(&wt, &["add", "wt_ok.txt"]);
    let (wt_rc, _, wt_err) = git_raw_with_env(
        &wt,
        &["commit", "-m", "agent commit in linked worktree"],
        &[("ANTIGRAVITY_AGENT", "1")],
    );
    assert_eq!(wt_rc, 0, "linked worktree agent commit failed: {wt_err}");
}

fn mq_in(dir: &Path, args: &[&str]) -> (i32, String, String) {
    let out = bin_cmd()
        .current_dir(dir)
        .args(args)
        .output()
        .expect("spawn git-mq");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn mq_json_in(dir: &Path, args: &[&str]) -> Value {
    let (code, stdout, stderr) = mq_in(dir, args);
    assert_eq!(
        code, 0,
        "git-mq {args:?} in {} failed:\nstdout={stdout}\nstderr={stderr}",
        dir.display()
    );
    serde_json::from_str(&stdout)
        .unwrap_or_else(|e| panic!("invalid json for {args:?}: {e}\nstdout={stdout}"))
}

#[test]
fn t21_wt_new_root_stack_diamond_cycle_and_single_batch_dag_land() {
    let tmp = TempDir::new().unwrap();
    let counter = tmp.path().join("verify_count");
    let cfg = format!(
        r#"
[queue]
batch_size = 4

[[gates]]
name = "verify"
run = "n=$(cat '{c}' 2>/dev/null || echo 0); echo $((n+1)) > '{c}'"
"#,
        c = counter.display()
    );
    let f = TestRepo::new(&cfg);

    // 1. Create two root leases: a and b.
    let wt_a = f.mq_json(&["wt", "new", "a", "--owner", "ag1"]);
    let path_a = PathBuf::from(wt_a["lease"]["path"].as_str().unwrap());
    fs::write(path_a.join("a.txt"), "from-a\n").unwrap();
    git(&path_a, &["add", "a.txt"]);
    git(&path_a, &["commit", "-m", "add a"]);

    let wt_b = f.mq_json(&["wt", "new", "b", "--owner", "ag2"]);
    let path_b = PathBuf::from(wt_b["lease"]["path"].as_str().unwrap());
    fs::write(path_b.join("b.txt"), "from-b\n").unwrap();
    git(&path_b, &["add", "b.txt"]);
    git(&path_b, &["commit", "-m", "add b"]);

    // 2. Duplicate active lease name and cycle MUST be rejected.
    let (dup_code, _, dup_err) = f.mq(&["wt", "new", "a"]);
    assert_ne!(dup_code, 0);
    assert!(dup_err.contains("already exists"), "stderr={dup_err}");

    let (cyc_code, _, cyc_err) = f.mq(&["wt", "new", "self-cyc", "--after", "self-cyc"]);
    assert_ne!(cyc_code, 0);
    assert!(cyc_err.contains("cycle"), "stderr={cyc_err}");

    // 3. Create 2-parent diamond lease `c --from a --from b`!
    let wt_c = f.mq_json(&["wt", "new", "c", "--from", "a", "--from", "b", "--owner", "ag1"]);
    let path_c = PathBuf::from(wt_c["lease"]["path"].as_str().unwrap());
    assert!(path_c.join("a.txt").exists(), "diamond base must contain a.txt");
    assert!(path_c.join("b.txt").exists(), "diamond base must contain b.txt");
    assert_eq!(wt_c["lease"]["deps"], serde_json::json!(["a", "b"]));
    fs::write(path_c.join("c.txt"), "from-c\n").unwrap();
    git(&path_c, &["add", "c.txt"]);
    git(&path_c, &["commit", "-m", "add c"]);

    // 4. Check `wt dag` JSON structure.
    let dag = f.mq_json(&["wt", "dag"]);
    assert_eq!(dag["nodes"].as_array().unwrap().len(), 3);
    assert_eq!(dag["edges"].as_array().unwrap().len(), 2);

    // 5. Submit `c` BEFORE `a` and `b` submit -> `drain --once` MUST hold `c` in Queued (NOT fail!).
    let sub_c = mq_json_in(&path_c, &["submit"]);
    assert_eq!(sub_c["lease_id"], "c");
    assert_eq!(sub_c["after"], serde_json::json!(["a", "b"]));

    let dr_hold = f.mq_json(&["drain", "--once"]);
    assert!(dr_hold["landed"].as_array().unwrap().is_empty());
    assert!(dr_hold["quarantined"].as_array().unwrap().is_empty(), "pending lease deps must hold c without failing");

    // 6. Now submit `a` and `b` -> single `drain --once` lands {a, b, c} together in 1 verify run!
    let sub_a = mq_json_in(&path_a, &["submit"]);
    let sub_b = mq_json_in(&path_b, &["submit"]);
    let dr = f.mq_json(&["drain", "--once"]);
    let landed: Vec<&str> = dr["landed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(landed.len(), 3, "expected all 3 items to land in one batch: {landed:?}");
    assert_eq!(landed[2], sub_c["id"].as_str().unwrap(), "c must land after a and b");
    assert!(landed[..2].contains(&sub_a["id"].as_str().unwrap()));
    assert!(landed[..2].contains(&sub_b["id"].as_str().unwrap()));
    assert_eq!(dr["verify_calls"].as_u64().unwrap(), 1);
    assert_eq!(fs::read_to_string(&counter).unwrap().trim(), "1");

    // All 3 files landed on origin/main and all 3 worktrees auto-reaped!
    let files = f.origin_files();
    assert!(files.contains(&"a.txt".to_string()));
    assert!(files.contains(&"b.txt".to_string()));
    assert!(files.contains(&"c.txt".to_string()));
    assert!(!path_a.exists());
    assert!(!path_b.exists());
    assert!(!path_c.exists());
}

#[test]
fn t22_parent_amend_and_reset_child_sync_single_batch_land_and_on_prune_hook() {
    let tmp = TempDir::new().unwrap();
    let prune_log = tmp.path().join("prune.log");
    let cfg = format!(
        r#"
[queue]
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"

[hooks]
on_prune = "echo $MQ_LEASE_ID:$MQ_OUTCOME:$MQ_WORKTREE_PATH >> '{}'"
"#,
        prune_log.display()
    );
    let f = TestRepo::new(&cfg);

    let wt_p = f.mq_json(&["wt", "new", "parent"]);
    let path_p = PathBuf::from(wt_p["lease"]["path"].as_str().unwrap());
    fs::write(path_p.join("p.txt"), "v1\n").unwrap();
    git(&path_p, &["add", "p.txt"]);
    git(&path_p, &["commit", "-m", "parent v1"]);

    let wt_c = f.mq_json(&["wt", "new", "child", "--from", "parent"]);
    let path_c = PathBuf::from(wt_c["lease"]["path"].as_str().unwrap());
    fs::write(path_c.join("c.txt"), "child-work\n").unwrap();
    git(&path_c, &["add", "c.txt"]);
    git(&path_c, &["commit", "-m", "child commit"]);

    // Parent amends its commit AND does a reset within its own commits!
    fs::write(path_p.join("p.txt"), "v2-amended\n").unwrap();
    git(&path_p, &["add", "p.txt"]);
    git(&path_p, &["commit", "--amend", "-m", "parent v2"]);
    fs::write(path_p.join("tmp.txt"), "throwaway\n").unwrap();
    git(&path_p, &["add", "tmp.txt"]);
    git(&path_p, &["commit", "-m", "throwaway"]);
    git(&path_p, &["reset", "--hard", "HEAD~1"]);

    // Child runs `git mq sync` (`--onto`) -> picks up amended parent cleanly!
    let sync_rep = mq_json_in(&path_c, &["sync"]);
    assert_eq!(sync_rep["status"], "synced");
    assert_eq!(fs::read_to_string(path_c.join("p.txt")).unwrap(), "v2-amended\n");
    assert_eq!(fs::read_to_string(path_c.join("c.txt")).unwrap(), "child-work\n");

    // Submit both and land in one single batch!
    mq_json_in(&path_p, &["submit"]);
    mq_json_in(&path_c, &["submit"]);

    let dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr["landed"].as_array().unwrap().len(), 2);
    assert_eq!(dr["verify_calls"].as_u64().unwrap(), 1);
    assert!(!path_p.exists());
    assert!(!path_c.exists());

    // Verify exact file contents on origin/main.
    assert_eq!(git(&f.bare, &["show", "refs/heads/main:p.txt"]), "v2-amended");
    assert_eq!(git(&f.bare, &["show", "refs/heads/main:c.txt"]), "child-work");

    // Verify on_prune hook fired for both with MQ_OUTCOME=landed.
    let log = fs::read_to_string(&prune_log).unwrap();
    assert!(log.contains("parent:landed:"), "prune log={log}");
    assert!(log.contains("child:landed:"), "prune log={log}");
}

#[test]
fn t23_child_reset_past_base_rejected_at_submit_and_fixed_by_sync() {
    let f = TestRepo::new(
        r#"
[queue]
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );

    let wt_p = f.mq_json(&["wt", "new", "p"]);
    let path_p = PathBuf::from(wt_p["lease"]["path"].as_str().unwrap());
    fs::write(path_p.join("p.txt"), "parent\n").unwrap();
    git(&path_p, &["add", "p.txt"]);
    git(&path_p, &["commit", "-m", "parent commit"]);

    let wt_c = f.mq_json(&["wt", "new", "c", "--from", "p"]);
    let path_c = PathBuf::from(wt_c["lease"]["path"].as_str().unwrap());
    fs::write(path_c.join("c1.txt"), "c1\n").unwrap();
    git(&path_c, &["add", "c1.txt"]);
    git(&path_c, &["commit", "-m", "c1"]);

    // Child resets past refs/mq/base/c (back to origin/main) and commits c2.
    git(&path_c, &["reset", "--hard", "origin/main"]);
    fs::write(path_c.join("c2.txt"), "c2\n").unwrap();
    git(&path_c, &["add", "c2.txt"]);
    git(&path_c, &["commit", "-m", "c2"]);

    // Submit MUST be rejected loudly asking for `git mq sync`!
    let (sub_code, _, sub_err) = mq_in(&path_c, &["submit"]);
    assert_ne!(sub_code, 0, "submit must fail when HEAD is not descendant of refs/mq/base/c");
    assert!(sub_err.contains("git mq sync"), "stderr={sub_err}");

    // `git mq sync` re-anchors refs/mq/base/c and replays c2 onto parent tip!
    let sync_rep = mq_json_in(&path_c, &["sync"]);
    assert_eq!(sync_rep["status"], "synced");
    assert!(path_c.join("p.txt").exists());
    assert!(path_c.join("c2.txt").exists());

    // Now submit succeeds!
    let sub_ok = mq_json_in(&path_c, &["submit"]);
    assert_eq!(sub_ok["lease_id"], "c");
}

#[test]
fn t24_ttl_expiry_empty_auto_reaped_vs_dirty_claimable_card_and_claim_resumes() {
    let tmp = TempDir::new().unwrap();
    let prune_log = tmp.path().join("prune.log");
    let abandon_log = tmp.path().join("abandon.log");
    let cfg = format!(
        r#"
[queue]
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"

[hooks]
on_prune = "echo $MQ_LEASE_ID:$MQ_OUTCOME >> '{}'"
on_abandon = "echo $MQ_LEASE_ID:$MQ_OWNER:$MQ_SESSION:$MQ_CARD_PATH >> '{}'"
"#,
        prune_log.display(),
        abandon_log.display()
    );
    let f = TestRepo::new(&cfg);

    // 1. Empty worktree with 1s TTL -> should auto-reap on drain sweep.
    let wt_empty = f.mq_json(&["wt", "new", "empty-wt", "--ttl", "1", "--owner", "bot-empty"]);
    let path_empty = PathBuf::from(wt_empty["lease"]["path"].as_str().unwrap());

    // 2. Dirty/unlanded worktree with 1s TTL and >96-byte session URI -> should become Claimable!
    let orig_session = "conversation://7d972308-18a9-428c-8624-de22973849e3/agent/session/original-uri-exceeding-96-bytes-limit-check";
    assert!(orig_session.len() > 96);
    let wt_dirty = f.mq_json(&[
        "wt",
        "new",
        "dirty-wt",
        "--ttl",
        "1",
        "--owner",
        "bot-orig",
        "--session",
        orig_session,
    ]);
    let path_dirty = PathBuf::from(wt_dirty["lease"]["path"].as_str().unwrap());
    fs::write(path_dirty.join("committed.txt"), "wip-commit\n").unwrap();
    git(&path_dirty, &["add", "committed.txt"]);
    git(&path_dirty, &["commit", "-m", "partial progress"]);
    fs::write(path_dirty.join("unstaged.txt"), "wip-dirty\n").unwrap();

    std::thread::sleep(std::time::Duration::from_secs(2));

    // Drain sweeps expired leases.
    let _ = f.mq_json(&["drain", "--once"]);

    // Empty worktree was auto-reaped.
    assert!(!path_empty.exists(), "empty expired worktree must be auto-reaped");
    let plog = fs::read_to_string(&prune_log).unwrap();
    assert!(plog.contains("empty-wt:expired_empty"), "prune log={plog}");

    // Dirty worktree became Claimable with <=2 KB card & on_abandon hook.
    assert!(path_dirty.exists(), "dirty worktree must never be silently deleted");
    let alog = fs::read_to_string(&abandon_log).unwrap();
    assert!(alog.contains(&format!("dirty-wt:bot-orig:{orig_session}:")), "abandon log={alog}");

    let fails = f.mq_json(&["failures"]);
    let cards = fails.as_array().unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0]["kind"], "abandoned_worktree");
    assert_eq!(cards[0]["item_id"], "wt-dirty-wt");
    assert_eq!(cards[0]["origin_session"], orig_session);
    assert_eq!(cards[0]["session"], orig_session);
    assert_eq!(cards[0]["worktree_path"], path_dirty.display().to_string());
    assert!(!cards[0]["commits"].as_array().unwrap().is_empty());
    assert!(cards[0]["diff_stat"].as_str().unwrap().contains("unstaged.txt"));
    assert!(serde_json::to_string(&cards[0]).unwrap().len() <= 2048);

    // Another agent claims the abandoned worktree via `claim --next`.
    let claimed = f.mq_json(&[
        "claim",
        "--next",
        "--owner",
        "bot-fixer",
        "--session",
        "conversation://fixer-session-2",
    ]);
    assert_eq!(claimed["status"], "claimed");
    assert_eq!(claimed["failure"]["kind"], "abandoned_worktree");
    assert_eq!(claimed["failure"]["origin_session"], orig_session);
    assert_eq!(claimed["worktree_path"], path_dirty.display().to_string());

    // Lease is now Active with new owner & session, preserving origin_session!
    let dag = f.mq_json(&["wt", "dag"]);
    let dirty_node = dag["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["name"] == "dirty-wt")
        .unwrap();
    assert_eq!(dirty_node["state"], "active");
    assert_eq!(dirty_node["owner"], "bot-fixer");
    assert_eq!(dirty_node["session"], "conversation://fixer-session-2");
    assert_eq!(dirty_node["origin_session"], orig_session);

    // Fixer finishes work, commits, submits, and drains cleanly!
    git(&path_dirty, &["add", "unstaged.txt"]);
    git(&path_dirty, &["commit", "-m", "finish work"]);
    mq_json_in(&path_dirty, &["submit"]);
    let dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr["landed"].as_array().unwrap().len(), 1);
    assert!(!path_dirty.exists());
    let files = f.origin_files();
    assert!(files.contains(&"committed.txt".to_string()));
    assert!(files.contains(&"unstaged.txt".to_string()));
}

#[test]
fn t25_wt_rm_archive_pins_ref_and_refuses_while_live_dependent_exists() {
    let tmp = TempDir::new().unwrap();
    let prune_log = tmp.path().join("prune.log");
    let cfg = format!(
        r#"
[queue]
batch_size = 4

[hooks]
on_prune = "echo $MQ_LEASE_ID:$MQ_OUTCOME >> '{}'"
"#,
        prune_log.display()
    );
    let f = TestRepo::new(&cfg);

    let wt_base = f.mq_json(&["wt", "new", "base-wt"]);
    let path_base = PathBuf::from(wt_base["lease"]["path"].as_str().unwrap());
    fs::write(path_base.join("tracked.txt"), "v1\n").unwrap();
    git(&path_base, &["add", "tracked.txt"]);
    git(&path_base, &["commit", "-m", "base commit"]);
    // Also add unstaged edit + untracked file!
    fs::write(path_base.join("tracked.txt"), "v2-unstaged\n").unwrap();
    fs::write(path_base.join("untracked.txt"), "precious-untracked\n").unwrap();

    let _wt_child = f.mq_json(&["wt", "new", "child-wt", "--from", "base-wt"]);

    // 1. Refuses removing base-wt while live dependent child-wt exists!
    let (c1, _, e1) = f.mq(&["wt", "rm", "base-wt", "--archive"]);
    assert_ne!(c1, 0, "must refuse removing parent with live dependent");
    assert!(e1.contains("child-wt"), "stderr={e1}");

    // 2. Remove empty child-wt cleanly.
    let rm_child = f.mq_json(&["wt", "rm", "child-wt"]);
    assert_eq!(rm_child["outcome"], "discarded");

    // 3. Removing dirty base-wt WITHOUT --archive or --force MUST refuse!
    let (c2, _, e2) = f.mq(&["wt", "rm", "base-wt"]);
    assert_ne!(c2, 0, "must refuse removing dirty worktree without --archive/--force");
    assert!(e2.contains("--archive"), "stderr={e2}");

    // 4. `wt rm base-wt --archive` snapshots ALL files to refs/mq/archived/base-wt, then removes!
    let rm_arch = f.mq_json(&["wt", "rm", "base-wt", "--archive"]);
    assert_eq!(rm_arch["outcome"], "archived");
    assert_eq!(rm_arch["archive_ref"], "refs/mq/archived/base-wt");
    assert!(!path_base.exists());

    // Verify lossless archived contents via `git show`!
    assert_eq!(
        git(&f.work, &["show", "refs/mq/archived/base-wt:tracked.txt"]),
        "v2-unstaged"
    );
    assert_eq!(
        git(&f.work, &["show", "refs/mq/archived/base-wt:untracked.txt"]),
        "precious-untracked"
    );
    // Cut-point ref cleaned up and on_prune fired with archived!
    let plog = fs::read_to_string(&prune_log).unwrap();
    assert!(plog.contains("base-wt:archived"), "prune log={plog}");
}

#[test]
fn t26_wt_adopt_scan_prunes_missing_reaps_clean_claims_dirty_skips_protected() {
    let tmp = TempDir::new().unwrap();
    let prune_log = tmp.path().join("prune.log");
    let cfg = format!(
        r#"
[queue]
batch_size = 4

[worktrees]
protect = ["protected-wt"]

[hooks]
on_prune = "echo $MQ_LEASE_ID:$MQ_OUTCOME >> '{}'"
"#,
        prune_log.display()
    );
    let f = TestRepo::new(&cfg);

    // 1. Missing worktree (deleted on disk).
    let missing_dir = f._tmp.path().join("missing-wt");
    git(&f.work, &["worktree", "add", "-b", "br-missing", missing_dir.to_str().unwrap(), "origin/main"]);
    fs::remove_dir_all(&missing_dir).unwrap();

    // 2. Clean landed worktree (0 unlanded commits, stale > 5 min).
    let clean_dir = f._tmp.path().join("clean-landed-wt");
    git(&f.work, &["worktree", "add", "-b", "br-clean", clean_dir.to_str().unwrap(), "origin/main"]);
    backdate_worktree_git_files(&clean_dir, 600);

    // 3. Dirty / unlanded unmanaged worktree (stale > 5 min).
    let dirty_dir = f._tmp.path().join("dirty-orphan-wt");
    git(&f.work, &["worktree", "add", "-b", "br-dirty", dirty_dir.to_str().unwrap(), "origin/main"]);
    fs::write(dirty_dir.join("orphan.txt"), "unsaved-work\n").unwrap();
    git(&dirty_dir, &["add", "orphan.txt"]);
    git(&dirty_dir, &["commit", "-m", "unlanded orphan"]);
    backdate_worktree_git_files(&dirty_dir, 600);

    // 4. Protected worktree (clean, but protected in .mq.toml!).
    let protected_dir = f._tmp.path().join("protected-wt");
    git(&f.work, &["worktree", "add", "-b", "br-prot", protected_dir.to_str().unwrap(), "origin/main"]);

    // 5. Already-managed active lease (must be skipped by --scan).
    let active = f.mq_json(&["wt", "new", "active-wt"]);
    let active_dir = PathBuf::from(active["lease"]["path"].as_str().unwrap());

    let scan = f.mq_json(&["wt", "adopt", "--scan"]);
    assert_eq!(scan["pruned"].as_array().unwrap().len(), 1, "scan={scan}");
    assert_eq!(scan["reaped"].as_array().unwrap().len(), 1, "scan={scan}");
    assert_eq!(
        scan["adopted_claimable"],
        serde_json::json!(["dirty-orphan-wt"]),
        "scan={scan}"
    );
    assert!(!clean_dir.exists(), "clean landed worktree must be auto-reaped");
    assert!(dirty_dir.exists(), "dirty worktree must remain on disk as Claimable");
    assert!(protected_dir.exists(), "protected worktree must never be reaped");
    assert!(active_dir.exists(), "managed active lease must be untouched");

    let plog = fs::read_to_string(&prune_log).unwrap();
    assert!(plog.contains("clean-landed-wt:landed_clean"), "prune log={plog}");

    // Dirty orphan appears in `wt dag` claimable and `failures` as abandoned_worktree!
    let dag = f.mq_json(&["wt", "dag"]);
    assert!(dag["claimable"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v.as_str() == Some("dirty-orphan-wt")));

    // Single-path `wt adopt <path>` adopts an existing worktree in-place into Active!
    let manual_dir = f._tmp.path().join("manual-wt");
    git(&f.work, &["worktree", "add", "-b", "br-manual", manual_dir.to_str().unwrap(), "origin/main"]);
    let adopted = f.mq_json(&["wt", "adopt", manual_dir.to_str().unwrap(), "--owner", "me"]);
    assert_eq!(adopted["name"], "manual-wt");
    assert_eq!(adopted["state"], "active");
    assert_eq!(adopted["owner"], "me");
}

#[test]
fn t27_mcp_wt_tools_and_zero_behavior_change_without_wt() {
    let f = TestRepo::new(
        r#"
[queue]
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );

    // 1. Standard MQ flow without using `wt` must not create `.git/mq/leases`.
    f.commit_branch("plain", &[("plain.txt", "ok\n")]);
    f.submit("plain", "plain", &[]);
    let dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr["landed"].as_array().unwrap().len(), 1);
    assert!(
        !f.work.join(".git/mq/leases").exists(),
        "repos not using wt must have zero wt state files"
    );

    f.commit_branch("mcp-change", &[("mcp.txt", "ok")]);
    f.mq_json(&["brake", "set", "red"]);
    // 2. MCP exposes mq_wt_new, mq_wt_renew, mq_wt_dag, mq_wt_rm and executes them cleanly.
    let mut child = bin_cmd()
        .current_dir(&f.work)
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn git-mq mcp");
    {
        let stdin = child.stdin.as_mut().unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{{}}}}"#).unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{{"name":"mq_wt_new","arguments":{{"name":"mcp-wt","owner":"mcp-bot","kind":"repair"}}}}}}"#).unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{{"name":"mq_wt_renew","arguments":{{"name":"mcp-wt","ttl":3600}}}}}}"#).unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{{"name":"mq_wt_dag","arguments":{{}}}}}}"#).unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{{"name":"mq_wt_rm","arguments":{{"name":"mcp-wt"}}}}}}"#).unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{{"name":"mq_submit","arguments":{{"branch":"mcp-change","author_family":"google","author_model":"model two"}}}}}}"#).unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{{"name":"mq_submit","arguments":{{"author_family":"unknown"}}}}}}"#).unwrap();
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{{"name":"mq_wt_new","arguments":{{"name":"invalid","kind":"unknown"}}}}}}"#).unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let lines: Vec<Value> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 8);
    for response in &lines[6..] {
        assert_eq!(response["result"]["isError"], true);
        assert!(response["result"]["content"][0]["text"].as_str().unwrap().contains("unknown variant"));
    }
    let status = f.mq_json(&["status"]);
    let item = status["items"].as_array().unwrap().iter()
        .find(|item| item["branch"] == "mcp-change").unwrap();
    assert_eq!(item["author_family"], "google");
    assert_eq!(item["author_model"], "model two");
    let tools = lines[0]["result"]["tools"].as_array().unwrap();
    for expected in ["mq_wt_new", "mq_wt_renew", "mq_wt_dag", "mq_wt_rm"] {
        assert!(
            tools.iter().any(|t| t["name"] == expected),
            "missing MCP tool {expected}"
        );
    }
    for (tool, fields) in [("mq_submit", ["author_family", "author_model"]), ("mq_wt_new", ["kind", "locks"])] {
        let schema = &tools.iter().find(|t| t["name"] == tool).unwrap()["inputSchema"];
        for field in fields {
            assert!(!schema["properties"][field].is_null(), "{tool}.{field}");
        }
    }
    for resp in &lines[1..6] {
        assert!(
            resp["result"].get("isError").is_none(),
            "MCP tool call returned error: {resp}"
        );
    }
}

#[test]
fn t28_wt_adopt_scan_uses_trusted_origin_config_when_local_main_is_stale_and_skips_missing() {
    // Initial `.mq.toml` on both local `main` and `origin/main` has NO `[worktrees] protect`.
    let initial_cfg = r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#;
    let f = TestRepo::new(initial_cfg);

    // Create a clean unmanaged worktree `wt-publish` that will be protected by an upcoming
    // commit landing on `origin/main` while local `refs/heads/main` and working tree stay stale.
    let wt_publish = f._tmp.path().join("wt-publish");
    git(
        &f.work,
        &[
            "worktree",
            "add",
            "-b",
            "br-publish",
            wt_publish.to_str().unwrap(),
            "origin/main",
        ],
    );

    // Land a commit onto `origin/main` via `git mq submit` + `git mq drain --once` that adds
    // `[worktrees] protect = ["wt-publish"]`. `drain` advances `origin/main` and
    // `refs/remotes/origin/main` while local `refs/heads/main` and `f.work/.mq.toml` stay stale!
    let updated_cfg = r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[worktrees]
protect = ["wt-publish"]

[[gates]]
name = "ok"
run = "exit 0"
"#;
    f.commit_branch("add-protect", &[(".mq.toml", updated_cfg)]);
    f.submit("add-protect", "add-protect", &[]);
    let dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr["landed"].as_array().unwrap().len(), 1);

    // Verify precondition: local `main` and working tree `.mq.toml` are stale (lack `wt-publish`),
    // while `origin/main:.mq.toml` has `protect = ["wt-publish"]`.
    assert_ne!(
        git(&f.work, &["rev-parse", "refs/heads/main"]),
        git(&f.work, &["rev-parse", "refs/remotes/origin/main"]),
        "local main must remain stale behind origin/main"
    );
    assert!(
        !fs::read_to_string(f.work.join(".mq.toml"))
            .unwrap()
            .contains("wt-publish"),
        "stale working tree .mq.toml must not contain wt-publish"
    );
    assert!(
        git(&f.work, &["show", "refs/remotes/origin/main:.mq.toml"]).contains("wt-publish"),
        "trusted origin/main:.mq.toml must protect wt-publish"
    );

    // Add a clean non-protected worktree (should be reaped), a missing unlocked worktree
    // (should be pruned FIRST), and a locked missing worktree (cannot be git-pruned, must be
    // skipped and NEVER adopted as Claimable).
    let clean_reap = f._tmp.path().join("clean-reap-wt");
    git(
        &f.work,
        &[
            "worktree",
            "add",
            "-b",
            "br-reap",
            clean_reap.to_str().unwrap(),
            "origin/main",
        ],
    );
    backdate_worktree_git_files(&clean_reap, 600);

    let gone_wt = f._tmp.path().join("gone-wt");
    git(
        &f.work,
        &[
            "worktree",
            "add",
            "-b",
            "br-gone",
            gone_wt.to_str().unwrap(),
            "origin/main",
        ],
    );
    fs::remove_dir_all(&gone_wt).unwrap();

    let locked_gone_wt = f._tmp.path().join("locked-gone-wt");
    git(
        &f.work,
        &[
            "worktree",
            "add",
            "-b",
            "br-locked-gone",
            locked_gone_wt.to_str().unwrap(),
            "origin/main",
        ],
    );
    git(&f.work, &["worktree", "lock", locked_gone_wt.to_str().unwrap()]);
    fs::remove_dir_all(&locked_gone_wt).unwrap();

    // Run `git mq wt adopt --scan` from the stale local working tree!
    let scan = f.mq_json(&["wt", "adopt", "--scan"]);

    let skipped: Vec<&str> = scan["skipped"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    let reaped: Vec<&str> = scan["reaped"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    let pruned: Vec<&str> = scan["pruned"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    let claimable: Vec<&str> = scan["adopted_claimable"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();

    // `wt-publish` MUST be protected from `origin/main:.mq.toml`: in `skipped`, NOT `reaped`, and intact on disk!
    assert!(
        wt_publish.exists(),
        "protected wt-publish must NOT be deleted when local main is stale"
    );
    assert!(
        skipped.iter().any(|p| p.ends_with("wt-publish")),
        "wt-publish must be in skipped list; scan={scan}"
    );
    assert!(
        !reaped.iter().any(|p| p.ends_with("wt-publish")),
        "wt-publish must NOT be in reaped list; scan={scan}"
    );

    // Non-protected clean worktree WAS reaped.
    assert!(!clean_reap.exists(), "clean-reap-wt must be reaped");
    assert!(
        reaped.iter().any(|p| p.ends_with("clean-reap-wt")),
        "clean-reap-wt must be in reaped list; scan={scan}"
    );

    // Unlocked missing worktree was pruned FIRST; locked missing worktree was skipped;
    // NEITHER was adopted as Claimable!
    assert!(
        pruned.iter().any(|p| p.ends_with("gone-wt")),
        "gone-wt must be pruned; scan={scan}"
    );
    assert!(
        skipped.iter().any(|p| p.ends_with("locked-gone-wt")),
        "locked missing worktree must be skipped; scan={scan}"
    );
    assert!(
        claimable.is_empty(),
        "no missing worktree may ever be adopted as Claimable; scan={scan}"
    );
}

fn backdate_worktree_git_files(wt_dir: &Path, age_secs: u64) {
    let raw_gd = git(wt_dir, &["rev-parse", "--git-dir"]);
    let gd = PathBuf::from(raw_gd.trim());
    let git_dir = if gd.is_absolute() { gd } else { wt_dir.join(gd) };
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(age_secs);
    for entry in ["index", "HEAD"] {
        let p = git_dir.join(entry);
        if p.exists() {
            fs::OpenOptions::new()
                .write(true)
                .open(&p)
                .unwrap()
                .set_modified(old)
                .unwrap();
        }
    }
}

#[test]
fn t29_wt_adopt_scan_protects_live_queued_and_recent_worktrees_and_avoids_double_wt_prefix() {
    let f = TestRepo::new(
        r#"
[queue]
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );

    // 1. Unmanaged worktree whose HEAD is currently Queued in state.json (even backdated > 5 min!)
    let queued_wt = f._tmp.path().join("unmanaged-queued");
    git(
        &f.work,
        &["worktree", "add", "-b", "br-queued", queued_wt.to_str().unwrap(), "origin/main"],
    );
    fs::write(queued_wt.join("q.txt"), "queued work\n").unwrap();
    git(&queued_wt, &["add", "q.txt"]);
    git(&queued_wt, &["commit", "-m", "queued work"]);
    let _q_id = f.submit("br-queued", "br-queued", &[]);
    backdate_worktree_git_files(&queued_wt, 600);

    // 2. Unmanaged worktree whose HEAD matches a Testing item in state.json (even backdated > 5 min!)
    let testing_wt = f._tmp.path().join("unmanaged-testing");
    git(
        &f.work,
        &["worktree", "add", "-b", "br-testing", testing_wt.to_str().unwrap(), "origin/main"],
    );
    fs::write(testing_wt.join("t.txt"), "testing work\n").unwrap();
    git(&testing_wt, &["add", "t.txt"]);
    git(&testing_wt, &["commit", "-m", "testing work"]);
    let t_id = f.submit("br-testing", "br-testing", &[]);
    // Mark t_id as Testing in ledger.log to simulate an active drain.
    {
        let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
        let _lock = git_mq::engine::lock::StateLock::acquire_blocking(&paths).unwrap();
        let mut state_val = git_mq::engine::ledger_io::load_queue_state(&paths)
            .unwrap()
            .unwrap();
        for it in &mut state_val.items {
            if it.id == t_id {
                it.state = git_mq::core::state::ItemState::Testing;
            }
        }
        git_mq::engine::ledger_io::save_queue_state_locked(&paths, None, &state_val, 0).unwrap();
    }
    backdate_worktree_git_files(&testing_wt, 600);

    // 3. Freshly modified unmanaged worktree (mtime < 300s, NOT in state.json).
    let fresh_wt = f._tmp.path().join("fresh-worker");
    git(
        &f.work,
        &["worktree", "add", "-b", "br-fresh", fresh_wt.to_str().unwrap(), "origin/main"],
    );
    fs::write(fresh_wt.join("fresh.txt"), "active edits\n").unwrap();

    // 4. Stale unmanaged worktree whose folder name already starts with `wt-` (backdated > 5 min).
    let wt_prefixed = f._tmp.path().join("wt-stale-orphan");
    git(
        &f.work,
        &[
            "worktree",
            "add",
            "-b",
            "br-wt-prefixed",
            wt_prefixed.to_str().unwrap(),
            "origin/main",
        ],
    );
    fs::write(wt_prefixed.join("orphan.txt"), "stale work\n").unwrap();
    git(&wt_prefixed, &["add", "orphan.txt"]);
    git(&wt_prefixed, &["commit", "-m", "stale orphan"]);
    backdate_worktree_git_files(&wt_prefixed, 600);

    let scan = f.mq_json(&["wt", "adopt", "--scan"]);
    let skipped: Vec<&str> = scan["skipped"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(
        skipped.iter().any(|p| p.ends_with("unmanaged-queued")),
        "queued unmanaged worktree must be skipped; scan={scan}"
    );
    assert!(
        skipped.iter().any(|p| p.ends_with("unmanaged-testing")),
        "testing unmanaged worktree must be skipped; scan={scan}"
    );
    assert!(
        skipped.iter().any(|p| p.ends_with("fresh-worker")),
        "recently-modified unmanaged worktree must be skipped; scan={scan}"
    );
    assert!(queued_wt.exists());
    assert!(testing_wt.exists());
    assert!(fresh_wt.exists());

    // Only `wt-stale-orphan` was adopted as Claimable, and its card ID must NOT have double `wt-wt-` prefix!
    assert_eq!(
        scan["adopted_claimable"],
        serde_json::json!(["wt-stale-orphan"]),
        "scan={scan}"
    );
    let fails = f.mq_json(&["failures", "--all"]);
    let card = fails
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["lease_id"].as_str() == Some("wt-stale-orphan"))
        .expect("abandoned card for wt-stale-orphan");
    assert_eq!(
        card["item_id"].as_str().unwrap(),
        "wt-stale-orphan",
        "must not double-prefix wt-wt-: card={card}"
    );
    assert!(
        !card["item_id"].as_str().unwrap().starts_with("wt-wt-"),
        "no wt-wt- prefix allowed"
    );

    // `failures --id` and `claim` both resolve cleanly without double prefix.
    let by_id = f.mq_json(&["failures", "--id", "wt-stale-orphan"]);
    assert_eq!(by_id.as_array().unwrap().len(), 1);
    let claimed = f.mq_json(&["claim", "wt-stale-orphan", "--owner", "fixer-1"]);
    assert_eq!(claimed["status"], "claimed");
    assert_eq!(claimed["lease"]["item_id"], "wt-stale-orphan");
}

#[test]
fn t30_submit_preflight_rejects_conflict_and_respects_no_preflight_and_after_deps() {
    let f = TestRepo::new(
        r#"
[queue]
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );

    // Record base SHA, then land a change to shared.txt on origin/main.
    let orig_base = git(&f.work, &["rev-parse", "origin/main"]);
    f.commit_branch("land-first", &[("shared.txt", "line-from-main\n")]);
    f.submit("land-first", "land-first", &[]);
    let dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr["landed"].as_array().unwrap().len(), 1);

    // Create a conflicting branch based on orig_base touching shared.txt differently.
    git(&f.work, &["checkout", "-B", "conflict-br", orig_base.trim()]);
    fs::write(f.work.join("shared.txt"), "line-from-conflict-br\n").unwrap();
    git(&f.work, &["add", "shared.txt"]);
    git(&f.work, &["commit", "-m", "conflicting edit"]);
    git(&f.work, &["checkout", "main"]);

    // 1. Default `submit` MUST refuse BEFORE enqueuing with conflicted_files and next_action!
    let (code, stdout, stderr) = f.mq(&["submit", "--branch", "conflict-br", "--name", "conflict-br"]);
    assert_eq!(code, 1, "preflight must reject conflicting branch; stdout={stdout} stderr={stderr}");
    let val: Value = serde_json::from_str(&stdout).expect("json preflight rejection");
    assert_eq!(val["status"], "preflight_conflict");
    assert!(
        val["conflicted_files"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some("shared.txt")),
        "expected shared.txt in conflicted_files; val={val}"
    );
    let next = val["next_action"].as_str().unwrap();
    assert!(
        next.contains("git mq sync") && next.contains("main"),
        "next_action must guide user to git mq sync onto main: {next}"
    );

    // Verify NOTHING was enqueued (0 queued items, 0 local queue refs).
    let st = f.mq_json(&["status"]);
    assert_eq!(st["counts"]["queued"], 0, "conflict must not be enqueued; st={st}");
    let qrefs = git(&f.work, &["for-each-ref", "refs/mq/queue/"]);
    assert!(qrefs.trim().is_empty(), "no queue ref should be created on preflight reject");

    // 2. `--no-preflight` overrides and enqueues cleanly.
    let forced_id = f.submit("conflict-br", "conflict-forced", &["--no-preflight"]);
    assert!(!forced_id.is_empty());
    let _ = f.mq_json(&["cancel", &forced_id]);

    // 3. Unlanded `--after` dependency skips preflight cleanly and allows enqueuing!
    f.commit_branch("dep-br", &[("dep.txt", "dep\n")]);
    let dep_id = f.submit("dep-br", "dep-br", &[]);
    let stacked_id = f.submit("conflict-br", "conflict-after-dep", &["--after", &dep_id]);
    assert!(!stacked_id.is_empty());
}

#[test]
fn t31_auto_drain_config_and_submit_drain_flag_nonblocking_and_lock_safe() {
    let tmp = TempDir::new().unwrap();
    let marker = tmp.path().join("gate-ran");
    let cfg = format!(
        r#"
[queue]
batch_size = 4

[[gates]]
name = "slow-ok"
run = "sleep 0.4 && touch '{}'"
"#,
        marker.display()
    );
    let f = TestRepo::new(&cfg);

    // 1. `submit --drain` returns immediately (before the 0.4s gate finishes) and lands in background!
    f.commit_branch("feat-auto-1", &[("auto1.txt", "1\n")]);
    let t0 = std::time::Instant::now();
    let sub1 = f.mq_json(&["submit", "--branch", "feat-auto-1", "--name", "auto1", "--drain"]);
    let elapsed = t0.elapsed();
    let id1 = sub1["id"].as_str().unwrap().to_string();
    assert_eq!(sub1["auto_drain_spawned"], true, "sub1={sub1}");
    assert!(
        !marker.exists(),
        "submit --drain must return before background gate finishes (elapsed={elapsed:?})"
    );

    // Wait for background auto-drain to land id1.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let st = f.mq_json(&["status"]);
        if st["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|it| it["id"].as_str() == Some(id1.as_str()) && it["state"]["state"] == "landed")
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for auto-drain to land {id1}; status={st}"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(f.work.join(".git/mq/logs/auto-drain.log").exists());

    // 2. Holding DrainLock while running `submit --drain` MUST succeed with zero error and NOT spawn.
    let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
    let lock_guard = git_mq::engine::lock::DrainLock::acquire_blocking(&paths)
        .expect("acquire drain lock");
    f.commit_branch("feat-auto-locked", &[("auto_locked.txt", "2\n")]);
    let sub_locked = f.mq_json(&[
        "submit",
        "--branch",
        "feat-auto-locked",
        "--name",
        "auto-locked",
        "--drain",
    ]);
    assert_eq!(sub_locked["state"]["state"], "queued");
    assert!(
        sub_locked.get("auto_drain_spawned").is_none(),
        "must not spawn when DrainLock is already held; sub_locked={sub_locked}"
    );
    drop(lock_guard);
    let _ = f.mq_json(&["drain", "--once"]);

    // 3. `[queue] auto_drain = true` in `.mq.toml` drains automatically WITHOUT `--drain` flag!
    let auto_cfg = r#"
[queue]
batch_size = 4
auto_drain = true

[[gates]]
name = "fast-ok"
run = "exit 0"
"#;
    f.commit_branch("enable-auto-drain", &[(".mq.toml", auto_cfg)]);
    f.submit("enable-auto-drain", "enable-auto", &[]);
    let dr_cfg = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr_cfg["landed"].as_array().unwrap().len(), 1);

    f.commit_branch("feat-auto-cfg", &[("auto_cfg.txt", "3\n")]);
    let sub_cfg = f.mq_json(&["submit", "--branch", "feat-auto-cfg", "--name", "auto-cfg"]);
    let id_cfg = sub_cfg["id"].as_str().unwrap().to_string();
    assert_eq!(sub_cfg["auto_drain_spawned"], true, "sub_cfg={sub_cfg}");

    let deadline2 = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let st = f.mq_json(&["status"]);
        if st["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|it| it["id"].as_str() == Some(id_cfg.as_str()) && it["state"]["state"] == "landed")
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline2,
            "timed out waiting for [queue].auto_drain to land {id_cfg}; status={st}"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

#[test]
fn t32_status_anchors_target_sha_to_origin_when_local_main_is_stale() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );

    let local_main_before = git(&f.work, &["rev-parse", "refs/heads/main"]);

    // Land 2 commits onto origin/main while leaving local `refs/heads/main` stale!
    f.commit_branch("adv-1", &[("adv1.txt", "1\n")]);
    f.submit("adv-1", "adv-1", &[]);
    let dr1 = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr1["landed"].as_array().unwrap().len(), 1);

    f.commit_branch("adv-2", &[("adv2.txt", "2\n")]);
    f.submit("adv-2", "adv-2", &[]);
    let dr2 = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr2["landed"].as_array().unwrap().len(), 1);

    let origin_main = git(&f.work, &["rev-parse", "refs/remotes/origin/main"]);
    let local_main = git(&f.work, &["rev-parse", "refs/heads/main"]);
    assert_eq!(local_main, local_main_before, "local main must remain stale");
    assert_ne!(local_main, origin_main, "origin/main must be ahead of local main");

    // Submit another branch from stale checkout and run `status` on stale local main.
    f.commit_branch("adv-3", &[("adv3.txt", "3\n")]);
    let _id3 = f.submit("adv-3", "adv-3", &[]);

    let st = f.mq_json(&["status"]);
    assert_eq!(
        st["target_sha"].as_str().unwrap(),
        origin_main.trim(),
        "status target_sha must anchor to origin/main, not stale local main; st={st}"
    );
    assert_eq!(
        st["behind_target"].as_u64().unwrap(),
        2,
        "stale local main checkout must report behind_target=2 relative to origin/main; st={st}"
    );

    // Persisted queue state in ledger.log must also stay anchored to origin/main!
    let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
    let raw_state = git_mq::engine::ledger_io::load_queue_state(&paths)
        .unwrap()
        .unwrap();
    assert_eq!(
        raw_state.target_sha.as_str(),
        origin_main.trim(),
        "ledger.log target_sha must never be overwritten with stale local main"
    );
}

#[test]
fn t33_submit_next_action_guides_watch_and_replaces() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );

    f.commit_branch("feat-watch", &[("watch.txt", "1\n")]);
    let sub = f.mq_json(&["submit", "--branch", "feat-watch", "--name", "feat-watch"]);
    let id = sub["id"].as_str().expect("submit id");
    let next = sub["next_action"].as_str().expect("submit next_action");
    assert!(
        next.contains(&format!("git mq watch {id}")),
        "submit next_action must guide `git mq watch <id>`: {next}"
    );
    assert!(
        next.contains(&format!("--replaces {id}")),
        "submit next_action must guide `--replaces <id>`: {next}"
    );
}

#[test]
fn t34_submit_wait_lands_quarantines_and_defers_fixer() {
    let tmp = TempDir::new().unwrap();
    let fixer_marker = tmp.path().join("fixer-ran");
    let cfg = format!(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "check"
run = "test ! -f BAD_FILE"

[fixer]
command = "touch '{m}' && exit 0"
max_concurrent = 2
max_attempts = 2

[hooks]
on_fail = 'git mq fix --item "$MQ_ITEM_ID"'
"#,
        m = fixer_marker.display()
    );
    let f = TestRepo::new(&cfg);

    let bin_dir = bin().parent().unwrap().to_path_buf();
    let orig_path = std::env::var_os("PATH").unwrap_or_default();
    let mut paths = vec![bin_dir];
    paths.extend(std::env::split_paths(&orig_path));
    let test_path = std::env::join_paths(paths).unwrap();

    // 1. `submit --wait --drain` on a passing commit: exits 0 with single landed JSON object.
    f.commit_branch("feat-pass", &[("good.txt", "ok\n")]);
    let out_pass = bin_cmd()
        .current_dir(&f.work)
        .env("PATH", &test_path)
        .args(["submit", "--branch", "feat-pass", "--name", "pass", "--wait", "--drain", "--poll-ms", "25"])
        .output()
        .expect("spawn submit --wait pass");
    assert_eq!(
        out_pass.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out_pass.stdout),
        String::from_utf8_lossy(&out_pass.stderr)
    );
    let pass_json: Value =
        serde_json::from_slice(&out_pass.stdout).expect("single valid JSON object on stdout");
    assert_eq!(pass_json["state"]["state"], "landed");
    assert!(pass_json["landed_sha"].as_str().is_some());
    let pass_id = pass_json["id"].as_str().unwrap();
    assert!(!f.work.join(".git/mq/watchers").join(format!("{pass_id}.pid")).exists());

    // 2. `submit --wait --drain` on a failing commit: exits 1 with <=2 KB failure card JSON
    //    AND WatchGuard is registered before drain spawns, so on_fail `git mq fix` skips!
    f.commit_branch("feat-fail", &[("BAD_FILE", "boom\n")]);
    let out_fail = bin_cmd()
        .current_dir(&f.work)
        .env("PATH", &test_path)
        .args(["submit", "--branch", "feat-fail", "--name", "fail", "--wait", "--drain", "--poll-ms", "25"])
        .output()
        .expect("spawn submit --wait fail");
    assert_eq!(
        out_fail.status.code(),
        Some(1),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out_fail.stdout),
        String::from_utf8_lossy(&out_fail.stderr)
    );
    assert!(out_fail.stdout.len() <= 2048, "failure card exceeded 2048 bytes");
    let fail_json: Value =
        serde_json::from_slice(&out_fail.stdout).expect("single failure card JSON on stdout");
    assert_eq!(fail_json["reason"], "gate_failed");
    assert_eq!(fail_json["gate"], "check");
    let fail_id = fail_json["item_id"].as_str().unwrap();
    assert!(
        !fixer_marker.exists(),
        "on_fail fixer must defer to active `submit --wait` watcher"
    );
    assert!(!f
        .work
        .join(".git/mq/watchers")
        .join(format!("{fail_id}.pid"))
        .exists());

    // Quarantine is visible before the previous background drain finishes its hook.
    // Wait for it to stop accepting work before returning so TempDir tears down cleanly.
    let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
    for _ in 0..200 {
        if !git_mq::engine::lock::DrainLock::is_held(&paths) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert!(!git_mq::engine::lock::DrainLock::is_held(&paths));
    assert!(
        !fixer_marker.exists(),
        "submit --wait must suppress the fixer"
    );
}

#[test]
fn t35_cancel_and_replace_prune_state_retarget_deps_and_clean_refs() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "ok"
run = "exit 0"
"#,
    );

    // 1. Cancelling an unwatched queued item prunes it from state.json, excludes it from stats,
    //    and leaves no stale queue ref or quarantined count.
    f.commit_branch("feat-c1", &[("c1.txt", "1\n")]);
    let c1 = f.submit("feat-c1", "c1", &[]);
    let canc1 = f.mq_json(&["cancel", &c1]);
    assert_eq!(canc1["id"], c1);

    let st1 = f.mq_json(&["status"]);
    assert!(
        !st1["items"].as_array().unwrap().iter().any(|i| i["id"] == c1),
        "cancelled unwatched item must be pruned from status.items: {st1}"
    );
    assert_eq!(st1["counts"]["quarantined"], 0);
    assert!(!st1["next_action"].as_str().unwrap().contains("quarantined"));
    let stats1 = f.mq_json(&["stats"]);
    assert_eq!(stats1["quarantined"], 0);
    let qrefs1 = git(&f.work, &["for-each-ref", "--format=%(refname)", "refs/mq/queue/"]);
    assert!(!qrefs1.contains(&c1), "queue ref for cancelled item must be deleted: {qrefs1}");

    // 2. Submitting `--replaces <old>` for a queued item deletes its queue ref, prunes old from
    //    state.json, retargets queued children's `after` to new, and lands both together!
    f.commit_branch("feat-old", &[("old.txt", "v1\n")]);
    let old_id = f.submit("feat-old", "old", &[]);
    f.commit_branch("feat-child", &[("child.txt", "child\n")]);
    let child_id = f.submit("feat-child", "child", &["--after", &old_id]);

    f.commit_branch("feat-new", &[("old.txt", "v2\n")]);
    let new_id = f.submit("feat-new", "new", &["--replaces", &old_id]);

    let qrefs2 = git(&f.work, &["for-each-ref", "--format=%(refname)", "refs/mq/queue/"]);
    assert!(!qrefs2.contains(&old_id), "old queue ref must be deleted on --replaces: {qrefs2}");
    let st2 = f.mq_json(&["status"]);
    assert!(
        !st2["items"].as_array().unwrap().iter().any(|i| i["id"] == old_id),
        "replaced item must be pruned from status.items: {st2}"
    );
    let child_entry = st2["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["id"] == child_id)
        .expect("child present");
    let child_after: Vec<&str> = child_entry["after"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert_eq!(child_after, vec![new_id.as_str()]);

    let dr2 = f.mq_json(&["drain", "--once"]);
    let landed2: Vec<&str> = dr2["landed"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(landed2.contains(&new_id.as_str()) && landed2.contains(&child_id.as_str()), "dr2={dr2}");
    assert!(dr2["quarantined"].as_array().unwrap().is_empty());
    assert_eq!(f.mq_json(&["stats"])["quarantined"], 0);

    // 3. Cancelling a parent cascades to its queued dependents (they can never land without it):
    //    both are cancelled atomically, the child never lands, and both prune (no watchers).
    f.commit_branch("feat-p", &[("p.txt", "p\n")]);
    let p_id = f.submit("feat-p", "p", &[]);
    f.commit_branch("feat-blocked", &[("blocked.txt", "b\n")]);
    let blocked_id = f.submit("feat-blocked", "blocked", &["--after", &p_id]);

    let cancelled = f.mq_json(&["cancel", &p_id]);
    assert_eq!(cancelled["cascaded"].as_array().unwrap(), &vec![Value::String(blocked_id.clone())]);
    let dr3 = f.mq_json(&["drain", "--once"]);
    assert!(
        !dr3["landed"].as_array().unwrap().iter().any(|v| v == &blocked_id),
        "blocked child must NEVER land after parent cancel: {dr3}"
    );
    let st3_after = f.mq_json(&["status"]);
    assert!(
        !st3_after["items"].as_array().unwrap().iter().any(|i| i["id"] == p_id || i["id"] == blocked_id),
        "cancelled parent and cascaded child must prune: {st3_after}"
    );

    // 4. Cancelling an item with an active watcher pid keeps it until watcher exits.
    f.commit_branch("feat-w", &[("w.txt", "w\n")]);
    let w_id = f.submit("feat-w", "w", &[]);
    let watchers_dir = f.work.join(".git/mq/watchers");
    fs::create_dir_all(&watchers_dir).unwrap();
    let pid_file = watchers_dir.join(format!("{w_id}.pid"));
    fs::write(&pid_file, std::process::id().to_string()).unwrap();

    let _ = f.mq_json(&["cancel", &w_id]);
    let st4_watched = f.mq_json(&["status"]);
    assert!(
        st4_watched["items"].as_array().unwrap().iter().any(|i| i["id"] == w_id),
        "watched cancelled item must remain until watcher exits: {st4_watched}"
    );

    fs::remove_file(&pid_file).unwrap();
    let _ = f.mq_json(&["pause"]);
    let _ = f.mq_json(&["resume"]);
    let st4_after = f.mq_json(&["status"]);
    assert!(
        !st4_after["items"].as_array().unwrap().iter().any(|i| i["id"] == w_id),
        "cancelled item must prune once watcher exits: {st4_after}"
    );
}

#[test]
fn t37_background_fixer_records_completion_and_failure_metrics() {
    // 1. Background fixer exiting 0 records completed + cleans .pid file.
    let f_ok = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"

[[gates]]
name = "fail_once"
run = "test -f ok.txt"

[fixer]
command = "exit 0"
"#,
    );
    f_ok.commit_branch("bad-ok", &[("other.txt", "x\n")]);
    let ok_id = f_ok.submit("bad-ok", "bad-ok", &[]);
    let dr_ok = f_ok.mq_json(&["drain", "--once"]);
    assert_eq!(dr_ok["quarantined"].as_array().unwrap(), &vec![Value::String(ok_id.clone())]);

    let fix_ok = f_ok.mq_json(&["fix", "--item", &ok_id, "--background"]);
    assert_eq!(fix_ok["status"], "spawned");
    let pid_file = f_ok.work.join(format!(".git/mq/fixers/{ok_id}.pid"));
    for _ in 0..80 {
        if !pid_file.exists() {
            let st = f_ok.mq_json(&["stats"]);
            if st["history"]["fixes_completed"].as_u64().unwrap_or(0) >= 1 {
                break;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let st_ok = f_ok.mq_json(&["stats"]);
    assert_eq!(st_ok["history"]["fixes_dispatched"], 1, "stats={st_ok}");
    assert_eq!(st_ok["history"]["fixes_completed"], 1, "stats={st_ok}");
    assert_eq!(st_ok["history"]["fixes_failed"], 0, "stats={st_ok}");
    assert!(!pid_file.exists(), "detached fixer must clean up pid file");

    // 2. Background fixer exiting non-zero records failed + cleans .pid file.
    let f_bad = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"

[[gates]]
name = "fail_gate"
run = "exit 1"

[fixer]
command = "exit 2"
"#,
    );
    f_bad.commit_branch("bad-fail", &[("other.txt", "y\n")]);
    let fail_id = f_bad.submit("bad-fail", "bad-fail", &[]);
    let _ = f_bad.mq_json(&["drain", "--once"]);

    let fix_bad = f_bad.mq_json(&["fix", "--item", &fail_id, "--background"]);
    assert_eq!(fix_bad["status"], "spawned");
    let bad_pid = f_bad.work.join(format!(".git/mq/fixers/{fail_id}.pid"));
    for _ in 0..80 {
        if !bad_pid.exists() {
            let st = f_bad.mq_json(&["stats"]);
            if st["history"]["fixes_failed"].as_u64().unwrap_or(0) >= 1 {
                break;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let st_bad = f_bad.mq_json(&["stats"]);
    assert_eq!(st_bad["history"]["fixes_dispatched"], 1, "stats={st_bad}");
    assert_eq!(st_bad["history"]["fixes_failed"], 1, "stats={st_bad}");
    assert!(!bad_pid.exists(), "failed detached fixer must clean up pid file");
}

#[test]
fn t38_submit_reports_inflight_file_overlap_and_worktree_repro_and_lifetime_stats() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"

[[gates]]
name = "need_pass"
run = "test ! -f fail.flag"
"#,
    );

    // 1. In-flight file overlap warning across two queued items touching `shared.txt`.
    let wt_a = f.mq_json(&["wt", "new", "feat-a", "--owner", "a"]);
    let wt_a_path = PathBuf::from(wt_a["lease"]["path"].as_str().unwrap());
    fs::write(wt_a_path.join("shared.txt"), "from a\n").unwrap();
    git(&wt_a_path, &["add", "shared.txt"]);
    git(&wt_a_path, &["commit", "-m", "edit shared in a"]);
    let sub_a = serde_json::from_str::<Value>(&mq_in(&wt_a_path, &["--json", "submit"]).1).unwrap();
    let id_a = sub_a["id"].as_str().unwrap().to_string();

    let wt_b = f.mq_json(&["wt", "new", "feat-b", "--owner", "b"]);
    let wt_b_path = PathBuf::from(wt_b["lease"]["path"].as_str().unwrap());
    fs::write(wt_b_path.join("shared.txt"), "from b\n").unwrap();
    git(&wt_b_path, &["add", "shared.txt"]);
    git(&wt_b_path, &["commit", "-m", "edit shared in b"]);
    let sub_b = serde_json::from_str::<Value>(&mq_in(&wt_b_path, &["--json", "submit"]).1).unwrap();
    let overlaps = sub_b["overlaps"].as_array().expect("overlaps field present");
    assert_eq!(overlaps.len(), 1, "sub_b={sub_b}");
    assert_eq!(overlaps[0]["item_id"], id_a);
    assert_eq!(overlaps[0]["files"], serde_json::json!(["shared.txt"]));

    let _ = f.mq_json(&["cancel", sub_b["id"].as_str().unwrap()]);
    let _ = f.mq_json(&["cancel", &id_a]);

    // 2. Quarantined worktree emits worktree-aware retry_command (no `git checkout -B`)
    //    and lifetime gate_failure_count survives `--replaces` prune.
    let wt_fix = f.mq_json(&["wt", "new", "fixable", "--owner", "agent"]);
    let wt_fix_path = PathBuf::from(wt_fix["lease"]["path"].as_str().unwrap());
    fs::write(wt_fix_path.join("fail.flag"), "1\n").unwrap();
    git(&wt_fix_path, &["add", "fail.flag"]);
    git(&wt_fix_path, &["commit", "-m", "fails gate"]);
    let bad_sub = serde_json::from_str::<Value>(&mq_in(&wt_fix_path, &["--json", "submit"]).1).unwrap();
    let bad_id = bad_sub["id"].as_str().unwrap().to_string();

    let dr1 = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr1["quarantined"].as_array().unwrap(), &vec![Value::String(bad_id.clone())]);

    let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
    let fail_json: Value = serde_json::from_str(
        &git_mq::engine::ledger_io::load_failure_card_json(&paths, &bad_id)
            .expect("failure card must exist in ledger.log"),
    )
    .unwrap();
    let retry_cmd = fail_json["retry_command"].as_str().unwrap();
    assert!(!retry_cmd.contains("git checkout -B"), "retry_command={retry_cmd}");
    assert!(
        retry_cmd.contains(&wt_fix_path.display().to_string()),
        "retry_command should target leased worktree: {retry_cmd}"
    );

    // Claim quarantined lease, fix in worktree, and replace.
    let _ = f.mq_json(&["claim", &bad_id, "--owner", "agent"]);
    fs::remove_file(wt_fix_path.join("fail.flag")).unwrap();
    fs::write(wt_fix_path.join("clean.txt"), "ok\n").unwrap();
    git(&wt_fix_path, &["add", "-A"]);
    git(&wt_fix_path, &["commit", "-m", "fixed"]);
    let (s2_rc, s2_out, s2_err) = mq_in(&wt_fix_path, &["--json", "submit", "--replaces", &bad_id]);
    assert_eq!(s2_rc, 0, "resubmit failed: stdout={s2_out} stderr={s2_err}");
    let dr2 = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr2["landed"].as_array().unwrap().len(), 1, "dr2={dr2}");

    let st = f.mq_json(&["stats"]);
    assert_eq!(st["quarantined"], 0, "active quarantined cleared: {st}");
    assert_eq!(st["gate_failure_count"], 1, "lifetime gate_failure_count preserved: {st}");
    assert!(
        st["failure_rate"].as_f64().unwrap() > 0.4,
        "lifetime failure_rate must reflect replaced failure: {st}"
    );
}

#[cfg(unix)]
#[test]
fn t39_impact_scoping_fast_quarantine_bep_barrier_and_cli() {
    use std::os::unix::fs::PermissionsExt;

    let impact_script = r#"#!/usr/bin/env sh
set -eu
python3 -c '
import json, sys
req = json.load(sys.stdin)
res = {}
for ch in req["changes"]:
    cid = ch["id"]
    paths = ch["paths"]
    if any(p.endswith("BARRIER") for p in paths):
        res[cid] = {"mode": "barrier", "reason": "barrier file", "affected": [], "verify": []}
    elif any(p.startswith("shared/") or p.startswith("app/") for p in paths):
        res[cid] = {"mode": "scoped", "affected": ["//app:app_test"], "verify": ["//app:app_test"]}
    elif any(p.startswith("site/") for p in paths):
        res[cid] = {"mode": "scoped", "affected": ["//site:site_test"], "verify": ["//site:site_test"]}
    elif any(p.startswith("bad/") for p in paths):
        res[cid] = {"mode": "scoped", "affected": ["//bad:bad_test"], "verify": ["//bad:bad_test"]}
    else:
        res[cid] = {"mode": "scoped", "affected": [], "verify": ["//audit:legal_test"]}
print(json.dumps({"schema_version": 1, "results": res}))
'
"#;

    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[impact]
cmd = "sh ./mock_impact.sh"
universe = ["//..."]
timeout_secs = 30

[[gates]]
name = "verify"
run = "sh ./mock_gate.sh"
scope = "impact"
summary_format = "bazel_bep"
retry_patterns = ["transient network flake"]
max_retries = 1
"#,
    );

    fs::write(f.work.join("mock_impact.sh"), impact_script).unwrap();
    let gate_script = r#"#!/usr/bin/env sh
set -eu
count_file="$(git rev-parse --git-common-dir)/mock_gate_calls.txt"
n=0
if [ -f "$count_file" ]; then n=$(cat "$count_file"); fi
n=$((n + 1))
echo "$n" > "$count_file"
echo "${MQ_VERIFY_MODE}:$(tr '\n' ',' < "$MQ_VERIFY_TARGETS_FILE")" >> "$(git rev-parse --git-common-dir)/mock_gate_modes.txt"
if [ -f bad/fail.txt ] && [ ! -f mock_flaked ]; then
  :
fi
if [ -f bad/fail.txt ]; then
  printf '{"id":{"testSummary":{"label":"//bad:bad_test"}},"testSummary":{"overallStatus":"FAILED"}}\n' > "$MQ_SUMMARY_JSON"
  exit 1
fi
printf '{"id":{"testSummary":{"label":"//site:site_test"}},"testSummary":{"overallStatus":"PASSED"}}\n' > "$MQ_SUMMARY_JSON"
"#;
    fs::write(f.work.join("mock_gate.sh"), gate_script).unwrap();
    for p in ["mock_impact.sh", "mock_gate.sh"] {
        let fp = f.work.join(p);
        let mut perms = fs::metadata(&fp).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&fp, perms).unwrap();
    }
    git(&f.work, &["add", "mock_impact.sh", "mock_gate.sh"]);
    git(&f.work, &["commit", "-m", "add mock impact and gate scripts"]);
    git(&f.work, &["push", "origin", "main"]);

    // Part 1: Independent batch [site-ok, docs-ok, bad-fail] -> fast quarantine `bad-fail` in 2 verify calls!
    let wt_site = f.mq_json(&["wt", "new", "site-ok", "--owner", "a"]);
    let p_site = PathBuf::from(wt_site["lease"]["path"].as_str().unwrap());
    fs::create_dir_all(p_site.join("site")).unwrap();
    fs::write(p_site.join("site/page.html"), "<p>ok</p>\n").unwrap();
    git(&p_site, &["add", "-A"]);
    git(&p_site, &["commit", "-m", "site ok"]);
    let sub_site = serde_json::from_str::<Value>(&mq_in(&p_site, &["--json", "submit"]).1).unwrap();

    let wt_doc = f.mq_json(&["wt", "new", "doc-ok", "--owner", "b"]);
    let p_doc = PathBuf::from(wt_doc["lease"]["path"].as_str().unwrap());
    fs::write(p_doc.join("NOTES.md"), "hello\n").unwrap();
    git(&p_doc, &["add", "-A"]);
    git(&p_doc, &["commit", "-m", "doc ok"]);
    let sub_doc = serde_json::from_str::<Value>(&mq_in(&p_doc, &["--json", "submit"]).1).unwrap();

    let wt_bad = f.mq_json(&["wt", "new", "bad-fail", "--owner", "c"]);
    let p_bad = PathBuf::from(wt_bad["lease"]["path"].as_str().unwrap());
    fs::create_dir_all(p_bad.join("bad")).unwrap();
    fs::write(p_bad.join("bad/fail.txt"), "boom\n").unwrap();
    git(&p_bad, &["add", "-A"]);
    git(&p_bad, &["commit", "-m", "bad fail"]);
    let sub_bad = serde_json::from_str::<Value>(&mq_in(&p_bad, &["--json", "submit"]).1).unwrap();

    // Verify `git mq impact` CLI on two independent branches before draining!
    let imp = f.mq_json(&["impact", sub_site["ref_name"].as_str().unwrap(), sub_bad["ref_name"].as_str().unwrap()]);
    assert_eq!(imp["independent"], true, "imp={imp}");

    let dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr["landed"].as_array().unwrap().len(), 2, "dr={dr}");
    assert_eq!(dr["quarantined"].as_array().unwrap(), &vec![Value::String(sub_bad["id"].as_str().unwrap().to_string())]);
    // Must only invoke the gate twice (initial batch failure -> quarantine bad directly -> verify [site, doc]).
    assert_eq!(dr["verify_calls"], 2, "expected 2 verify calls (fast quarantine): {dr}");
    let _ = sub_doc;

    let modes = fs::read_to_string(f.work.join(".git/mock_gate_modes.txt")).unwrap();
    assert!(modes.lines().next().unwrap().starts_with("scoped:"), "modes={modes}");
    assert!(modes.lines().nth(1).unwrap().starts_with("scoped://audit:legal_test,//site:site_test"), "modes={modes}");

    // Part 2: Barrier file falls back to `MQ_VERIFY_MODE=full` with universe targets.
    let wt_bar = f.mq_json(&["wt", "new", "bar-change", "--owner", "d"]);
    let p_bar = PathBuf::from(wt_bar["lease"]["path"].as_str().unwrap());
    fs::write(p_bar.join("BARRIER"), "1\n").unwrap();
    git(&p_bar, &["add", "-A"]);
    git(&p_bar, &["commit", "-m", "barrier edit"]);
    let _ = serde_json::from_str::<Value>(&mq_in(&p_bar, &["--json", "submit"]).1).unwrap();
    let dr_bar = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr_bar["landed"].as_array().unwrap().len(), 1, "dr_bar={dr_bar}");
    let modes2 = fs::read_to_string(f.work.join(".git/mock_gate_modes.txt")).unwrap();
    assert!(modes2.lines().last().unwrap() == "full://...,", "expected full universe fallback: {modes2}");

    // Part 3: Coupled failure (two items share `//app:app_test`) falls back to normal binary bisect (3 calls).
    let gate_script_coupled = r#"#!/usr/bin/env sh
set -eu
echo "${MQ_VERIFY_MODE}:$(tr '\n' ',' < "$MQ_VERIFY_TARGETS_FILE")" >> "$(git rev-parse --git-common-dir)/mock_gate_modes.txt"
if [ -f app/fail.txt ]; then
  printf '{"id":{"testSummary":{"label":"//app:app_test"}},"testSummary":{"overallStatus":"FAILED"}}\n' > "$MQ_SUMMARY_JSON"
  exit 1
fi
printf '{"id":{"testSummary":{"label":"//app:app_test"}},"testSummary":{"overallStatus":"PASSED"}}\n' > "$MQ_SUMMARY_JSON"
"#;
    let wt_g = f.mq_json(&["wt", "new", "update-gate", "--owner", "g"]);
    let p_g = PathBuf::from(wt_g["lease"]["path"].as_str().unwrap());
    fs::write(p_g.join("mock_gate.sh"), gate_script_coupled).unwrap();
    git(&p_g, &["add", "mock_gate.sh"]);
    git(&p_g, &["commit", "-m", "update gate for coupled check"]);
    let _ = serde_json::from_str::<Value>(&mq_in(&p_g, &["--json", "submit"]).1).unwrap();
    let _ = f.mq_json(&["drain", "--once"]);

    let wt_c1 = f.mq_json(&["wt", "new", "coupled-good", "--owner", "c1"]);
    let p_c1 = PathBuf::from(wt_c1["lease"]["path"].as_str().unwrap());
    fs::create_dir_all(p_c1.join("shared")).unwrap();
    fs::write(p_c1.join("shared/ok.txt"), "ok\n").unwrap();
    git(&p_c1, &["add", "-A"]);
    git(&p_c1, &["commit", "-m", "shared good"]);
    let sub_c1 = serde_json::from_str::<Value>(&mq_in(&p_c1, &["--json", "submit"]).1).unwrap();

    let wt_c2 = f.mq_json(&["wt", "new", "coupled-bad", "--owner", "c2"]);
    let p_c2 = PathBuf::from(wt_c2["lease"]["path"].as_str().unwrap());
    fs::create_dir_all(p_c2.join("app")).unwrap();
    fs::write(p_c2.join("app/fail.txt"), "bad\n").unwrap();
    git(&p_c2, &["add", "-A"]);
    git(&p_c2, &["commit", "-m", "app fail"]);
    let sub_c2 = serde_json::from_str::<Value>(&mq_in(&p_c2, &["--json", "submit"]).1).unwrap();

    let imp_coupled = f.mq_json(&[
        "impact",
        sub_c1["ref_name"].as_str().unwrap(),
        sub_c2["ref_name"].as_str().unwrap(),
    ]);
    assert_eq!(imp_coupled["independent"], false, "imp_coupled={imp_coupled}");
    assert_eq!(
        imp_coupled["overlapping_affected"],
        serde_json::json!(["//app:app_test"]),
        "imp_coupled={imp_coupled}"
    );

    let dr_coupled = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr_coupled["landed"].as_array().unwrap(), &vec![Value::String(sub_c1["id"].as_str().unwrap().to_string())]);
    assert_eq!(dr_coupled["quarantined"].as_array().unwrap(), &vec![Value::String(sub_c2["id"].as_str().unwrap().to_string())]);
    // Both share //app:app_test => suspects=[c1, c2] => normal binary bisect takes 3 verify calls (not 2!).
    assert_eq!(dr_coupled["verify_calls"], 3, "expected binary bisect fallback (3 calls): {dr_coupled}");

    // Verify SRE impact metrics in metrics.jsonl and `git mq stats --json`.
    let metrics_raw = fs::read_to_string(f.work.join(".git/mq/metrics.jsonl")).unwrap();
    let batch_events: Vec<Value> = metrics_raw
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["kind"] == "batch")
        .collect();
    assert_eq!(batch_events.len(), 4, "batch_events={batch_events:?}");
    assert_eq!(batch_events[0]["verify_mode"], "scoped");
    assert_eq!(batch_events[0]["barrier_class"], "none");
    assert_eq!(batch_events[0]["verify_calls"], 2);
    assert_eq!(batch_events[0]["scope_quarantines"], 1);
    assert!(batch_events[0]["targets_run"].as_u64().unwrap() > 0);
    assert_eq!(batch_events[1]["verify_mode"], "full");
    assert_eq!(batch_events[1]["barrier_class"], "structural");

    let stats_val = f.mq_json(&["stats"]);
    let impact_stats = &stats_val["golden_signals"]["impact"];
    assert!(impact_stats["scoped_batches"].as_u64().unwrap() >= 2, "stats={stats_val}");
    assert_eq!(impact_stats["scope_quarantines"], 1, "stats={stats_val}");
    assert!(
        impact_stats["barrier_classes"]["structural"].as_u64().unwrap() >= 1,
        "stats={stats_val}"
    );
    assert!(
        stats_val["golden_signals"]["latency"]["impact_secs"]["count"]
            .as_u64()
            .unwrap()
            >= 1,
        "stats={stats_val}"
    );
}

#[test]
fn t32_wt_slot_pool_reuse_overflow_dirty_archive_and_adopt_scan() {
    let tmp = TempDir::new().unwrap();
    let prune_log = tmp.path().join("prune.log");
    let cfg = format!(
        r#"
[queue]
batch_size = 4

[worktrees]
dir = ".worktrees"
pool_size = 2

[hooks]
on_prune = "echo $MQ_LEASE_ID:$MQ_OUTCOME >> '{}'"

[[gates]]
name = "ok"
run = "true"
"#,
        prune_log.display()
    );
    let f = TestRepo::new(&cfg);

    // 1. First lease allocates wt-slot-1.
    let wt1 = f.mq_json(&["wt", "new", "feat-a"]);
    let p1 = PathBuf::from(wt1["lease"]["path"].as_str().unwrap());
    assert_eq!(wt1["lease"]["slot"], "wt-slot-1");
    assert_eq!(p1.file_name().unwrap().to_str().unwrap(), "wt-slot-1");

    // 2. Removing clean feat-a parks wt-slot-1 (directory persists, detached HEAD, on_prune NOT called).
    let rm1 = f.mq_json(&["wt", "rm", "feat-a"]);
    assert_eq!(rm1["outcome"], "discarded");
    assert!(p1.exists(), "parked slot directory must stay on disk");
    assert_eq!(git(&p1, &["rev-parse", "--abbrev-ref", "HEAD"]), "HEAD");
    assert!(!prune_log.exists(), "parking a slot must not fire on_prune");

    // 3. `wt adopt --scan` must keep clean parked slot warm!
    let scan1 = f.mq_json(&["wt", "adopt", "--scan"]);
    assert_eq!(scan1["reaped"].as_array().unwrap().len(), 0, "scan1={scan1}");
    assert!(p1.exists(), "parked slot must survive wt adopt --scan");

    // 4. Next lease reuses wt-slot-1! Also test landing via submit + drain parks it cleanly.
    let wt2 = f.mq_json(&["wt", "new", "feat-b"]);
    let p2 = PathBuf::from(wt2["lease"]["path"].as_str().unwrap());
    assert_eq!(wt2["lease"]["slot"], "wt-slot-1");
    assert_eq!(p2, p1);
    fs::write(p2.join("b.txt"), "hello\n").unwrap();
    git(&p2, &["add", "b.txt"]);
    git(&p2, &["commit", "-m", "feat-b"]);
    let sub2 = serde_json::from_str::<Value>(&mq_in(&p2, &["--json", "submit"]).1).unwrap();
    let dr2 = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr2["landed"], serde_json::json!([sub2["id"].as_str().unwrap()]));
    assert!(p1.exists(), "landed slot must stay parked on disk");
    assert_eq!(git(&p1, &["rev-parse", "--abbrev-ref", "HEAD"]), "HEAD");
    assert!(!prune_log.exists(), "landing a slotted lease must not fire on_prune");

    // 5. Concurrent occupancy up to pool_size=2 + overflow to ephemeral dir!
    let w_a = f.mq_json(&["wt", "new", "conc-1"]);
    let w_b = f.mq_json(&["wt", "new", "conc-2"]);
    let w_c = f.mq_json(&["wt", "new", "conc-3"]);
    assert_eq!(w_a["lease"]["slot"], "wt-slot-1");
    assert_eq!(w_b["lease"]["slot"], "wt-slot-2");
    assert!(w_c["lease"]["slot"].is_null(), "overflow must have slot=None: {w_c}");
    let p_c = PathBuf::from(w_c["lease"]["path"].as_str().unwrap());
    assert_eq!(p_c.file_name().unwrap().to_str().unwrap(), "conc-3");

    // Removing overflow worktree removes directory and DOES fire on_prune.
    let rm_c = f.mq_json(&["wt", "rm", "conc-3"]);
    assert_eq!(rm_c["outcome"], "discarded");
    assert!(!p_c.exists(), "overflow worktree must be removed");
    let plog = fs::read_to_string(&prune_log).unwrap();
    assert!(plog.contains("conc-3:discarded"), "prune log={plog}");

    // 6. Dirty slot protection: dirty conc-1 cannot be removed without --archive/--force;
    //    `wt rm conc-1 --archive` archives FIRST then parks slot so next wt new reuses wt-slot-1!
    let p_a = PathBuf::from(w_a["lease"]["path"].as_str().unwrap());
    fs::write(p_a.join("dirty.txt"), "keep-me\n").unwrap();
    let (rc_dirty, _, _) = f.mq(&["wt", "rm", "conc-1"]);
    assert_ne!(rc_dirty, 0, "dirty slot must refuse bare wt rm");
    let rm_arch = f.mq_json(&["wt", "rm", "conc-1", "--archive"]);
    assert_eq!(rm_arch["outcome"], "archived");
    assert_eq!(
        git(&f.work, &["show", "refs/mq/archived/conc-1:dirty.txt"]),
        "keep-me"
    );
    assert!(p_a.exists(), "archived slot stays parked");
    assert!(!p_a.join("dirty.txt").exists(), "parked slot must be clean");

    // Next wt new reuses wt-slot-1 while conc-2 still holds wt-slot-2.
    let w_d = f.mq_json(&["wt", "new", "conc-4"]);
    assert_eq!(w_d["lease"]["slot"], "wt-slot-1");
    assert_eq!(PathBuf::from(w_d["lease"]["path"].as_str().unwrap()), p_a);
}

#[test]
fn t33_wt_slot_pool_alias_symlinks_and_clean_ignored() {
    // 1. Default `clean_ignored = false` preserves gitignored build caches across park & reuse,
    //    while removing untracked files, and creates task-named symlink aliases on Unix.
    let cfg_keep = r#"
[queue]
batch_size = 4

[worktrees]
dir = ".worktrees"
pool_size = 2

[[gates]]
name = "ok"
run = "true"
"#;
    let f = TestRepo::new(cfg_keep);
    fs::write(f.work.join(".gitignore"), "target/\n").unwrap();
    git(&f.work, &["add", ".gitignore"]);
    git(&f.work, &["commit", "-m", "ignore target"]);
    git(&f.work, &["push", "origin", "main"]);

    // Pre-create an unrelated real directory at .worktrees/keep-dir to ensure alias logic never touches it.
    let real_user_dir = f.work.join(".worktrees/keep-dir");
    fs::create_dir_all(&real_user_dir).unwrap();
    fs::write(real_user_dir.join("note.txt"), "user\n").unwrap();

    let wt1 = f.mq_json(&["wt", "new", "feat-alpha", "--owner", "dev1"]);
    let p_slot = PathBuf::from(wt1["lease"]["path"].as_str().unwrap());
    let alias1 = PathBuf::from(
        wt1["lease"]["alias_path"]
            .as_str()
            .unwrap_or_else(|| panic!("expected alias_path in wt1={wt1}")),
    );
    assert_eq!(wt1["lease"]["slot"], "wt-slot-1");
    assert_eq!(alias1.file_name().unwrap().to_str().unwrap(), "feat-alpha");
    assert!(fs::symlink_metadata(&alias1).unwrap().file_type().is_symlink());
    assert_eq!(fs::read_link(&alias1).unwrap(), PathBuf::from("wt-slot-1"));

    // `wt dag` JSON includes `slot` and the task-named `alias_path`.
    let dag = f.mq_json(&["wt", "dag"]);
    assert_eq!(dag["nodes"][0]["slot"], "wt-slot-1", "dag={dag}");
    assert_eq!(dag["nodes"][0]["alias_path"], alias1.display().to_string(), "dag={dag}");

    // Write a gitignored cache file, commit feat.txt, and submit FROM the symlink!
    // Because target/ is gitignored, the worktree is clean for submit & safe_to_reap.
    fs::create_dir_all(alias1.join("target")).unwrap();
    fs::write(alias1.join("target/cached.o"), "warm-cache\n").unwrap();
    fs::write(alias1.join("feat.txt"), "alpha\n").unwrap();
    git(&alias1, &["add", "feat.txt"]);
    git(&alias1, &["commit", "-m", "feat alpha"]);
    let sub = mq_json_in(&alias1, &["--json", "submit"]);
    assert_eq!(sub["lease_id"], "feat-alpha");
    let dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr["landed"], serde_json::json!([sub["id"].as_str().unwrap()]));

    // Landing removes alias symlink and PRESERVES gitignored target/cached.o!
    assert!(fs::symlink_metadata(&alias1).is_err(), "alias symlink must be removed on land");
    assert_eq!(
        fs::read_to_string(p_slot.join("target/cached.o")).unwrap(),
        "warm-cache\n"
    );

    // Reusing the slot for feat-beta still sees target/cached.o and creates feat-beta -> wt-slot-1.
    // Adding an untracked file and parking via `wt rm --force` cleans scratch.tmp (`-fd`) while keeping target/cached.o.
    let wt2 = f.mq_json(&["wt", "new", "feat-beta"]);
    let alias2 = PathBuf::from(wt2["lease"]["alias_path"].as_str().unwrap());
    assert_eq!(alias2.file_name().unwrap().to_str().unwrap(), "feat-beta");
    assert_eq!(
        fs::read_to_string(alias2.join("target/cached.o")).unwrap(),
        "warm-cache\n"
    );
    fs::write(alias2.join("scratch.tmp"), "untracked-temp\n").unwrap();
    let rm2 = f.mq_json(&["wt", "rm", "feat-beta", "--force"]);
    assert!(
        fs::symlink_metadata(&alias2).is_err(),
        "alias2 symlink must be removed on force rm; rm2={rm2} wt2={wt2}"
    );
    assert!(!p_slot.join("scratch.tmp").exists(), "untracked scratch.tmp must be cleaned");
    assert_eq!(
        fs::read_to_string(p_slot.join("target/cached.o")).unwrap(),
        "warm-cache\n"
    );

    // Pre-existing real directory at .worktrees/keep-dir must never be overwritten or deleted!
    let wt_keep = f.mq_json(&["wt", "new", "keep-dir"]);
    assert!(wt_keep["lease"]["alias_path"].is_null(), "wt_keep={wt_keep}");
    assert!(real_user_dir.is_dir() && !fs::symlink_metadata(&real_user_dir).unwrap().file_type().is_symlink());
    assert_eq!(fs::read_to_string(real_user_dir.join("note.txt")).unwrap(), "user\n");
    let _ = f.mq_json(&["wt", "rm", "keep-dir"]);
    assert!(real_user_dir.join("note.txt").exists());

    // 2. Setting `clean_ignored = true` wipes gitignored files on park (`git clean -fdx`).
    let cfg_wipe = r#"
[queue]
batch_size = 4

[worktrees]
dir = ".worktrees"
pool_size = 2
clean_ignored = true
"#;
    git(&f.work, &["pull", "--ff-only", "origin", "main"]);
    fs::write(f.work.join(".mq.toml"), cfg_wipe).unwrap();
    git(&f.work, &["add", ".mq.toml"]);
    git(&f.work, &["commit", "-m", "enable clean_ignored"]);
    git(&f.work, &["push", "origin", "main"]);

    let wt3 = f.mq_json(&["wt", "new", "feat-wipe"]);
    let alias3 = PathBuf::from(wt3["lease"]["alias_path"].as_str().unwrap());
    fs::create_dir_all(alias3.join("target")).unwrap();
    fs::write(alias3.join("target/wipe_me.o"), "ephemeral\n").unwrap();
    assert!(alias3.join("target/wipe_me.o").exists());
    let _ = f.mq_json(&["wt", "rm", "feat-wipe"]);
    assert!(!p_slot.join("target/wipe_me.o").exists(), "clean_ignored=true must remove target/wipe_me.o");
}

fn item<'a>(st: &'a Value, id: &str) -> &'a Value {
    st["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["id"] == id)
        .unwrap_or_else(|| panic!("item {id} missing from status: {st}"))
}

/// StackOwnership.tla: a stack whose parent fails HOLDS; the owner's fix lands the whole stack
/// with no retry/restack by descendants, including when parent and child share one batch.
#[test]
fn t40_stack_holds_behind_owned_failure_and_fix_lands_whole_stack() {
    let f = TestRepo::new(
        r#"
[queue]
batch_size = 4
adaptive_batch = false

[[gates]]
name = "check"
run = "test ! -f bad_parent.txt"
"#,
    );
    f.commit_branch("parent-bad", &[("bad_parent.txt", "1\n")]);
    f.commit_branch("child", &[("child.txt", "1\n")]);
    f.commit_branch("grandchild", &[("grandchild.txt", "1\n")]);
    f.commit_branch("unrelated", &[("unrelated.txt", "1\n")]);
    let p_id = f.submit("parent-bad", "parent", &["--owner", "alice"]);
    let c_id = f.submit("child", "child", &["--after", &p_id, "--owner", "bob"]);
    let g_id = f.submit("grandchild", "grandchild", &["--after", &c_id, "--owner", "carol"]);
    let u_id = f.submit("unrelated", "unrelated", &[]);

    // One batch [parent, child, grandchild, unrelated] fails; bisect isolates the parent and the
    // stack above it returns to Queued (held), while the unrelated item still lands.
    let rep = f.mq_json(&["drain", "--once"]);
    assert_eq!(rep["quarantined"].as_array().unwrap(), &vec![Value::String(p_id.clone())], "{rep}");
    let st = f.mq_json(&["status"]);
    assert_eq!(item(&st, &p_id)["state"]["state"], "quarantined");
    assert_eq!(item(&st, &c_id)["state"]["state"], "queued", "{st}");
    assert_eq!(item(&st, &g_id)["state"]["state"], "queued", "{st}");
    assert_eq!(item(&st, &u_id)["state"]["state"], "landed", "{st}");
    let blocked: Vec<&str> = st["blocked"].as_array().unwrap().iter().filter_map(|b| b["item_id"].as_str()).collect();
    assert!(blocked.contains(&c_id.as_str()) && blocked.contains(&g_id.as_str()), "{st}");

    // Draining again does nothing to the held stack (no dep_failed, no landing).
    let again = f.mq_json(&["drain", "--once"]);
    assert!(again["quarantined"].as_array().unwrap().is_empty(), "{again}");
    assert!(again["landed"].as_array().unwrap().is_empty(), "{again}");

    // The owner fixes the parent; descendants follow the replacement automatically.
    f.commit_branch("parent-fixed", &[("parent.txt", "fixed\n")]);
    let fixed = f.mq_json(&["submit", "--branch", "parent-fixed", "--name", "parent", "--replaces", &p_id]);
    let fixed_id = fixed["id"].as_str().unwrap().to_string();
    let st2 = f.mq_json(&["status"]);
    assert_eq!(item(&st2, &c_id)["after"][0], fixed_id, "child rewired onto the fix: {st2}");

    for _ in 0..3 {
        let _ = f.mq_json(&["drain", "--once"]);
    }
    let st3 = f.mq_json(&["status"]);
    for id in [&fixed_id, &c_id, &g_id] {
        assert_eq!(item(&st3, id)["state"]["state"], "landed", "{id} must land: {st3}");
    }
    let files = f.origin_files();
    assert!(files.contains(&"child.txt".to_string()) && files.contains(&"grandchild.txt".to_string()));
    assert!(!files.contains(&"bad_parent.txt".to_string()));
}

/// CancelFrom: abandoning a quarantined parent cancels every unlanded descendant, and each
/// descendant's waiter receives the answer (exit 1, `parent ... cancelled`).
#[test]
fn t41_cancel_cascades_to_stack_and_answers_waiters() {
    let f = TestRepo::new(
        r#"
[queue]
batch_size = 1
adaptive_batch = false

[[gates]]
name = "check"
run = "test ! -f bad_parent.txt"
"#,
    );
    f.commit_branch("parent-bad", &[("bad_parent.txt", "1\n")]);
    f.commit_branch("child", &[("child.txt", "1\n")]);
    let p_id = f.submit("parent-bad", "parent", &["--owner", "alice"]);
    let c_id = f.submit("child", "child", &["--after", &p_id, "--owner", "bob"]);
    let _ = f.mq_json(&["drain", "--once"]);

    // Bob is waiting on his child; Alice abandons her failure.
    let work = f.work.clone();
    let cid = c_id.clone();
    let waiter = std::thread::spawn(move || {
        bin_cmd()
            .current_dir(&work)
            .args(["--json", "watch", &cid, "--poll-ms", "50"])
            .output()
            .unwrap()
    });
    std::thread::sleep(std::time::Duration::from_millis(300));
    let cancelled = f.mq_json(&["cancel", &p_id]);
    assert_eq!(cancelled["cascaded"].as_array().unwrap(), &vec![Value::String(c_id.clone())]);

    let out = waiter.join().unwrap();
    assert_eq!(out.status.code(), Some(1), "waiter must get a terminal answer");
    let answer: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(answer["state"]["reason"], "cancelled");
    assert!(answer["failure_summary"].as_str().unwrap().contains(&format!("parent {p_id} cancelled")));
    assert!(!f.origin_files().contains(&"child.txt".to_string()));
}

/// Reap + no resurrection: once the owner window lapses, claims/retries are refused and a
/// blocked waiter reaps the failure; its descendants get `parent ... abandoned`.
#[test]
fn t42_expired_owner_is_reaped_by_blocked_waiter_and_never_revived() {
    let f = TestRepo::new(
        r#"
[queue]
batch_size = 1
adaptive_batch = false
owner_ttl_secs = 6

[[gates]]
name = "check"
run = "test ! -f bad_parent.txt"
"#,
    );
    f.commit_branch("parent-bad", &[("bad_parent.txt", "1\n")]);
    f.commit_branch("child", &[("child.txt", "1\n")]);
    f.commit_branch("lonely-bad", &[("bad_parent.txt", "2\n"), ("lonely.txt", "1\n")]);
    let p_id = f.submit("parent-bad", "parent", &["--owner", "alice"]);
    let c_id = f.submit("child", "child", &["--after", &p_id, "--owner", "bob"]);
    let l_id = f.submit("lonely-bad", "lonely", &["--owner", "dave"]);
    // Both failures quarantine well inside their 6s owner windows (drain start also reaps).
    let _ = f.mq_json(&["drain", "--once"]);
    let _ = f.mq_json(&["drain", "--once"]);
    let st0 = f.mq_json(&["status"]);
    assert_eq!(item(&st0, &p_id)["state"]["reason"], "gate_failed", "{st0}");
    assert_eq!(item(&st0, &l_id)["state"]["reason"], "gate_failed", "{st0}");
    std::thread::sleep(std::time::Duration::from_secs(7));

    // Ownership is never revived.
    let (code, stdout, _) = f.mq(&["--json", "claim", &p_id, "--owner", "mallory"]);
    assert_eq!(code, 1, "{stdout}");
    assert_eq!(serde_json::from_str::<Value>(&stdout).unwrap()["status"], "owner_expired");
    let (code, _, stderr) = f.mq(&["retry", &p_id]);
    assert_ne!(code, 0);
    assert!(stderr.contains("never revived"), "{stderr}");

    // Bob's waiter is the actor that reaps Alice's expired failure.
    let (code, stdout, _) = f.mq(&["--json", "watch", &c_id, "--poll-ms", "50"]);
    assert_eq!(code, 1, "{stdout}");
    let answer: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(answer["state"]["reason"], "cancelled");
    assert!(answer["failure_summary"].as_str().unwrap().contains("abandoned"));

    let st = f.mq_json(&["status"]);
    assert_eq!(item(&st, &p_id)["state"]["reason"], "abandoned");
    // Nobody waits on the lonely failure: no actor is obliged to touch it.
    assert_eq!(item(&st, &l_id)["state"]["reason"], "gate_failed");
    assert_eq!(st["counts"]["quarantined"], 1, "{st}");
}

#[test]
fn t42_graph_aware_scheduling_fast_lane_affinity_and_upstream_order() {
    use std::os::unix::fs::PermissionsExt;

    let impact_script = r#"#!/usr/bin/env sh
set -eu
python3 -c '
import json, sys
req = json.load(sys.stdin)
heavy = [f"//core:t{i}" for i in range(20)]
res = {}
for ch in req["changes"]:
    cid = ch["id"]
    paths = ch["paths"]
    if any(p.endswith("BARRIER") for p in paths):
        res[cid] = {"mode": "barrier", "reason": "barrier", "affected": [], "verify": []}
    elif any(p.startswith("site/") for p in paths):
        res[cid] = {"mode": "scoped", "affected": ["//site:smoke_test"], "verify": ["//site:smoke_test"]}
    elif any(p.startswith("core/") for p in paths):
        res[cid] = {"mode": "scoped", "affected": heavy, "verify": heavy}
    else:
        res[cid] = {"mode": "scoped", "affected": ["//misc:t"], "verify": ["//misc:t"]}
print(json.dumps({"schema_version": 1, "results": res}))
'
"#;

    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4
adaptive_batch = false

[impact]
cmd = "sh ./mock_impact.sh"
fast_lane_max_targets = 16
max_defer_secs = 300
timeout_secs = 30

[[gates]]
name = "verify"
run = "sh ./mock_gate.sh"
scope = "impact"
summary_format = "bazel_bep"
"#,
    );

    fs::write(f.work.join("mock_impact.sh"), impact_script).unwrap();
    let gate_script = r#"#!/usr/bin/env sh
set -eu
echo "${MQ_VERIFY_MODE}:$(tr '\n' ',' < "$MQ_VERIFY_TARGETS_FILE")" >> "$(git rev-parse --git-common-dir)/mock_gate_modes.txt"
printf '{"id":{"testSummary":{"label":"//site:smoke_test"}},"testSummary":{"overallStatus":"PASSED"}}\n' > "$MQ_SUMMARY_JSON"
"#;
    fs::write(f.work.join("mock_gate.sh"), gate_script).unwrap();
    for p in ["mock_impact.sh", "mock_gate.sh"] {
        let fp = f.work.join(p);
        let mut perms = fs::metadata(&fp).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&fp, perms).unwrap();
    }
    git(&f.work, &["add", "mock_impact.sh", "mock_gate.sh"]);
    git(&f.work, &["commit", "-m", "add mock impact and gate"]);
    git(&f.work, &["push", "origin", "main"]);

    // Enqueue in worst-case FIFO order: [barrier, site-1, site-2, common, win32(--after common)].
    f.commit_branch("barrier-b", &[("BARRIER", "1\n")]);
    f.commit_branch("site-1-b", &[("site/1.html", "1\n")]);
    f.commit_branch("site-2-b", &[("site/2.html", "2\n")]);
    f.commit_branch("common-b", &[("core/common.rs", "1\n")]);
    f.commit_branch("win32-b", &[("core/win32.rs", "1\n")]);

    let b_id = f.submit("barrier-b", "barrier", &[]);
    let s1_id = f.submit("site-1-b", "site-1", &[]);
    let s2_id = f.submit("site-2-b", "site-2", &[]);
    let c_id = f.submit("common-b", "common", &[]);
    let w_id = f.submit("win32-b", "win32", &["--after", &c_id]);

    // Batch 1: fast-lane co-batches [site-1, site-2] ahead of barrier and core refactors.
    let r1 = f.mq_json(&["drain", "--once"]);
    assert_eq!(
        r1["landed"].as_array().unwrap(),
        &vec![Value::String(s1_id.clone()), Value::String(s2_id.clone())],
        "{r1}"
    );

    // Batch 2: heavy scoped [common, win32] runs next in upstream-before-downstream order.
    let r2 = f.mq_json(&["drain", "--once"]);
    assert_eq!(
        r2["landed"].as_array().unwrap(),
        &vec![Value::String(c_id.clone()), Value::String(w_id.clone())],
        "{r2}"
    );

    // Batch 3: isolated barrier lands last in `full` mode.
    let r3 = f.mq_json(&["drain", "--once"]);
    assert_eq!(
        r3["landed"].as_array().unwrap(),
        &vec![Value::String(b_id.clone())],
        "{r3}"
    );

    let modes_log = fs::read_to_string(f.bare.join("mock_gate_modes.txt"))
        .or_else(|_| fs::read_to_string(f.work.join(".git/mock_gate_modes.txt")))
        .unwrap();
    let lines: Vec<&str> = modes_log.lines().collect();
    assert_eq!(lines.len(), 3, "expected 3 gate runs, got: {modes_log}");
    assert!(lines[0].starts_with("scoped:"), "{lines:?}");
    assert!(lines[1].starts_with("scoped:"), "{lines:?}");
    assert!(lines[2].starts_with("full:"), "{lines:?}");
}

#[cfg(unix)]
#[test]
fn t43_external_cmd_executor_end_to_end_drain_and_bep_summary() {
    use std::os::unix::fs::PermissionsExt;

    let ext_exec_script = r#"#!/usr/bin/env sh
set -eu
python3 -c '
import json, subprocess, sys
req = json.load(sys.stdin)
assert req["schema_version"] == 1
assert req["verify_mode"] == "scoped"
assert req["trust_tier"] == "speculative"
base = req["base_sha"]
cand = req["candidate_sha"]
ws = req["worktree"]
diff = subprocess.check_output(["git", "-C", ws, "diff", "--name-only", base, cand], text=True).splitlines()
if any(p.startswith("bad/") for p in diff):
    print(json.dumps({
        "schema_version": 1,
        "exit_code": 1,
        "timed_out": False,
        "output": "bad change failed inside external executor\n",
        "summary_json": "{\"id\":{\"testSummary\":{\"label\":\"//bad:bad_test\"}},\"testSummary\":{\"overallStatus\":\"FAILED\"}}\n",
        "attestation": {
            "executor": "external-cmd-test",
            "base_sha": base,
            "candidate_sha": cand,
            "trust_tier": req["trust_tier"],
            "ac_write_blocked": True
        }
    }))
else:
    print(json.dumps({
        "schema_version": 1,
        "exit_code": 0,
        "timed_out": False,
        "output": "ok inside external executor\n",
        "summary_json": "{\"id\":{\"testSummary\":{\"label\":\"//site:smoke_test\"}},\"testSummary\":{\"overallStatus\":\"PASSED\"}}\n",
        "attestation": {
            "executor": "external-cmd-test",
            "base_sha": base,
            "candidate_sha": cand,
            "trust_tier": req["trust_tier"],
            "ac_write_blocked": True
        }
    }))
'
"#;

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

    let cfg_toml = r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[impact]
cmd = "sh ./mock_impact.sh"

[executor]
kind = "cmd"
cmd = "sh ./ext_executor.sh"

[[gates]]
name = "verify"
run = "true"
scope = "impact"
summary_format = "bazel_bep"
"#;

    let f = TestRepo::new(cfg_toml);
    for (name, body) in [
        ("mock_impact.sh", impact_script),
        ("ext_executor.sh", ext_exec_script),
    ] {
        let path = f.work.join(name);
        fs::write(&path, body).unwrap();
        let mut perms = fs::metadata(&path).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&path, perms).unwrap();
    }
    git(&f.work, &["add", "mock_impact.sh", "ext_executor.sh"]);
    git(&f.work, &["commit", "-m", "add mock impact and external executor"]);
    git(&f.work, &["push", "origin", "main"]);

    // 1. Passing change executes via `[executor] kind = "cmd"` and lands cleanly.
    f.commit_branch("site-ok", &[("site/ok.html", "<h1>ok</h1>\n")]);
    let ok_id = f.submit("site-ok", "site-ok", &[]);
    let r1 = f.mq_json(&["drain", "--once"]);
    assert_eq!(r1["landed"].as_array().unwrap(), &vec![Value::String(ok_id.clone())], "{r1}");

    // 2. Failing change returns Bazel BEP failed target via external executor and quarantines cleanly.
    f.commit_branch("bad-change", &[("bad/fail.txt", "boom\n")]);
    let bad_id = f.submit("bad-change", "bad-change", &[]);
    let r2 = f.mq_json(&["drain", "--once"]);
    assert_eq!(
        r2["quarantined"].as_array().unwrap(),
        &vec![Value::String(bad_id.clone())],
        "{r2}"
    );
    let fail_card = f.mq_json(&["failures", "--latest"]);
    assert!(
        fail_card["summary"]
            .as_str()
            .unwrap()
            .contains("//bad:bad_test"),
        "{fail_card}"
    );
}

#[test]
fn t44_auto_drain_honors_coalesce_secs_and_batches_burst_submits() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4
auto_drain = true
coalesce_secs = 3

[[gates]]
name = "ok"
run = "true"
"#,
    );

    f.commit_branch("burst-a", &[("a.txt", "1\n")]);
    f.commit_branch("burst-b", &[("b.txt", "1\n")]);
    f.commit_branch("explicit-c", &[("c.txt", "1\n")]);

    let s1 = f.mq_json(&["submit", "--branch", "burst-a", "--name", "burst-a"]);
    assert_eq!(s1["auto_drain_spawned"], true, "{s1}");
    std::thread::sleep(std::time::Duration::from_millis(300));
    let _ = f.mq_json(&["submit", "--branch", "burst-b", "--name", "burst-b"]);

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let mut landed_both = false;
    while std::time::Instant::now() < deadline {
        let st = f.mq_json(&["status"]);
        if st["counts"]["landed"] == 2 {
            landed_both = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(landed_both, "auto_drain with coalesce_secs did not land both items in time");

    let stats = f.mq_json(&["stats"]);
    assert_eq!(stats["history"]["batches"], 1, "expected 1 coalesced batch: {stats}");
    assert_eq!(stats["history"]["landed"], 2, "{stats}");
    assert!(stats["history"]["coalesce_waits"].as_u64().unwrap() >= 1, "{stats}");
    assert!(stats["history"]["coalesce_hits"].as_u64().unwrap() >= 1, "{stats}");

    // Verify manual `drain --once` still dispatches immediately without sleeping `coalesce_secs = 3`.
    std::thread::sleep(std::time::Duration::from_millis(200));
    let _ = f.mq_json(&["pause"]);
    let _ = f.mq_json(&["submit", "--branch", "explicit-c", "--name", "explicit-c"]);
    let _ = f.mq_json(&["resume"]);
    let t0 = std::time::Instant::now();
    let r = f.mq_json(&["drain", "--once"]);
    assert_eq!(r["landed"].as_array().unwrap().len(), 1, "{r}");
    assert!(
        t0.elapsed() < std::time::Duration::from_millis(2000),
        "manual `drain --once` unexpectedly slept coalesce_secs: {:?}",
        t0.elapsed()
    );
}

#[test]
fn t45_wt_meta_stamps_updates_clears_and_surfaces_in_dag_and_ui_json() {
    let f = TestRepo::new("[queue]\nbatch_size = 4\n");
    let log = f._tmp.path().join("activity.jsonl");
    fs::write(
        &log,
        "{\"ts\":100,\"kind\":\"step\",\"text\":\"wrote tests\"}\n{\"ts\":200,\"kind\":\"thought\",\"text\":\"retry gate\"}\n",
    )
    .unwrap();

    // Stamp at creation.
    let new = f.mq_json(&[
        "wt", "new", "meta-wt", "--card", "FW-9", "--goal", "ship it", "--acceptance", "green",
        "--activity-log", log.to_str().unwrap(),
    ]);
    assert_eq!(new["lease"]["card"], "FW-9");
    assert_eq!(new["lease"]["goal"], "ship it");
    assert_eq!(new["lease"]["activity_log"], log.to_str().unwrap());

    // Update one field + owner identity, leave others; clear another with "".
    let upd = f.mq_json(&[
        "wt",
        "meta",
        "meta-wt",
        "--goal",
        "ship it faster",
        "--owner",
        "gemini-neon",
        "--acceptance",
        "",
    ]);
    assert!(upd["meta"].is_null(), "flattened, no nested meta key");
    assert_eq!(upd["goal"], "ship it faster");
    assert_eq!(upd["owner"], "gemini-neon");
    assert_eq!(upd["card"], "FW-9");
    assert!(upd.get("acceptance").is_none(), "cleared: {upd}");

    // Visible in `wt dag` and `ui --json` (with latest activity).
    let dag = f.mq_json(&["wt", "dag"]);
    assert_eq!(dag["nodes"][0]["card"], "FW-9");
    #[cfg(feature = "tui")]
    {
        let ui = f.mq_json(&["ui"]);
        let row = &ui["worktrees"][0];
        assert_eq!(row["slug"], "meta-wt");
        assert_eq!(row["kind"], "leased");
        assert_eq!(row["card"], "FW-9");
        assert_eq!(row["activity"]["format"], "jsonl");
        assert_eq!(row["activity"]["now"]["text"], "retry gate");
        assert_eq!(row["activity"]["progress"][0]["text"], "wrote tests");
    }

    // Unknown lease errors cleanly.
    let (code, _, _) = f.mq(&["wt", "meta", "nope", "--goal", "x"]);
    assert_ne!(code, 0);
}

#[cfg(unix)]
#[test]
fn t46_opt_in_twig_backend_invokes_stub_and_falls_back_cleanly() {
    use std::os::unix::fs::PermissionsExt;

    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 2

[worktrees]
backend = "twig"

[[gates]]
name = "ok"
run = "true"
"#,
    );

    let stub_dir = f._tmp.path().join("stub-bin");
    std::fs::create_dir_all(&stub_dir).unwrap();
    let log_file = f._tmp.path().join("twig-calls.log");
    let fail_flag = f._tmp.path().join("twig-fail");
    let stub_path = stub_dir.join("git-twig");
    let script = format!(
        r#"#!/bin/sh
printf '%s\n' "$*" >> "{log}"
if [ -f "{fail}" ]; then
  echo "simulated twig failure" >&2
  exit 42
fi
# Delegate to git worktree add so the created worktree is real.
shift # drop "new"
exec git worktree add "$@"
"#,
        log = log_file.display(),
        fail = fail_flag.display()
    );
    std::fs::write(&stub_path, script).unwrap();
    let mut perms = std::fs::metadata(&stub_path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&stub_path, perms).unwrap();

    let path_env = format!(
        "{}:{}",
        stub_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let bin = env!("CARGO_BIN_EXE_git-mq");

    // 1. `wt new` with backend = "twig" invokes `git-twig new -b ...`
    let out = Command::new(bin)
        .current_dir(&f.work)
        .env("PATH", &path_env)
        .env_remove("MQ_WORKTREE_BACKEND")
        .args(["wt", "new", "twig-wt", "--json"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "wt new failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let wt_json: Value = serde_json::from_slice(&out.stdout).unwrap();
    let wt_path = PathBuf::from(wt_json["lease"]["path"].as_str().unwrap());
    assert!(wt_path.join(".git").exists());

    // 2. `submit` + `drain --once` with backend = "twig" invokes `git-twig new --detach ...`
    std::fs::write(wt_path.join("twig.txt"), "hello\n").unwrap();
    assert!(Command::new("git")
        .current_dir(&wt_path)
        .args(["add", "twig.txt"])
        .status()
        .unwrap()
        .success());
    assert!(Command::new("git")
        .current_dir(&wt_path)
        .args(["commit", "-m", "twig commit"])
        .status()
        .unwrap()
        .success());
    let sub = Command::new(bin)
        .current_dir(&wt_path)
        .env("PATH", &path_env)
        .env_remove("MQ_WORKTREE_BACKEND")
        .args(["submit", "--json"])
        .output()
        .unwrap();
    assert!(
        sub.status.success(),
        "submit failed: {}",
        String::from_utf8_lossy(&sub.stderr)
    );
    let dr = Command::new(bin)
        .current_dir(&f.work)
        .env("PATH", &path_env)
        .env_remove("MQ_WORKTREE_BACKEND")
        .args(["drain", "--once", "--json"])
        .output()
        .unwrap();
    assert!(
        dr.status.success(),
        "drain failed: {}",
        String::from_utf8_lossy(&dr.stderr)
    );
    let dr_json: Value = serde_json::from_slice(&dr.stdout).unwrap();
    assert_eq!(dr_json["landed"].as_array().unwrap().len(), 1, "{dr_json}");

    let log_text = std::fs::read_to_string(&log_file).unwrap();
    assert!(
        log_text.contains("new -b "),
        "expected `git-twig new -b ...` call, got:\n{log_text}"
    );
    assert!(
        log_text.contains("new --detach "),
        "expected `git-twig new --detach ...` call for warm drain worktree, got:\n{log_text}"
    );

    // 3. `MQ_WORKTREE_BACKEND=git` must NOT invoke `git-twig` even when on PATH.
    let before_lines = log_text.lines().count();
    let out_git = Command::new(bin)
        .current_dir(&f.work)
        .env("PATH", &path_env)
        .env("MQ_WORKTREE_BACKEND", "git")
        .args(["wt", "new", "git-only-wt", "--json"])
        .output()
        .unwrap();
    assert!(
        out_git.status.success(),
        "wt new (git backend) failed: {}",
        String::from_utf8_lossy(&out_git.stderr)
    );
    let after_git_lines = std::fs::read_to_string(&log_file).unwrap().lines().count();
    assert_eq!(
        before_lines, after_git_lines,
        "backend=git unexpectedly invoked git-twig"
    );

    // 4. Failing `git-twig` falls back cleanly to `git worktree add`.
    std::fs::write(&fail_flag, "1").unwrap();
    let out_fb = Command::new(bin)
        .current_dir(&f.work)
        .env("PATH", &path_env)
        .env_remove("MQ_WORKTREE_BACKEND")
        .args(["wt", "new", "fallback-wt", "--json"])
        .output()
        .unwrap();
    assert!(
        out_fb.status.success(),
        "wt new fallback failed: {}",
        String::from_utf8_lossy(&out_fb.stderr)
    );
    let fb_json: Value = serde_json::from_slice(&out_fb.stdout).unwrap();
    assert!(PathBuf::from(fb_json["lease"]["path"].as_str().unwrap())
        .join(".git")
        .exists());
}

#[test]
fn t47_speculative_pipeline_overlaps_batches_and_cancels_on_failure() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 1
speculative_pipeline = true

[[gates]]
name = "verify"
run = """
COMMON="$(git rev-parse --git-common-dir)"
if [ -f fail_slot_a.txt ]; then
  sleep 0.6
  exit 1
fi
if [ -f p2.txt ]; then
  if [ -f "$COMMON/slot_a.active" ]; then
    touch "$COMMON/spec_overlapped"
  fi
  sleep 0.4
else
  touch "$COMMON/slot_a.active"
  sleep 1.4
  rm -f "$COMMON/slot_a.active"
fi
"""
"#,
    );

    // Part 1: Submit p1, start drain --once, submit p2 while p1 is verifying ->
    // Slot B speculatively verifies p1+p2 concurrently with Slot A and BOTH land in one drain cycle.
    let wt1 = f.mq_json(&["wt", "new", "spec-p1", "--owner", "a"]);
    let p1 = PathBuf::from(wt1["lease"]["path"].as_str().unwrap());
    fs::write(p1.join("p1.txt"), "one\n").unwrap();
    git(&p1, &["add", "p1.txt"]);
    git(&p1, &["commit", "-m", "p1"]);
    let sub1: Value = serde_json::from_str(&mq_in(&p1, &["--json", "submit"]).1).unwrap();

    let wt2 = f.mq_json(&["wt", "new", "spec-p2", "--owner", "b"]);
    let p2 = PathBuf::from(wt2["lease"]["path"].as_str().unwrap());
    fs::write(p2.join("p2.txt"), "two\n").unwrap();
    git(&p2, &["add", "p2.txt"]);
    git(&p2, &["commit", "-m", "p2"]);

    let p2_bg = p2.clone();
    let submit_p2 = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(200));
        let (code, out, err) = mq_in(&p2_bg, &["--json", "submit"]);
        assert_eq!(code, 0, "submit p2 failed: out={out} err={err}");
        serde_json::from_str::<Value>(&out).unwrap()
    });

    let dr = f.mq_json(&["drain", "--once"]);
    let sub2 = submit_p2.join().unwrap();

    let landed: Vec<String> = dr["landed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert!(
        landed.contains(&sub1["id"].as_str().unwrap().to_string())
            && landed.contains(&sub2["id"].as_str().unwrap().to_string()),
        "expected both p1 and speculative p2 to land in one drain cycle, got {dr}"
    );
    assert!(
        f.work.join(".git/spec_overlapped").exists(),
        "expected Slot B gate to overlap while Slot A was still active"
    );

    // Verify both files are actually on origin/main.
    git(&f.work, &["fetch", "origin", "main"]);
    let ls_tree = git(&f.work, &["ls-tree", "--name-only", "origin/main"]);
    assert!(ls_tree.contains("p1.txt") && ls_tree.contains("p2.txt"), "{ls_tree}");

    // Part 2: Slot A fails -> Slot B is cancelled, bad1 quarantined, good3 stays queued & lands next!
    let wt_bad = f.mq_json(&["wt", "new", "spec-bad", "--owner", "c"]);
    let p_bad = PathBuf::from(wt_bad["lease"]["path"].as_str().unwrap());
    fs::write(p_bad.join("fail_slot_a.txt"), "boom\n").unwrap();
    git(&p_bad, &["add", "fail_slot_a.txt"]);
    git(&p_bad, &["commit", "-m", "bad"]);
    let sub_bad: Value = serde_json::from_str(&mq_in(&p_bad, &["--json", "submit"]).1).unwrap();

    let wt3 = f.mq_json(&["wt", "new", "spec-p3", "--owner", "d"]);
    let p3 = PathBuf::from(wt3["lease"]["path"].as_str().unwrap());
    fs::write(p3.join("p3.txt"), "three\n").unwrap();
    git(&p3, &["add", "p3.txt"]);
    git(&p3, &["commit", "-m", "p3"]);

    let p3_bg = p3.clone();
    let submit_p3 = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(150));
        let (code, out, err) = mq_in(&p3_bg, &["--json", "submit"]);
        assert_eq!(code, 0, "submit p3 failed: out={out} err={err}");
        serde_json::from_str::<Value>(&out).unwrap()
    });

    let dr_fail = f.mq_json(&["drain", "--once"]);
    let sub3 = submit_p3.join().unwrap();
    assert_eq!(dr_fail["landed"].as_array().unwrap().len(), 0, "{dr_fail}");
    assert_eq!(
        dr_fail["quarantined"].as_array().unwrap(),
        &vec![Value::String(sub_bad["id"].as_str().unwrap().to_string())]
    );

    // Next drain lands p3 cleanly on green origin/main without fail_slot_a.txt!
    let dr_p3 = f.mq_json(&["drain", "--once"]);
    assert_eq!(
        dr_p3["landed"].as_array().unwrap(),
        &vec![Value::String(sub3["id"].as_str().unwrap().to_string())]
    );
    git(&f.work, &["fetch", "origin", "main"]);
    let ls_tree2 = git(&f.work, &["ls-tree", "--name-only", "origin/main"]);
    assert!(ls_tree2.contains("p3.txt") && !ls_tree2.contains("fail_slot_a.txt"), "{ls_tree2}");
}

#[cfg(unix)]
#[test]
fn verify_exposes_read_only_merged_analysis_cache_base_and_post_land_hooks() {
    use std::os::unix::fs::PermissionsExt;

    let gate_cmd = r#"sh -c '
set -eu
test "$MQ_TRUST_TIER" = "speculative"
test -n "$MQ_BASE_SHA"
test -n "$MQ_HEAD_SHA"
test -n "$MQ_ANALYSIS_CACHE_BASE_DIR"
test -n "$MQ_ANALYSIS_CACHE_LOCAL_DIR"
test ! -e "$MQ_ANALYSIS_CACHE_LOCAL_DIR"
common_dir="$(git rev-parse --git-common-dir)"
if [ -f "$MQ_ANALYSIS_CACHE_BASE_DIR/primed_sha" ]; then
  printf "base-hit:%s\n" "$(cat "$MQ_ANALYSIS_CACHE_BASE_DIR/primed_sha")" > "$common_dir/ac_seen_${MQ_HEAD_SHA}.txt"
else
  test ! -e "$MQ_ANALYSIS_CACHE_BASE_DIR"
  printf "base-cold\n" > "$common_dir/ac_seen_${MQ_HEAD_SHA}.txt"
fi
'"#;
    let post_land_cmd = r#"sh -c '
set -eu
test "$MQ_TRUST_TIER" = "trusted_main"
test "$MQ_TARGET_BRANCH" = "main"
test -n "$MQ_LANDED_SHA"
test -n "$MQ_ANALYSIS_CACHE_BASE_DIR"
test -z "${MQ_ANALYSIS_CACHE_LOCAL_DIR:-}"
test -f "$MQ_LANDED_JSON"
mkdir -p "$MQ_ANALYSIS_CACHE_BASE_DIR"
printf "%s\n" "$MQ_LANDED_SHA" > "$MQ_ANALYSIS_CACHE_BASE_DIR/primed_sha"
'"#;
    let post_land_async_cmd = r#"sh -c '
set -eu
test "$MQ_TRUST_TIER" = "trusted_main"
test "$MQ_TARGET_BRANCH" = "main"
test -n "$MQ_LANDED_SHA"
test -n "$MQ_ANALYSIS_CACHE_BASE_DIR"
test -z "${MQ_ANALYSIS_CACHE_LOCAL_DIR:-}"
common_dir="$(git rev-parse --git-common-dir)"
printf "%s|%s\n" "$MQ_LANDED_SHA" "$MQ_ANALYSIS_CACHE_BASE_DIR" > "$common_dir/post_land_async_seen.txt"
'"#;
    let cfg = format!(
        "[queue]\nbatch_size = 1\nauto_drain = false\n[[gates]]\nname = \"verify\"\nrun = '''{gate_cmd}'''\n[hooks]\npost_land = '''{post_land_cmd}'''\npost_land_async = '''{post_land_async_cmd}'''\n"
    );
    let f = TestRepo::new(&cfg);

    // Batch 1: before any prime, speculative gate must NOT create MQ_ANALYSIS_CACHE_BASE_DIR.
    // After landing, post_land and post_land_async run as trusted_main with clean env.
    let wt1 = f.mq_json(&["wt", "new", "ac-1"]);
    let p1 = PathBuf::from(wt1["lease"]["path"].as_str().unwrap());
    fs::write(p1.join("a.txt"), "one\n").unwrap();
    git(&p1, &["add", "a.txt"]);
    git(&p1, &["commit", "-m", "ac 1"]);
    let _ = mq_in(&p1, &["--json", "submit"]);
    let dr1 = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr1["landed"].as_array().unwrap().len(), 1, "dr1={dr1}");

    let tip1 = git(&f.work, &["rev-parse", "origin/main"]);
    let merged_ac_dir = f.work.join(".git/mq/analysis-cache/base/main");
    assert_eq!(
        fs::read_to_string(f.work.join(format!(".git/ac_seen_{tip1}.txt"))).unwrap().trim(),
        "base-cold"
    );
    assert_eq!(
        fs::read_to_string(merged_ac_dir.join("primed_sha")).unwrap().trim(),
        tip1
    );
    let last_landed: Value =
        serde_json::from_str(&fs::read_to_string(f.work.join(".git/mq/last_landed.json")).unwrap())
            .unwrap();
    assert_eq!(
        fs::canonicalize(last_landed["analysis_cache_base_dir"].as_str().unwrap()).unwrap(),
        fs::canonicalize(&merged_ac_dir).unwrap()
    );

    // Wait briefly for detached post_land_async to write its marker.
    let async_marker = f.work.join(".git/post_land_async_seen.txt");
    for _ in 0..50 {
        if async_marker.is_file() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let async_contents = fs::read_to_string(&async_marker).expect("post_land_async did not run");
    assert!(async_contents.starts_with(&format!("{tip1}|")), "{async_contents}");

    // Lock merged base analysis-cache dir read-only (0555/0444) to prove speculative gates stay ro.
    let mut ro_dir = fs::metadata(&merged_ac_dir).unwrap().permissions();
    ro_dir.set_mode(0o555);
    fs::set_permissions(&merged_ac_dir, ro_dir).unwrap();
    let mut ro_file = fs::metadata(merged_ac_dir.join("primed_sha")).unwrap().permissions();
    ro_file.set_mode(0o444);
    fs::set_permissions(merged_ac_dir.join("primed_sha"), ro_file).unwrap();

    // Batch 2: speculative gate reads tip1's primed merged base strictly read-only.
    let wt2 = f.mq_json(&["wt", "new", "ac-2"]);
    let p2 = PathBuf::from(wt2["lease"]["path"].as_str().unwrap());
    fs::write(p2.join("b.txt"), "two\n").unwrap();
    git(&p2, &["add", "b.txt"]);
    git(&p2, &["commit", "-m", "ac 2"]);
    let _ = mq_in(&p2, &["--json", "submit"]);
    let dr2 = f.mq_json(&["drain", "--once"]);
    let tip2 = git(&f.work, &["rev-parse", "origin/main"]);

    // Restore permissions before assertions/tempdir cleanup.
    let mut rw_dir = fs::metadata(&merged_ac_dir).unwrap().permissions();
    rw_dir.set_mode(0o755);
    fs::set_permissions(&merged_ac_dir, rw_dir).unwrap();
    let mut rw_file = fs::metadata(merged_ac_dir.join("primed_sha")).unwrap().permissions();
    rw_file.set_mode(0o644);
    fs::set_permissions(merged_ac_dir.join("primed_sha"), rw_file).unwrap();

    assert_eq!(dr2["landed"].as_array().unwrap().len(), 1, "dr2={dr2}");
    assert_eq!(
        fs::read_to_string(f.work.join(format!(".git/ac_seen_{tip2}.txt"))).unwrap().trim(),
        format!("base-hit:{tip1}")
    );
}

#[test]
fn t48_otel_batch_trace_propagates_traceparent_and_spools_child_otlp() {
    let mq_toml = r#"[queue]
batch_size = 4
push_policy = "auto"

[[gates]]
name = "verify"
run = "python3 child_gate.py"
"#;
    let f = TestRepo::new(mq_toml);
    let gate_py = r#"import json, os, urllib.request
tp = os.environ["TRACEPARENT"]
ep = os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"]
parts = tp.split("-")
assert len(parts) == 4 and parts[0] == "00", tp
assert "git_mq.batch=" in os.environ["OTEL_RESOURCE_ATTRIBUTES"]
payload = json.dumps({
  "resourceSpans": [{
    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "child-gate"}}]},
    "scopeSpans": [{"scope": {"name": "child"}, "spans": [{
      "traceId": parts[1],
      "spanId": "1111222233334444",
      "parentSpanId": parts[2],
      "name": "child-check",
      "kind": 1,
      "startTimeUnixNano": "1700000000000000000",
      "endTimeUnixNano": "1700000001000000000",
      "status": {"code": 1}
    }]}]
  }]
}).encode()
req = urllib.request.Request(ep + "/v1/traces", data=payload, headers={"Content-Type": "application/json"}, method="POST")
with urllib.request.urlopen(req, timeout=5) as r:
    assert r.status == 200
"#;
    fs::write(f.work.join("child_gate.py"), gate_py).unwrap();
    git(&f.work, &["add", "child_gate.py"]);
    git(&f.work, &["commit", "-m", "add child gate"]);
    git(&f.work, &["push", "origin", "main"]);

    let wt = f.mq_json(&["wt", "new", "otel-e2e"]);
    let p = PathBuf::from(wt["lease"]["path"].as_str().unwrap());
    fs::write(p.join("otel.txt"), "hello\n").unwrap();
    git(&p, &["add", "otel.txt"]);
    git(&p, &["commit", "-m", "otel e2e"]);

    // Submit with an incoming W3C TRACEPARENT to verify span-link propagation.
    let parent_tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let sub_out = bin_cmd()
        .current_dir(&p)
        .env("TRACEPARENT", parent_tp)
        .args(["--json", "submit"])
        .output()
        .unwrap();
    assert!(sub_out.status.success(), "submit failed: {:?}", sub_out);

    let dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr["landed"].as_array().unwrap().len(), 1, "dr={dr}");

    let (code, files_out, err) = mq_in(&f.work, &["trace", "1", "--files"]);
    assert_eq!(code, 0, "git mq trace --files failed: {err}");
    let files: Vec<&str> = files_out.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(files.len(), 2, "expected envelope + spooled child OTLP: {files:?}");
    assert!(files[0].ends_with("batch-1.otlp.json"), "files={files:?}");
    assert!(files[1].contains("batch-1.traces"), "files={files:?}");

    let env_doc: Value = serde_json::from_str(&fs::read_to_string(files[0]).unwrap()).unwrap();
    let spans = env_doc["resourceSpans"][0]["scopeSpans"][0]["spans"].as_array().unwrap();
    assert_eq!(spans[0]["name"], "MQ Batch");
    assert_eq!(spans[0]["links"][0]["traceId"], "4bf92f3577b34da6a3ce929d0e0e4736");
    let gate_span = spans.iter().find(|s| s["name"] == "gate:verify").expect("gate:verify span");

    let child_doc: Value = serde_json::from_str(&fs::read_to_string(files[1]).unwrap()).unwrap();
    let child_span = &child_doc["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
    assert_eq!(child_span["name"], "child-check");
    assert_eq!(child_span["traceId"], gate_span["traceId"]);
    assert_eq!(child_span["parentSpanId"], gate_span["spanId"]);
}

fn observe(f: &TestRepo, args: &[&str], code: i32) -> Value {
    let mut cmd = vec!["watch", "--json", "--timeout-secs", "0"];
    cmd.extend_from_slice(args);
    let (rc, out, err) = f.mq(&cmd);
    assert_eq!(rc, code, "{cmd:?} {out} {err}");
    serde_json::from_str(&out).unwrap()
}

#[test]
fn group_watch_enrollment_aliases_claim_and_replacement() {
    let f =
        TestRepo::new("[queue]\nauto_drain=false\n[[gates]]\nname='test'\nrun='test ! -f bad'\n");
    assert_eq!(observe(&f, &["--group", "run"], 2)["status"], "unknown");
    assert_eq!(f.mq(&["watch", "id", "--group", "run"]).0, 2);
    assert_eq!(f.mq(&["watch"]).0, 2);
    let lease = f.mq_json(&["wt", "new", "worker", "--card", "run", "--session", "orig"]);
    assert_eq!(lease["lease"]["group"], "run");
    let path = Path::new(lease["lease"]["path"].as_str().unwrap());
    assert_eq!(f.mq_json(&["wt", "dag"])["nodes"][0]["card"], "run");
    assert_ne!(f.mq(&["wt", "meta", "worker", "--group", "other"]).0, 0);
    assert_eq!(observe(&f, &["--group", "run"], 2)["status"], "timeout");
    fs::write(path.join("bad"), "bad").unwrap();
    git(path, &["add", "bad"]);
    git(path, &["commit", "-m", "bad"]);
    let submitted = mq_json_in(path, &["submit", "--task-id", "task", "--session", "owner"]);
    let id = submitted["id"].as_str().unwrap();
    assert_ne!(f.mq(&["wt", "meta", "worker", "--pid", "3"]).0, 0);
    let status = f.mq_json(&["status"]);
    let item = &status["items"][0];
    assert_eq!(item["task_id"], "task");
    assert_eq!(item["card"], "run");
    assert_eq!(item["group"], "run");
    assert_eq!(item["origin_session"], "orig");
    f.mq_json(&["drain", "--once"]);
    let failure = observe(&f, &["--group", "run"], 1);
    assert_eq!(failure["failures"][0]["id"], id);
    f.mq_json(&["claim", id, "--owner", "helper", "--session", "new"]);
    assert_eq!(observe(&f, &["--session", "orig"], 2)["status"], "timeout");
    let watcher = bin_cmd()
        .current_dir(&f.work)
        .stdout(Stdio::piped())
        .args([
            "watch",
            "--group",
            "run",
            "--poll-ms",
            "25",
            "--timeout-secs",
            "12",
        ])
        .spawn()
        .unwrap();
    git(path, &["rm", "bad"]);
    fs::write(path.join("ok"), "yes").unwrap();
    git(path, &["add", "ok"]);
    git(path, &["commit", "-m", "fixed"]);
    let fixed = mq_json_in(path, &["submit", "--replaces", id]);
    assert_eq!(fixed["group"], "run");
    assert_eq!(fixed["origin_session"], "orig");
    assert!(!f.work.join(format!(".git/mq/watchers/{id}.pid")).exists());
    f.mq_json(&["drain", "--once"]);
    let result = watcher.wait_with_output().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stdout)
    );
    assert_eq!(observe(&f, &["--session", "orig"], 0)["status"], "drained");
    assert_eq!(
        observe(&f, &["--group", "run", "--group", "other"], 0)["pending"],
        0
    );
}

#[test]
fn group_watch_cross_group_dag_and_pruned_receipts() {
    let f = TestRepo::new("[queue]\nauto_drain=false\n[[gates]]\nname='test'\nrun='exit 1'\n");
    f.commit_branch("bad", &[("x", "bad")]);
    let id = f.submit("bad", "bad", &["--group", "outside"]);
    f.mq_json(&["wt", "new", "mid", "--after", &id]);
    f.mq_json(&["wt", "new", "leaf", "--after", "mid", "--group", "inside"]);
    f.mq_json(&["drain", "--once"]);
    let res = observe(&f, &["--group", "inside"], 1);
    assert_eq!(res["failures"][0]["blocked_by"], id);
    f.mq_json(&["cancel", &id]);
    assert_eq!(
        observe(&f, &["--group", "outside"], 1)["failures"][0]["kind"],
        "cancelled"
    );
    assert!(f.mq_json(&["status"])["items"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[cfg(unix)]
#[test]
fn group_watch_dead_worker_and_empty_reap_survive_name_reuse() {
    let f = TestRepo::new("[queue]\nauto_drain=false\n");
    f.mq_json(&["wt", "new", "worker"]);
    let mut child = Command::new("sleep").arg("30").spawn().unwrap();
    f.mq_json(&[
        "wt",
        "meta",
        "worker",
        "--group",
        "run",
        "--pid",
        &child.id().to_string(),
    ]);
    assert_eq!(observe(&f, &["--group", "run"], 2)["status"], "timeout");
    child.kill().unwrap();
    child.wait().unwrap();
    assert_eq!(
        observe(&f, &["--group", "run"], 1)["failures"][0]["kind"],
        "abandoned"
    );
    f.mq_json(&["drain", "--once"]);
    assert!(f.mq_json(&["wt", "dag"])["nodes"]
        .as_array()
        .unwrap()
        .is_empty());
    f.mq_json(&["wt", "new", "worker", "--group", "fresh"]);
    assert_eq!(
        observe(&f, &["--group", "run"], 1)["failures"][0]["lease_id"],
        "worker"
    );
    assert_eq!(observe(&f, &["--group", "fresh"], 2)["status"], "timeout");
}

#[test]
fn group_watch_recovers_published_submit_before_pid_expiry_and_fails_closed() {
    let f = TestRepo::new("[queue]\nauto_drain=false\n");
    let lease = f.mq_json(&["wt", "new", "handoff", "--group", "handoff"]);
    let path = Path::new(lease["lease"]["path"].as_str().unwrap());
    fs::write(path.join("ok"), "hello").unwrap();
    git(path, &["add", "ok"]);
    git(path, &["commit", "-m", "ok"]);
    mq_json_in(path, &["submit"]);
    let mq = f.work.join(".git/mq");
    let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
    let submitted_state = git_mq::engine::ledger_io::load_queue_state(&paths)
        .unwrap()
        .unwrap();
    let submitted_lease = git_mq::engine::ledger_io::load_ledger_image(&paths)
        .unwrap()
        .get_wt_lease("handoff")
        .unwrap();
    let mut before: git_mq::engine::wt::WorktreeLease =
        serde_json::from_value(lease["lease"].clone()).unwrap();
    before.pid = Some(999999);
    // Reconstruct the crash boundary with only the intent and the Git ref durable.
    let intent = serde_json::json!({
        "state": submitted_state,
        "submitted": [submitted_lease],
        "cards": [],
        "obsolete_refs": []
    });
    fs::remove_file(&paths.ledger_log).unwrap();
    {
        let _lock = git_mq::engine::lock::StateLock::acquire_blocking(&paths).unwrap();
        git_mq::engine::ledger_io::upsert_wt_lease_locked(&paths, &before).unwrap();
    }
    fs::write(mq.join("submit-intent.json"), intent.to_string()).unwrap();
    assert_eq!(observe(&f, &["--group", "handoff"], 2)["status"], "timeout");
    assert_eq!(
        git_mq::engine::ledger_io::load_ledger_image(&paths)
            .unwrap()
            .get_wt_lease("handoff")
            .unwrap()
            .state,
        git_mq::engine::wt::LeaseState::Submitted
    );
    f.mq_json(&["drain", "--once"]);
    observe(&f, &["--group", "handoff"], 0);
    // Corrupt the persisted QueueState inside a CRC-valid ledger frame: must fail closed.
    let landed_state = git_mq::engine::ledger_io::load_queue_state(&paths)
        .unwrap()
        .unwrap();
    let mut corrupted = serde_json::to_value(&landed_state).unwrap();
    corrupted["items"][0]["card"] = "wrong".into();
    let bad_frame_json = serde_json::json!({
        "kind": "snapshot",
        "ledger": {},
        "wt_leases": {},
        "reaped_tombstones": {},
        "queue_state": corrupted,
        "landed_tombstones": {},
        "failures": {},
        "claims": {},
        "sre": {}
    });
    let body = serde_json::to_vec(&bad_frame_json).unwrap();
    let len = u32::try_from(body.len()).unwrap();
    let checksum = git_mq::core::ledger_types::crc32(&body);
    let mut raw_log = Vec::with_capacity(8 + body.len());
    raw_log.extend_from_slice(&len.to_le_bytes());
    raw_log.extend_from_slice(&checksum.to_le_bytes());
    raw_log.extend_from_slice(&body);
    fs::write(&paths.ledger_log, &raw_log).unwrap();
    assert_eq!(observe(&f, &["--group", "handoff"], 2)["status"], "error");
}

#[cfg(unix)]
#[test]
fn group_watch_dispatch_reservation_and_fixer_escalation() {
    let f = TestRepo::new(
        r#"
[queue]
auto_drain = false
[[gates]]
name = "broken"
run = "exit 1"
[hooks]
on_fail = 'touch .git/mq/reserved; while test ! -f .git/mq/proceed; do sleep 0.05; done; git mq fix --next > .git/mq/dispatch-result'
[fixer]
command = "exit 2"
max_attempts = 1
"#,
    );
    f.commit_branch("broken", &[("bad", "x")]);
    let id = f.submit("broken", "bad", &["--card", "run"]);
    let mut drain = bin_cmd()
        .current_dir(&f.work)
        .env("PATH", path_with_test_bin())
        .args(["drain", "--once"])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mq = f.work.join(".git/mq");
    for _ in 0..200 {
        if mq.join("reserved").exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert!(mq.join("reserved").exists());
    let observed = f.mq(&["watch", "--group", "run", "--timeout-secs", "0"]);
    fs::write(mq.join("proceed"), "").unwrap();
    assert_eq!(observed.0, 2, "{observed:?}");
    assert_eq!(
        serde_json::from_str::<Value>(&observed.1).unwrap()["status"],
        "timeout"
    );
    assert!(drain.wait().unwrap().success());
    let result = fs::read_to_string(mq.join("dispatch-result")).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&result).unwrap()["status"],
        "failed"
    );
    assert_eq!(observe(&f, &["--group", "run"], 1)["failures"][0]["id"], id);
    assert_eq!(
        f.mq_json(&["fix", "--item", &id])["status"],
        "max_attempts_reached"
    );
    assert!(git(&f.work, &["for-each-ref", "refs/mq/claimed/"]).is_empty());
}

#[test]
fn group_watch_cross_worktree_replacement_preserves_original_membership() {
    let f =
        TestRepo::new("[queue]\nauto_drain=false\n[[gates]]\nname='verify'\nrun='test ! -f bad'\n");
    let lease = f.mq_json(&[
        "wt",
        "new",
        "original",
        "--group",
        "batch",
        "--session",
        "source",
    ]);
    let path = Path::new(lease["lease"]["path"].as_str().unwrap());
    fs::write(path.join("bad"), "bad").unwrap();
    git(path, &["add", "bad"]);
    git(path, &["commit", "-m", "bad"]);
    let before = mq_json_in(path, &["submit"]);
    let id = before["id"].as_str().unwrap();
    f.mq_json(&["drain", "--once"]);
    let helper = f.mq_json(&["wt", "new", "helper", "--session", "helper"]);
    let repair = Path::new(helper["lease"]["path"].as_str().unwrap());
    fs::write(repair.join("ok"), "yes").unwrap();
    git(repair, &["add", "ok"]);
    git(repair, &["commit", "-m", "repaired"]);
    let fixed = mq_json_in(repair, &["submit", "--replaces", id]);
    assert_eq!(fixed["group"], "batch");
    assert_eq!(fixed["origin_session"], "source");
    assert_eq!(fixed["lease_id"], "original");
    assert_ne!(
        f.mq(&[
            "submit",
            "--allow-dirty",
            "--branch",
            "wt/helper",
            "--name",
            "fork",
            "--replaces",
            id
        ])
        .0,
        0
    );
    assert_ne!(
        f.mq(&[
            "submit",
            "--allow-dirty",
            "--branch",
            "wt/helper",
            "--name",
            "helper"
        ])
        .0,
        0
    );
    f.mq_json(&["drain", "--once"]);
    observe(&f, &["--group", "batch"], 0);
    observe(&f, &["--session", "source"], 0);
}

#[test]
fn t49_conflict_card_lists_files_and_who_attributes_landed_commits() {
    let f = TestRepo::new(
        r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[[gates]]
name = "ok"
run = "true"
"#,
    );

    let initial_sha = git(&f.work, &["rev-parse", "HEAD"]);

    // Two branches touch the same file (`shared.txt`), a third touches an unrelated file (`other.txt`).
    f.commit_branch("feat-a", &[("shared.txt", "from agent A\n")]);
    f.commit_branch("feat-c", &[("other.txt", "from agent C\n")]);
    f.commit_branch("feat-b", &[("shared.txt", "from agent B\n")]);

    // Land [feat-a, feat-c] together in ONE batch so we verify per-item landed_sha.
    let sub_a = f.mq_json(&[
        "submit",
        "--branch",
        "feat-a",
        "--owner",
        "agent-a",
        "--group",
        "card-alpha",
        "--session",
        "conversation://aaa",
    ]);
    let sub_c = f.mq_json(&[
        "submit",
        "--branch",
        "feat-c",
        "--owner",
        "agent-c",
        "--group",
        "card-gamma",
        "--session",
        "conversation://ccc",
    ]);
    let id_a = sub_a["id"].as_str().unwrap().to_string();
    let id_c = sub_c["id"].as_str().unwrap().to_string();

    let drain1 = f.mq_json(&["drain", "--once"]);
    assert_eq!(drain1["landed"].as_array().unwrap().len(), 2);

    // Fetch updated origin/main and check per-item attribution via `git mq who`.
    git(&f.work, &["fetch", "origin", "main"]);
    let tip_sha = git(&f.work, &["rev-parse", "origin/main"]);
    let prev_sha = git(&f.work, &["rev-parse", "origin/main~1"]);
    assert_ne!(tip_sha, prev_sha);

    let who_a = f.mq_json(&["who", &prev_sha]);
    assert_eq!(who_a["status"], "matched");
    assert_eq!(who_a["item_id"], id_a);
    assert_eq!(who_a["group"], "card-alpha");
    assert_eq!(who_a["submitted_by"], "agent-a");
    assert_eq!(who_a["session"], "conversation://aaa");

    let who_c = f.mq_json(&["who", &tip_sha]);
    assert_eq!(who_c["status"], "matched");
    assert_eq!(who_c["item_id"], id_c);
    assert_eq!(who_c["group"], "card-gamma");
    assert_eq!(who_c["submitted_by"], "agent-c");
    assert_eq!(who_c["session"], "conversation://ccc");

    // Pre-existing commit not landed via git-mq reports "external".
    let who_ext = f.mq_json(&["who", &initial_sha]);
    assert_eq!(who_ext["status"], "external");
    assert_eq!(who_ext["sha"], initial_sha);

    // Submit feat-b bypassing preflight so it hits rebase_conflict during drain.
    let sub_b = f.mq_json(&["submit", "--branch", "feat-b", "--no-preflight"]);
    let id_b = sub_b["id"].as_str().unwrap().to_string();
    let sha_b = sub_b["sha"].as_str().unwrap().to_string();

    let drain2 = f.mq_json(&["drain", "--once"]);
    assert_eq!(drain2["quarantined"].as_array().unwrap().len(), 1);

    let (code, raw_card, stderr) = f.mq(&["failures", "--latest", "--json"]);
    assert_eq!(code, 0, "failures failed: {stderr}");
    assert!(
        raw_card.trim().len() <= 2048,
        "failure card exceeded 2048 bytes: {}",
        raw_card.trim().len()
    );
    let card: Value = serde_json::from_str(&raw_card).unwrap();
    assert_eq!(card["item_id"], id_b);
    assert_eq!(card["reason"], "rebase_conflict");
    assert_eq!(card["summary"], "rebase conflict in 1 file");
    assert_eq!(card["conflicted_files"], serde_json::json!(["shared.txt"]));
    let next_action = card["next_action"].as_str().unwrap();
    assert!(
        next_action.contains("git log --oneline") && next_action.contains("git mq who <sha>"),
        "next_action missing lookup hint: {next_action}"
    );

    // Follow the card's lookup flow: find landed commit touching conflicted_files, then call `git mq who`.
    let base_sha = card["base_sha"].as_str().unwrap();
    let range = format!("{sha_b}..{base_sha}");
    let touching = git(&f.work, &["log", "--format=%H", &range, "--", "shared.txt"]);
    let culprit_sha = touching.lines().next().expect("expected landed commit touching shared.txt");
    let who_culprit = f.mq_json(&["who", culprit_sha]);
    assert_eq!(who_culprit["status"], "matched");
    assert_eq!(who_culprit["item_id"], id_a);
    assert_eq!(who_culprit["group"], "card-alpha");
    assert_eq!(who_culprit["session"], "conversation://aaa");
}
