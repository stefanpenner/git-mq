use serde_json::Value;
use std::fs;
use std::path::Path;
use std::process::Command;
use tempfile::TempDir;

fn git_mq() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_git-mq"));
    c.env_remove("MQ_OWNER")
        .env_remove("MQ_SESSION")
        .env("GIT_MQ_NO_METRICS", "1");
    c
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .expect("git invocation");
    assert!(
        out.status.success(),
        "git {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn run_mq(dir: &Path, args: &[&str]) -> String {
    let out = git_mq()
        .current_dir(dir)
        .args(args)
        .output()
        .expect("git-mq invocation");
    assert!(
        out.status.success(),
        "git-mq {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn after_superseded_id_unblocks_both_before_and_after_replace() {
    let tmp = TempDir::new().unwrap();
    let bare = tmp.path().join("origin.git");
    let work = tmp.path().join("work");
    fs::create_dir_all(&bare).unwrap();
    git(&bare, &["init", "--bare", "-b", "main"]);
    git(
        tmp.path(),
        &["clone", bare.to_str().unwrap(), work.to_str().unwrap()],
    );
    git(&work, &["config", "user.name", "Test Bot"]);
    git(&work, &["config", "user.email", "bot@example.com"]);
    git(&work, &["config", "commit.gpgsign", "false"]);
    fs::write(
        work.join(".mq.toml"),
        "[queue]\ntarget_branch = \"main\"\nbatch_size = 1\nauto_drain = false\n[[gates]]\nname = \"verify\"\nrun = \"test ! -f fail_me.txt\"\n",
    )
    .unwrap();
    fs::write(work.join("base.txt"), "base\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "initial"]);
    git(&work, &["push", "-u", "origin", "main"]);
    git(&bare, &["symbolic-ref", "HEAD", "refs/heads/main"]);

    // 1. Submit parent-old (fails verify -> quarantined).
    git(&work, &["checkout", "-B", "parent", "origin/main"]);
    fs::write(work.join("fail_me.txt"), "boom\n").unwrap();
    fs::write(work.join("parent.txt"), "v1\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "parent v1"]);
    let p_old_json: Value =
        serde_json::from_str(&run_mq(&work, &["submit", "--name", "parent", "--json"])).unwrap();
    let p_old_id = p_old_json["id"].as_str().unwrap().to_string();

    // Drain once so parent-old is quarantined.
    let _ = git_mq()
        .current_dir(&work)
        .args(["drain", "--once", "--until-empty"])
        .output()
        .unwrap();

    // 2. Submit child-before --after <parent-old> BEFORE replace.
    git(&work, &["checkout", "-B", "child-before", "origin/main"]);
    fs::write(work.join("child_before.txt"), "before\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "child before"]);
    let cb_json: Value = serde_json::from_str(&run_mq(
        &work,
        &["submit", "--name", "child-before", "--after", &p_old_id, "--json"],
    ))
    .unwrap();
    let cb_id = cb_json["id"].as_str().unwrap().to_string();

    // 3. Replace parent-old with passing parent-new (`--replaces <parent-old>`).
    git(&work, &["checkout", "-B", "parent", "origin/main"]);
    fs::write(work.join("parent.txt"), "v2\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "parent v2"]);
    let p_new_json: Value = serde_json::from_str(&run_mq(
        &work,
        &[
            "submit",
            "--name",
            "parent",
            "--replaces",
            &p_old_id,
            "--json",
        ],
    ))
    .unwrap();
    let p_new_id = p_new_json["id"].as_str().unwrap().to_string();
    assert_ne!(p_old_id, p_new_id);

    // 4. Submit child-after --after <parent-old> AFTER replace (stale ID!).
    git(&work, &["checkout", "-B", "child-after", "origin/main"]);
    fs::write(work.join("child_after.txt"), "after\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "child after"]);
    let ca_json: Value = serde_json::from_str(&run_mq(
        &work,
        &[
            "submit",
            "--name",
            "child-after",
            "--after",
            &p_old_id,
            "--json",
        ],
    ))
    .unwrap();
    let ca_id = ca_json["id"].as_str().unwrap().to_string();
    assert_eq!(
        ca_json["after"].as_array().unwrap(),
        &vec![Value::String(p_new_id.clone())],
        "submit must canonicalize stale --after ID onto replacement"
    );

    // 5. Drain until empty: parent-new, child-before, and child-after must ALL land!
    run_mq(&work, &["drain", "--once", "--until-empty"]);
    let paths = git_mq::engine::lock::MqPaths::from_common_dir(&work.join(".git"));
    let state = git_mq::engine::ledger_io::load_queue_state(&paths)
        .unwrap()
        .unwrap();
    let by_id = |id: &str| state.items.iter().find(|i| i.id == id).unwrap();
    assert!(
        state.items.iter().all(|i| i.id != p_old_id),
        "replaced item must be pruned from status.items"
    );
    assert_eq!(state.replacements.get(&p_old_id).map(String::as_str), Some(p_new_id.as_str()));
    assert_eq!(by_id(&p_new_id).state, git_mq::core::state::ItemState::Landed);
    assert_eq!(by_id(&cb_id).state, git_mq::core::state::ItemState::Landed);
    assert_eq!(by_id(&ca_id).state, git_mq::core::state::ItemState::Landed);
}
