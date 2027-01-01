use git_mq::core::impact::{FullVerifyReason, NonEmptyTargets, VerifyPlan, VerifyPlanMode};
use git_mq::engine::bazel::try_analyze_via_skr1;
use git_mq::engine::config::{ImpactConfig, ImpactDriver, MqConfig};
use git_mq::engine::impact::{ImpactChange, ImpactFallbackReason};
use git_mq::engine::metrics::summarize_log;
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;

const SC_RS_MQ_TOML: &str = r#"
[queue]
remote = "origin"
target_branch = "auto"
ref_prefix = "refs/mq/queue/"
failed_prefix = "refs/mq/failed/"
batch_size = 8
adaptive_batch = true
strategy = "cherry-pick"
bisect = "binary"
push_policy = "auto"
auto_drain = true
coalesce_secs = 5
poll_secs = 10

[impact]
driver = "bazel-delta"
schedule = "auto"
always_verify = ["//site:smoke_test", "//crates/starlift-app:studio_release_contract_test", "//rbe/tcb_ratchet:ratchet_test", "//rbe/tcb_ratchet:dep_audit_test"]
exclude_affected = [
  "//rbe/verify:legal_audit",
  "//site:audiounit_live_test",
  "//site:site_bundle_smoke",
  "//site:catalog_live_test", "//site:deploy", "//site:deploy_smoke_test",
  "//site:pages_live_test", "//site:site_bundle", "//site:web_certify",
]
fast_lane_max_targets = 8
fast_lane_max_overtakes = 3
max_defer_secs = 60
universe = ["//...", "//rbe:verify_matrix"]

[[gates]]
name = "verify"
run = 'bash rbe/mq_verify.sh'
scope = "impact"
summary_format = "bazel_bep"
timeout_secs = 1800
retry_exit_codes = [34, 36, 75]
retry_patterns = [
  "spurious network error",
  "Operation timed out",
  "StatusRuntimeException: UNAVAILABLE",
  "StatusRuntimeException: DEADLINE_EXCEEDED",
  "Failed to query remote execution capabilities",
  "No route to host",
  "RST_STREAM",
  "Connection reset",
  "EOFException",
]
max_retries = 2

[worktree]
mode = "persistent"
path = ""

[worktrees]
dir = "local"
default_ttl_secs = 5400
pool_size = 12
protect = ["wt-publish"]

[fixer]
command = 'agy --mode auto --dangerously-skip-permissions -p "$(cat)"'
max_concurrent = 2
max_attempts = 2
ttl_secs = 1800

[hooks]
pre_submit = '[ ! -f rbe/pre_submit.py ] || python3 rbe/pre_submit.py'
pre_push = '''
cd "${MQ_WORKTREE_PATH:?}" || exit 1
git show "${MQ_BASE_SHA:?}:rbe/stage_skr1.sh" | bash -s -- stage "${MQ_CANDIDATE_SHA:?}"
'''
pre_push_timeout_secs = 120
post_land = 'true'
post_land_async = 'true'
on_fail = 'true'
on_prune = 'true'
on_abandon = ""
"#;

struct Fixture {
    _tmp: TempDir,
    bare: PathBuf,
    work: PathBuf,
}

fn git_mq_cmd() -> Command {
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

impl Fixture {
    fn new(mq_toml: &str) -> Self {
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
        fs::write(work.join(".mq.toml"), mq_toml).unwrap();
        fs::write(work.join("base.txt"), "base\n").unwrap();
        git(&work, &["add", "."]);
        git(&work, &["commit", "-m", "initial"]);
        git(&work, &["push", "-u", "origin", "main"]);
        git(&bare, &["symbolic-ref", "HEAD", "refs/heads/main"]);
        Self {
            _tmp: tmp,
            bare,
            work,
        }
    }

    fn mq(&self, args: &[&str]) -> (i32, String, String) {
        mq_in(&self.work, args)
    }

    fn mq_json(&self, args: &[&str]) -> Value {
        let (code, out, err) = self.mq(args);
        assert_eq!(code, 0, "git-mq {args:?} failed:\nstdout: {out}\nstderr: {err}");
        serde_json::from_str(&out)
            .unwrap_or_else(|e| panic!("invalid JSON from {args:?} ({e}):\n{out}"))
    }
}

fn mq_in(dir: &Path, args: &[&str]) -> (i32, String, String) {
    let out = git_mq_cmd()
        .current_dir(dir)
        .args(args)
        .output()
        .expect("git-mq invocation");
    (
        out.status.code().unwrap_or(1),
        String::from_utf8_lossy(&out.stdout).trim().to_string(),
        String::from_utf8_lossy(&out.stderr).trim().to_string(),
    )
}

fn mq_json_in(dir: &Path, args: &[&str]) -> Value {
    let (code, out, err) = mq_in(dir, args);
    assert_eq!(code, 0, "git-mq {args:?} failed:\nstdout: {out}\nstderr: {err}");
    serde_json::from_str(&out)
        .unwrap_or_else(|e| panic!("invalid JSON from {args:?} ({e}):\n{out}"))
}

#[cfg(unix)]
fn make_exec(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

// ============================================================================
// P0.1: Strict Config Schema + `git mq doctor --strict`
// ============================================================================

#[cfg(unix)]
#[test]
fn p0_1_strict_config_rejects_unknown_fields_drivers_and_validates_sc_rs_doctor_strict() {
    // 1. Embedded sc-rs `.mq.toml` (and live file if present on host) parses with zero ignored keys.
    let parsed = MqConfig::parse_toml(SC_RS_MQ_TOML).expect("sc-rs .mq.toml must parse cleanly");
    assert_eq!(parsed.queue.batch_size, 8);
    assert_eq!(parsed.queue.coalesce_secs, 5);
    assert_eq!(
        parsed.impact.as_ref().unwrap().driver,
        Some(ImpactDriver::BazelDelta)
    );
    assert_eq!(parsed.impact.as_ref().unwrap().fast_lane_max_overtakes, 3);
    assert_eq!(parsed.hooks.pre_push_timeout_secs, 120);
    assert!(!parsed.hooks.pre_push.is_empty());
    assert!(!parsed.hooks.post_land_async.is_empty());

    let host_sc_rs = Path::new("/Users/stef/src/stefanpenner/sc-rs/.mq.toml");
    if host_sc_rs.is_file() {
        let host_raw = fs::read_to_string(host_sc_rs).unwrap();
        let host_cfg =
            MqConfig::parse_toml(&host_raw).expect("live sc-rs/.mq.toml must parse strictly");
        assert!(
            host_cfg
                .impact
                .as_ref()
                .is_some_and(|i| i.driver.is_some() || i.cmd.is_some()),
            "live sc-rs/.mq.toml must configure either [impact].driver or [impact].cmd"
        );
    }

    // 2. Unknown `.mq.toml` field & unknown `driver = "typo"` fail loudly in CLI + `doctor --strict`.
    let f = Fixture::new(SC_RS_MQ_TOML);
    let bin_dir = f.work.join("fake-bins");
    fs::create_dir_all(&bin_dir).unwrap();
    let fake_bd = bin_dir.join("bazel-delta");
    let fake_bazel = bin_dir.join("bazel");
    make_exec(&fake_bd, "#!/bin/sh\nexit 0\n");
    make_exec(&fake_bazel, "#!/bin/sh\nexit 0\n");

    // Seed warm SKR1 + BDLT cache in fixture and verify `doctor --strict` passes with exit 0.
    let tip = git(&f.work, &["rev-parse", "origin/main"]);
    let skr1_dir = f.work.join(".git/mq/cache/baselines/abc-staged");
    let latest_dir = f.work.join(".git/mq/cache/baselines/latest");
    fs::create_dir_all(&skr1_dir).unwrap();
    fs::create_dir_all(&latest_dir).unwrap();
    fs::write(skr1_dir.join("rdeps.skr1"), b"SKR1-valid-payload").unwrap();
    fs::write(
        skr1_dir.join("manifest.json"),
        format!(r#"{{"sha":"{tip}","format":"SKR1"}}"#),
    )
    .unwrap();
    std::os::unix::fs::symlink("../abc-staged", latest_dir.join("main-rbe_verify")).unwrap();
    let blob_dir = f.work.join(".git/mq/local-blob").join(&tip);
    fs::create_dir_all(&blob_dir).unwrap();
    fs::write(blob_dir.join("bazel-delta.bdlt"), b"BDLT-valid").unwrap();

    let prev_path = std::env::var("PATH").unwrap_or_default();
    let doc_out = git_mq_cmd()
        .current_dir(&f.work)
        .env("PATH", format!("{}:{prev_path}", bin_dir.display()))
        .env("MQ_BAZEL_DELTA_BIN", &fake_bd)
        .args(["doctor", "--strict", "--json"])
        .output()
        .unwrap();
    assert!(
        doc_out.status.success(),
        "doctor --strict failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&doc_out.stdout),
        String::from_utf8_lossy(&doc_out.stderr)
    );
    let doc_json: Value = serde_json::from_slice(&doc_out.stdout).unwrap();
    assert_eq!(doc_json["ok"], true, "{doc_json}");
    assert_eq!(doc_json["impact"]["driver"], "bazel-delta");
    assert_eq!(doc_json["impact"]["driver_binary_ok"], true);
    assert_eq!(doc_json["cache"]["readiness"], "warm");
    assert_eq!(doc_json["cache"]["skr1_ready"], true);
    assert_eq!(doc_json["cache"]["bdlt_ready"], true);

    // 3. Unknown field in working-tree `.mq.toml` is rejected loudly by `doctor --strict`.
    fs::write(
        f.work.join(".mq.toml"),
        "[queue]\nbatch_size = 4\nsilent_typo_key = true\n",
    )
    .unwrap();
    let (bad_field_code, bad_field_out, _) = f.mq(&["doctor", "--strict", "--json"]);
    assert_ne!(bad_field_code, 0, "unknown field must fail doctor --strict");
    assert!(
        bad_field_out.contains("unknown field `silent_typo_key`"),
        "bad_field_out={bad_field_out}"
    );

    // 4. Unknown `driver = "typo"` is rejected loudly by `doctor --strict` and config loader.
    fs::write(
        f.work.join(".mq.toml"),
        "[queue]\nbatch_size = 4\n[impact]\ndriver = \"typo\"\n",
    )
    .unwrap();
    let (bad_drv_code, bad_drv_out, _) = f.mq(&["doctor", "--strict", "--json"]);
    assert_ne!(bad_drv_code, 0, "unknown driver must fail doctor --strict");
    assert!(
        bad_drv_out.contains("unknown variant `typo`"),
        "bad_drv_out={bad_drv_out}"
    );

    // 5. Missing/unresolvable driver binary fails `doctor --strict`.
    fs::write(
        f.work.join(".mq.toml"),
        "[queue]\nbatch_size = 4\n[impact]\ndriver = \"bazel-delta\"\nbazel_delta_bin = \"/nonexistent/bazel-delta\"\n",
    )
    .unwrap();
    git(&f.work, &["add", ".mq.toml"]);
    git(&f.work, &["commit", "-m", "bad binary path"]);
    git(&f.work, &["push", "origin", "main"]);
    let (bad_bin_code, bad_bin_out, _) = f.mq(&["doctor", "--strict", "--json"]);
    assert_ne!(bad_bin_code, 0, "missing driver binary must fail doctor --strict");
    let bad_bin_json: Value = serde_json::from_str(&bad_bin_out).unwrap();
    assert_eq!(bad_bin_json["ok"], false);
    assert_eq!(bad_bin_json["impact"]["driver_binary_ok"], false);
}

// ============================================================================
// P0.2: Unified Dependency Resolver + Kill `verify_calls=0` Spin Loop
// ============================================================================

#[test]
fn p0_2_parked_and_superseded_deps_never_spin_or_emit_fake_batch_metrics() {
    let f = Fixture::new(
        r#"
[queue]
target_branch = "main"
batch_size = 4
auto_drain = false

[[gates]]
name = "verify"
run = "test ! -f fail_parent.txt"
"#,
    );

    // 1. Quarantined parent + queued child: draining repeatedly & `--until-empty` parks child
    //    with 0 verify calls on subsequent drains and 0 fake Batch metric records!
    git(&f.work, &["checkout", "-B", "bad-p", "origin/main"]);
    fs::write(f.work.join("fail_parent.txt"), "fail\n").unwrap();
    git(&f.work, &["add", "fail_parent.txt"]);
    git(&f.work, &["commit", "-m", "failing parent"]);
    let p_sub = f.mq_json(&["submit", "--name", "parent", "--owner", "alice"]);
    let p_id = p_sub["id"].as_str().unwrap().to_string();

    git(&f.work, &["checkout", "-B", "child-1", "origin/main"]);
    fs::write(f.work.join("child1.txt"), "c1\n").unwrap();
    git(&f.work, &["add", "child1.txt"]);
    git(&f.work, &["commit", "-m", "child 1"]);
    let c1_sub = f.mq_json(&["submit", "--name", "child-1", "--after", &p_id]);
    let c1_id = c1_sub["id"].as_str().unwrap().to_string();

    // First drain co-batches `[parent, child-1]`, fails, and bisects `[parent]` to quarantine
    // `parent` while deferring `child-1` (1 batch, 2 verify calls).
    let d1 = f.mq_json(&["drain", "--once"]);
    assert_eq!(d1["quarantined"], serde_json::json!([p_id]));
    let d1_calls = d1["verify_calls"].as_u64().unwrap();
    assert_eq!(d1_calls, 2);

    let metrics_path = f.work.join(".git/mq/metrics.jsonl");
    let batches_after_d1 = summarize_log(&metrics_path).batches;
    assert_eq!(batches_after_d1, 1);

    // Inject a legacy dangling/missing `--after` item directly into `state.json` (reproducing
    // pre-tombstone pruned IDs from sc-rs batches #1109..#1163) to prove scheduler & drain
    // agree 100% and park it without spinning or emitting fake Batch records!
    git(&f.work, &["checkout", "-B", "dangling-br", "origin/main"]);
    fs::write(f.work.join("dangling.txt"), "d\n").unwrap();
    git(&f.work, &["add", "dangling.txt"]);
    git(&f.work, &["commit", "-m", "dangling"]);
    let dang_sub = f.mq_json(&["submit", "--name", "dangling"]);
    let dang_id = dang_sub["id"].as_str().unwrap().to_string();
    {
        let paths = git_mq::engine::lock::MqPaths::from_common_dir(&f.work.join(".git"));
        let _lock = git_mq::engine::lock::StateLock::acquire_blocking(&paths).unwrap();
        let mut st = git_mq::engine::ledger_io::load_queue_state(&paths)
            .unwrap()
            .unwrap();
        for item in &mut st.items {
            if item.id == dang_id {
                item.after = vec!["pruned-ancient-id-00000000".into()];
            }
        }
        git_mq::engine::ledger_io::save_queue_state_locked(&paths, None, &st, 0).unwrap();
    }

    // Run `drain --once` 3 times AND `drain --once --until-empty`:
    // ZERO new Batch records, ZERO verify calls, `batch_counter` stays at 1!
    for _ in 0..3 {
        let dr = f.mq_json(&["drain", "--once"]);
        assert_eq!(dr["verify_calls"], 0, "must not spin: {dr}");
        assert!(dr["landed"].as_array().unwrap().is_empty());
        assert!(dr["quarantined"].as_array().unwrap().is_empty());
        assert_eq!(dr["batch_number"], 1, "batch_counter must not advance on parked items");
    }
    let (ue_code, _, ue_err) = f.mq(&["drain", "--once", "--until-empty"]);
    assert_eq!(ue_code, 0, "{ue_err}");

    let rollup_after_spins = summarize_log(&metrics_path);
    assert_eq!(
        rollup_after_spins.batches, 1,
        "zero-work parked drains must emit 0 fake Batch metrics"
    );
    assert_eq!(rollup_after_spins.total_verify_calls, d1_calls);

    // Status surfaces both `c1_id` and `dang_id` as `blocked`.
    let st = f.mq_json(&["status", "--json"]);
    let blocked = st["blocked"].as_array().unwrap();
    assert!(blocked.iter().any(|b| b["item_id"] == c1_id && b["blocked_by"] == p_id));
    assert!(
        blocked
            .iter()
            .any(|b| b["item_id"] == dang_id && b["blocked_by"] == "pruned-ancient-id-00000000")
    );

    // 2. Submitting `--after <nonexistent>` at the CLI boundary is rejected loudly at submit time.
    let (bad_after_code, _, bad_after_err) =
        f.mq(&["submit", "--name", "bad-dep", "--after", "nonexistent-item-9999"]);
    assert_ne!(bad_after_code, 0);
    assert!(
        bad_after_err.contains("unknown `--after nonexistent-item-9999`"),
        "bad_after_err={bad_after_err}"
    );
}

// ============================================================================
// P0.3: Immutable `VerifyPlan` + Empty Scoped Escalation + Reverify on Rebase
// ============================================================================

#[cfg(unix)]
#[test]
fn p0_3_empty_scoped_plan_cannot_skip_gate_and_stale_lease_rebase_forces_reverification() {
    // 1. Unit-level invariant: `NonEmptyTargets::try_new` refuses empty inputs, and `VerifyPlan`
    //    invalidates whenever `base_sha`, `head_sha`, or `policy_digest` changes.
    assert!(NonEmptyTargets::try_new(Vec::<String>::new()).is_none());
    assert!(NonEmptyTargets::try_new(["  ", ""]).is_none());
    let plan = VerifyPlan::new(
        "base-1",
        "head-1",
        "pol-1",
        VerifyPlanMode::Full {
            reason: FullVerifyReason::EmptyScopedTargets,
            universe: NonEmptyTargets::try_new(["//..."]),
        },
    );
    assert!(plan.ensure_valid_for("base-1", "head-1", "pol-1").is_ok());
    assert!(plan.ensure_valid_for("base-2", "head-1", "pol-1").is_err());
    assert!(plan.ensure_valid_for("base-1", "head-2", "pol-1").is_err());
    assert!(plan.ensure_valid_for("base-1", "head-1", "pol-2").is_err());

    // 2. End-to-end: impact analyzer returns `mode = "scoped", verify = []` (empty targets!).
    //    Gate MUST NOT be skipped — it escalates to `MQ_VERIFY_MODE=full` and catches `broken.txt`!
    let tmp = TempDir::new().unwrap();
    let empty_impact = tmp.path().join("empty_impact.py");
    make_exec(
        &empty_impact,
        r#"#!/usr/bin/env python3
import json, sys
req = json.load(sys.stdin)
res = {ch["id"]: {"mode": "scoped", "affected": [], "verify": []} for ch in req.get("changes", [])}
json.dump({"schema_version": 1, "results": res}, sys.stdout)
"#,
    );
    let mode_record = tmp.path().join("gate_mode.txt");
    let gate_sh = tmp.path().join("gate.sh");
    make_exec(
        &gate_sh,
        &format!(
            "#!/bin/sh\nprintf '%s' \"$MQ_VERIFY_MODE\" > \"{}\"\ntest ! -f broken.txt\n",
            mode_record.display()
        ),
    );
    let cfg_empty = format!(
        r#"
[queue]
target_branch = "main"
batch_size = 4
auto_drain = false

[impact]
cmd = "{}"
universe = ["//..."]

[[gates]]
name = "verify"
run = "{}"
scope = "impact"
"#,
        empty_impact.display(),
        gate_sh.display()
    );
    let f_empty = Fixture::new(&cfg_empty);
    git(&f_empty.work, &["checkout", "-B", "sneaky-broken", "origin/main"]);
    fs::write(f_empty.work.join("broken.txt"), "broken\n").unwrap();
    git(&f_empty.work, &["add", "broken.txt"]);
    git(&f_empty.work, &["commit", "-m", "broken commit with empty scoped targets"]);
    let bad_sub = f_empty.mq_json(&["submit", "--name", "sneaky-broken"]);
    let bad_id = bad_sub["id"].as_str().unwrap().to_string();

    let dr_empty = f_empty.mq_json(&["drain", "--once"]);
    assert!(
        dr_empty["landed"].as_array().unwrap().is_empty(),
        "empty scoped targets MUST NOT skip gate and land broken commit: {dr_empty}"
    );
    assert_eq!(dr_empty["quarantined"], serde_json::json!([bad_id]));
    assert_eq!(fs::read_to_string(&mode_record).unwrap(), "full");

    // 3. End-to-end Stale-Lease Rebase: EVEN when an intervening push to `origin/main` is
    //    100% impact-disjoint (`other.txt -> //pkg:other` vs `slow.txt -> //pkg:slow`),
    //    rebasing `slow-item` onto the new tip changes `(base_sha, head_sha)`, invalidating
    //    `VerifyPlan` and FORCING full re-verification (`verify_calls == 2`)!
    let slow_started = tmp.path().join("slow.started");
    let release_slow = tmp.path().join("slow.release");
    let gate_runs_log = tmp.path().join("gate_runs.log");
    let disjoint_impact = tmp.path().join("disjoint_impact.py");
    make_exec(
        &disjoint_impact,
        r#"#!/usr/bin/env python3
import json, sys
req = json.load(sys.stdin)
res = {}
for ch in req.get("changes", []):
    paths = ch.get("paths", [])
    if "slow.txt" in paths:
        res[ch["id"]] = {"mode": "scoped", "affected": ["//pkg:slow"], "verify": ["//pkg:slow"]}
    elif "other.txt" in paths:
        res[ch["id"]] = {"mode": "scoped", "affected": ["//pkg:other"], "verify": ["//pkg:other"]}
    else:
        res[ch["id"]] = {"mode": "scoped", "affected": ["//pkg:misc"], "verify": ["//pkg:misc"]}
json.dump({"schema_version": 1, "results": res}, sys.stdout)
"#,
    );
    let stale_gate = tmp.path().join("stale_gate.sh");
    make_exec(
        &stale_gate,
        &format!(
            r#"#!/bin/sh
set -eu
printf '%s|%s\n' "$MQ_BASE_SHA" "$MQ_HEAD_SHA" >> "{log}"
if [ -f slow.txt ] && [ ! -f "{rel}" ]; then
  touch "{started}"
  i=0
  while [ ! -f "{rel}" ] && [ $i -lt 150 ]; do
    sleep 0.05
    i=$((i + 1))
  done
fi
exit 0
"#,
            log = gate_runs_log.display(),
            started = slow_started.display(),
            rel = release_slow.display(),
        ),
    );
    let cfg_stale = format!(
        r#"
[queue]
target_branch = "main"
batch_size = 4
auto_drain = false

[impact]
cmd = "{}"
schedule = "auto"

[[gates]]
name = "verify"
run = "{}"
scope = "impact"
"#,
        disjoint_impact.display(),
        stale_gate.display()
    );
    let f_stale = Fixture::new(&cfg_stale);
    let initial_base = git(&f_stale.work, &["rev-parse", "origin/main"]);

    let wt_slow = f_stale.mq_json(&["wt", "new", "slow-wt"]);
    let wt_slow_path = PathBuf::from(wt_slow["lease"]["path"].as_str().unwrap());
    fs::write(wt_slow_path.join("slow.txt"), "slow\n").unwrap();
    git(&wt_slow_path, &["add", "slow.txt"]);
    git(&wt_slow_path, &["commit", "-m", "slow change"]);
    let slow_sub = mq_json_in(&wt_slow_path, &["submit", "--name", "slow-item"]);
    let slow_id = slow_sub["id"].as_str().unwrap().to_string();

    let bg_work = f_stale.work.clone();
    let bg_handle = std::thread::spawn(move || mq_in(&bg_work, &["drain", "--once"]));

    for _ in 0..150 {
        if slow_started.exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(40));
    }
    assert!(slow_started.exists(), "slow-item must be inside first gate run");

    // Push a disjoint intervening commit directly to `origin/main` while gate #1 is running.
    let side = tmp.path().join("side-clone");
    git(
        tmp.path(),
        &["clone", f_stale.bare.to_str().unwrap(), side.to_str().unwrap()],
    );
    git(&side, &["config", "user.name", "Side"]);
    git(&side, &["config", "user.email", "side@example.com"]);
    git(&side, &["config", "commit.gpgsign", "false"]);
    fs::write(side.join("other.txt"), "disjoint\n").unwrap();
    git(&side, &["add", "other.txt"]);
    git(&side, &["commit", "-m", "disjoint intervening push"]);
    git(&side, &["push", "origin", "HEAD:main"]);
    let intervening_tip = git(&side, &["rev-parse", "HEAD"]);
    assert_ne!(initial_base, intervening_tip);

    // Release gate #1 -> push hits StaleLease -> VerifyPlan invalidated -> MUST re-run gate #2!
    fs::write(&release_slow, "go\n").unwrap();
    let (bg_code, bg_out, bg_err) = bg_handle.join().unwrap();
    assert_eq!(bg_code, 0, "bg drain failed: out={bg_out} err={bg_err}");
    let bg_rep: Value = serde_json::from_str(&bg_out).unwrap();
    assert_eq!(bg_rep["landed"], serde_json::json!([slow_id]));
    assert_eq!(
        bg_rep["verify_calls"], 2,
        "stale-lease rebase MUST invalidate VerifyPlan and force re-verification: {bg_rep}"
    );

    let runs_raw = fs::read_to_string(&gate_runs_log).unwrap();
    let runs: Vec<&str> = runs_raw.lines().collect();
    assert_eq!(runs.len(), 2, "gate must execute twice: {runs_raw}");
    let (b1, h1) = runs[0].split_once('|').unwrap();
    let (b2, h2) = runs[1].split_once('|').unwrap();
    assert_eq!(b1, initial_base);
    assert_eq!(b2, intervening_tip);
    assert_ne!(h1, h2, "rebased head_sha must be re-verified");
}

// ============================================================================
// P1.4: Typed SKR1 / Impact Diagnostics + Ported Local Capabilities
// ============================================================================

#[cfg(unix)]
#[test]
fn p1_4_skr1_error_and_timeout_surface_typed_fallback_reason_and_stderr_in_drain() {
    let tmp = TempDir::new().unwrap();
    let bad_bd = tmp.path().join("bad-bazel-delta.sh");
    make_exec(
        &bad_bd,
        r#"#!/bin/sh
cat >/dev/null
echo "SKR1 fatal: truncated reverse-edge table at byte 4096" >&2
exit 9
"#,
    );
    let slow_bd = tmp.path().join("slow-bazel-delta.sh");
    make_exec(
        &slow_bd,
        r#"#!/bin/sh
trap 'exit 130' INT
cat >/dev/null
echo "SKR1 timeout: blocked reading remote manifest" >&2
sleep 30
"#,
    );

    // 1. Direct typed API check for NonZeroExit + TimedOut.
    let f = Fixture::new(&format!(
        r#"
[queue]
target_branch = "main"
batch_size = 4
auto_drain = false

[impact]
driver = "bazel-delta"
bazel_delta_bin = "{}"
timeout_secs = 2

[[gates]]
name = "verify"
run = "true"
scope = "impact"
"#,
        bad_bd.display()
    ));
    let skr1_file = f
        .work
        .join(".git/mq/cache/baselines/latest/main-default/rdeps.skr1");
    fs::create_dir_all(skr1_file.parent().unwrap()).unwrap();
    fs::write(&skr1_file, b"SKR1-stub").unwrap();

    let changes = vec![ImpactChange {
        id: "c1".into(),
        paths: vec!["src/lib.rs".into()],
        file_changes: Vec::new(),
    }];
    let err_reason = try_analyze_via_skr1(
        &ImpactConfig {
            driver: Some(ImpactDriver::Bazel),
            bazel_delta_bin: Some(bad_bd.display().to_string()),
            timeout_secs: 2,
            ..Default::default()
        },
        &f.work,
        "deadbeef",
        &changes,
    )
    .unwrap_err();
    assert!(
        matches!(
            err_reason,
            ImpactFallbackReason::NonZeroExit {
                exit_code: Some(9),
                ..
            }
        ),
        "{err_reason:?}"
    );
    assert_eq!(err_reason.kind_slug(), "non_zero_exit");
    assert!(
        err_reason
            .stderr_snippet()
            .unwrap()
            .contains("truncated reverse-edge table"),
        "{err_reason:?}"
    );

    let timeout_reason = try_analyze_via_skr1(
        &ImpactConfig {
            driver: Some(ImpactDriver::Bazel),
            bazel_delta_bin: Some(slow_bd.display().to_string()),
            timeout_secs: 1,
            ..Default::default()
        },
        &f.work,
        "deadbeef",
        &changes,
    )
    .unwrap_err();
    assert!(
        matches!(
            timeout_reason,
            ImpactFallbackReason::TimedOut {
                timeout_secs: 1,
                ..
            }
        ),
        "{timeout_reason:?}"
    );
    assert_eq!(timeout_reason.kind_slug(), "timed_out");
    assert!(
        timeout_reason
            .stderr_snippet()
            .unwrap()
            .contains("blocked reading remote manifest"),
        "{timeout_reason:?}"
    );

    // 2. End-to-end drain records `impact_fallback` in `events.jsonl` + `metrics.jsonl` + `current.log`
    //    and fails closed to `Full` verification so the commit still verifies safely!
    git(&f.work, &["checkout", "-B", "feat-diag", "origin/main"]);
    fs::write(f.work.join("diag.txt"), "ok\n").unwrap();
    git(&f.work, &["add", "diag.txt"]);
    git(&f.work, &["commit", "-m", "test typed fallback"]);
    let sub = f.mq_json(&["submit", "--name", "feat-diag", "--task-id", "CARD-77"]);
    assert_eq!(sub["task_id"], "CARD-77");
    let dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr["landed"].as_array().unwrap().len(), 1);

    let events_raw = fs::read_to_string(f.work.join(".git/mq/events.jsonl")).unwrap();
    assert!(
        events_raw.contains("\"kind\":\"impact_fallback\"")
            && events_raw.contains("non_zero_exit")
            && events_raw.contains("truncated reverse-edge table"),
        "events_raw={events_raw}"
    );
    let rollup = summarize_log(&f.work.join(".git/mq/metrics.jsonl"));
    assert!(rollup.impact_fallbacks >= 1, "rollup={rollup:?}");
    assert_eq!(rollup.barrier_error_or_timeout, 1);
}

#[cfg(unix)]
#[test]
fn ported_locks_blobs_sidecar_metrics_and_pre_push_work_end_to_end() {
    let tmp = TempDir::new().unwrap();
    let pre_push_marker = tmp.path().join("pre_push.txt");
    let gate_cmd = r#"sh -c '
set -eu
test -d "$MQ_SNAPSHOT_DIR"
test -d "$MQ_BASE_LOCAL_BLOB_DIR"
test -d "$MQ_HEAD_LOCAL_BLOB_DIR"
printf "snap:%s->%s\n" "$MQ_BASE_SHA" "$MQ_HEAD_SHA" > "$MQ_HEAD_LOCAL_BLOB_DIR/bazel-delta.bdlt"
sidecar="${MQ_SUMMARY_JSON%.summary.json}-delta.json"
printf "{\"metrics\":{\"bazel_delta_base_snapshot_hit\":true}}\n" > "$sidecar"
'"#;
    let cfg = format!(
        r#"
[queue]
target_branch = "main"
batch_size = 4
auto_drain = false

[[gates]]
name = "verify"
run = '''{gate_cmd}'''

[hooks]
pre_push = 'printf "%s|%s" "$MQ_BASE_SHA" "$MQ_CANDIDATE_SHA" > "{marker}"'
pre_push_timeout_secs = 30
"#,
        marker = pre_push_marker.display()
    );
    let f = Fixture::new(&cfg);

    // Acquire exclusive worktree lock and verify contention + status --json + release on land.
    let wt_a = f.mq_json(&[
        "wt",
        "new",
        "alpha",
        "--lock",
        "gpu-0",
        "--owner",
        "alice",
    ]);
    let (contend_code, _, contend_err) =
        f.mq(&["wt", "new", "beta", "--lock", "gpu-0", "--owner", "bob"]);
    assert_ne!(contend_code, 0);
    assert!(contend_err.contains("gpu-0") && contend_err.contains("alpha"));

    let st_before = f.mq_json(&["status", "--json"]);
    assert_eq!(st_before["locks"].as_array().unwrap().len(), 1);

    let p_a = PathBuf::from(wt_a["lease"]["path"].as_str().unwrap());
    fs::write(p_a.join("feature.txt"), "landed\n").unwrap();
    git(&p_a, &["add", "feature.txt"]);
    git(&p_a, &["commit", "-m", "add feature"]);
    let sub_a = mq_json_in(&p_a, &["submit", "--task-id", "TASK-900"]);
    assert_eq!(sub_a["task_id"], "TASK-900");

    let dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(dr["landed"].as_array().unwrap().len(), 1);
    let landed_sha = dr["target_sha"].as_str().unwrap();

    // Remote `origin/main` advanced to `landed_sha` while primary checkout stayed untouched!
    assert_eq!(git(&f.work, &["rev-parse", "refs/remotes/origin/main"]), landed_sha);
    assert!(!f.work.join("feature.txt").exists());
    // `pre_push` hook ran before push with exact `MQ_CANDIDATE_SHA`!
    assert!(
        fs::read_to_string(&pre_push_marker)
            .unwrap()
            .ends_with(landed_sha)
    );
    // `mq/local-blob/<landed_sha>/bazel-delta.bdlt` persisted and sidecar metric recorded!
    assert!(
        f.work
            .join(".git/mq/local-blob")
            .join(landed_sha)
            .join("bazel-delta.bdlt")
            .is_file()
    );
    let stats_json = f.mq_json(&["stats", "--json"]);
    assert_eq!(stats_json["history"]["bazel_delta_snapshot_hits"], 1);

    // Lock `gpu-0` was released automatically on land!
    let wt_b = f.mq_json(&["wt", "new", "beta", "--lock", "gpu-0", "--owner", "bob"]);
    assert_eq!(wt_b["lease"]["locks"], serde_json::json!(["gpu-0"]));
}

#[cfg(unix)]
#[test]
fn fast_lane_overtake_lands_small_disjoint_item_while_heavy_batch_is_inflight_and_reverifies_heavy() {
    let tmp = TempDir::new().unwrap();
    let full_started = tmp.path().join("heavy.started");
    let release_full = tmp.path().join("heavy.release");
    let impact_py = tmp.path().join("impact.py");
    make_exec(
        &impact_py,
        r#"#!/usr/bin/env python3
import json, sys
req = json.load(sys.stdin)
res = {}
for ch in req.get("changes", []):
    paths = ch.get("paths", [])
    if "heavy_scoped.txt" in paths:
        tgts = [f"//heavy:t{i}" for i in range(20)]
        res[ch["id"]] = {"mode": "scoped", "affected": tgts, "verify": tgts}
    elif "fast.txt" in paths:
        res[ch["id"]] = {"mode": "scoped", "affected": ["//pkg:fast"], "verify": ["//pkg:fast"]}
    elif "fast2.txt" in paths:
        res[ch["id"]] = {"mode": "scoped", "affected": ["//pkg:fast2"], "verify": ["//pkg:fast2"]}
    else:
        res[ch["id"]] = {"mode": "scoped", "affected": ["//pkg:other"], "verify": ["//pkg:other"]}
json.dump({"schema_version": 1, "results": res}, sys.stdout)
"#,
    );
    let gate_sh = tmp.path().join("gate.sh");
    make_exec(
        &gate_sh,
        &format!(
            r#"#!/bin/sh
set -eu
if [ -f heavy_scoped.txt ] && [ ! -f "{rel}" ]; then
  touch "{started}"
  i=0
  while [ ! -f "{rel}" ] && [ $i -lt 200 ]; do
    sleep 0.05
    i=$((i + 1))
  done
fi
exit 0
"#,
            started = full_started.display(),
            rel = release_full.display(),
        ),
    );
    let cfg = format!(
        r#"
[queue]
target_branch = "main"
batch_size = 4
auto_drain = false

[impact]
cmd = "{}"
schedule = "auto"
fast_lane_max_targets = 4
fast_lane_max_overtakes = 1

[[gates]]
name = "verify"
run = "{}"
scope = "impact"
"#,
        impact_py.display(),
        gate_sh.display()
    );
    let f = Fixture::new(&cfg);

    let wt_full = f.mq_json(&["wt", "new", "heavy-wt"]);
    let p_full = PathBuf::from(wt_full["lease"]["path"].as_str().unwrap());
    fs::write(p_full.join("heavy_scoped.txt"), "heavy\n").unwrap();
    git(&p_full, &["add", "heavy_scoped.txt"]);
    git(&p_full, &["commit", "-m", "heavy scoped item"]);
    let full_sub = mq_json_in(&p_full, &["submit", "--name", "heavy-item"]);
    let full_id = full_sub["id"].as_str().unwrap().to_string();

    // Start primary drain (holds DrainLock while verifying `heavy-item`).
    let bg_work = f.work.clone();
    let bg = std::thread::spawn(move || mq_in(&bg_work, &["drain", "--once"]));
    for _ in 0..200 {
        if full_started.exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(40));
    }
    assert!(full_started.exists(), "heavy-item must hold primary drain lock");

    // Submit a 1-target disjoint item while primary drain is busy, then invoke a concurrent
    // `drain --once` — it takes `FastLaneLock` and lands `fast-item` immediately!
    let wt_fast = f.mq_json(&["wt", "new", "fast-wt"]);
    let p_fast = PathBuf::from(wt_fast["lease"]["path"].as_str().unwrap());
    fs::write(p_fast.join("fast.txt"), "fast\n").unwrap();
    git(&p_fast, &["add", "fast.txt"]);
    git(&p_fast, &["commit", "-m", "fast lane item"]);
    let fast_sub = mq_json_in(&p_fast, &["submit", "--name", "fast-item"]);
    let fast_id = fast_sub["id"].as_str().unwrap().to_string();

    let fast_dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(
        fast_dr["landed"],
        serde_json::json!([fast_id]),
        "fast-lane overtake must land while heavy drain holds primary lock: {fast_dr}"
    );

    // A second fast-lane overtake is capped by `fast_lane_max_overtakes = 1` (anti-starvation).
    let wt_fast2 = f.mq_json(&["wt", "new", "fast2-wt"]);
    let p_fast2 = PathBuf::from(wt_fast2["lease"]["path"].as_str().unwrap());
    fs::write(p_fast2.join("fast2.txt"), "fast2\n").unwrap();
    git(&p_fast2, &["add", "fast2.txt"]);
    git(&p_fast2, &["commit", "-m", "fast lane item 2"]);
    let fast2_sub = mq_json_in(&p_fast2, &["submit", "--name", "fast-item-2"]);
    let fast2_id = fast2_sub["id"].as_str().unwrap().to_string();
    let (capped_code, _, _) = f.mq(&["drain", "--once"]);
    assert_ne!(
        capped_code, 0,
        "second overtake beyond fast_lane_max_overtakes=1 must yield to primary batch"
    );

    // Release primary heavy drain -> StaleLease rejects stale push of `heavy-item`, retries on
    // new tip (`fast-item-2` lands on retry -> `verify_calls == 2`), and subsequent drain
    // re-verifies and lands `heavy-item` on the final tip!
    fs::write(&release_full, "go\n").unwrap();
    let (bg_code, bg_out, bg_err) = bg.join().unwrap();
    assert_eq!(bg_code, 0, "out={bg_out} err={bg_err}");
    let bg_rep: Value = serde_json::from_str(&bg_out).unwrap();
    assert_eq!(bg_rep["landed"], serde_json::json!([fast2_id]));
    assert_eq!(
        bg_rep["verify_calls"], 2,
        "StaleLease must reject unverified push and re-run gates on new tip: {bg_rep}"
    );

    let final_dr = f.mq_json(&["drain", "--once"]);
    assert_eq!(final_dr["landed"], serde_json::json!([full_id]));
    assert_eq!(final_dr["verify_calls"], 1);
}
