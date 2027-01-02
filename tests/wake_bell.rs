use git_mq::core::state::{ItemState, Priority, QuarantineReason, QueueItem, QueueState};
use git_mq::engine::ledger_io::{
    ensure_wake_bell_if_missing, load_ledger_image, prune_stale_wakes_locked,
    save_queue_state_locked, write_wake_doorbell,
};
use git_mq::engine::lock::MqPaths;
use std::collections::BTreeMap;
use std::fs;

fn sample_item(id: &str, state: ItemState) -> QueueItem {
    QueueItem {
        id: id.into(),
        slug: id.into(),
        sha: "abc".into(),
        branch: "main".into(),
        ref_name: format!("refs/mq/queue/{id}"),
        priority: Priority::Normal,
        after: Vec::new(),
        submitted_at: 100,
        state,
        landed_sha: None,
        finished_at: None,
        verify_secs: None,
        failure_summary: None,
        repro_cmd: None,
        submitted_by: None,
        session: None,
        base_sha: None,
        lease_id: None,
        group: None,
        origin_session: None,
        lease_generation: None,
        dispatch_until: None,
        task_id: None,
        title: None,
        impact: None,
        owner: None,
        owner_expires_at: None,
        owner_transfers: 0,
        replaced_by: None,
        author_family: None,
        author_model: None,
        traceparent: None,
    }
}

#[test]
fn prune_stale_wakes_removes_terminal_and_orphan_bells_while_keeping_live() {
    let tmp = tempfile::tempdir().unwrap();
    let paths = MqPaths::from_common_dir(tmp.path());
    paths.ensure_dirs().unwrap();

    let qs = QueueState {
        repo_name: "demo".into(),
        target_branch: "main".into(),
        target_sha: "abc".into(),
        paused: false,
        daemon_pid: None,
        batch_counter: 1,
        consecutive_failures: 0,
        effective_batch_size: 4,
        updated_at: 100,
        active_batch: None,
        last_bisect_tree: None,
        lifetime_quarantined: 0,
        lifetime_conflicts: 0,
        lifetime_gate_failures: 0,
        failure_receipts: Vec::new(),
        replacements: BTreeMap::new(),
        items: vec![
            sample_item("live/queued-1", ItemState::Queued),
            sample_item("done-landed-2", ItemState::Landed),
            sample_item(
                "done-cancelled-3",
                ItemState::Quarantined(QuarantineReason::Cancelled),
            ),
        ],
    };
    save_queue_state_locked(&paths, None, &qs, 1).unwrap();
    write_wake_doorbell(&paths, "orphan-ancient-99", 0, "landed", 50).unwrap();
    assert!(paths.wake_path("live/queued-1").exists());
    assert!(paths.wake_path("done-landed-2").exists());
    assert!(paths.wake_path("orphan-ancient-99").exists());

    let img = load_ledger_image(&paths).unwrap();
    let pruned = prune_stale_wakes_locked(&paths, &img);
    assert_eq!(pruned, 3);
    assert!(paths.wake_path("live/queued-1").exists());
    assert!(!paths.wake_path("done-landed-2").exists());
    assert!(!paths.wake_path("done-cancelled-3").exists());
    assert!(!paths.wake_path("orphan-ancient-99").exists());
}

#[test]
fn ensure_wake_bell_is_idempotent_and_preserves_existing_payload() {
    let tmp = tempfile::tempdir().unwrap();
    let paths = MqPaths::from_common_dir(tmp.path());
    paths.ensure_dirs().unwrap();

    ensure_wake_bell_if_missing(&paths, "item-1").unwrap();
    assert!(paths.wake_path("item-1").exists());

    write_wake_doorbell(&paths, "item-1", 7, "queued", 123).unwrap();
    let before = fs::read(paths.wake_path("item-1")).unwrap();
    ensure_wake_bell_if_missing(&paths, "item-1").unwrap();
    let after = fs::read(paths.wake_path("item-1")).unwrap();
    assert_eq!(before, after);
}

#[test]
fn noop_queue_state_save_skips_ledger_append_and_header_change_persists() {
    let tmp = tempfile::tempdir().unwrap();
    let paths = MqPaths::from_common_dir(tmp.path());
    paths.ensure_dirs().unwrap();

    let mut qs = QueueState {
        repo_name: "demo".into(),
        target_branch: "main".into(),
        target_sha: "sha1".into(),
        paused: false,
        daemon_pid: None,
        batch_counter: 1,
        consecutive_failures: 0,
        effective_batch_size: 4,
        updated_at: 100,
        active_batch: None,
        last_bisect_tree: None,
        lifetime_quarantined: 0,
        lifetime_conflicts: 0,
        lifetime_gate_failures: 0,
        failure_receipts: Vec::new(),
        replacements: BTreeMap::new(),
        items: vec![sample_item("q-1", ItemState::Queued)],
    };
    save_queue_state_locked(&paths, None, &qs, 1).unwrap();
    let len_after_first = fs::metadata(&paths.ledger_log).unwrap().len();
    let seq_after_first = load_ledger_image(&paths).unwrap().ledger.seq;

    // Identical state with bumped `updated_at` must NOT append a no-op QueueDelta frame.
    qs.updated_at = 200;
    save_queue_state_locked(&paths, None, &qs, 1).unwrap();
    assert_eq!(fs::metadata(&paths.ledger_log).unwrap().len(), len_after_first);
    assert_eq!(load_ledger_image(&paths).unwrap().ledger.seq, seq_after_first);

    // Changing a persisted header field (e.g. target_sha) must append and advance seq.
    qs.target_sha = "sha2".into();
    qs.updated_at = 300;
    save_queue_state_locked(&paths, None, &qs, 1).unwrap();
    assert!(fs::metadata(&paths.ledger_log).unwrap().len() > len_after_first);
    assert_eq!(load_ledger_image(&paths).unwrap().ledger.seq, seq_after_first + 1);
}
