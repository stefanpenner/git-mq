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
        lifetime_landed: 0,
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
        lifetime_landed: 0,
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

#[test]
fn compaction_bounds_reaped_and_landed_tombstones_while_preserving_invariants() {
    use git_mq::core::ledger_types::{
        KEEP_RECENT_LANDED_FULL, MAX_LANDED_TOMBSTONES, MAX_REAPED_TOMBSTONES,
    };
    use git_mq::engine::ledger_io::{
        load_queue_state, reaped_generation_floor, upsert_wt_lease_locked,
    };
    use git_mq::engine::wt::{LeaseState, WorktreeLease};

    let tmp = tempfile::tempdir().unwrap();
    let paths = MqPaths::from_common_dir(tmp.path());
    paths.ensure_dirs().unwrap();

    // 1. Insert 400 reaped worktree leases (with one having generation=77) + 1 live lease
    //    depending on the oldest reaped lease ("reaped-000").
    for i in 0..400u64 {
        let lease = WorktreeLease {
            name: format!("reaped-{i:03}"),
            path: String::new(),
            branch: format!("wt/reaped-{i:03}"),
            state: LeaseState::Reaped,
            landed: true,
            archived: false,
            from: Vec::new(),
            deps: Vec::new(),
            locks: Vec::new(),
            owner: None,
            session: None,
            origin_session: None,
            pid: None,
            pid_start: None,
            generation: if i == 5 { 77 } else { 1 },
            created_at: 100 + i,
            updated_at: 100 + i,
            expires_at: 200 + i,
            submitted_item_id: Some(format!("landed-{i:03}")),
            submitted_sha: None,
            failure_id: None,
            archive_ref: None,
            slot: None,
            alias_path: None,
            meta: Default::default(),
        };
        upsert_wt_lease_locked(&paths, &lease).unwrap();
    }
    let live_child = WorktreeLease {
        name: "live-child".into(),
        path: "/tmp/live-child".into(),
        branch: "wt/live-child".into(),
        state: LeaseState::Active,
        landed: false,
        archived: false,
        from: Vec::new(),
        deps: vec!["reaped-000".into()],
        locks: Vec::new(),
        owner: Some("alice".into()),
        session: None,
        origin_session: None,
        pid: None,
        pid_start: None,
        generation: 1,
        created_at: 1000,
        updated_at: 1000,
        expires_at: 9999,
        submitted_item_id: None,
        submitted_sha: None,
        failure_id: None,
        archive_ref: None,
        slot: None,
        alias_path: None,
        meta: Default::default(),
    };
    upsert_wt_lease_locked(&paths, &live_child).unwrap();

    // 2. Insert 500 landed queue items and save twice to trigger forced tombstone compaction.
    let mut qs = QueueState {
        repo_name: "demo".into(),
        target_branch: "main".into(),
        target_sha: "abc".into(),
        paused: false,
        daemon_pid: None,
        batch_counter: 500,
        consecutive_failures: 0,
        effective_batch_size: 4,
        updated_at: 2000,
        active_batch: None,
        last_bisect_tree: None,
        lifetime_landed: 0,
        lifetime_quarantined: 0,
        lifetime_conflicts: 0,
        lifetime_gate_failures: 0,
        failure_receipts: Vec::new(),
        replacements: BTreeMap::new(),
        items: (0..500u64)
            .map(|i| {
                let mut it = sample_item(&format!("landed-{i:03}"), ItemState::Landed);
                it.submitted_at = 1000 + i * 10;
                it.finished_at = Some(1005 + i * 10);
                it
            })
            .collect(),
    };
    save_queue_state_locked(&paths, None, &qs, 1).unwrap();
    qs.batch_counter = 501;
    save_queue_state_locked(&paths, None, &qs, 1).unwrap();

    let img = load_ledger_image(&paths).unwrap();
    assert!(
        img.reaped_tombstones.len() <= MAX_REAPED_TOMBSTONES,
        "reaped_tombstones must stay bounded: got {}",
        img.reaped_tombstones.len()
    );
    assert!(
        img.get_wt_lease("reaped-000").is_some(),
        "reaped lease referenced by live child deps must be protected"
    );
    assert!(
        reaped_generation_floor(&paths) >= 77,
        "evicted generation 77 must fold into monotonic reaped_generation_floor"
    );
    assert!(
        img.landed_tombstones.len() <= MAX_LANDED_TOMBSTONES,
        "landed_tombstones must stay bounded: got {}",
        img.landed_tombstones.len()
    );
    assert_eq!(img.queue_state.as_ref().unwrap().items.len(), KEEP_RECENT_LANDED_FULL);
    assert_eq!(
        load_queue_state(&paths).unwrap().unwrap().compute_stats().landed,
        500,
        "lifetime landed count must stay exact after tombstone pruning"
    );
    assert_eq!(img.effective_phase_counts().closed_landed, 500);
}
