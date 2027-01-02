use std::collections::{HashMap, HashSet};

use git_mq::core::bisect::{run_bisect_with_plan, BatchCheck, BisectDecision, BisectMode};
use git_mq::core::scheduler::{
    coalesce_should_wake_early, decide_coalesce, select_batch_with_impact,
    select_batch_with_leases, CoalesceDecision, ImpactSchedulePolicy, LeaseDepContext,
};
use git_mq::core::state::{ItemState, Priority, QuarantineReason, QueueItem};
use git_mq::engine::impact::{BarrierClass, ImpactMode, ItemImpact};

/// Deterministic PRNG so simulation scenarios stay reproducible without extra dependencies.
struct XorShift64(u64);

impl XorShift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_usize(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }
}

#[derive(Clone)]
struct SimSpec {
    id: String,
    priority: Priority,
    after: Vec<String>,
    submitted_at: u64,
    impact: ItemImpact,
    fail_targets: Vec<String>,
}

struct SimMetrics {
    landed_order: Vec<String>,
    landed_at: HashMap<String, u64>,
    quarantined: HashSet<String>,
    held: HashSet<String>,
    total_compute_secs: f64,
    total_verify_calls: usize,
    barrier_batches: usize,
    scoped_batches: usize,
    makespan_secs: u64,
    coalesce_waits: usize,
    coalesce_hits: usize,
    total_coalesce_secs: u64,
    avg_batch_size: f64,
}

impl SimMetrics {
    fn p50_wait_for(&self, specs: &[SimSpec], pred: impl Fn(&SimSpec) -> bool) -> u64 {
        let mut waits: Vec<u64> = specs
            .iter()
            .filter(|s| pred(s))
            .filter_map(|s| self.landed_at.get(&s.id).map(|t| t.saturating_sub(s.submitted_at)))
            .collect();
        waits.sort();
        if waits.is_empty() {
            0
        } else {
            waits[waits.len() / 2]
        }
    }
}

fn target_cost(target: &str) -> f64 {
    if target.starts_with("//docs:") || target.starts_with("//site:") {
        2.0
    } else if target.starts_with("//app:") {
        5.0
    } else {
        6.0
    }
}

fn mk_item(spec: &SimSpec) -> QueueItem {
    QueueItem {
        id: spec.id.clone(),
        slug: spec.id.clone(),
        sha: format!("sha-{}", spec.id),
        branch: format!("wt/{}", spec.id),
        ref_name: format!("refs/mq/queue/{}", spec.id),
        priority: spec.priority,
        after: spec.after.clone(),
        submitted_at: spec.submitted_at,
        state: ItemState::Queued,
        landed_sha: None,
        finished_at: None,
        verify_secs: None,
        failure_summary: None,
        repro_cmd: None,
        submitted_by: Some("sim".into()),
        session: None,
        base_sha: None,
        lease_id: None,
        task_id: None,
        title: None,
        impact: None,
        owner: Some("sim".into()),
        owner_expires_at: Some(1_000_000),
        owner_transfers: 0,
        group: None,
        origin_session: None,
        lease_generation: None,
        dispatch_until: None,
        replaced_by: None,
        author_family: None,
        author_model: None,
        traceparent: None,
    }
}

struct SimConfig {
    max_batch: usize,
    policy: Option<ImpactSchedulePolicy>,
    coalesce_secs: u64,
    allow_coalesce: bool,
    initial_now: Option<u64>,
}

fn run_simulation(
    specs: &[SimSpec],
    max_batch: usize,
    policy: Option<ImpactSchedulePolicy>,
) -> SimMetrics {
    run_simulation_with_config(
        specs,
        &SimConfig {
            max_batch,
            policy,
            coalesce_secs: 0,
            allow_coalesce: false,
            initial_now: None,
        },
    )
}

fn run_simulation_from(
    specs: &[SimSpec],
    max_batch: usize,
    policy: Option<ImpactSchedulePolicy>,
    initial_now: Option<u64>,
) -> SimMetrics {
    run_simulation_with_config(
        specs,
        &SimConfig {
            max_batch,
            policy,
            coalesce_secs: 0,
            allow_coalesce: false,
            initial_now,
        },
    )
}

fn run_simulation_with_config(specs: &[SimSpec], sim_cfg: &SimConfig) -> SimMetrics {
    let max_batch = sim_cfg.max_batch;
    let spec_by_id: HashMap<&str, &SimSpec> = specs.iter().map(|s| (s.id.as_str(), s)).collect();
    let mut impacts: HashMap<String, ItemImpact> = HashMap::new();
    for s in specs {
        impacts.insert(s.id.clone(), s.impact.clone());
    }

    let mut pending_arrivals: Vec<SimSpec> = specs.to_vec();
    pending_arrivals.sort_by_key(|s| s.submitted_at);
    let mut active_items: Vec<QueueItem> = Vec::new();
    let mut arrival_idx = 0usize;

    let mut now_secs: u64 = sim_cfg
        .initial_now
        .unwrap_or_else(|| pending_arrivals.first().map(|s| s.submitted_at).unwrap_or(0));
    let mut total_compute_secs = 0.0f64;
    let mut total_verify_calls = 0usize;
    let mut barrier_batches = 0usize;
    let mut scoped_batches = 0usize;
    let mut total_batches = 0usize;
    let mut total_items_batched = 0usize;
    let mut coalesce_waits = 0usize;
    let mut coalesce_hits = 0usize;
    let mut total_coalesce_secs = 0u64;
    let mut landed_order: Vec<String> = Vec::new();
    let mut landed_at: HashMap<String, u64> = HashMap::new();
    let mut quarantined: HashSet<String> = HashSet::new();

    for _step in 0..10_000 {
        while arrival_idx < pending_arrivals.len()
            && pending_arrivals[arrival_idx].submitted_at <= now_secs
        {
            active_items.push(mk_item(&pending_arrivals[arrival_idx]));
            arrival_idx += 1;
        }

        let leases = LeaseDepContext::default();
        let select_now = |items: &[QueueItem], t: u64| match sim_cfg.policy {
            Some(ref pol) => select_batch_with_impact(items, max_batch, &leases, &impacts, pol, t),
            None => select_batch_with_leases(items, max_batch, &leases),
        };
        let mut plan = select_now(&active_items, now_secs);

        if plan.batch.is_empty() {
            if arrival_idx < pending_arrivals.len() {
                now_secs = pending_arrivals[arrival_idx].submitted_at.max(now_secs + 1);
                continue;
            }
            break;
        }

        let mut waited_here = false;
        if let CoalesceDecision::WaitSecs(wait_secs) = decide_coalesce(
            sim_cfg.allow_coalesce,
            false,
            sim_cfg.coalesce_secs,
            max_batch,
            &plan,
            &active_items,
            now_secs,
        ) {
            waited_here = true;
            coalesce_waits += 1;
            let target_t = now_secs + wait_secs;
            while now_secs < target_t {
                now_secs += 1;
                total_coalesce_secs += 1;
                while arrival_idx < pending_arrivals.len()
                    && pending_arrivals[arrival_idx].submitted_at <= now_secs
                {
                    active_items.push(mk_item(&pending_arrivals[arrival_idx]));
                    arrival_idx += 1;
                }
                if coalesce_should_wake_early(false, max_batch, &active_items, &leases) {
                    break;
                }
            }
            plan = select_now(&active_items, now_secs);
            if plan.batch.is_empty() {
                continue;
            }
        }
        total_batches += 1;
        total_items_batched += plan.batch.len();
        if waited_here && plan.batch.len() > 1 {
            coalesce_hits += 1;
        }

        let batch_items: Vec<QueueItem> = plan
            .batch
            .iter()
            .map(|id| {
                active_items
                    .iter()
                    .find(|it| &it.id == id)
                    .expect("selected item present")
                    .clone()
            })
            .collect();

        let batch_has_barrier = batch_items
            .iter()
            .any(|it| impacts.get(&it.id).is_some_and(|i| i.mode == ImpactMode::Barrier));
        if batch_has_barrier {
            barrier_batches += 1;
        } else {
            scoped_batches += 1;
        }

        let mut step_now = now_secs;
        let step_quarantined = std::cell::RefCell::new(HashSet::<String>::new());

        let outcome = run_bisect_with_plan(
            &batch_items,
            BisectMode::Binary,
            &|it| it.id.clone(),
            &mut |sub: &[QueueItem]| {
                // Hold children if an ancestor was quarantined earlier inside this batch bisect.
                let dep_broken = {
                    let sq = step_quarantined.borrow();
                    sub.iter().any(|it| {
                        it.after.iter().any(|dep| {
                            sq.contains(dep) || quarantined.contains(dep)
                        })
                    })
                };
                if dep_broken {
                    return BatchCheck::Deferred;
                }

                let sub_barrier = sub.iter().any(|it| {
                    impacts.get(&it.id).is_some_and(|i| i.mode == ImpactMode::Barrier)
                });
                let mut union_targets: HashSet<&str> = HashSet::new();
                if !sub_barrier {
                    for it in sub {
                        if let Some(imp) = impacts.get(&it.id) {
                            for t in &imp.verify {
                                union_targets.insert(t.as_str());
                            }
                        }
                    }
                }
                let call_secs = if sub_barrier {
                    180.0
                } else {
                    let target_sum: f64 = union_targets.iter().map(|t| target_cost(t)).sum();
                    4.0 + target_sum
                };
                total_compute_secs += call_secs;
                total_verify_calls += 1;
                step_now += call_secs.round().max(1.0) as u64;

                let mut failed_targets: Vec<String> = Vec::new();
                for it in sub {
                    let spec = spec_by_id[it.id.as_str()];
                    if !spec.fail_targets.is_empty() {
                        if sub_barrier {
                            failed_targets.extend(spec.fail_targets.clone());
                        } else {
                            for ft in &spec.fail_targets {
                                if union_targets.contains(ft.as_str()) || ft == "BARRIER" {
                                    failed_targets.push(ft.clone());
                                }
                            }
                        }
                    }
                }
                failed_targets.sort();
                failed_targets.dedup();
                if failed_targets.is_empty() {
                    BatchCheck::PassedAndLanded
                } else {
                    if sub.len() == 1 {
                        step_quarantined.borrow_mut().insert(sub[0].id.clone());
                    }
                    BatchCheck::Failed(failed_targets)
                }
            },
            &mut |sub: &[QueueItem], failed_targets: &Vec<String>| {
                if sub.iter().any(|it| impacts.get(&it.id).is_some_and(|i| i.mode == ImpactMode::Barrier))
                    || failed_targets.is_empty()
                {
                    return BisectDecision::Default;
                }
                // Scope-guided isolation: uniquely mapped culprits quarantine immediately cleanly.
                let mut suspect_idxs: Vec<usize> = Vec::new();
                for ft in failed_targets {
                    let owners: Vec<usize> = sub
                        .iter()
                        .enumerate()
                        .filter(|(_, it)| {
                            impacts
                                .get(&it.id)
                                .is_some_and(|i| i.verify.iter().any(|v| v == ft))
                        })
                        .map(|(idx, _)| idx)
                        .collect();
                    if owners.len() == 1 && !suspect_idxs.contains(&owners[0]) {
                        suspect_idxs.push(owners[0]);
                    }
                }
                if suspect_idxs.is_empty() || suspect_idxs.len() == sub.len() {
                    return BisectDecision::Default;
                }
                let q_set: HashSet<usize> = suspect_idxs.into_iter().collect();
                let mut q_list = Vec::new();
                let mut rest = Vec::new();
                for (idx, it) in sub.iter().enumerate() {
                    if q_set.contains(&idx) {
                        step_quarantined.borrow_mut().insert(it.id.clone());
                        q_list.push((it.clone(), failed_targets.clone()));
                    } else {
                        rest.push(it.clone());
                    }
                }
                BisectDecision::QuarantineAndTestRest {
                    quarantined: q_list,
                    rest,
                }
            },
        );

        now_secs = step_now;
        for it in outcome.landed {
            if let Some(rec) = active_items.iter_mut().find(|r| r.id == it.id) {
                rec.state = ItemState::Landed;
                rec.finished_at = Some(now_secs);
            }
            landed_order.push(it.id.clone());
            landed_at.insert(it.id, now_secs);
        }
        for (it, _) in outcome.quarantined {
            if let Some(rec) = active_items.iter_mut().find(|r| r.id == it.id) {
                rec.state = ItemState::Quarantined(QuarantineReason::GateFailed);
                rec.finished_at = Some(now_secs);
            }
            quarantined.insert(it.id);
        }
        // Deferred / remaining stay `Queued` cleanly.
    }

    // Final invariant verification across the entire simulated history.
    let final_plan = select_batch_with_leases(&active_items, max_batch, &LeaseDepContext::default());
    let held: HashSet<String> = final_plan.blocked.into_iter().map(|(c, _)| c).collect();

    // 1. Conservation: every submitted item reached Landed, Quarantined, or Held behind a failure.
    for spec in specs {
        let count = usize::from(landed_at.contains_key(&spec.id))
            + usize::from(quarantined.contains(&spec.id))
            + usize::from(held.contains(&spec.id));
        assert_eq!(
            count, 1,
            "conservation violated for {}: landed={} quarantined={} held={}",
            spec.id,
            landed_at.contains_key(&spec.id),
            quarantined.contains(&spec.id),
            held.contains(&spec.id),
        );
    }

    // 2. Dependency order: every parent landed strictly before its children.
    let landed_pos: HashMap<&str, usize> = landed_order
        .iter()
        .enumerate()
        .map(|(i, id)| (id.as_str(), i))
        .collect();
    for spec in specs {
        if let Some(&child_pos) = landed_pos.get(spec.id.as_str()) {
            for dep in &spec.after {
                assert!(!quarantined.contains(dep), "{} landed despite quarantined parent {}", spec.id, dep);
                let parent_pos = landed_pos
                    .get(dep.as_str())
                    .expect("landed child must have landed parent");
                assert!(
                    parent_pos < &child_pos,
                    "topological violation: {} (pos {}) before {} (pos {})",
                    dep,
                    parent_pos,
                    spec.id,
                    child_pos
                );
            }
        }
    }

    SimMetrics {
        landed_order,
        landed_at,
        quarantined,
        held,
        total_compute_secs,
        total_verify_calls,
        barrier_batches,
        scoped_batches,
        makespan_secs: now_secs,
        coalesce_waits,
        coalesce_hits,
        total_coalesce_secs,
        avg_batch_size: total_items_batched as f64 / total_batches.max(1) as f64,
    }
}

fn scoped(verify: &[&str]) -> ItemImpact {
    let v: Vec<String> = verify.iter().map(|s| (*s).to_string()).collect();
    ItemImpact {
        mode: ImpactMode::Scoped,
        barrier_class: BarrierClass::None,
        reason: None,
        affected: v.clone(),
        verify: v,
        fast_lane: false,
    }
}

fn barrier() -> ItemImpact {
    ItemImpact {
        mode: ImpactMode::Barrier,
        barrier_class: BarrierClass::Structural,
        reason: Some("structural".into()),
        affected: Vec::new(),
        verify: Vec::new(),
        fast_lane: false,
    }
}

#[test]
fn sim1_hol_docs_and_site_vs_heavy_barriers() {
    let mut specs = Vec::new();
    for i in 0..4 {
        specs.push(SimSpec {
            id: format!("barrier-{i}"),
            priority: Priority::Normal,
            after: Vec::new(),
            submitted_at: i as u64,
            impact: barrier(),
            fail_targets: Vec::new(),
        });
    }
    for i in 0..16 {
        let tgt = if i % 2 == 0 { "//site:smoke" } else { "//docs:lint" };
        specs.push(SimSpec {
            id: format!("fast-{i}"),
            priority: Priority::Normal,
            after: Vec::new(),
            submitted_at: 4 + i as u64,
            impact: scoped(&[tgt]),
            fail_targets: Vec::new(),
        });
    }

    let fifo = run_simulation_from(&specs, 4, None, Some(20));
    let auto = run_simulation_from(&specs, 4, Some(ImpactSchedulePolicy::default()), Some(20));

    let fifo_fast_p50 = fifo.p50_wait_for(&specs, |s| s.id.starts_with("fast-"));
    let auto_fast_p50 = auto.p50_wait_for(&specs, |s| s.id.starts_with("fast-"));
    assert!(
        auto_fast_p50 * 4 <= fifo_fast_p50,
        "expected >=4x p50 fast-lane improvement: fifo={fifo_fast_p50}s vs auto={auto_fast_p50}s"
    );
    assert!(auto_fast_p50 < 40, "fast-lane p50 should stay tiny: {auto_fast_p50}s");
    assert!(auto.total_verify_calls <= fifo.total_verify_calls);
}

#[test]
fn sim2_affinity_packing_reduces_total_rbe_compute() {
    let mut specs = Vec::new();
    // Interleave 4 disjoint subsystems: site, docs, app, audio (16 commits total).
    let subsystems = [
        ("site", "//site:smoke"),
        ("docs", "//docs:lint"),
        ("app", "//app:smoke"),
        ("audio", "//audio:dsp"),
    ];
    for i in 0..16 {
        let (name, tgt) = subsystems[i % subsystems.len()];
        specs.push(SimSpec {
            id: format!("{name}-{i}"),
            priority: Priority::Normal,
            after: Vec::new(),
            submitted_at: i as u64,
            impact: scoped(&[tgt]),
            fail_targets: Vec::new(),
        });
    }

    let fifo = run_simulation(&specs, 4, None);
    let auto = run_simulation(&specs, 4, Some(ImpactSchedulePolicy::default()));

    assert!(
        auto.total_compute_secs < fifo.total_compute_secs * 0.70,
        "expected affinity packing to save >30% RBE compute: fifo={}s vs auto={}s",
        fifo.total_compute_secs,
        auto.total_compute_secs
    );
}

#[test]
fn sim3_barrier_isolation_and_amortization() {
    let specs = vec![
        SimSpec { id: "f1".into(), priority: Priority::Normal, after: vec![], submitted_at: 0, impact: scoped(&["//site:smoke"]), fail_targets: vec![] },
        SimSpec { id: "b1".into(), priority: Priority::Normal, after: vec![], submitted_at: 1, impact: barrier(), fail_targets: vec!["BARRIER".into()] },
        SimSpec { id: "f2".into(), priority: Priority::Normal, after: vec![], submitted_at: 2, impact: scoped(&["//site:smoke"]), fail_targets: vec![] },
        SimSpec { id: "b2".into(), priority: Priority::Normal, after: vec![], submitted_at: 3, impact: barrier(), fail_targets: vec![] },
        SimSpec { id: "b3".into(), priority: Priority::Normal, after: vec![], submitted_at: 4, impact: barrier(), fail_targets: vec![] },
        SimSpec { id: "f3".into(), priority: Priority::Normal, after: vec![], submitted_at: 5, impact: scoped(&["//docs:lint"]), fail_targets: vec![] },
    ];

    let fifo = run_simulation(&specs, 4, None);
    let auto = run_simulation(&specs, 4, Some(ImpactSchedulePolicy::default()));

    // In auto mode, f1/f2/f3 land purely in Scoped batches before barriers run; barriers co-batch.
    assert_eq!(auto.quarantined, HashSet::from(["b1".to_string()]));
    assert!(
        auto.total_compute_secs < fifo.total_compute_secs,
        "isolating barriers must reduce total compute: fifo={} vs auto={}",
        fifo.total_compute_secs,
        auto.total_compute_secs
    );
    assert!(auto.makespan_secs < fifo.makespan_secs);
    assert!(auto.scoped_batches >= 1 && auto.barrier_batches <= fifo.barrier_batches);
    // f1, f2, f3 all finish before b2/b3 in auto mode.
    let f3_t = auto.landed_at["f3"];
    let b2_t = auto.landed_at["b2"];
    assert!(f3_t < b2_t, "fast scoped commits must land ahead of barrier batch");
}

#[test]
fn sim4_starvation_freedom_under_continuous_fast_flood() {
    let mut specs = vec![SimSpec {
        id: "old-barrier".into(),
        priority: Priority::Normal,
        after: Vec::new(),
        submitted_at: 0,
        impact: barrier(),
        fail_targets: Vec::new(),
    }];
    // Continuous stream of fast commits arriving every 10s up to t=600s.
    for k in 0..60 {
        specs.push(SimSpec {
            id: format!("fast-{k}"),
            priority: Priority::Normal,
            after: Vec::new(),
            submitted_at: (k as u64) * 10 + 1,
            impact: scoped(&["//site:smoke"]),
            fail_targets: Vec::new(),
        });
    }

    let policy = ImpactSchedulePolicy {
        fast_lane_max_targets: 16,
        max_defer_secs: 300,
    };
    let auto = run_simulation(&specs, 4, Some(policy));
    let barrier_t = auto.landed_at["old-barrier"];
    // Must jump ahead once age reaches 300s (bounded above by 300 + one active batch + barrier run).
    assert!(
        barrier_t <= 520,
        "barrier starved past anti-starvation bound: landed at t={barrier_t}s"
    );
}

#[test]
fn sim5_stochastic_50_commit_mixed_workload_with_stacks_and_failures() {
    let mut rng = XorShift64(0x5EED_CAFE_BABE_1234);
    let mut specs: Vec<SimSpec> = Vec::with_capacity(50);

    let scoped_pools = [
        vec!["//site:smoke"],
        vec!["//docs:lint", "//docs:links"],
        vec!["//app:ui", "//app:audio"],
        vec!["//core:mmu", "//core:jit", "//core:host", "//core:gpu"],
    ];

    for i in 0..50 {
        let submitted_at = (i as u64) * 4 + (rng.next_usize(3) as u64);
        let priority = match rng.next_usize(10) {
            0 => Priority::High,
            9 => Priority::Low,
            _ => Priority::Normal,
        };
        let after = if i > 0 && rng.next_usize(4) == 0 {
            let parent_idx = rng.next_usize(i);
            vec![format!("c-{parent_idx}")]
        } else {
            Vec::new()
        };
        let roll = rng.next_usize(10);
        let impact = if roll == 0 {
            barrier()
        } else if roll <= 2 {
            // Heavy scoped commit (> 16 targets).
            let heavy: Vec<String> = (0..18).map(|t| format!("//heavy:t{t}")).collect();
            ItemImpact {
                mode: ImpactMode::Scoped,
                barrier_class: BarrierClass::None,
                reason: None,
                affected: heavy.clone(),
                verify: heavy,
                fast_lane: false,
            }
        } else {
            let pool = &scoped_pools[rng.next_usize(scoped_pools.len())];
            scoped(pool)
        };
        // ~10% defect rate (only on leaves or parents to exercise both holds and quarantines).
        let fail_targets = if rng.next_usize(10) == 0 {
            match impact.mode {
                ImpactMode::Barrier => vec!["BARRIER".into()],
                ImpactMode::Scoped => vec![impact.verify[0].clone()],
            }
        } else {
            Vec::new()
        };
        specs.push(SimSpec {
            id: format!("c-{i}"),
            priority,
            after,
            submitted_at,
            impact,
            fail_targets,
        });
    }

    let fifo = run_simulation(&specs, 4, None);
    let auto = run_simulation(&specs, 4, Some(ImpactSchedulePolicy::default()));

    // Same failure set must be quarantined/landed, and graph-aware must not take more total compute.
    assert_eq!(auto.quarantined, fifo.quarantined);
    assert_eq!(auto.held, fifo.held);
    assert_eq!(auto.landed_order.len(), fifo.landed_order.len());
    assert!(
        auto.total_compute_secs <= fifo.total_compute_secs,
        "mixed workload compute regressed: fifo={}s vs auto={}s",
        fifo.total_compute_secs,
        auto.total_compute_secs
    );
}

#[test]
fn sim6_auto_drain_coalesce_batches_burst_and_cuts_rbe_compute() {
    let heavy: Vec<String> = (0..20).map(|t| format!("//heavy:t{t}")).collect();
    let mut specs = Vec::new();
    // 3 bursts of 4 commits spaced 2s apart inside each burst, 300s between bursts.
    for burst in 0..3 {
        let base_t = (burst as u64) * 300;
        for j in 0..4 {
            specs.push(SimSpec {
                id: format!("b{burst}-c{j}"),
                priority: Priority::Normal,
                after: Vec::new(),
                submitted_at: base_t + (j as u64) * 2,
                impact: ItemImpact {
                    mode: ImpactMode::Scoped,
                    barrier_class: BarrierClass::None,
                    reason: None,
                    affected: heavy.clone(),
                    verify: heavy.clone(),
                    fast_lane: false,
                },
                fail_targets: Vec::new(),
            });
        }
    }

    let no_coalesce = run_simulation_with_config(
        &specs,
        &SimConfig {
            max_batch: 4,
            policy: Some(ImpactSchedulePolicy::default()),
            coalesce_secs: 0,
            allow_coalesce: true,
            initial_now: None,
        },
    );
    let with_coalesce = run_simulation_with_config(
        &specs,
        &SimConfig {
            max_batch: 4,
            policy: Some(ImpactSchedulePolicy::default()),
            coalesce_secs: 10,
            allow_coalesce: true,
            initial_now: None,
        },
    );

    assert_eq!(no_coalesce.coalesce_hits, 0);
    assert!(with_coalesce.coalesce_hits >= 3, "hits={}", with_coalesce.coalesce_hits);
    assert!(
        with_coalesce.avg_batch_size >= 3.0 && with_coalesce.avg_batch_size > no_coalesce.avg_batch_size,
        "avg_batch_size: no={} with={}",
        no_coalesce.avg_batch_size,
        with_coalesce.avg_batch_size
    );
    assert!(
        with_coalesce.total_compute_secs <= no_coalesce.total_compute_secs * 0.70,
        "compute: no={}s vs with={}s",
        no_coalesce.total_compute_secs,
        with_coalesce.total_compute_secs
    );
    assert!(with_coalesce.makespan_secs <= no_coalesce.makespan_secs);
}

#[test]
fn sim7_coalesce_enables_fast_lane_jump_ahead_of_just_submitted_barrier() {
    let specs = vec![
        SimSpec {
            id: "barrier".into(),
            priority: Priority::Normal,
            after: Vec::new(),
            submitted_at: 0,
            impact: barrier(),
            fail_targets: Vec::new(),
        },
        SimSpec {
            id: "site".into(),
            priority: Priority::Normal,
            after: Vec::new(),
            submitted_at: 4,
            impact: scoped(&["//site:smoke"]),
            fail_targets: Vec::new(),
        },
    ];

    let no_coalesce = run_simulation_with_config(
        &specs,
        &SimConfig {
            max_batch: 4,
            policy: Some(ImpactSchedulePolicy::default()),
            coalesce_secs: 0,
            allow_coalesce: false,
            initial_now: None,
        },
    );
    let with_coalesce = run_simulation_with_config(
        &specs,
        &SimConfig {
            max_batch: 4,
            policy: Some(ImpactSchedulePolicy::default()),
            coalesce_secs: 10,
            allow_coalesce: true,
            initial_now: None,
        },
    );

    let site_wait_no = no_coalesce.landed_at["site"] - 4;
    let site_wait_with = with_coalesce.landed_at["site"] - 4;
    assert!(site_wait_no >= 170, "expected site stuck behind barrier: {site_wait_no}s");
    assert!(
        site_wait_with <= 25 && site_wait_with * 6 <= site_wait_no,
        "expected fast-lane jump via coalesce: no={site_wait_no}s vs with={site_wait_with}s"
    );
    assert_eq!(with_coalesce.landed_order, vec!["site", "barrier"]);
}

#[test]
fn sim8_coalesce_early_wakeup_and_priority_bypass() {
    // (a) Solo High priority skips coalesce wait completely.
    let solo_high = vec![SimSpec {
        id: "urgent".into(),
        priority: Priority::High,
        after: Vec::new(),
        submitted_at: 0,
        impact: scoped(&["//site:smoke"]),
        fail_targets: Vec::new(),
    }];
    let m_high = run_simulation_with_config(
        &solo_high,
        &SimConfig {
            max_batch: 4,
            policy: Some(ImpactSchedulePolicy::default()),
            coalesce_secs: 10,
            allow_coalesce: true,
            initial_now: None,
        },
    );
    assert_eq!(m_high.coalesce_waits, 0);
    assert_eq!(m_high.total_coalesce_secs, 0);

    // (b) 4 Normal commits fill batch by t=3 -> early wakeup before full 10s wait.
    let burst_4: Vec<SimSpec> = (0..4)
        .map(|i| SimSpec {
            id: format!("n-{i}"),
            priority: Priority::Normal,
            after: Vec::new(),
            submitted_at: i as u64,
            impact: scoped(&["//site:smoke"]),
            fail_targets: Vec::new(),
        })
        .collect();
    let m_full = run_simulation_with_config(
        &burst_4,
        &SimConfig {
            max_batch: 4,
            policy: Some(ImpactSchedulePolicy::default()),
            coalesce_secs: 10,
            allow_coalesce: true,
            initial_now: None,
        },
    );
    assert_eq!(m_full.coalesce_hits, 1);
    assert!(
        m_full.total_coalesce_secs <= 4,
        "expected early wakeup once batch full: slept {}s",
        m_full.total_coalesce_secs
    );

    // (c) High commit arriving at t=2 wakes Normal commit early.
    let preempt = vec![
        SimSpec {
            id: "n0".into(),
            priority: Priority::Normal,
            after: Vec::new(),
            submitted_at: 0,
            impact: scoped(&["//site:smoke"]),
            fail_targets: Vec::new(),
        },
        SimSpec {
            id: "h1".into(),
            priority: Priority::High,
            after: Vec::new(),
            submitted_at: 2,
            impact: scoped(&["//site:smoke"]),
            fail_targets: Vec::new(),
        },
    ];
    let m_preempt = run_simulation_with_config(
        &preempt,
        &SimConfig {
            max_batch: 4,
            policy: Some(ImpactSchedulePolicy::default()),
            coalesce_secs: 10,
            allow_coalesce: true,
            initial_now: None,
        },
    );
    assert!(
        m_preempt.total_coalesce_secs <= 3,
        "expected early wakeup on High arrival: slept {}s",
        m_preempt.total_coalesce_secs
    );
    assert_eq!(m_preempt.landed_order.len(), 2);
}

#[test]
fn sim9_coalesce_mixed_sc_rs_burst_workload_with_failures() {
    let mut rng = XorShift64(0xC0A1_E5CE_5C25_2026);
    let mut specs: Vec<SimSpec> = Vec::with_capacity(30);

    let scoped_pools = [
        vec!["//site:smoke"],
        vec!["//docs:lint", "//docs:links"],
        vec!["//app:ui", "//app:audio"],
        vec!["//core:mmu", "//core:jit", "//core:host", "//core:gpu"],
    ];

    let mut cur_t = 0u64;
    let mut idx = 0usize;
    while idx < 30 {
        let burst_sz = (1 + rng.next_usize(4)).min(30 - idx);
        for _ in 0..burst_sz {
            let after = if idx > 0 && rng.next_usize(5) == 0 {
                let p = rng.next_usize(idx);
                vec![format!("sc-{p}")]
            } else {
                Vec::new()
            };
            let roll = rng.next_usize(100);
            let impact = if roll < 10 {
                barrier()
            } else if roll < 25 {
                scoped(&["//site:smoke"])
            } else {
                let pool = &scoped_pools[rng.next_usize(scoped_pools.len())];
                scoped(pool)
            };
            let fail_targets = if rng.next_usize(10) == 0 {
                match impact.mode {
                    ImpactMode::Barrier => vec!["BARRIER".into()],
                    ImpactMode::Scoped => vec![impact.verify[0].clone()],
                }
            } else {
                Vec::new()
            };
            specs.push(SimSpec {
                id: format!("sc-{idx}"),
                priority: Priority::Normal,
                after,
                submitted_at: cur_t,
                impact,
                fail_targets,
            });
            idx += 1;
            cur_t += 2 + (rng.next_usize(5) as u64);
        }
        cur_t += 120;
    }

    let no_c = run_simulation_with_config(
        &specs,
        &SimConfig {
            max_batch: 4,
            policy: Some(ImpactSchedulePolicy::default()),
            coalesce_secs: 0,
            allow_coalesce: true,
            initial_now: None,
        },
    );
    let with_c = run_simulation_with_config(
        &specs,
        &SimConfig {
            max_batch: 4,
            policy: Some(ImpactSchedulePolicy::default()),
            coalesce_secs: 10,
            allow_coalesce: true,
            initial_now: None,
        },
    );

    assert_eq!(with_c.quarantined, no_c.quarantined);
    assert_eq!(with_c.held, no_c.held);
    assert_eq!(with_c.landed_order.len(), no_c.landed_order.len());
    assert!(with_c.coalesce_hits > 0, "expected coalesce_hits > 0");
    assert!(
        with_c.avg_batch_size > no_c.avg_batch_size,
        "expected larger batches: no={} vs with={}",
        no_c.avg_batch_size,
        with_c.avg_batch_size
    );
    assert!(
        with_c.total_verify_calls <= no_c.total_verify_calls,
        "verify calls: no={} vs with={}",
        no_c.total_verify_calls,
        with_c.total_verify_calls
    );
    assert!(
        with_c.total_compute_secs <= no_c.total_compute_secs,
        "compute secs: no={} vs with={}",
        no_c.total_compute_secs,
        with_c.total_compute_secs
    );
}

// =========================================================================
// Fast-Lane Overtaking simulations (matching formal/tla/FastLaneOvertake.tla)
// =========================================================================

struct OvertakeSim {
    items: Vec<QueueItem>,
    impacts: HashMap<String, ItemImpact>,
    paths: HashMap<String, Vec<String>>,
    good: HashSet<String>,
    master_log: Vec<String>,
    main_batch: Vec<String>,
    fast_item: Option<String>,
}

impl OvertakeSim {
    fn new() -> Self {
        Self {
            items: Vec::new(),
            impacts: HashMap::new(),
            paths: HashMap::new(),
            good: HashSet::new(),
            master_log: Vec::new(),
            main_batch: Vec::new(),
            fast_item: None,
        }
    }

    fn add(
        &mut self,
        id: &str,
        files: &[&str],
        targets: &[&str],
        after: &[&str],
        is_good: bool,
        barrier: bool,
    ) {
        self.items.push(QueueItem {
            id: id.into(),
            slug: id.into(),
            branch: format!("wt/{id}"),
            sha: format!("sha-{id}"),
            ref_name: format!("refs/mq/queue/{id}"),
            priority: Priority::Normal,
            after: after.iter().map(|s| (*s).to_string()).collect(),
            submitted_at: self.items.len() as u64 + 1,
            finished_at: None,
            verify_secs: None,
            landed_sha: None,
            state: ItemState::Queued,
            failure_summary: None,
            repro_cmd: None,
            base_sha: None,
            lease_id: None,
            task_id: None,
            submitted_by: None,
            session: None,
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
        });
        let imp = if barrier {
            ItemImpact::barrier("barrier")
        } else {
            ItemImpact {
                mode: ImpactMode::Scoped,
                barrier_class: Default::default(),
                reason: None,
                affected: targets.iter().map(|s| (*s).to_string()).collect(),
                verify: targets.iter().map(|s| (*s).to_string()).collect(),
                fast_lane: false,
            }
        };
        self.impacts.insert(id.into(), imp);
        self.paths.insert(id.into(), files.iter().map(|s| (*s).to_string()).collect());
        if is_good {
            self.good.insert(id.into());
        }
    }

    fn start_main(&mut self, id: &str) {
        self.items.iter_mut().find(|i| i.id == id).unwrap().state = ItemState::Testing;
        self.main_batch = vec![id.into()];
    }

    fn try_pick_fast(&mut self) -> Option<String> {
        let leases = LeaseDepContext::default();
        let picked = git_mq::core::scheduler::select_fast_lane_overtake(
            &self.items,
            &self.main_batch,
            &leases,
            &self.impacts,
            &self.paths,
        )?;
        self.items.iter_mut().find(|i| i.id == picked).unwrap().state = ItemState::Testing;
        self.fast_item = Some(picked.clone());
        Some(picked)
    }

    fn finish_fast(&mut self) {
        let id = self.fast_item.take().expect("fast item in flight");
        let it = self.items.iter_mut().find(|i| i.id == id).unwrap();
        if self.good.contains(&id) {
            it.state = ItemState::Landed;
            self.master_log.push(id);
        } else {
            it.state = ItemState::Quarantined(QuarantineReason::GateFailed);
        }
    }

    fn crash_fast(&mut self) {
        let id = self.fast_item.take().expect("fast item in flight");
        self.items.iter_mut().find(|i| i.id == id).unwrap().state = ItemState::Queued;
    }

    fn finish_main(&mut self) {
        let batch = std::mem::take(&mut self.main_batch);
        let all_good = batch.iter().all(|id| self.good.contains(id));
        for id in batch {
            let it = self.items.iter_mut().find(|i| i.id == id).unwrap();
            if all_good {
                it.state = ItemState::Landed;
                self.master_log.push(id);
            } else {
                it.state = ItemState::Quarantined(QuarantineReason::GateFailed);
            }
        }
    }
}

#[test]
fn sim10_fast_lane_overtakes_disjoint_slow_batch_and_both_land() {
    let mut sim = OvertakeSim::new();
    sim.add("slow-1", &["crates/core/a.rs"], &["//crates/core:all"], &[], true, false);
    sim.add("fast-1", &["site/index.html"], &["//site:smoke_test"], &[], true, false);

    sim.start_main("slow-1");
    assert_eq!(sim.try_pick_fast().as_deref(), Some("fast-1"));
    sim.finish_fast();
    sim.finish_main();

    assert_eq!(sim.master_log, vec!["fast-1", "slow-1"]);
}

#[test]
fn sim11_fast_lane_blocked_by_overlap_or_dep_stays_fifo() {
    let mut sim = OvertakeSim::new();
    sim.add("slow-1", &["crates/core/a.rs"], &["//crates/core:all"], &[], true, false);
    sim.add("ov-file", &["crates/core/a.rs"], &["//site:smoke_test"], &[], true, false);
    sim.add("ov-tgt", &["crates/other/b.rs"], &["//crates/core:all"], &[], true, false);
    sim.add("dep-child", &["site/doc.md"], &["//site:smoke_test"], &["slow-1"], true, false);
    sim.add("barrier-1", &["MODULE.bazel"], &[], &[], true, true);

    sim.start_main("slow-1");
    assert_eq!(sim.try_pick_fast(), None, "no overlapping, dependent, or barrier item may overtake");

    sim.finish_main();
    assert_eq!(sim.master_log, vec!["slow-1"]);
}

#[test]
fn sim12_fast_lane_quarantine_does_not_poison_slow_batch() {
    let mut sim = OvertakeSim::new();
    sim.add("slow-1", &["crates/core/a.rs"], &["//crates/core:all"], &[], true, false);
    sim.add("bad-fast", &["site/broken.js"], &["//site:smoke_test"], &[], false, false);

    sim.start_main("slow-1");
    assert_eq!(sim.try_pick_fast().as_deref(), Some("bad-fast"));
    sim.finish_fast();
    assert!(matches!(
        sim.items.iter().find(|i| i.id == "bad-fast").unwrap().state,
        ItemState::Quarantined(QuarantineReason::GateFailed)
    ));
    sim.finish_main();
    assert_eq!(sim.master_log, vec!["slow-1"]);
}

#[test]
fn sim13_fast_lane_crash_restart_recovers_without_loss() {
    let mut sim = OvertakeSim::new();
    sim.add("slow-1", &["crates/core/a.rs"], &["//crates/core:all"], &[], true, false);
    sim.add("fast-1", &["site/index.html"], &["//site:smoke_test"], &[], true, false);

    sim.start_main("slow-1");
    assert_eq!(sim.try_pick_fast().as_deref(), Some("fast-1"));
    sim.crash_fast();
    assert!(matches!(
        sim.items.iter().find(|i| i.id == "fast-1").unwrap().state,
        ItemState::Queued
    ));
    assert_eq!(sim.try_pick_fast().as_deref(), Some("fast-1"));
    sim.finish_fast();
    sim.finish_main();
    assert_eq!(sim.master_log, vec!["fast-1", "slow-1"]);
}
