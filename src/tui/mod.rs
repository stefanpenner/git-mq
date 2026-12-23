pub mod activity;
pub mod bep;
mod bep_scroll;
mod batch;
pub mod inspect;
mod overview;
use overview::Overview;
mod polish;
mod stack_dag;
pub mod swimlanes;
mod theme;
pub mod timeline;
pub mod widgets;
mod worker;

use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::{execute, style::Print};

use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ratatui::backend::CrosstermBackend;
use ratatui::Terminal;
use serde::Serialize;
use std::io;
use std::time::{Duration, Instant};

use crate::core::state::{ItemState, QueueItem, QueueState};
use crate::engine::config::load_trusted_config;
use crate::engine::drain::{drain_once, DrainOptions};
use crate::engine::git::GitRepo;
use crate::engine::lock::MqPaths;
use crate::engine::metrics::now_unix;
use crate::engine::queue::{bump_item_priority, cancel_item, retry_item};
use crate::engine::store::{load_state, set_queue_paused};
use crate::engine::wt::{self, DagNode, DagReport, LeaseState};
use crate::tui::inspect::{copy_to_clipboard, OverlayMode};
use crate::tui::swimlanes::{load_flywheel_snapshot, FlywheelCard, FlywheelSnapshot, UiView};

/// Format remaining lease TTL for compact TUI display (`"24m"`, `"1h05m"`, `"45s"`, `"expired"`, or `None` when unset/reaped).
pub fn format_ttl_remaining(node: &DagNode, now: u64) -> Option<String> {
    if node.state == LeaseState::Reaped || node.landed {
        return None;
    }
    if node.expired {
        return Some("expired".into());
    }
    if node.expires_at == 0 {
        return None;
    }
    if now >= node.expires_at {
        return Some("expired".into());
    }
    let rem = node.expires_at - now;
    Some(if rem < 60 {
        format!("{rem}s")
    } else if rem < 3600 {
        format!("{}m", rem / 60)
    } else {
        format!("{}h{:02}m", rem / 3600, (rem % 3600) / 60)
    })
}

/// Remaining lease TTL in seconds (`Some(0)` if expired, `None` if unset/reaped).
pub fn ttl_remaining_secs(node: &DagNode, now: u64) -> Option<u64> {
    if node.state == LeaseState::Reaped || node.landed {
        return None;
    }
    if node.expired {
        return Some(0);
    }
    if node.expires_at == 0 {
        return None;
    }
    Some(node.expires_at.saturating_sub(now))
}

#[derive(Debug, Clone, Serialize)]
pub struct WorktreeUiRow {
    pub slug: String,
    /// `leased`, `parked` (free pool slot), or `unmanaged`.
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<LeaseState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dirty: Option<usize>,
    #[serde(flatten, with = "crate::core::state::group_keys")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceptance: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_log: Option<String>,
    /// Latest activity summary (`now` event + age) when `activity_log` is readable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity: Option<activity::Activity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_age_secs: Option<u64>,
    pub landed: bool,
    pub archived: bool,
    pub branch: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    pub expires_at: u64,
    pub expired: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_remaining_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_id: Option<String>,
    pub from: Vec<String>,
    pub deps: Vec<String>,
    pub dependents: Vec<String>,
}

impl WorktreeUiRow {
    pub fn from_dag_node(node: &DagNode, now: u64) -> Self {
        Self {
            slug: node.name.clone(),
            kind: "leased".into(),
            status: None,
            dirty: None,
            group: node.meta.group.clone(),
            goal: node.meta.goal.clone(),
            acceptance: node.meta.acceptance.clone(),
            activity_log: node.meta.activity_log.clone(),
            activity: None,
            activity_age_secs: None,
            state: Some(node.state),
            landed: node.landed,
            archived: node.archived,
            branch: node.branch.clone(),
            path: node.display_path().to_string(),
            slot: node.slot.clone(),
            owner: node.owner.clone(),
            expires_at: node.expires_at,
            expired: node.expired,
            ttl_remaining_secs: ttl_remaining_secs(node, now),
            submitted_item_id: node.submitted_item_id.clone(),
            queue_state: node.queue_state.clone(),
            failure_id: node.failure_id.clone(),
            from: node.from.clone(),
            deps: node.deps.clone(),
            dependents: node.dependents.clone(),
        }
    }
}

impl WorktreeUiRow {
    pub fn from_extra(e: &ExtraWorktree) -> Self {
        Self {
            slug: e.name.clone(),
            kind: match e.kind {
                ExtraKind::Parked => "parked".into(),
                ExtraKind::Unmanaged => "unmanaged".into(),
            },
            state: None,
            status: Some(e.label().into()),
            dirty: Some(e.dirty),
            group: None,
            goal: None,
            acceptance: None,
            activity_log: None,
            activity: None,
            activity_age_secs: None,
            landed: false,
            archived: false,
            branch: e.branch.clone().unwrap_or_default(),
            path: e.path.clone(),
            slot: e.name.starts_with("wt-slot-").then(|| e.name.clone()),
            owner: None,
            expires_at: 0,
            expired: false,
            ttl_remaining_secs: None,
            submitted_item_id: None,
            queue_state: None,
            failure_id: None,
            from: vec![],
            deps: vec![],
            dependents: vec![],
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct UiSnapshot {
    pub queue: QueueState,
    pub worktrees: Vec<WorktreeUiRow>,
    pub flywheel_cards: Vec<FlywheelCard>,
    pub pending_decisions: usize,
}

pub fn build_ui_snapshot(repo: &GitRepo, paths: &MqPaths) -> Result<UiSnapshot> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let target_branch = repo.detect_target_branch(None, &cfg.queue.target_branch)?;
    let queue = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
    let dag = wt::wt_dag(repo, paths).unwrap_or_default();
    let flywheel = load_flywheel_snapshot(repo.root());
    let now = now_unix();
    let worktrees = dag
        .nodes
        .iter()
        .map(|n| {
            let mut row = WorktreeUiRow::from_dag_node(n, now);
            if let Some(a) = n
                .meta
                .activity_log
                .as_deref()
                .and_then(|p| activity::load(std::path::Path::new(p)))
            {
                row.activity_age_secs = a
                    .now
                    .as_ref()
                    .and_then(|e| e.ts)
                    .map(|t| now.saturating_sub(t));
                row.activity = Some(a);
            }
            row
        })
        .chain(load_extra_worktrees(repo, &dag).iter().map(WorktreeUiRow::from_extra))
        .collect();
    Ok(UiSnapshot {
        queue,
        worktrees,
        flywheel_cards: flywheel.cards,
        pending_decisions: flywheel.decisions.len(),
    })
}

#[derive(Clone)]
pub enum SelectableRow {
    Item(QueueItem),
    Stack(DagNode),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtraKind {
    /// Free pool slot (`wt-slot-*`) with no live lease.
    Parked,
    /// Checkout known to `git worktree list` but not managed by a lease.
    Unmanaged,
}

/// A non-primary worktree that has no live lease (parked pool slot or unmanaged checkout).
#[derive(Debug, Clone, Serialize)]
pub struct ExtraWorktree {
    pub name: String,
    pub path: String,
    pub branch: Option<String>,
    pub head: String,
    pub kind: ExtraKind,
    pub dirty: usize,
}

impl ExtraWorktree {
    /// Short status label: `idle`, `dirty`, or `unmanaged`.
    pub fn label(&self) -> &'static str {
        match self.kind {
            ExtraKind::Parked => "idle",
            ExtraKind::Unmanaged if self.dirty > 0 => "dirty",
            ExtraKind::Unmanaged => "unmanaged",
        }
    }
}

fn canon(p: &std::path::Path) -> std::path::PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

/// Worktrees from `git worktree list` that no live (non-reaped) lease occupies, excluding the
/// primary checkout and git-mq's internal worktree.
pub fn load_extra_worktrees(repo: &GitRepo, dag: &DagReport) -> Vec<ExtraWorktree> {
    let Ok(list) = repo.list_worktrees() else {
        return Vec::new();
    };
    let mut occupied = std::collections::HashSet::new();
    for n in dag.nodes.iter().filter(|n| n.state != LeaseState::Reaped) {
        occupied.insert(canon(std::path::Path::new(&n.path)));
        if let Some(a) = n.alias_path.as_deref() {
            occupied.insert(canon(std::path::Path::new(a)));
        }
    }
    let mut out = Vec::new();
    for info in list.into_iter().skip(1) {
        if info.prunable || info.path.components().any(|c| c.as_os_str() == ".git") {
            continue;
        }
        if occupied.contains(&canon(&info.path)) {
            continue;
        }
        let name = info
            .path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("?")
            .to_string();
        let kind = if name.starts_with("wt-slot-") {
            ExtraKind::Parked
        } else {
            ExtraKind::Unmanaged
        };
        let dirty = GitRepo::run_git(&info.path, &["--no-optional-locks", "status", "--porcelain"])
            .map(|o| o.lines().filter(|l| !l.trim().is_empty()).count())
            .unwrap_or(0);
        out.push(ExtraWorktree {
            name,
            path: info.path.to_string_lossy().into_owned(),
            branch: info.branch.clone(),
            head: info.head.clone(),
            kind,
            dirty,
        });
    }
    out.sort_by(|a, b| (a.kind == ExtraKind::Parked, &a.name).cmp(&(b.kind == ExtraKind::Parked, &b.name)));
    out
}

/// Uncommitted-file counts for live (non-reaped, non-landed) leased worktrees.
pub fn load_lease_dirty(dag: &DagReport) -> std::collections::HashMap<String, usize> {
    dag.nodes
        .iter()
        .filter(|n| n.state != LeaseState::Reaped && !n.landed)
        .filter_map(|n| {
            GitRepo::run_git(std::path::Path::new(&n.path), &["--no-optional-locks", "status", "--porcelain"])
                .ok()
                .map(|o| (n.name.clone(), o.lines().filter(|l| !l.trim().is_empty()).count()))
        })
        .collect()
}

pub struct AppState {
    pub queue: QueueState,
    pub dag: DagReport,
    pub extra_worktrees: Vec<ExtraWorktree>,
    /// Uncommitted-file counts for live leased worktrees, keyed by lease name.
    pub lease_dirty: std::collections::HashMap<String, usize>,
    /// Live activity for the selected worktree: `(lease name, activity)`.
    pub activity: Option<(String, activity::Activity)>,
    /// Batch associated with the selected submission, if it has entered verification.
    selected_batch: Option<u64>,
    pub bep: Option<bep::BepSnapshot>,
    bep_scroll: bep_scroll::BepScroll,
    overlay_scroll: polish::OverlayScroll,
    click_map: polish::ClickMap,
    /// Lazily-loaded Waterfall Timeline (loaded on-demand ONLY when viewing Timeline).
    pub timeline: Option<timeline::Timeline>,
    /// Waterfall sort mode: `true` = by duration descending, `false` = by start time ascending.
    pub timeline_sort_by_dur: bool,
    pub flywheel: FlywheelSnapshot,
    overview: Overview,
    pub view: UiView,
    pub active_lane: usize,
    pub lane_selected: [usize; 4],
    pub selected: usize,
    pub stack_dag_selected: usize,
    pub overlay: OverlayMode,
    pub help: bool,
    pub search_mode: bool,
    pub search_query: String,
    pub status_msg: String,
    pub toast: Option<polish::Toast>,
    pub pending_confirm: Option<polish::PendingConfirm>,
    pub context_menu: Option<polish::ContextMenu>,
    pub pending_action: Option<polish::ContextAction>,
    pub inspected_key: Option<String>,
    pub title_cache: Option<String>,
    pub body_cache: String,
    pub diff_cache: String,
    pub failure_cache: String,
    pub log_cache: String,
    pub live_verify: inspect::LiveVerifyStatus,
}

impl AppState {
    pub fn set_toast(&mut self, kind: polish::ToastKind, msg: impl Into<String>) {
        let msg = msg.into();
        self.status_msg = msg.clone();
        self.toast = Some(polish::Toast::new(kind, msg));
    }

    pub fn clear_toast(&mut self) {
        self.status_msg.clear();
        self.toast = None;
    }

    pub fn active_toast(&self) -> Option<polish::Toast> {
        if let Some(ref t) = self.toast {
            if !t.is_expired(Instant::now()) {
                return Some(t.clone());
            }
        }
        if !self.status_msg.is_empty() {
            return Some(polish::Toast::new(polish::ToastKind::Info, self.status_msg.clone()));
        }
        None
    }

    pub fn poll_interval(&self) -> Duration {
        let active = self.queue.active_batch.is_some()
            || self.queue.items.iter().any(|i| i.state == ItemState::Testing);
        if active {
            polish::ACTIVE_POLL_INTERVAL
        } else {
            polish::IDLE_POLL_INTERVAL
        }
    }

    pub fn stacked_dependent_count(&self, item_id: &str) -> usize {
        self.queue
            .items
            .iter()
            .filter(|i| {
                !i.state.is_terminal()
                    && i.id != item_id
                    && i.after.iter().any(|dep| dep == item_id)
            })
            .count()
    }

    pub fn selection_key(&self) -> Option<String> {
        match self.view {
            UiView::Classic => match self.selectable_rows().get(self.selected) {
                Some(SelectableRow::Item(i)) => Some(format!("item:{}", i.id)),
                Some(SelectableRow::Stack(n)) => Some(format!("wt:{}", n.name)),
                None => None,
            },
            UiView::Swimlanes => {
                let lanes = swimlanes::build_lanes(self);
                let l = self.active_lane.min(3);
                lanes[l]
                    .get(self.lane_selected[l])
                    .map(polish::lane_entry_key)
            }
            UiView::Overview => None,
        }
    }

    pub fn restore_selection(&mut self, key: Option<&str>) {
        match self.view {
            UiView::Classic => {
                let rows = self.selectable_rows();
                if let Some(k) = key {
                    if let Some(pos) = rows.iter().position(|r| match r {
                        SelectableRow::Item(i) => format!("item:{}", i.id) == k,
                        SelectableRow::Stack(n) => format!("wt:{}", n.name) == k,
                    }) {
                        self.selected = pos;
                        return;
                    }
                }
                if !rows.is_empty() && self.selected >= rows.len() {
                    self.selected = rows.len() - 1;
                }
            }
            UiView::Swimlanes => {
                let lanes = swimlanes::build_lanes(self);
                let l = self.active_lane.min(3);
                if let Some(k) = key {
                    if let Some(pos) = lanes[l].iter().position(|e| polish::lane_entry_key(e) == k) {
                        self.lane_selected[l] = pos;
                        return;
                    }
                }
                if !lanes[l].is_empty() && self.lane_selected[l] >= lanes[l].len() {
                    self.lane_selected[l] = lanes[l].len() - 1;
                }
            }
            UiView::Overview => {}
        }
    }

    /// Predictable single-layer Esc cascade:
    /// pending_confirm -> search_mode -> help -> overview.expanded -> overlay -> clear search_query.
    pub fn handle_esc(&mut self) -> bool {
        if self.pending_confirm.take().is_some() {
            return true;
        }
        if self.context_menu.take().is_some() {
            return true;
        }
        if self.search_mode {
            self.search_mode = false;
            self.search_query.clear();
            self.selected = 0;
            if self.view == UiView::Overview {
                Overview::rebuild(self, true);
            }
            return true;
        }
        if self.help || self.overview.help {
            self.help = false;
            self.overview.help = false;
            return true;
        }
        if self.overview.expanded {
            self.overview.expanded = false;
            return true;
        }
        if self.overlay != OverlayMode::None {
            self.overlay = OverlayMode::None;
            self.overlay_scroll.reset();
            return true;
        }
        if !self.search_query.is_empty() {
            self.search_query.clear();
            self.selected = 0;
            if self.view == UiView::Overview {
                Overview::rebuild(self, true);
            }
            return true;
        }
        false
    }

    pub fn open_stack_dag(&mut self) {
        if self.overlay == OverlayMode::StackDag {
            self.overlay = OverlayMode::None;
        } else {
            stack_dag::select_current_in_dag(self);
            self.overlay = OverlayMode::StackDag;
        }
        self.overlay_scroll.reset();
    }

    pub fn step_stack_dag(&mut self, delta: isize) {
        let len = stack_dag::build_rows(self).len();
        if len > 0 {
            self.stack_dag_selected = self
                .stack_dag_selected
                .saturating_add_signed(delta)
                .min(len - 1);
        }
    }

    pub fn jump_to_stack_dag_selection(&mut self) -> bool {
        let rows = stack_dag::build_rows(self);
        let Some(row) = rows.get(self.stack_dag_selected) else {
            self.overlay = OverlayMode::None;
            return false;
        };
        let item_id = row.item_id.as_deref();
        let lease_name = row.lease_name.as_deref();
        match self.view {
            UiView::Overview => {
                if !self.overview.select_by_identity(item_id, lease_name) {
                    self.overview.tab = 0;
                    self.search_query.clear();
                    Overview::rebuild(self, true);
                    self.overview.select_by_identity(item_id, lease_name);
                }
            }
            UiView::Swimlanes => {
                let lanes = swimlanes::build_lanes(self);
                'outer: for (l, entries) in lanes.iter().enumerate() {
                    for (r, e) in entries.iter().enumerate() {
                        let matched = match e {
                            swimlanes::LaneEntry::Item(i) => item_id.is_some_and(|id| i.id == id),
                            swimlanes::LaneEntry::Worktree(n, _) => {
                                lease_name.is_some_and(|name| n.name == name)
                            }
                            _ => false,
                        };
                        if matched {
                            self.active_lane = l;
                            self.lane_selected[l] = r;
                            break 'outer;
                        }
                    }
                }
            }
            UiView::Classic => {
                let list = self.selectable_rows();
                if let Some(pos) = list.iter().position(|r| match r {
                    SelectableRow::Item(i) => item_id.is_some_and(|id| i.id == id),
                    SelectableRow::Stack(n) => lease_name.is_some_and(|name| n.name == name),
                }) {
                    self.selected = pos;
                }
            }
        }
        self.overlay = OverlayMode::None;
        true
    }

    pub fn open_selected_inspector(&mut self) {
        let overview = self.view == UiView::Overview;
        let is_verifying_or_quarantined = self
            .current_item()
            .is_some_and(|it| matches!(it.state, ItemState::Testing | ItemState::Quarantined(_)))
            || (self.view == UiView::Swimlanes && self.active_lane == 2);
        self.overlay = match self.overlay {
            OverlayMode::None
                if overview
                    && self
                        .current_item()
                        .is_some_and(|it| it.state.is_active_failure()) =>
            {
                OverlayMode::FailureJson
            }
            OverlayMode::None if overview && self.current_row().is_none() => {
                self.overview.expanded = self.overview.current().is_some();
                OverlayMode::None
            }
            OverlayMode::None if is_verifying_or_quarantined => {
                if self.bep.is_some() {
                    OverlayMode::LiveBep
                } else {
                    OverlayMode::LiveLog
                }
            }
            OverlayMode::None if self.current_activity_log().is_some() => OverlayMode::Activity,
            OverlayMode::None => OverlayMode::DiffPreview,
            OverlayMode::FailureJson
            | OverlayMode::Activity
            | OverlayMode::DiffPreview
            | OverlayMode::LiveLog
            | OverlayMode::LiveBep
            | OverlayMode::Timeline => OverlayMode::None,
            _ => OverlayMode::DiffPreview,
        };
        self.overlay_scroll.reset();
    }

    pub fn build_context_menu(&self, anchor_x: u16, anchor_y: u16) -> polish::ContextMenu {
        use polish::{ContextAction, ContextMenu, ContextMenuItem};

        let mut items = Vec::new();
        let ro = self.overview.read_only;
        let title = match self.current_row() {
            Some(SelectableRow::Item(it)) => {
                items.push(ContextMenuItem {
                    label: "Inspect",
                    shortcut: "Enter",
                    action: ContextAction::Inspect,
                    danger: false,
                });
                if self.selected_batch.is_some()
                    || matches!(it.state, ItemState::Testing | ItemState::Landed)
                {
                    items.push(ContextMenuItem {
                        label: "Live BEP",
                        shortcut: "B",
                        action: ContextAction::LiveBep,
                        danger: false,
                    });
                    items.push(ContextMenuItem {
                        label: "Open in otel-explorer",
                        shortcut: "t",
                        action: ContextAction::Timeline,
                        danger: false,
                    });
                    items.push(ContextMenuItem {
                        label: "Gate Log",
                        shortcut: "L",
                        action: ContextAction::LiveLog,
                        danger: false,
                    });
                }
                if it.state.is_active_failure() {
                    items.push(ContextMenuItem {
                        label: "Failure Card",
                        shortcut: "f",
                        action: ContextAction::FailureCard,
                        danger: false,
                    });
                }
                items.push(ContextMenuItem {
                    label: "Copy Repro Command",
                    shortcut: "y",
                    action: ContextAction::CopyCommand,
                    danger: false,
                });
                if self.linked_folder(&it).is_some() {
                    items.push(ContextMenuItem {
                        label: "Copy Worktree Folder",
                        shortcut: "Y",
                        action: ContextAction::CopyFolder,
                        danger: false,
                    });
                }
                if self.live_verify.log_path.is_some() || self.selected_batch.is_some() {
                    items.push(ContextMenuItem {
                        label: "Open Verification in Rex",
                        shortcut: "o",
                        action: ContextAction::OpenRex,
                        danger: false,
                    });
                }
                if self.linked_folder(&it).is_some() {
                    items.push(ContextMenuItem {
                        label: "Open Worktree in Rex",
                        shortcut: "",
                        action: ContextAction::OpenWorktreeShell,
                        danger: false,
                    });
                } else {
                    items.push(ContextMenuItem {
                        label: "View Commit in Rex",
                        shortcut: "",
                        action: ContextAction::OpenCommitInRex,
                        danger: false,
                    });
                }
                if !ro {
                    if it.state.is_active_failure() {
                        items.push(ContextMenuItem {
                            label: "Retry Submission",
                            shortcut: "r",
                            action: ContextAction::Retry,
                            danger: false,
                        });
                    }
                    if it.state == ItemState::Queued {
                        items.push(ContextMenuItem {
                            label: "Bump Priority",
                            shortcut: "P",
                            action: ContextAction::BumpPriority,
                            danger: false,
                        });
                    }
                    if !it.state.is_terminal() || it.state.is_active_failure() {
                        items.push(ContextMenuItem {
                            label: "Cancel…",
                            shortcut: "x",
                            action: ContextAction::Cancel,
                            danger: true,
                        });
                    }
                }
                format!(" {} ", it.id)
            }
            Some(SelectableRow::Stack(node)) => {
                items.push(ContextMenuItem {
                    label: if node.meta.activity_log.is_some() {
                        "Live Activity / Diff"
                    } else {
                        "Inspect Diff"
                    },
                    shortcut: "Enter",
                    action: ContextAction::Inspect,
                    danger: false,
                });
                items.push(ContextMenuItem {
                    label: "Copy Folder",
                    shortcut: "y",
                    action: ContextAction::CopyCommand,
                    danger: false,
                });
                if self.live_verify.log_path.is_some() || self.selected_batch.is_some() {
                    items.push(ContextMenuItem {
                        label: "Open Verification in Rex",
                        shortcut: "o",
                        action: ContextAction::OpenRex,
                        danger: false,
                    });
                    items.push(ContextMenuItem {
                        label: "Open in otel-explorer",
                        shortcut: "t",
                        action: ContextAction::Timeline,
                        danger: false,
                    });
                }
                if node.owner.as_deref().is_some_and(|o| !o.is_empty()) {
                    items.push(ContextMenuItem {
                        label: "Focus Owner Pane",
                        shortcut: "",
                        action: ContextAction::OpenRex,
                        danger: false,
                    });
                    items.push(ContextMenuItem {
                        label: "Open Worktree in Rex",
                        shortcut: "",
                        action: ContextAction::OpenWorktreeShell,
                        danger: false,
                    });
                } else {
                    items.push(ContextMenuItem {
                        label: "Open Worktree in Rex",
                        shortcut: "",
                        action: ContextAction::OpenWorktreeShell,
                        danger: false,
                    });
                }
                if !ro {
                    items.push(ContextMenuItem {
                        label: "Drain One Batch",
                        shortcut: "d",
                        action: ContextAction::DrainOnce,
                        danger: false,
                    });
                }
                format!(" {} ", node.name)
            }
            None => {
                if !ro {
                    items.push(ContextMenuItem {
                        label: "Drain One Batch",
                        shortcut: "d",
                        action: ContextAction::DrainOnce,
                        danger: false,
                    });
                    items.push(ContextMenuItem {
                        label: if self.queue.paused {
                            "Resume Queue"
                        } else {
                            "Pause Queue"
                        },
                        shortcut: "p",
                        action: ContextAction::TogglePause,
                        danger: false,
                    });
                }
                items.push(ContextMenuItem {
                    label: "Stack & Dependency DAG",
                    shortcut: "S",
                    action: ContextAction::StackDag,
                    danger: false,
                });
                items.push(ContextMenuItem {
                    label: "Switch View",
                    shortcut: "v",
                    action: ContextAction::SwitchView,
                    danger: false,
                });
                items.push(ContextMenuItem {
                    label: "Keyboard Help",
                    shortcut: "?",
                    action: ContextAction::Help,
                    danger: false,
                });
                " Actions ".into()
            }
        };

        ContextMenu {
            anchor_x,
            anchor_y,
            title,
            items,
            selected: 0,
        }
    }

    pub fn handle_right_click(&mut self, col: u16, row: u16) -> bool {
        use polish::ClickTarget;

        // Close any open modal/overlay before opening the context menu.
        if self.help || self.overview.help || self.overlay != OverlayMode::None {
            self.help = false;
            self.overview.help = false;
            self.overlay = OverlayMode::None;
            self.overlay_scroll.reset();
        }
        self.overview.expanded = false;
        self.pending_confirm = None;
        self.clear_toast();

        // Select the clicked row first so the menu reflects the item under the cursor.
        if let Some(target) = self.click_map.hit(col, row) {
            match target {
                ClickTarget::OverviewTab(tab) => {
                    if self.view == UiView::Overview && tab < 5 {
                        self.overview.tab = tab;
                        Overview::rebuild(self, true);
                    }
                }
                ClickTarget::OverviewRow(idx) => {
                    if self.view == UiView::Overview {
                        self.overview.set_index(idx);
                    }
                }
                ClickTarget::Swimlane { lane, row } => {
                    if self.view == UiView::Swimlanes && lane < 4 {
                        self.active_lane = lane;
                        if let Some(r) = row {
                            self.lane_selected[lane] = r;
                        }
                    }
                }
                ClickTarget::ClassicRow(idx) => {
                    if self.view == UiView::Classic {
                        let len = self.selectable_rows().len();
                        if len > 0 {
                            self.selected = idx.min(len - 1);
                        }
                    }
                }
                ClickTarget::MenuItem(_) | ClickTarget::StackDagRow(_) => {}
            }
        }
        self.context_menu = Some(self.build_context_menu(col, row));
        true
    }

    pub fn handle_mouse_move(&mut self, col: u16, row: u16) -> bool {
        use polish::ClickTarget;
        let Some(ref mut menu) = self.context_menu else {
            return false;
        };
        if let Some(ClickTarget::MenuItem(idx)) = self.click_map.hit(col, row) {
            if idx < menu.items.len() && menu.selected != idx {
                menu.selected = idx;
                return true;
            }
        }
        false
    }

    pub fn handle_mouse(&mut self, mouse: crossterm::event::MouseEvent) -> bool {
        use crossterm::event::{MouseButton, MouseEventKind};
        match mouse.kind {
            MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                self.handle_mouse_scroll(mouse);
                true
            }
            MouseEventKind::Down(MouseButton::Left) => {
                self.handle_left_click(mouse.column, mouse.row, Instant::now())
            }
            MouseEventKind::Down(MouseButton::Right) => {
                self.handle_right_click(mouse.column, mouse.row)
            }
            MouseEventKind::Moved | MouseEventKind::Drag(_) => {
                self.handle_mouse_move(mouse.column, mouse.row)
            }
            _ => false,
        }
    }

    pub fn handle_left_click(&mut self, col: u16, row: u16, now: Instant) -> bool {
        use polish::ClickTarget;

        // If a context menu is open, clicking a menu item triggers it; clicking outside closes it.
        if self.context_menu.is_some() {
            if let Some(ClickTarget::MenuItem(idx)) = self.click_map.hit(col, row) {
                if let Some(menu) = self.context_menu.take() {
                    if let Some(item) = menu.items.get(idx) {
                        self.pending_action = Some(item.action);
                    }
                }
                return true;
            }
            self.context_menu = None;
            return true;
        }

        // Clicking inside StackDag overlay selects or double-click jumps; outside dismisses.
        if self.overlay == OverlayMode::StackDag {
            if let Some(ClickTarget::StackDagRow(idx)) = self.click_map.hit(col, row) {
                let is_double = self.click_map.record_click(ClickTarget::StackDagRow(idx), now);
                self.stack_dag_selected = idx;
                if is_double {
                    self.jump_to_stack_dag_selection();
                }
                return true;
            }
            if self.click_map.is_outside_modal(col, row) {
                self.overlay = OverlayMode::None;
                return true;
            }
            return false;
        }

        // Clicking outside an open modal / overlay dismisses it cleanly.
        if self.help || self.overview.help || self.overlay != OverlayMode::None {
            if self.click_map.is_outside_modal(col, row) {
                self.help = false;
                self.overview.help = false;
                self.overlay = OverlayMode::None;
                self.overlay_scroll.reset();
                return true;
            }
            return false;
        }
        if self.overview.expanded {
            self.overview.expanded = false;
            return true;
        }
        let Some(target) = self.click_map.hit(col, row) else {
            return false;
        };
        self.clear_toast();
        let is_double = self.click_map.record_click(target, now);
        match target {
            ClickTarget::OverviewTab(tab) => {
                if self.view == UiView::Overview && tab < 5 {
                    self.overview.tab = tab;
                    Overview::rebuild(self, true);
                }
            }
            ClickTarget::OverviewRow(idx) => {
                if self.view == UiView::Overview {
                    self.overview.set_index(idx);
                    if is_double {
                        self.open_selected_inspector();
                    }
                }
            }
            ClickTarget::Swimlane { lane, row } => {
                if self.view == UiView::Swimlanes && lane < 4 {
                    self.active_lane = lane;
                    if let Some(r) = row {
                        self.lane_selected[lane] = r;
                        if is_double {
                            self.open_selected_inspector();
                        }
                    }
                }
            }
            ClickTarget::ClassicRow(idx) => {
                if self.view == UiView::Classic {
                    let len = self.selectable_rows().len();
                    if len > 0 {
                        self.selected = idx.min(len - 1);
                        if is_double {
                            self.open_selected_inspector();
                        }
                    }
                }
            }
            ClickTarget::MenuItem(_) | ClickTarget::StackDagRow(_) => {}
        }
        true
    }

    pub fn handle_mouse_scroll(&mut self, mouse: crossterm::event::MouseEvent) {
        use crossterm::event::MouseEventKind;
        if self.overlay != OverlayMode::None && self.overlay_scroll.handle_wheel(mouse) {
            return;
        }
        if self.wheel_bep(mouse) {
            return;
        }
        let delta: isize = match mouse.kind {
            MouseEventKind::ScrollUp => -1,
            MouseEventKind::ScrollDown => 1,
            _ => return,
        };
        if self.overlay != OverlayMode::None || self.help || self.overview.help || self.overview.expanded {
            return;
        }
        match self.view {
            UiView::Overview => self.overview.step(delta),
            UiView::Swimlanes => {
                let lanes = swimlanes::build_lanes(self);
                let lens = [lanes[0].len(), lanes[1].len(), lanes[2].len(), lanes[3].len()];
                self.step_swimlane_selection(lens, delta);
            }
            UiView::Classic => {
                let len = self.selectable_rows().len();
                if len > 0 {
                    self.selected = self.selected.saturating_add_signed(delta).min(len - 1);
                }
            }
        }
    }

    /// Move selection up (`delta < 0`) or down (`delta > 0`) in Swimlanes view, seamlessly
    /// crossing lane boundaries to the next/previous non-empty lane.
    pub fn step_swimlane_selection(&mut self, lane_lens: [usize; 4], delta: isize) {
        let l = self.active_lane.min(3);
        let len = lane_lens[l];
        if delta > 0 {
            if len > 0 && self.lane_selected[l] + 1 < len {
                self.lane_selected[l] += 1;
            } else if let Some(next_l) = ((l + 1)..4).find(|&i| lane_lens[i] > 0) {
                self.active_lane = next_l;
                self.lane_selected[next_l] = 0;
            }
        } else if delta < 0 {
            if len > 0 && self.lane_selected[l] > 0 {
                self.lane_selected[l] -= 1;
            } else if let Some(prev_l) = (0..l).rev().find(|&i| lane_lens[i] > 0) {
                self.active_lane = prev_l;
                self.lane_selected[prev_l] = lane_lens[prev_l] - 1;
            }
        }
    }

    pub fn ordered_stack_nodes(&self) -> Vec<(DagNode, String, bool, usize)> {
        let query = self.search_query.trim().to_lowercase();
        let mut out = Vec::new();
        let roots: Vec<&DagNode> = self
            .dag
            .nodes
            .iter()
            .filter(|n| n.from.is_empty() || !self.dag.nodes.iter().any(|p| p.name == n.from[0]))
            .collect();
        for root in roots {
            collect_stack_tree(&self.dag.nodes, root, "", true, 0, &mut out);
        }
        if query.is_empty() {
            return out;
        }
        out.into_iter()
            .filter(|(n, _, _, _)| {
                n.name.to_lowercase().contains(&query)
                    || n.branch.to_lowercase().contains(&query)
                    || n.display_path().to_lowercase().contains(&query)
                    || n.state.as_str().contains(&query)
                    || n.slot.as_deref().is_some_and(|s| s.to_lowercase().contains(&query))
                    || n.owner.as_deref().is_some_and(|o| o.to_lowercase().contains(&query))
                    || n.submitted_item_id
                        .as_deref()
                        .is_some_and(|id| id.to_lowercase().contains(&query))
            })
            .collect()
    }

    pub fn selectable_rows(&self) -> Vec<SelectableRow> {
        let query = self.search_query.trim().to_lowercase();
        let matches_item = |i: &&QueueItem| {
            query.is_empty()
                || i.id.to_lowercase().contains(&query)
                || i.branch.to_lowercase().contains(&query)
                || i.title
                    .as_deref()
                    .is_some_and(|t| t.to_lowercase().contains(&query))
                || i.failure_summary
                    .as_deref()
                    .is_some_and(|s| s.to_lowercase().contains(&query))
        };

        let mut out: Vec<SelectableRow> = self
            .queue
            .items
            .iter()
            .filter(|i| matches!(i.state, ItemState::Queued | ItemState::Testing))
            .filter(matches_item)
            .cloned()
            .map(SelectableRow::Item)
            .collect();
        out.extend(
            self.queue
                .items
                .iter()
                .filter(|i| i.state.is_active_failure())
                .filter(matches_item)
                .cloned()
                .map(SelectableRow::Item),
        );
        out.extend(
            self.ordered_stack_nodes()
                .into_iter()
                .map(|(n, _, _, _)| SelectableRow::Stack(n)),
        );
        out.extend(
            self.queue
                .items
                .iter()
                .filter(|i| matches!(i.state, ItemState::Landed))
                .filter(matches_item)
                .rev()
                .take(15)
                .cloned()
                .map(SelectableRow::Item),
        );
        out
    }

    pub fn current_row(&self) -> Option<SelectableRow> {
        if self.view == UiView::Overview {
            return self.overview.current()?.as_selectable_row();
        }
        if self.view == UiView::Swimlanes {
            return swimlanes::selected_lane_entry(self).and_then(|e| e.as_selectable_row());
        }
        let list = self.selectable_rows();
        if list.is_empty() {
            return None;
        }
        let idx = self.selected.min(list.len() - 1);
        Some(list[idx].clone())
    }

    pub fn current_item(&self) -> Option<QueueItem> {
        match self.current_row() {
            Some(SelectableRow::Item(it)) => Some(it),
            _ => None,
        }
    }

    /// `activity_log` path of the currently selected leased worktree, if any.
    pub fn current_activity_log(&self) -> Option<String> {
        match self.current_row() {
            Some(SelectableRow::Stack(n)) => n.meta.activity_log,
            _ => None,
        }
    }

    pub fn linked_folder(&self, item: &QueueItem) -> Option<&str> {
        self.dag
            .nodes
            .iter()
            .find(|n| {
                item.lease_id.as_deref() == Some(n.name.as_str()) || n.branch == item.branch
            })
            .map(|n| n.display_path())
    }
}

fn collect_stack_tree(
    nodes: &[DagNode],
    node: &DagNode,
    indent: &str,
    is_last: bool,
    depth: usize,
    out: &mut Vec<(DagNode, String, bool, usize)>,
) {
    out.push((node.clone(), indent.to_string(), is_last, depth));
    let children: Vec<&DagNode> = nodes
        .iter()
        .filter(|c| c.from.first().is_some_and(|p| p == &node.name))
        .collect();
    let child_indent = if depth == 0 {
        String::new()
    } else if is_last {
        format!("{indent}   ")
    } else {
        format!("{indent}│  ")
    };
    for (idx, child) in children.iter().enumerate() {
        collect_stack_tree(
            nodes,
            child,
            &child_indent,
            idx + 1 == children.len(),
            depth + 1,
            out,
        );
    }
}

// Request button and wheel reports with SGR coordinates. Motion reporting
// (`?1003h`) is enabled ONLY while a right-click context menu is open.
const MOUSE_ON: Print<&str> = Print("\x1b[?1000h\x1b[?1006h");
const MOUSE_OFF: Print<&str> = Print("\x1b[?1003l\x1b[?1006l\x1b[?1000l");
const MOUSE_MOTION_ON: Print<&str> = Print("\x1b[?1003h\x1b[?1006h");
const MOUSE_MOTION_OFF: Print<&str> = Print("\x1b[?1003l\x1b[?1000h\x1b[?1006h");

pub fn run_tui(repo: &GitRepo, paths: &MqPaths) -> Result<()> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, MOUSE_ON)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let res = run_loop(&mut terminal, repo, paths);

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), MOUSE_OFF, LeaveAlternateScreen)?;
    terminal.show_cursor()?;
    res
}

fn needs_diff(app: &AppState) -> bool {
    app.overlay == OverlayMode::DiffPreview || app.view == UiView::Classic
}

/// Fast zero-subprocess inspector sync: immediately serves memoized commit/diff
/// data (and in-memory `QueueItem.title`) so arrow-key navigation stays instant.
/// Returns `true` when background/debounced `git` metadata or diff is still needed.
fn sync_inspector_fast(app: &mut AppState, memo: &polish::InspectorMemo, paths: &MqPaths) -> bool {
    let curr = app.current_row();
    let want_diff = needs_diff(app);
    let key = match &curr {
        Some(SelectableRow::Item(it)) => Some(format!("item:{}:{}", it.id, it.state.label())),
        Some(SelectableRow::Stack(n)) => Some(format!("stack:{}", n.name)),
        None => None,
    };
    let same_key = key == app.inspected_key;
    if !same_key {
        app.inspected_key = key;
    }
    match curr {
        Some(SelectableRow::Item(it)) => {
            let mut missing = false;
            if let Some((title, body)) = memo.get_commit(&it.sha) {
                app.title_cache = title.clone().or_else(|| it.title.clone());
                app.body_cache = body.clone();
            } else {
                app.title_cache = it.title.clone();
                app.body_cache.clear();
                missing = true;
            }
            if !same_key {
                app.failure_cache = if it.state.is_active_failure() {
                    inspect::read_failure_card(paths, Some(&it))
                } else {
                    String::new()
                };
            }
            if want_diff {
                if let Some(diff) = memo.get_diff(&it.sha) {
                    app.diff_cache = diff.clone();
                } else {
                    app.diff_cache.clear();
                    missing = true;
                }
            } else if !same_key {
                app.diff_cache.clear();
            }
            missing
        }
        Some(SelectableRow::Stack(node)) => {
            let mut missing = false;
            if let Some((title, body)) = memo.get_commit(&node.branch) {
                app.title_cache = title.clone();
                app.body_cache = body.clone();
            } else {
                app.title_cache = None;
                app.body_cache.clear();
                missing = true;
            }
            app.failure_cache.clear();
            if want_diff {
                if let Some(diff) = memo.get_diff(&node.branch) {
                    app.diff_cache = diff.clone();
                } else {
                    app.diff_cache.clear();
                    missing = true;
                }
            } else if !same_key {
                app.diff_cache.clear();
            }
            missing
        }
        None => {
            app.title_cache = None;
            app.body_cache.clear();
            app.failure_cache.clear();
            app.diff_cache.clear();
            false
        }
    }
}

/// Requests missing commit/diff data asynchronously from `worker` (never blocks UI thread).
fn request_inspector_bg(app: &AppState, memo: &polish::InspectorMemo, worker: &worker::BgWorker) {
    let want_diff = needs_diff(app);
    match app.current_row() {
        Some(SelectableRow::Item(it))
            if memo.get_commit(&it.sha).is_none()
                || (want_diff && memo.get_diff(&it.sha).is_none()) =>
        {
            worker.send(worker::BgRequest::Inspect {
                rev: it.sha,
                need_diff: want_diff,
            });
        }
        Some(SelectableRow::Stack(node))
            if memo.get_commit(&node.branch).is_none()
                || (want_diff && memo.get_diff(&node.branch).is_none()) =>
        {
            worker.send(worker::BgRequest::Inspect {
                rev: node.branch,
                need_diff: want_diff,
            });
        }
        _ => {}
    }
}

fn execute_context_action(
    app: &mut AppState,
    action: polish::ContextAction,
    repo: &GitRepo,
    paths: &MqPaths,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    last_refresh: &mut Instant,
) -> Result<()> {
    use polish::ContextAction;
    let overview = app.view == UiView::Overview;
    match action {
        ContextAction::Inspect => app.open_selected_inspector(),
        ContextAction::LiveBep => app.overlay = OverlayMode::LiveBep,
        ContextAction::Timeline => open_timeline_or_otel(app, paths, terminal),
        ContextAction::LiveLog => app.overlay = OverlayMode::LiveLog,
        ContextAction::FailureCard => {
            app.overlay = OverlayMode::FailureJson;
            app.failure_cache = inspect::read_failure_card(paths, app.current_item().as_ref());
        }
        ContextAction::CopyCommand => match app.current_row() {
            Some(SelectableRow::Stack(node)) => {
                let folder = node.display_path();
                let msg = if copy_to_clipboard(folder) {
                    format!("Copied folder: {folder}")
                } else {
                    format!("Folder: {folder}")
                };
                app.set_toast(polish::ToastKind::Ok, msg);
            }
            Some(SelectableRow::Item(it)) => {
                let cmd = it.repro_cmd.unwrap_or_else(|| {
                    format!("git checkout {}", &it.sha[..8.min(it.sha.len())])
                });
                let msg = if copy_to_clipboard(&cmd) {
                    format!("Copied: {cmd}")
                } else {
                    format!("Repro: {cmd}")
                };
                app.set_toast(polish::ToastKind::Ok, msg);
            }
            None => {}
        },
        ContextAction::CopyFolder => {
            let folder = match app.current_row() {
                Some(SelectableRow::Stack(node)) => Some(node.display_path().to_string()),
                Some(SelectableRow::Item(it)) => app.linked_folder(&it).map(str::to_string),
                None => None,
            };
            if let Some(path) = folder {
                let msg = if copy_to_clipboard(&path) {
                    format!("Copied folder: {path}")
                } else {
                    format!("Folder: {path}")
                };
                app.set_toast(polish::ToastKind::Ok, msg);
            } else {
                app.set_toast(polish::ToastKind::Warn, "No linked worktree folder");
            }
        }
        ContextAction::OpenRex => {
            let msg = pop_out_rex_pane(app, paths, terminal);
            app.set_toast(polish::ToastKind::Info, msg);
        }
        ContextAction::OpenWorktreeShell => {
            let dir = match app.current_row() {
                Some(SelectableRow::Stack(node)) => Some(node.display_path().to_string()),
                Some(SelectableRow::Item(it)) => app.linked_folder(&it).map(str::to_string),
                None => None,
            };
            let msg = match dir {
                Some(d) => open_worktree_in_rex(&d),
                None => "No worktree folder for this selection".into(),
            };
            app.set_toast(polish::ToastKind::Info, msg);
        }
        ContextAction::OpenCommitInRex => {
            let msg = match app.current_row() {
                Some(SelectableRow::Item(it)) => open_commit_in_rex(repo, &it.sha),
                Some(SelectableRow::Stack(node)) => open_commit_in_rex(repo, &node.branch),
                None => "No commit selected".into(),
            };
            app.set_toast(polish::ToastKind::Info, msg);
        }
        ContextAction::OpenTrace => {
            let msg = open_external_trace_viewer(app, paths, terminal);
            app.set_toast(polish::ToastKind::Info, msg);
        }
        ContextAction::Retry => {
            if let Some(it) = app.current_item() {
                match retry_item(repo, paths, &it.id, false) {
                    Ok(_) => app.set_toast(polish::ToastKind::Ok, format!("Re-enqueued {}", it.id)),
                    Err(e) => app.set_toast(polish::ToastKind::Err, format!("Retry failed: {e}")),
                }
                *last_refresh = Instant::now() - Duration::from_secs(1);
            }
        }
        ContextAction::BumpPriority => {
            if let Some(it) = app.current_item() {
                match bump_item_priority(repo, paths, &it.id) {
                    Ok(p) => app.set_toast(polish::ToastKind::Ok, format!("Set {} priority -> {p}", it.id)),
                    Err(e) => app.set_toast(polish::ToastKind::Err, format!("Priority update failed: {e}")),
                }
                *last_refresh = Instant::now() - Duration::from_secs(1);
            }
        }
        ContextAction::Cancel => {
            if let Some(it) = app.current_item() {
                let stacked = app.stacked_dependent_count(&it.id);
                app.pending_confirm = Some(polish::PendingConfirm {
                    item_id: it.id,
                    stacked_dependents: stacked,
                });
            }
        }
        ContextAction::DrainOnce => {
            app.set_toast(polish::ToastKind::Info, "Draining one batch...");
            terminal.draw(|f| widgets::render(f, app))?;
            match drain_once(repo, paths, &DrainOptions { once: true, ..Default::default() }) {
                Ok(rep) => {
                    let kind = if rep.quarantined.is_empty() {
                        polish::ToastKind::Ok
                    } else {
                        polish::ToastKind::Warn
                    };
                    app.set_toast(
                        kind,
                        format!(
                            "Batch #{}: landed={} quarantined={}",
                            rep.batch_number,
                            rep.landed.len(),
                            rep.quarantined.len()
                        ),
                    );
                }
                Err(e) => app.set_toast(polish::ToastKind::Err, format!("Drain error: {e}")),
            }
            *last_refresh = Instant::now() - Duration::from_secs(1);
        }
        ContextAction::TogglePause => {
            let next = !paths.is_paused();
            match set_queue_paused(repo, paths, next) {
                Err(e) => app.set_toast(polish::ToastKind::Err, format!("pause failed: {e}")),
                Ok(st) => {
                    app.queue = st;
                    app.set_toast(
                        if next { polish::ToastKind::Warn } else { polish::ToastKind::Ok },
                        if next { "Queue paused" } else { "Queue resumed" },
                    );
                }
            }
        }
        ContextAction::SwitchView => {
            app.view = match app.view {
                UiView::Swimlanes => UiView::Classic,
                UiView::Classic => UiView::Overview,
                UiView::Overview => UiView::Swimlanes,
            };
            app.overlay = OverlayMode::None;
            if app.view == UiView::Overview {
                Overview::rebuild(app, false);
            }
        }
        ContextAction::StackDag => app.open_stack_dag(),
        ContextAction::Help => {
            app.overlay = OverlayMode::None;
            app.overlay_scroll.reset();
            app.help = true;
            app.overview.help = overview;
        }
    }
    Ok(())
}

fn run_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    repo: &GitRepo,
    paths: &MqPaths,
) -> Result<()> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let target_branch = repo.detect_target_branch(None, &cfg.queue.target_branch)?;
    let mut app = AppState {
        queue: load_state(paths, repo, &target_branch, "", cfg.queue.batch_size),
        dag: wt::wt_dag(repo, paths).unwrap_or_default(),
        extra_worktrees: Vec::new(),
        lease_dirty: Default::default(),
        activity: None,
        bep: None,
        bep_scroll: Default::default(),
        overlay_scroll: Default::default(),
        click_map: Default::default(),
        selected_batch: None,
        timeline: None,
        timeline_sort_by_dur: true,
        flywheel: load_flywheel_snapshot(repo.root()),
        overview: Overview::default(),
        view: UiView::Overview,
        active_lane: 1,
        lane_selected: [0; 4],
        selected: 0,
        stack_dag_selected: 0,
        overlay: OverlayMode::None,
        help: false,
        search_mode: false,
        search_query: String::new(),
        status_msg: String::new(),
        toast: None,
        pending_confirm: None,
        context_menu: None,
        pending_action: None,
        inspected_key: None,
        title_cache: None,
        body_cache: String::new(),
        diff_cache: String::new(),
        failure_cache: String::new(),
        log_cache: String::new(),
        live_verify: inspect::LiveVerifyStatus::default(),
    };

    app.overview.read_only = std::env::var_os("GIT_MQ_UI_READ_ONLY").is_some();
    if app.view == UiView::Overview {
        Overview::rebuild(&mut app, true);
        if !app
            .queue
            .items
            .iter()
            .any(|i| !i.state.is_terminal() || i.state.is_active_failure())
        {
            app.overview.jump_to_batch();
        }
    }
    let worker = worker::BgWorker::spawn(
        repo.clone(),
        paths.clone(),
        target_branch.clone(),
        cfg.queue.batch_size,
    );
    let mut last_refresh = Instant::now();
    let mut batches = batch::BatchReader::default();
    let mut last_activity = Instant::now() - Duration::from_secs(60);
    let mut inspector_memo = polish::InspectorMemo::default();
    let mut inspector_dirty_since: Option<Instant> = None;
    let mut motion_on = false;
    let mut needs_draw = true;
    let mut last_spinner_draw = Instant::now();
    let mut sync_batches_now = true;
    if sync_inspector_fast(&mut app, &inspector_memo, paths) {
        inspector_dirty_since = Some(Instant::now());
    }

    loop {
        let mut got_snapshot = false;
        while let Some(upd) = worker.try_recv() {
            match upd {
                worker::BgUpdate::Snapshot(snap) => {
                    let prev_key = app.selection_key();
                    app.queue = snap.queue;
                    app.dag = snap.dag;
                    app.flywheel = snap.flywheel;
                    if let Some(extras) = snap.extras {
                        app.extra_worktrees = extras;
                    }
                    if let Some(dirty) = snap.lease_dirty {
                        app.lease_dirty = dirty;
                    }
                    if app.view == UiView::Overview {
                        app.overview.blocked = snap.blocked;
                        Overview::rebuild(&mut app, false);
                    } else {
                        app.restore_selection(prev_key.as_deref());
                    }
                    if sync_inspector_fast(&mut app, &inspector_memo, paths) {
                        inspector_dirty_since.get_or_insert_with(Instant::now);
                    } else {
                        inspector_dirty_since = None;
                    }
                    let want = match app.current_row() {
                        Some(SelectableRow::Stack(n)) => {
                            n.meta.activity_log.clone().map(|p| (n.name.clone(), p))
                        }
                        _ => None,
                    };
                    match want {
                        Some((name, path)) => {
                            let stale = app
                                .activity
                                .as_ref()
                                .map(|(n, _)| n != &name)
                                .unwrap_or(true);
                            if stale || last_activity.elapsed() >= Duration::from_secs(2) {
                                worker.send(worker::BgRequest::Activity {
                                    name,
                                    path: std::path::PathBuf::from(path),
                                });
                                last_activity = Instant::now();
                            }
                        }
                        None => app.activity = None,
                    }
                    got_snapshot = true;
                    sync_batches_now = true;
                    needs_draw = true;
                }
                worker::BgUpdate::Inspector { rev, commit, diff } => {
                    if let Some(c) = commit {
                        inspector_memo.insert_commit(rev.clone(), c);
                    }
                    if let Some(d) = diff {
                        inspector_memo.insert_diff(rev, d);
                    }
                    let _ = sync_inspector_fast(&mut app, &inspector_memo, paths);
                    needs_draw = true;
                }
                worker::BgUpdate::Activity { name, activity } => {
                    if matches!(app.current_row(), Some(SelectableRow::Stack(n)) if n.name == name) {
                        app.activity = activity.map(|a| (name, a));
                        needs_draw = true;
                    }
                }
            }
        }

        if let Some(dirty_at) = inspector_dirty_since {
            if app.overlay == OverlayMode::DiffPreview
                || dirty_at.elapsed() >= polish::INSPECTOR_DEBOUNCE
            {
                request_inspector_bg(&app, &inspector_memo, &worker);
                inspector_dirty_since = None;
            }
        }

        let want_motion = app.context_menu.is_some();
        if want_motion != motion_on {
            let _ = execute!(
                terminal.backend_mut(),
                if want_motion {
                    MOUSE_MOTION_ON
                } else {
                    MOUSE_MOTION_OFF
                }
            );
            motion_on = want_motion;
        }

        if sync_batches_now || got_snapshot {
            batches.sync(&mut app, paths, got_snapshot);
            sync_batches_now = false;
            needs_draw = true;
        }

        let has_spinner = app.poll_interval() == polish::ACTIVE_POLL_INTERVAL;
        if has_spinner && last_spinner_draw.elapsed() >= polish::ACTIVE_POLL_INTERVAL {
            needs_draw = true;
        }

        // Auto-expire finished toasts cleanly without waiting for a keypress.
        if let Some(ref t) = app.toast {
            if t.is_expired(Instant::now()) {
                app.clear_toast();
                needs_draw = true;
            }
        }

        if needs_draw {
            terminal.draw(|f| widgets::render(f, &app))?;
            needs_draw = false;
            if has_spinner {
                last_spinner_draw = Instant::now();
            }
        }

        let mut poll_timeout = if inspector_dirty_since.is_some() {
            Duration::from_millis(16)
        } else if has_spinner {
            polish::ACTIVE_POLL_INTERVAL.saturating_sub(last_spinner_draw.elapsed())
        } else {
            Duration::from_millis(250)
        };
        if let Some(dirty_at) = inspector_dirty_since {
            let rem = polish::INSPECTOR_DEBOUNCE.saturating_sub(dirty_at.elapsed());
            poll_timeout = poll_timeout.min(rem.max(Duration::from_millis(4)));
        }
        if event::poll(poll_timeout)? {
            let mut quit = false;
            let mut processed = 0usize;
            let mut mutated = false;
            let prev_last_refresh = last_refresh;
            while processed < 64 {
                let event = event::read()?;
                processed += 1;
                if let Event::Resize(_, _) = event {
                    needs_draw = true;
                } else if let Event::Mouse(mouse) = event {
                    let is_hover_only = matches!(
                        mouse.kind,
                        crossterm::event::MouseEventKind::Moved
                            | crossterm::event::MouseEventKind::Drag(_)
                    );
                    if app.handle_mouse(mouse) {
                        needs_draw = true;
                        if !is_hover_only {
                            sync_batches_now = true;
                            if let Some(action) = app.pending_action.take() {
                                execute_context_action(
                                    &mut app,
                                    action,
                                    repo,
                                    paths,
                                    terminal,
                                    &mut last_refresh,
                                )?;
                            }
                            if sync_inspector_fast(&mut app, &inspector_memo, paths) {
                                inspector_dirty_since = Some(Instant::now());
                            } else {
                                inspector_dirty_since = None;
                            }
                        }
                    }
                } else if let Event::Key(key) = event {
                    if key.kind == KeyEventKind::Press {
                        needs_draw = true;
                        sync_batches_now = true;
                        if let Some(mut menu) = app.context_menu.take() {
                            match key.code {
                                KeyCode::Esc => {}
                                KeyCode::Up | KeyCode::Char('k') => {
                                    menu.step(-1);
                                    app.context_menu = Some(menu);
                                }
                                KeyCode::Down | KeyCode::Char('j') => {
                                    menu.step(1);
                                    app.context_menu = Some(menu);
                                }
                                KeyCode::Enter => {
                                    if let Some(action) = menu.selected_action() {
                                        execute_context_action(
                                            &mut app,
                                            action,
                                            repo,
                                            paths,
                                            terminal,
                                            &mut last_refresh,
                                        )?;
                                    }
                                }
                                _ => {}
                            }
                            if sync_inspector_fast(&mut app, &inspector_memo, paths) {
                                inspector_dirty_since = Some(Instant::now());
                            }
                        } else if let Some(confirm) = app.pending_confirm.take() {
                            match key.code {
                                KeyCode::Char('y' | 'Y') | KeyCode::Enter => {
                                    match cancel_item(repo, paths, &confirm.item_id, false) {
                                        Ok(_) => app.set_toast(
                                            polish::ToastKind::Ok,
                                            format!("Cancelled {}", confirm.item_id),
                                        ),
                                        Err(e) => app.set_toast(
                                            polish::ToastKind::Err,
                                            format!("Cancel failed: {e}"),
                                        ),
                                    }
                                    last_refresh = Instant::now() - Duration::from_secs(1);
                                }
                                _ => {
                                    app.set_toast(polish::ToastKind::Info, "Cancel aborted");
                                }
                            }
                            if sync_inspector_fast(&mut app, &inspector_memo, paths) {
                                inspector_dirty_since = Some(Instant::now());
                            }
                        } else if app.overview.expanded {
                            match key.code {
                                KeyCode::Char('q') => {
                                    quit = true;
                                    break;
                                }
                                KeyCode::Esc | KeyCode::Enter | KeyCode::Char('i') => {
                                    app.overview.expanded = false;
                                }
                                _ => {}
                            }
                        } else if app.help || app.overview.help {
                            match key.code {
                                KeyCode::Char('q') => {
                                    quit = true;
                                    break;
                                }
                                KeyCode::Esc | KeyCode::Char('?') => {
                                    app.help = false;
                                    app.overview.help = false;
                                }
                                _ => {}
                            }
                        } else if app.search_mode {
                            match key.code {
                                KeyCode::Esc => {
                                    app.handle_esc();
                                }
                                KeyCode::Enter => {
                                    app.search_mode = false;
                                }
                                KeyCode::Backspace => {
                                    app.search_query.pop();
                                    app.selected = 0;
                                }
                                KeyCode::Char(c) => {
                                    app.search_query.push(c);
                                    app.selected = 0;
                                }
                                _ => {}
                            }
                            if app.view == UiView::Overview
                                && key.code != KeyCode::Enter
                                && key.code != KeyCode::Esc
                            {
                                Overview::rebuild(&mut app, true);
                            }
                            if sync_inspector_fast(&mut app, &inspector_memo, paths) {
                                inspector_dirty_since = Some(Instant::now());
                            }
                        } else if app.overlay == OverlayMode::StackDag {
                            match key.code {
                                KeyCode::Char('q') => {
                                    quit = true;
                                    break;
                                }
                                KeyCode::Esc | KeyCode::Char('S') => {
                                    app.overlay = OverlayMode::None;
                                }
                                KeyCode::Up | KeyCode::Char('k') => {
                                    app.step_stack_dag(-1);
                                }
                                KeyCode::Down | KeyCode::Char('j') => {
                                    app.step_stack_dag(1);
                                }
                                KeyCode::Enter => {
                                    app.jump_to_stack_dag_selection();
                                }
                                _ => {}
                            }
                            if sync_inspector_fast(&mut app, &inspector_memo, paths) {
                                inspector_dirty_since = Some(Instant::now());
                            }
                        } else if app.overlay != OverlayMode::None
                            && app.overlay != OverlayMode::LiveBep
                            && app.overlay_scroll.handle_key(key.code, key.modifiers)
                        {
                            // handled by overlay_scroll
                        } else if app.scroll_bep(key.code) {
                            // handled by bep_scroll
                        } else {
                            app.clear_toast();
                            if app.overview.read_only
                                && matches!(key.code, KeyCode::Char('p' | 'd' | 'r' | 'x' | 'P'))
                            {
                                app.set_toast(
                                    polish::ToastKind::Warn,
                                    "Read only · queue changes disabled",
                                );
                            } else {
                                let overview = app.view == UiView::Overview;
                                let prev_overlay = app.overlay;
                                match key.code {
                                    KeyCode::Char('q') => {
                                        quit = true;
                                        break;
                                    }
                                    KeyCode::Char('i')
                                        if overview && app.overlay == OverlayMode::None =>
                                    {
                                        app.overview.expanded = app.overview.current().is_some();
                                    }
                                    KeyCode::Char('?') => {
                                        app.overlay = OverlayMode::None;
                                        app.overlay_scroll.reset();
                                        app.help = true;
                                        app.overview.help = overview;
                                    }
                                    KeyCode::Left | KeyCode::Right | KeyCode::Char('h' | 'l')
                                        if overview
                                            && app.overview.tab == 0
                                            && app.search_query.is_empty()
                                            && app.overlay == OverlayMode::None =>
                                    {
                                        app.overview.move_stage(matches!(
                                            key.code,
                                            KeyCode::Right | KeyCode::Char('l')
                                        ));
                                    }
                                    KeyCode::Char('1'..='5')
                                    | KeyCode::Left
                                    | KeyCode::Right
                                    | KeyCode::Char('h' | 'l')
                                        if overview && app.overlay == OverlayMode::None =>
                                    {
                                        app.overview.tab = match key.code {
                                            KeyCode::Char(c @ '1'..='5') => {
                                                c as usize - '1' as usize
                                            }
                                            KeyCode::Left | KeyCode::Char('h') => {
                                                (app.overview.tab + 4) % 5
                                            }
                                            _ => (app.overview.tab + 1) % 5,
                                        };
                                        Overview::rebuild(&mut app, true);
                                    }
                                    KeyCode::Home if overview => app.overview.index = 0,
                                    KeyCode::End if overview => app.overview.step(isize::MAX),
                                    KeyCode::Up | KeyCode::Char('k') if overview => {
                                        app.overview.step(-1)
                                    }
                                    KeyCode::Down | KeyCode::Char('j') if overview => {
                                        app.overview.step(1)
                                    }
                                    KeyCode::Esc => {
                                        app.handle_esc();
                                    }
                                    KeyCode::Char('/') => {
                                        app.search_mode = true;
                                        app.overlay = OverlayMode::None;
                                    }
                                    KeyCode::Char('v') => {
                                        app.view = match app.view {
                                            UiView::Swimlanes => UiView::Classic,
                                            UiView::Classic => UiView::Overview,
                                            UiView::Overview => UiView::Swimlanes,
                                        };
                                        app.overlay = OverlayMode::None;
                                        if app.view == UiView::Overview {
                                            Overview::rebuild(&mut app, false);
                                        }
                                    }
                                    KeyCode::Char('D') => {
                                        app.overlay = toggle(app.overlay, OverlayMode::Decisions);
                                    }
                                    KeyCode::Char('S') => {
                                        app.open_stack_dag();
                                    }
                                    KeyCode::Left | KeyCode::Char('h')
                                        if app.view == UiView::Swimlanes =>
                                    {
                                        app.active_lane = app.active_lane.saturating_sub(1);
                                    }
                                    KeyCode::Right | KeyCode::Char('l')
                                        if app.view == UiView::Swimlanes
                                            && app.overlay == OverlayMode::None =>
                                    {
                                        app.active_lane = (app.active_lane + 1).min(3);
                                    }
                                    KeyCode::Up | KeyCode::Char('k') => {
                                        if app.view == UiView::Swimlanes {
                                            let lanes = swimlanes::build_lanes(&app);
                                            let lens = [
                                                lanes[0].len(),
                                                lanes[1].len(),
                                                lanes[2].len(),
                                                lanes[3].len(),
                                            ];
                                            app.step_swimlane_selection(lens, -1);
                                        } else {
                                            app.selected = app.selected.saturating_sub(1);
                                        }
                                    }
                                    KeyCode::Down | KeyCode::Char('j') => {
                                        if app.view == UiView::Swimlanes {
                                            let lanes = swimlanes::build_lanes(&app);
                                            let lens = [
                                                lanes[0].len(),
                                                lanes[1].len(),
                                                lanes[2].len(),
                                                lanes[3].len(),
                                            ];
                                            app.step_swimlane_selection(lens, 1);
                                        } else {
                                            let len = app.selectable_rows().len();
                                            if len > 0 {
                                                app.selected = (app.selected + 1).min(len - 1);
                                            }
                                        }
                                    }
                                    KeyCode::Char('g') if overview => {
                                        app.overlay = OverlayMode::None;
                                        app.search_query.clear();
                                        app.overview.tab = 0;
                                        Overview::rebuild(&mut app, true);
                                        if !app.overview.jump_to_batch() {
                                            app.set_toast(
                                                polish::ToastKind::Info,
                                                "No verifying or landed submission",
                                            );
                                        }
                                    }
                                    KeyCode::Char('B' | 't' | 'L' | 'O')
                                        if app.selected_batch.is_none() =>
                                    {
                                        app.set_toast(
                                            polish::ToastKind::Info,
                                            "No batch for this selection · g jumps to live or latest",
                                        );
                                    }
                                    KeyCode::Char('B') => {
                                        app.overlay = toggle(app.overlay, OverlayMode::LiveBep);
                                    }
                                    KeyCode::Char('t') => {
                                        open_timeline_or_otel(&mut app, paths, terminal);
                                    }
                                    KeyCode::Char('b') => {
                                        app.overlay = toggle(app.overlay, OverlayMode::BisectTree);
                                    }
                                    KeyCode::Char('l' | 'L') => {
                                        app.overlay = toggle(app.overlay, OverlayMode::LiveLog);
                                    }
                                    KeyCode::Char('f') => {
                                        app.overlay = toggle(app.overlay, OverlayMode::FailureJson);
                                        app.failure_cache = inspect::read_failure_card(
                                            paths,
                                            app.current_item().as_ref(),
                                        );
                                    }
                                    KeyCode::Enter => {
                                        app.open_selected_inspector();
                                    }
                                    KeyCode::Char('o') => {
                                        let msg = pop_out_rex_pane(&app, paths, terminal);
                                        app.set_toast(polish::ToastKind::Info, msg);
                                    }
                                    KeyCode::Char('O') => {
                                        let msg = open_external_trace_viewer(&app, paths, terminal);
                                        app.set_toast(polish::ToastKind::Info, msg);
                                    }
                                    KeyCode::Char('T') => {
                                        let msg = open_recent_timeline_viewer(paths, terminal);
                                        app.set_toast(polish::ToastKind::Info, msg);
                                    }
                                    KeyCode::Char('V') => {
                                        let msg = open_diff_trace_viewer(&app, paths, terminal);
                                        app.set_toast(polish::ToastKind::Info, msg);
                                    }
                                    KeyCode::Char('s') if app.overlay == OverlayMode::Timeline => {
                                        app.timeline_sort_by_dur = !app.timeline_sort_by_dur;
                                    }
                                    KeyCode::Tab => match app.overlay {
                                        OverlayMode::LiveBep => {
                                            app.overlay = OverlayMode::Timeline
                                        }
                                        OverlayMode::Timeline => {
                                            app.overlay = OverlayMode::LiveLog
                                        }
                                        OverlayMode::LiveLog => {
                                            app.overlay = OverlayMode::DiffPreview
                                        }
                                        OverlayMode::DiffPreview
                                            if app.selected_batch.is_some() =>
                                        {
                                            app.overlay = if app.bep.is_some() {
                                                OverlayMode::LiveBep
                                            } else {
                                                OverlayMode::Timeline
                                            };
                                        }
                                        OverlayMode::Activity
                                            if app.current_activity_log().is_some() =>
                                        {
                                            app.overlay = OverlayMode::DiffPreview;
                                        }
                                        OverlayMode::DiffPreview
                                            if app.current_activity_log().is_some() =>
                                        {
                                            app.overlay = OverlayMode::Activity;
                                        }
                                        _ => {}
                                    },
                                    KeyCode::Char('p') => {
                                        let next = !paths.is_paused();
                                        match set_queue_paused(repo, paths, next) {
                                            Err(e) => app.set_toast(
                                                polish::ToastKind::Err,
                                                format!("pause failed: {e}"),
                                            ),
                                            Ok(st) => {
                                                app.queue = st;
                                                app.set_toast(
                                                    if next {
                                                        polish::ToastKind::Warn
                                                    } else {
                                                        polish::ToastKind::Ok
                                                    },
                                                    if next {
                                                        "Queue paused"
                                                    } else {
                                                        "Queue resumed"
                                                    },
                                                );
                                            }
                                        }
                                    }
                                    KeyCode::Char('d') => {
                                        app.set_toast(
                                            polish::ToastKind::Info,
                                            "Draining one batch...",
                                        );
                                        terminal.draw(|f| widgets::render(f, &app))?;
                                        match drain_once(
                                            repo,
                                            paths,
                                            &DrainOptions {
                                                once: true,
                                                ..Default::default()
                                            },
                                        ) {
                                            Ok(rep) => {
                                                let kind = if rep.quarantined.is_empty() {
                                                    polish::ToastKind::Ok
                                                } else {
                                                    polish::ToastKind::Warn
                                                };
                                                app.set_toast(
                                                    kind,
                                                    format!(
                                                        "Batch #{}: landed={} quarantined={}",
                                                        rep.batch_number,
                                                        rep.landed.len(),
                                                        rep.quarantined.len()
                                                    ),
                                                );
                                            }
                                            Err(e) => app.set_toast(
                                                polish::ToastKind::Err,
                                                format!("Drain error: {e}"),
                                            ),
                                        }
                                        last_refresh = Instant::now() - Duration::from_secs(1);
                                    }
                                    KeyCode::Char('r') => {
                                        if let Some(it) = app.current_item() {
                                            match retry_item(repo, paths, &it.id, false) {
                                                Ok(_) => app.set_toast(
                                                    polish::ToastKind::Ok,
                                                    format!("Re-enqueued {}", it.id),
                                                ),
                                                Err(e) => app.set_toast(
                                                    polish::ToastKind::Err,
                                                    format!("Retry failed: {e}"),
                                                ),
                                            }
                                            last_refresh =
                                                Instant::now() - Duration::from_secs(1);
                                        }
                                    }
                                    KeyCode::Char('x') => {
                                        if let Some(it) = app.current_item() {
                                            let stacked = app.stacked_dependent_count(&it.id);
                                            app.pending_confirm = Some(polish::PendingConfirm {
                                                item_id: it.id,
                                                stacked_dependents: stacked,
                                            });
                                        }
                                    }
                                    KeyCode::Char('P') => {
                                        if let Some(it) = app.current_item() {
                                            match bump_item_priority(repo, paths, &it.id) {
                                                Ok(p) => app.set_toast(
                                                    polish::ToastKind::Ok,
                                                    format!("Set {} priority -> {p}", it.id),
                                                ),
                                                Err(e) => app.set_toast(
                                                    polish::ToastKind::Err,
                                                    format!("Priority update failed: {e}"),
                                                ),
                                            }
                                            last_refresh =
                                                Instant::now() - Duration::from_secs(1);
                                        }
                                    }
                                    KeyCode::Char('y') => match app.current_row() {
                                        Some(SelectableRow::Stack(node)) => {
                                            let folder = node.display_path();
                                            let msg = if copy_to_clipboard(folder) {
                                                format!("Copied folder: {folder}")
                                            } else {
                                                format!("Folder: {folder}")
                                            };
                                            app.set_toast(polish::ToastKind::Ok, msg);
                                        }
                                        Some(SelectableRow::Item(it)) => {
                                            let cmd = it.repro_cmd.unwrap_or_else(|| {
                                                format!(
                                                    "git checkout {}",
                                                    &it.sha[..8.min(it.sha.len())]
                                                )
                                            });
                                            let msg = if copy_to_clipboard(&cmd) {
                                                format!("Copied: {cmd}")
                                            } else {
                                                format!("Repro: {cmd}")
                                            };
                                            app.set_toast(polish::ToastKind::Ok, msg);
                                        }
                                        None => {}
                                    },
                                    KeyCode::Char('Y') => {
                                        let folder = match app.current_row() {
                                            Some(SelectableRow::Stack(node)) => {
                                                Some(node.display_path().to_string())
                                            }
                                            Some(SelectableRow::Item(it)) => {
                                                app.linked_folder(&it).map(str::to_string)
                                            }
                                            None => None,
                                        };
                                        if let Some(path) = folder {
                                            let msg = if copy_to_clipboard(&path) {
                                                format!("Copied folder: {path}")
                                            } else {
                                                format!("Folder: {path}")
                                            };
                                            app.set_toast(polish::ToastKind::Ok, msg);
                                        } else {
                                            app.set_toast(
                                                polish::ToastKind::Warn,
                                                "No linked worktree folder for this item",
                                            );
                                        }
                                    }
                                    _ => {}
                                }
                                if app.overlay != prev_overlay {
                                    app.overlay_scroll.reset();
                                }
                                if sync_inspector_fast(&mut app, &inspector_memo, paths) {
                                    inspector_dirty_since = Some(Instant::now());
                                } else {
                                    inspector_dirty_since = None;
                                }
                            }
                        }
                    }
                }
                if !event::poll(Duration::ZERO)? {
                    break;
                }
            }
            if last_refresh != prev_last_refresh {
                mutated = true;
            }
            if mutated {
                worker.send(worker::BgRequest::RefreshNow);
                last_refresh = Instant::now();
            }
            if quit {
                break;
            }
        }
    }

    Ok(())
}

fn toggle(curr: OverlayMode, target: OverlayMode) -> OverlayMode {
    if curr == target {
        OverlayMode::None
    } else {
        target
    }
}

/// Parse `rex session inspect --json` output and find the first block whose `label` matches
/// `target_label` (case-sensitive, then case-insensitive fallback).
pub fn find_rex_block_by_label(session_json: &str, target_label: &str) -> Option<String> {
    let doc: serde_json::Value = serde_json::from_str(session_json).ok()?;
    let mut ci_match: Option<String> = None;
    for win in doc.get("windows")?.as_array()? {
        for layer in win.get("layers")?.as_array()? {
            for b in layer.get("blocks")?.as_array()? {
                let lbl = b.get("label").and_then(|v| v.as_str()).unwrap_or("");
                let id = b.get("block_id").and_then(|v| v.as_str())?;
                if lbl == target_label {
                    return Some(id.to_string());
                }
                if ci_match.is_none() && lbl.eq_ignore_ascii_case(target_label) {
                    ci_match = Some(id.to_string());
                }
            }
        }
    }
    ci_match
}

/// Smart `o` pop-out / jump:
/// - On a WORKTREE: focuses the existing Rex pane matching `owner` (switching windows if needed);
///   never falls back to raw `tail -F *.jsonl`.
/// - On a VERIFYING/QUARANTINED/LANDED item: opens `otel-explorer` / `$MQ_TRACE_VIEWER` if
///   available with a trace, else tails the non-Bazel batch log in a Rex split.
fn open_worktree_in_rex(wt_dir: &str) -> String {
    let Ok(block) = std::env::var("REX_BLOCK") else {
        return "Open in Rex requires Rex ($REX_BLOCK unset)".into();
    };
    match std::process::Command::new("rex")
        .args(["split", "-b", &block, "--split=below", "--cwd", wt_dir])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(_) => format!("Opened Rex shell in {wt_dir}"),
        Err(e) => format!("rex split failed: {e}"),
    }
}

fn open_commit_in_rex(repo: &GitRepo, rev: &str) -> String {
    let Ok(block) = std::env::var("REX_BLOCK") else {
        return "Open in Rex requires Rex ($REX_BLOCK unset)".into();
    };
    let short = &rev[..8.min(rev.len())];
    let root = repo.root().to_string_lossy().into_owned();
    match std::process::Command::new("rex")
        .args([
            "split",
            "-b",
            &block,
            "--split=below",
            "--cwd",
            &root,
            "--",
            "sh",
            "-lc",
            "git show --color=always --stat -p \"$1\" | less -R",
            "_",
            rev,
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(_) => format!("Opened commit {short} in Rex"),
        Err(e) => format!("rex split failed: {e}"),
    }
}

/// Open `otel-explorer` (or `$MQ_TRACE_VIEWER`) directly when available for the
/// selected batch; fall back to the built-in ASCII Timeline overlay otherwise.
fn open_timeline_or_otel(
    app: &mut AppState,
    paths: &MqPaths,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
) {
    if timeline::resolve_trace_viewer().is_some() && app.batch_number() > 0 {
        let msg = open_external_trace_viewer(app, paths, terminal);
        if !msg.starts_with("No profile/BEP") && !msg.starts_with("No batch trace") {
            app.set_toast(polish::ToastKind::Info, msg);
            return;
        }
    }
    app.overlay = toggle(app.overlay, OverlayMode::Timeline);
}

fn pop_out_rex_pane(
    app: &AppState,
    paths: &MqPaths,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
) -> String {
    let _ = (paths, terminal);
    let Ok(block) = std::env::var("REX_BLOCK") else {
        return "o pop-out requires Rex ($REX_BLOCK unset)".into();
    };
    // If this selection has a verification gate log, show the verification directly in Rex!
    if let Some(log_path) = app.live_verify.log_path.as_ref() {
        let target_log = log_path.to_string_lossy().into_owned();
        let is_live = app.selected_active().is_some();
        let args: Vec<&str> = if is_live {
            vec![
                "split",
                "-b",
                &block,
                "--split=below",
                "--",
                "tail",
                "-n",
                "200",
                "-F",
                &target_log,
            ]
        } else {
            vec![
                "split",
                "-b",
                &block,
                "--split=below",
                "--",
                "less",
                "-R",
                "+G",
                &target_log,
            ]
        };
        return match std::process::Command::new("rex")
            .args(&args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
        {
            Ok(_) if is_live => format!("Tailing live verification in Rex ({target_log})"),
            Ok(_) => format!("Opened verification log in Rex ({target_log})"),
            Err(e) => format!("rex split failed: {e}"),
        };
    }

    if let Some(SelectableRow::Stack(node)) = app.current_row().filter(|_| {
        !matches!(
            app.overlay,
            OverlayMode::LiveLog | OverlayMode::LiveBep | OverlayMode::Timeline
        )
    }) {
        if let Some(owner) = node.owner.as_deref().filter(|o| !o.is_empty()) {
            if let Ok(out) = std::process::Command::new("rex")
                .args(["session", "inspect", &block, "--json"])
                .output()
            {
                if out.status.success() {
                    let raw = String::from_utf8_lossy(&out.stdout);
                    if let Some(target_id) = find_rex_block_by_label(&raw, owner) {
                        return match std::process::Command::new("rex")
                            .args(["block", "focus", "-s", &block, &target_id])
                            .status()
                        {
                            Ok(s) if s.success() => format!("Focused Rex pane '{owner}'"),
                            Ok(s) => format!("rex block focus exited {s}"),
                            Err(e) => format!("rex block focus failed: {e}"),
                        };
                    }
                }
            }
        }
        return open_worktree_in_rex(node.display_path());
    }

    "No verification log for this selection".into()
}

/// Launch an external trace viewer (`$MQ_TRACE_VIEWER`, `otel-explorer`, or `ote`) on all
/// trace files for the selected batch (`batch-<N>.otlp.json`, child OTLP drops in
/// `batch-<N>.traces/*`, and Bazel `batch-<N>-*-profile.gz`), via `rex split` when in Rex or
/// terminal suspend-and-resume outside Rex.
fn open_external_trace_viewer(
    app: &AppState,
    paths: &MqPaths,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
) -> String {
    let Some(viewer) = crate::engine::otel::resolve_trace_viewer() else {
        return "No trace viewer found (install otel-explorer/ote or set $MQ_TRACE_VIEWER)".into();
    };
    let bn = app.batch_number();
    if bn == 0 {
        return "No batch trace available yet".into();
    }
    let mut files = crate::engine::otel::collect_batch_trace_files(paths, bn);
    if files.is_empty() {
        if let Some(fallback) = timeline::export_batch_otlp(paths, bn) {
            files.push(fallback);
        } else {
            return format!("No profile/BEP trace found for batch #{bn}");
        }
    }
    let args: Vec<String> = files
        .into_iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    launch_external_viewer(&viewer, &args, &format!("batch #{bn}"), terminal)
}

/// Launch `otel-explorer` across the last 20 traced batches for a multi-batch MQ timeline.
fn open_recent_timeline_viewer(
    paths: &MqPaths,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
) -> String {
    let Some(viewer) = crate::engine::otel::resolve_trace_viewer() else {
        return "No trace viewer found (install otel-explorer/ote or set $MQ_TRACE_VIEWER)".into();
    };
    let (batches, files) = crate::engine::otel::collect_recent_trace_files(paths, 20);
    if files.is_empty() {
        return "No batch traces found yet".into();
    }
    let args: Vec<String> = files
        .into_iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    let label = format!("last {} batches", batches.len());
    launch_external_viewer(&viewer, &args, &label, terminal)
}

/// Launch `otel-explorer diff` comparing the selected batch against the previous traced batch.
fn open_diff_trace_viewer(
    app: &AppState,
    paths: &MqPaths,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
) -> String {
    let Some(viewer) = crate::engine::otel::resolve_trace_viewer() else {
        return "No trace viewer found (install otel-explorer/ote or set $MQ_TRACE_VIEWER)".into();
    };
    let bn = app.batch_number();
    if bn == 0 {
        return "No batch trace available yet".into();
    }
    let Some(prev) = crate::engine::otel::prev_traced_batch(paths, bn) else {
        return format!("No earlier traced batch to diff against batch #{bn}");
    };
    let Some(before_f) = crate::engine::otel::primary_diff_trace_file(paths, prev) else {
        return format!("No trace file found for batch #{prev}");
    };
    let Some(after_f) = crate::engine::otel::primary_diff_trace_file(paths, bn) else {
        return format!("No trace file found for batch #{bn}");
    };
    let args = vec![
        "diff".to_string(),
        before_f.to_string_lossy().into_owned(),
        after_f.to_string_lossy().into_owned(),
    ];
    launch_external_viewer(&viewer, &args, &format!("diff #{prev} -> #{bn}"), terminal)
}

fn launch_external_viewer(
    viewer: &str,
    viewer_args: &[String],
    label: &str,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
) -> String {
    if let Ok(block) = std::env::var("REX_BLOCK") {
        let mut rex_args = vec![
            "split".to_string(),
            "-b".into(),
            block,
            "--split=below".into(),
            "--".into(),
            viewer.to_string(),
        ];
        rex_args.extend(viewer_args.iter().cloned());
        return match std::process::Command::new("rex")
            .args(&rex_args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
        {
            Ok(_) => format!("Opened {label} in {viewer} (Rex split)"),
            Err(e) => format!("rex split failed: {e}"),
        };
    }
    // Non-Rex terminal: suspend TUI, run viewer interactively, then resume cleanly.
    let _ = disable_raw_mode();
    let _ = execute!(terminal.backend_mut(), MOUSE_OFF, LeaveAlternateScreen);
    let _ = terminal.show_cursor();
    let status = std::process::Command::new(viewer).args(viewer_args).status();
    let _ = enable_raw_mode();
    let _ = execute!(terminal.backend_mut(), EnterAlternateScreen, MOUSE_ON);
    let _ = terminal.clear();
    match status {
        Ok(_) => format!("Closed {viewer} for {label}"),
        Err(e) => format!("failed to launch {viewer}: {e}"),
    }
}

#[cfg(test)]
mod rex_pane_tests {
    use super::find_rex_block_by_label;

    #[test]
    fn finds_owner_pane_across_rex_windows() {
        let json = r#"{
          "windows": [
            {"label": "Cockpit", "layers": [{"blocks": [{"block_id": "block:c1", "label": "coordinator"}]}]},
            {"label": "Workers", "layers": [{"blocks": [
              {"block_id": "block:w1", "label": "d3d9-bringup"},
              {"block_id": "block:w2", "label": "perf-converge"}
            ]}]}
          ]
        }"#;
        assert_eq!(
            find_rex_block_by_label(json, "d3d9-bringup").as_deref(),
            Some("block:w1")
        );
        assert_eq!(
            find_rex_block_by_label(json, "PERF-CONVERGE").as_deref(),
            Some("block:w2")
        );
        assert_eq!(find_rex_block_by_label(json, "missing"), None);
    }
}
