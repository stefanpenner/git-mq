pub mod activity;
pub mod bep;
mod bep_scroll;
mod batch;
pub mod inspect;
mod overview;
use overview::Overview;
pub mod swimlanes;
mod theme;
pub mod timeline;
pub mod widgets;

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub card: Option<String>,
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
            card: node.meta.card.clone(),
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
            card: None,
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
        let dirty = GitRepo::run_git(&info.path, &["status", "--porcelain"])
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
            GitRepo::run_git(std::path::Path::new(&n.path), &["status", "--porcelain"])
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
    pub overlay: OverlayMode,
    pub search_mode: bool,
    pub search_query: String,
    pub status_msg: String,
    pub inspected_key: Option<String>,
    pub title_cache: Option<String>,
    pub body_cache: String,
    pub diff_cache: String,
    pub failure_cache: String,
    pub log_cache: String,
    pub live_verify: inspect::LiveVerifyStatus,
}

impl AppState {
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

// Request button and wheel reports with SGR coordinates. Avoid mouse motion
// reporting, which would redraw the dashboard on every pointer movement.
const MOUSE_ON: Print<&str> = Print("\x1b[?1000h\x1b[?1006h");
const MOUSE_OFF: Print<&str> = Print("\x1b[?1006l\x1b[?1000l");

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

fn sync_inspector_cache(app: &mut AppState, repo: &GitRepo, paths: &MqPaths) {
    let curr = app.current_row();
    let key = match &curr {
        Some(SelectableRow::Item(it)) => Some(format!("item:{}:{}", it.id, it.state.label())),
        Some(SelectableRow::Stack(n)) => Some(format!("stack:{}", n.name)),
        None => None,
    };
    if key == app.inspected_key {
        return;
    }
    app.inspected_key = key;
    match curr {
        Some(SelectableRow::Item(it)) => {
            let (title, body) = repo.commit_title_and_body(&it.sha);
            app.title_cache = title.or_else(|| it.title.clone());
            app.body_cache = body;
            app.failure_cache = if it.state.is_active_failure() {
                inspect::read_failure_card(paths, Some(&it))
            } else {
                String::new()
            };
            app.diff_cache = repo
                .show_diff_summary(&it.sha)
                .unwrap_or_else(|e| format!("unable to load diff: {e}"));
        }
        Some(SelectableRow::Stack(node)) => {
            let (title, body) = repo.commit_title_and_body(&node.branch);
            app.title_cache = title;
            app.body_cache = body;
            app.failure_cache.clear();
            app.diff_cache = repo
                .show_diff_summary(&node.branch)
                .unwrap_or_else(|e| format!("unable to load branch diff: {e}"));
        }
        None => {
            app.title_cache = None;
            app.body_cache.clear();
            app.failure_cache.clear();
            app.diff_cache.clear();
        }
    }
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
        selected_batch: None,
        timeline: None,
        timeline_sort_by_dur: true,
        flywheel: load_flywheel_snapshot(repo.root()),
        overview: Overview::default(),
        view: UiView::Overview,
        active_lane: 1,
        lane_selected: [0; 4],
        selected: 0,
        overlay: OverlayMode::None,
        search_mode: false,
        search_query: String::new(),
        status_msg: String::new(),
        inspected_key: None,
        title_cache: None,
        body_cache: String::new(),
        diff_cache: String::new(),
        failure_cache: String::new(),
        log_cache: String::new(),
        live_verify: inspect::LiveVerifyStatus::default(),
    };

    app.overview.read_only = std::env::var_os("GIT_MQ_UI_READ_ONLY").is_some();
    let mut last_refresh = Instant::now() - Duration::from_secs(1);
    let mut last_extras = Instant::now() - Duration::from_secs(60);
    let mut batches = batch::BatchReader::default();
    let mut initial = true;
    let mut last_activity = Instant::now() - Duration::from_secs(60);

    loop {
        let refresh = last_refresh.elapsed() >= Duration::from_millis(500);
        if refresh {
            app.queue = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
            app.dag = wt::wt_dag(repo, paths).unwrap_or_default();
            app.flywheel = load_flywheel_snapshot(repo.root());
            if last_extras.elapsed() >= Duration::from_secs(3) {
                app.extra_worktrees = load_extra_worktrees(repo, &app.dag);
                app.lease_dirty = load_lease_dirty(&app.dag);
                last_extras = Instant::now();
            }
            if app.view == UiView::Overview {
                app.overview.blocked = if app.queue.items.iter().any(|i| i.state == ItemState::Queued) {
                    crate::engine::claim::blocked_items(paths, &app.queue)
                } else { vec![] };
                Overview::rebuild(&mut app, false);
                if initial && !app.queue.items.iter().any(|i| !i.state.is_terminal() || i.state.is_active_failure()) {
                    app.overview.jump_to_batch();
                }
                initial = false;
            }
            let max_len = if app.view == UiView::Classic { app.selectable_rows().len() } else { 0 };
            if max_len > 0 && app.selected >= max_len {
                app.selected = max_len - 1;
            }
            sync_inspector_cache(&mut app, repo, paths);
            let want = match app.current_row() {
                Some(SelectableRow::Stack(n)) => {
                    n.meta.activity_log.clone().map(|p| (n.name.clone(), p))
                }
                _ => None,
            };
            match want {
                Some((name, path)) => {
                    let stale = app.activity.as_ref().map(|(n, _)| n != &name).unwrap_or(true);
                    if stale || last_activity.elapsed() >= Duration::from_secs(2) {
                        app.activity = activity::load(std::path::Path::new(&path)).map(|a| (name, a));
                        last_activity = Instant::now();
                    }
                }
                None => app.activity = None,
            }

            last_refresh = Instant::now();
        }

        batches.sync(&mut app,paths,refresh);
        terminal.draw(|f| widgets::render(f, &app))?;

        if event::poll(if app.view == UiView::Overview { Duration::from_millis(500).saturating_sub(last_refresh.elapsed()) } else { Duration::from_millis(100) })? {
            let event = event::read()?;
            if let Event::Mouse(mouse) = event {
                app.wheel_bep(mouse);
            }
            if let Event::Key(key) = event {
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                if app.overview.expanded {
                    match key.code {
                        KeyCode::Char('q') => break,
                        KeyCode::Esc | KeyCode::Enter | KeyCode::Char('i') => app.overview.expanded = false,
                        _ => {}
                    }
                    continue;
                }
                if app.overview.help {
                    match key.code {
                        KeyCode::Char('q') => break,
                        KeyCode::Esc | KeyCode::Char('?') => app.overview.help = false,
                        _ => {}
                    }
                    continue;
                }
                if app.search_mode {
                    match key.code {
                        KeyCode::Esc => {
                            app.search_mode = false;
                            app.search_query.clear();
                            app.selected = 0;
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
                    if app.view == UiView::Overview && key.code != KeyCode::Enter {
                        Overview::rebuild(&mut app, true);
                    }
                    sync_inspector_cache(&mut app, repo, paths);
                    continue;
                }
                if app.scroll_bep(key.code) {
                    continue;
                }
                app.status_msg.clear();
                if app.overview.read_only && matches!(key.code, KeyCode::Char('p' | 'd' | 'r' | 'x' | 'P')) {
                    app.status_msg = "Read only · queue changes disabled".into();
                    continue;
                }
                let overview = app.view == UiView::Overview;
                match key.code {
                    KeyCode::Char('q') => break,
                    KeyCode::Char('i') if overview && app.overlay == OverlayMode::None => {
                        app.overview.expanded = app.overview.current().is_some();
                    }
                    KeyCode::Char('?') if overview => {
                        app.overlay = OverlayMode::None;
                        app.overview.help = true;
                    }
                    KeyCode::Left | KeyCode::Right | KeyCode::Char('h'|'l')
                        if overview && app.overview.tab == 0 && app.search_query.is_empty()
                        && app.overlay == OverlayMode::None => {
                        app.overview.move_stage(matches!(key.code, KeyCode::Right | KeyCode::Char('l')));
                    }
                    KeyCode::Char('1'..='5') | KeyCode::Left | KeyCode::Right | KeyCode::Char('h'|'l') if overview && app.overlay == OverlayMode::None => {
                        app.overview.tab = match key.code {
                            KeyCode::Char(c @ '1'..='5') => c as usize - '1' as usize,
                            KeyCode::Left | KeyCode::Char('h') => (app.overview.tab + 4) % 5,
                            _ => (app.overview.tab+1) % 5,
                        };
                        Overview::rebuild(&mut app, true);
                    }
                    KeyCode::Home if overview => app.overview.index = 0,
                    KeyCode::End if overview => app.overview.step(isize::MAX),
                    KeyCode::Up | KeyCode::Char('k') if overview => app.overview.step(-1),
                    KeyCode::Down | KeyCode::Char('j') if overview => app.overview.step(1),
                    KeyCode::Esc => {
                        if app.overlay != OverlayMode::None {
                            app.overlay = OverlayMode::None;
                        } else if !app.search_query.is_empty() {
                            app.search_query.clear();
                            app.selected = 0;
                            if overview { Overview::rebuild(&mut app, true); }
                        }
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
                        if app.view == UiView::Overview { Overview::rebuild(&mut app, false); }
                    }
                    KeyCode::Char('D') => {
                        app.overlay = toggle(app.overlay, OverlayMode::Decisions);
                    }
                    KeyCode::Left | KeyCode::Char('h') if app.view == UiView::Swimlanes => {
                        app.active_lane = app.active_lane.saturating_sub(1);
                    }
                    KeyCode::Right | KeyCode::Char('l') if app.view == UiView::Swimlanes && app.overlay == OverlayMode::None => {
                        app.active_lane = (app.active_lane + 1).min(3);
                    }
                    KeyCode::Up | KeyCode::Char('k') => {
                        if app.view == UiView::Swimlanes {
                            let lanes = swimlanes::build_lanes(&app);
                            let lens = [lanes[0].len(), lanes[1].len(), lanes[2].len(), lanes[3].len()];
                            app.step_swimlane_selection(lens, -1);
                        } else {
                            app.selected = app.selected.saturating_sub(1);
                        }
                    }
                    KeyCode::Down | KeyCode::Char('j') => {
                        if app.view == UiView::Swimlanes {
                            let lanes = swimlanes::build_lanes(&app);
                            let lens = [lanes[0].len(), lanes[1].len(), lanes[2].len(), lanes[3].len()];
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
                            app.status_msg = "No verifying or landed submission".into();
                        }
                    }
                    KeyCode::Char('B'|'t'|'L'|'O') if app.selected_batch.is_none() => {
                        app.status_msg = "No batch for this selection · g jumps to live or latest".into();
                    }
                    KeyCode::Char('B') => {
                        app.overlay = toggle(app.overlay, OverlayMode::LiveBep);
                    }
                    KeyCode::Char('t') => {
                        app.overlay = toggle(app.overlay, OverlayMode::Timeline);
                    }
                    KeyCode::Char('b') => {
                        app.overlay = toggle(app.overlay, OverlayMode::BisectTree);
                    }
                    KeyCode::Char('l' | 'L') => {
                        app.overlay = toggle(app.overlay, OverlayMode::LiveLog);
                    }
                    KeyCode::Char('f') => {
                        app.overlay = toggle(app.overlay, OverlayMode::FailureJson);
                        app.failure_cache = inspect::read_failure_card(paths, app.current_item().as_ref());
                    }
                    KeyCode::Enter => {
                        let is_verifying_or_quarantined = app
                            .current_item()
                            .is_some_and(|it| matches!(it.state, ItemState::Testing | ItemState::Quarantined(_)))
                            || (app.view == UiView::Swimlanes && app.active_lane == 2);
                        app.overlay = match app.overlay {
                            OverlayMode::None if overview && app.current_item().is_some_and(|it| it.state.is_active_failure()) => OverlayMode::FailureJson,
                            OverlayMode::None if overview && app.current_row().is_none() => {
                                app.overview.expanded = app.overview.current().is_some();
                                OverlayMode::None
                            }
                            OverlayMode::None if is_verifying_or_quarantined => {
                                if app.bep.is_some() {
                                    OverlayMode::LiveBep
                                } else {
                                    OverlayMode::LiveLog
                                }
                            }
                            OverlayMode::None if app.current_activity_log().is_some() => {
                                OverlayMode::Activity
                            }
                            OverlayMode::None => OverlayMode::DiffPreview,
                            OverlayMode::FailureJson
                            | OverlayMode::Activity
                            | OverlayMode::DiffPreview
                            | OverlayMode::LiveLog
                            | OverlayMode::LiveBep
                            | OverlayMode::Timeline => OverlayMode::None,
                            _ => OverlayMode::DiffPreview,
                        };
                    }
                    KeyCode::Char('o') => {
                        app.status_msg = pop_out_rex_pane(&app, paths, terminal);
                    }
                    KeyCode::Char('O') => {
                        app.status_msg = open_external_trace_viewer(&app, paths, terminal);
                    }
                    KeyCode::Char('s') if app.overlay == OverlayMode::Timeline => {
                        app.timeline_sort_by_dur = !app.timeline_sort_by_dur;
                    }
                    KeyCode::Tab => {
                        match app.overlay {
                            OverlayMode::LiveBep => app.overlay = OverlayMode::Timeline,
                            OverlayMode::Timeline => app.overlay = OverlayMode::LiveLog,
                            OverlayMode::LiveLog => app.overlay = OverlayMode::DiffPreview,
                            OverlayMode::DiffPreview if app.selected_batch.is_some() => {
                                app.overlay = if app.bep.is_some() { OverlayMode::LiveBep }
                                    else { OverlayMode::Timeline };
                            }
                            OverlayMode::Activity if app.current_activity_log().is_some() => {
                                app.overlay = OverlayMode::DiffPreview;
                            }
                            OverlayMode::DiffPreview if app.current_activity_log().is_some() => {
                                app.overlay = OverlayMode::Activity;
                            }
                            _ => {}
                        }
                    }
                    KeyCode::Char('p') => {
                        let next = !paths.is_paused();
                        match set_queue_paused(repo, paths, next) {
                            Err(e) => app.status_msg = format!("pause failed: {e}"),
                            Ok(st) => {
                                app.queue = st;
                                app.status_msg = if next {
                                    "Queue paused".into()
                                } else {
                                    "Queue resumed".into()
                                };
                            }
                        }
                    }
                    KeyCode::Char('d') => {
                        app.status_msg = "Draining one batch...".into();
                        terminal.draw(|f| widgets::render(f, &app))?;
                        match drain_once(repo, paths, &DrainOptions { once: true, ..Default::default() }) {
                            Ok(rep) => {
                                app.status_msg = format!(
                                    "Batch #{}: landed={} quarantined={}",
                                    rep.batch_number,
                                    rep.landed.len(),
                                    rep.quarantined.len()
                                );
                            }
                            Err(e) => app.status_msg = format!("Drain error: {e}"),
                        }
                        last_refresh = Instant::now() - Duration::from_secs(1);
                    }
                    KeyCode::Char('r') => {
                        if let Some(it) = app.current_item() {
                            match retry_item(repo, paths, &it.id, false) {
                                Ok(_) => app.status_msg = format!("Re-enqueued {}", it.id),
                                Err(e) => app.status_msg = format!("Retry failed: {e}"),
                            }
                            last_refresh = Instant::now() - Duration::from_secs(1);
                        }
                    }
                    KeyCode::Char('x') => {
                        if let Some(it) = app.current_item() {
                            match cancel_item(repo, paths, &it.id, false) {
                                Ok(_) => app.status_msg = format!("Cancelled {}", it.id),
                                Err(e) => app.status_msg = format!("Cancel failed: {e}"),
                            }
                            last_refresh = Instant::now() - Duration::from_secs(1);
                        }
                    }
                    KeyCode::Char('P') => {
                        if let Some(it) = app.current_item() {
                            match bump_item_priority(repo, paths, &it.id) {
                                Ok(p) => app.status_msg = format!("Set {} priority -> {p}", it.id),
                                Err(e) => app.status_msg = format!("Priority update failed: {e}"),
                            }
                            last_refresh = Instant::now() - Duration::from_secs(1);
                        }
                    }
                    KeyCode::Char('y') => match app.current_row() {
                        Some(SelectableRow::Stack(node)) => {
                            let folder = node.display_path();
                            app.status_msg = if copy_to_clipboard(folder) {
                                format!("Copied folder: {folder}")
                            } else {
                                format!("Folder: {folder}")
                            };
                        }
                        Some(SelectableRow::Item(it)) => {
                            let cmd = it.repro_cmd.unwrap_or_else(|| {
                                format!("git checkout {}", &it.sha[..8.min(it.sha.len())])
                            });
                            app.status_msg = if copy_to_clipboard(&cmd) {
                                format!("Copied: {cmd}")
                            } else {
                                format!("Repro: {cmd}")
                            };
                        }
                        None => {}
                    },
                    KeyCode::Char('Y') => {
                        let folder = match app.current_row() {
                            Some(SelectableRow::Stack(node)) => Some(node.display_path().to_string()),
                            Some(SelectableRow::Item(it)) => app.linked_folder(&it).map(str::to_string),
                            None => None,
                        };
                        if let Some(path) = folder {
                            app.status_msg = if copy_to_clipboard(&path) {
                                format!("Copied folder: {path}")
                            } else {
                                format!("Folder: {path}")
                            };
                        } else {
                            app.status_msg = "No linked worktree folder for this item".into();
                        }
                    }
                    _ => {}
                }
                sync_inspector_cache(&mut app, repo, paths);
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
fn pop_out_rex_pane(
    app: &AppState,
    paths: &MqPaths,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
) -> String {
    if let Some(SelectableRow::Stack(node)) = app.current_row().filter(|_| !matches!(
        app.overlay, OverlayMode::LiveLog | OverlayMode::LiveBep | OverlayMode::Timeline
    )) {
        let Ok(block) = std::env::var("REX_BLOCK") else {
            return "o jump requires Rex ($REX_BLOCK unset)".into();
        };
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
        // Fallback: open a clean shell in the worktree directory (never raw `tail -F *.jsonl`).
        let wt_dir = node.display_path().to_string();
        return match std::process::Command::new("rex")
            .args(["split", "-b", &block, "--split=below", "--cwd", &wt_dir])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
        {
            Ok(_) => format!("Opened Rex shell in {wt_dir}"),
            Err(e) => format!("rex split failed: {e}"),
        };
    }

    // On a queue item / batch: prefer external trace viewer (`otel-explorer` / `$MQ_TRACE_VIEWER`).
    if app.overlay != OverlayMode::LiveLog && timeline::resolve_trace_viewer().is_some()
        && app.batch_number() > 0 {
        let result = open_external_trace_viewer(app, paths, terminal);
        if !result.starts_with("No profile/BEP") { return result; }
    }

    let Ok(block) = std::env::var("REX_BLOCK") else {
        return "o pop-out requires Rex ($REX_BLOCK unset)".into();
    };
    let Some(log_path) = app.live_verify.log_path.as_ref() else {
        return "No gate log for this selection".into();
    };
    let target_log = log_path.to_string_lossy().into_owned();
    match std::process::Command::new("rex")
        .args(["split", "-b", &block, "--split=below", "--", "tail", "-F", &target_log])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(_) => format!("Popped out Rex pane tailing {target_log}"),
        Err(e) => format!("rex split failed: {e}"),
    }
}

/// Launch an external trace viewer (`$MQ_TRACE_VIEWER` or `otel-explorer`) on the batch's
/// exported OTLP JSON via `rex split` (when in Rex) or terminal suspend-and-resume.
fn open_external_trace_viewer(
    app: &AppState,
    paths: &MqPaths,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
) -> String {
    let Some(viewer) = timeline::resolve_trace_viewer() else {
        return "No trace viewer found (install otel-explorer or set $MQ_TRACE_VIEWER)".into();
    };
    let bn = app.batch_number();
    if bn == 0 {
        return "No batch trace available yet".into();
    }
    let Some(otlp_path) = timeline::export_batch_otlp(paths, bn) else {
        return format!("No profile/BEP trace found for batch #{bn}");
    };
    let otlp_s = otlp_path.to_string_lossy().into_owned();
    if let Ok(block) = std::env::var("REX_BLOCK") {
        return match std::process::Command::new("rex")
            .args(["split", "-b", &block, "--split=below", "--", &viewer, &otlp_s])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
        {
            Ok(_) => format!("Opened batch #{bn} in {viewer} (Rex split)"),
            Err(e) => format!("rex split failed: {e}"),
        };
    }
    // Non-Rex terminal: suspend TUI, run viewer interactively, then resume cleanly.
    let _ = disable_raw_mode();
    let _ = execute!(terminal.backend_mut(), MOUSE_OFF, LeaveAlternateScreen);
    let _ = terminal.show_cursor();
    let status = std::process::Command::new(&viewer).arg(&otlp_s).status();
    let _ = enable_raw_mode();
    let _ = execute!(terminal.backend_mut(), EnterAlternateScreen, MOUSE_ON);
    let _ = terminal.clear();
    match status {
        Ok(_) => format!("Closed {viewer} for batch #{bn}"),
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
        assert_eq!(find_rex_block_by_label(json, "d3d9-bringup").as_deref(), Some("block:w1"));
        assert_eq!(find_rex_block_by_label(json, "PERF-CONVERGE").as_deref(), Some("block:w2"));
        assert_eq!(find_rex_block_by_label(json, "missing"), None);
    }
}
