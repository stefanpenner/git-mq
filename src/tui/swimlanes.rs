//! Mission Control Swimlanes view for `git mq ui`.
//! Unifies optional repo flywheel state (`local/flywheel/backlog.json` + `decisions.md`)
//! with live `git-mq` worktrees (`DagReport`) and queue items (`QueueState`) into one
//! 4-stage horizontal Kanban pipeline (OPEN -> ACTIVE -> VERIFYING -> LANDED) + full-width
//! bottom Inspector.

use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Gauge, List, ListItem, ListState, Paragraph, Wrap};
use ratatui::Frame;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::Path;

use crate::core::state::{ItemState, QueueItem};
use crate::engine::metrics::now_unix;
use crate::engine::wt::{DagNode, LeaseState};
use crate::tui::{format_ttl_remaining, AppState, ExtraKind, ExtraWorktree, SelectableRow};

use super::theme::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UiView {
    Overview,
    Swimlanes,
    Classic,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FlywheelCard {
    pub id: String,
    #[serde(default)]
    pub track: u8,
    #[serde(default)]
    pub priority: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub repro_cmd: String,
    #[serde(default)]
    pub metric: String,
    #[serde(default)]
    pub acceptance: String,
    #[serde(default)]
    pub artifact_path: String,
    #[serde(default)]
    pub owner: String,
}

#[derive(Debug, Clone, Default)]
pub struct DecisionItem {
    pub title: String,
    pub context: String,
    pub options: String,
}

#[derive(Debug, Clone, Default)]
pub struct FlywheelSnapshot {
    pub cards: Vec<FlywheelCard>,
    pub decisions: Vec<DecisionItem>,
}

#[derive(Deserialize)]
struct BacklogFile {
    #[serde(default)]
    cards: Vec<FlywheelCard>,
}

/// Best-effort loader for optional `local/flywheel/` state. Returns empty if absent.
pub fn load_flywheel_snapshot(repo_root: &Path) -> FlywheelSnapshot {
    let dir = repo_root.join("local").join("flywheel");
    let cards = fs::read_to_string(dir.join("backlog.json"))
        .ok()
        .and_then(|raw| serde_json::from_str::<BacklogFile>(&raw).ok())
        .map(|b| b.cards)
        .unwrap_or_default();

    let decisions = fs::read_to_string(dir.join("decisions.md"))
        .ok()
        .map(|raw| parse_decisions(&raw))
        .unwrap_or_default();

    FlywheelSnapshot { cards, decisions }
}

fn parse_decisions(text: &str) -> Vec<DecisionItem> {
    let mut out = Vec::new();
    let mut cur: Option<DecisionItem> = None;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("## [OPEN]") {
            if let Some(prev) = cur.take() {
                out.push(prev);
            }
            cur = Some(DecisionItem {
                title: rest.trim().to_string(),
                context: String::new(),
                options: String::new(),
            });
        } else if let Some(ref mut d) = cur {
            if let Some(c) = line.strip_prefix("- **Context:**") {
                d.context = c.trim().to_string();
            } else if let Some(o) = line.strip_prefix("- **Options:**") {
                d.options = o.trim().to_string();
            }
        }
    }
    if let Some(last) = cur {
        out.push(last);
    }
    out
}

fn path_base(p: &str) -> &str {
    p.trim_end_matches('/').rsplit('/').next().unwrap_or(p)
}

/// Join a flywheel card onto a worktree/queue row: exact `artifact_path` basename match on any
/// candidate name first, then a card title mentioning a (non-trivial) candidate name.
pub fn find_card<'a>(cards: &'a [FlywheelCard], names: &[&str]) -> Option<&'a FlywheelCard> {
    let names: Vec<&str> = names.iter().copied().filter(|n| !n.is_empty()).collect();
    cards
        .iter()
        .find(|c| !c.artifact_path.is_empty() && names.iter().any(|n| path_base(&c.artifact_path) == *n))
        .or_else(|| {
            cards
                .iter()
                .find(|c| names.iter().any(|n| n.len() >= 6 && c.title.contains(*n)))
        })
}

/// Card for a leased worktree: lease metadata (`card`/`goal`/`acceptance`) wins; the flywheel
/// backlog only fills in when the lease doesn't name its card.
pub fn effective_card(cards: &[FlywheelCard], node: &DagNode) -> Option<FlywheelCard> {
    let m = &node.meta;
    let alias = node.alias_path.as_deref().map(path_base).unwrap_or("");
    let mut card = match m.card.as_deref() {
        Some(id) => cards
            .iter()
            .find(|c| c.id == id)
            .cloned()
            .or_else(|| Some(FlywheelCard { id: id.to_string(), ..Default::default() })),
        None => find_card(cards, &[&node.name, alias]).cloned(),
    };
    if m.goal.is_some() || m.acceptance.is_some() {
        let c = card.get_or_insert_with(FlywheelCard::default);
        if let Some(g) = &m.goal {
            c.title = g.clone();
        }
        if let Some(a) = &m.acceptance {
            c.acceptance = a.clone();
        }
    }
    card
}

pub fn card_for_item<'a>(cards: &'a [FlywheelCard], it: &QueueItem) -> Option<&'a FlywheelCard> {
    let branch = it.branch.strip_prefix("wt/").unwrap_or(&it.branch);
    find_card(cards, &[it.lease_id.as_deref().unwrap_or(""), branch, &it.slug])
}

#[derive(Clone)]
pub enum LaneEntry {
    Card(FlywheelCard),
    Worktree(DagNode, Option<Box<FlywheelCard>>),
    Extra(ExtraWorktree),
    Item(QueueItem),
}

impl LaneEntry {
    pub fn as_selectable_row(&self) -> Option<SelectableRow> {
        match self {
            LaneEntry::Item(it) => Some(SelectableRow::Item(it.clone())),
            LaneEntry::Worktree(n, _) => Some(SelectableRow::Stack(n.clone())),
            LaneEntry::Card(_) | LaneEntry::Extra(_) => None,
        }
    }
}

/// Partition live repo state into the 4 Mission Control lanes:
/// 0 = OPEN / QUARANTINED, 1 = ACTIVE (wt-slot), 2 = VERIFYING (RBE), 3 = LANDED.
pub fn build_lanes(app: &AppState) -> [Vec<LaneEntry>; 4] {
    let query = app.search_query.trim().to_lowercase();
    let matches_text = |s: &str| query.is_empty() || s.to_lowercase().contains(&query);

    let mut open_lane = Vec::new();
    for it in app.queue.items.iter().filter(|i| i.state.is_active_failure()) {
        if matches_text(&it.id)
            || matches_text(&it.sha)
            || it.owner.as_deref().is_some_and(&matches_text)
            || it.submitted_by.as_deref().is_some_and(&matches_text)
            || it.failure_summary.as_deref().is_some_and(&matches_text)
            || matches_text(&it.branch)
            || it.title.as_deref().is_some_and(&matches_text)
        {
            open_lane.push(LaneEntry::Item(it.clone()));
        }
    }
    for card in app
        .flywheel
        .cards
        .iter()
        .filter(|c| c.status == "open" || c.status == "blocked")
    {
        if matches_text(&card.id) || matches_text(&card.title) || matches_text(&card.owner) {
            open_lane.push(LaneEntry::Card(card.clone()));
        }
    }

    let mut active_lane = Vec::new();
    let mut wt_nodes: Vec<&DagNode> = app.dag.nodes.iter().collect();
    wt_nodes.sort_by_key(|n| {
        let rank = match n.state {
            LeaseState::Active => 0u8,
            LeaseState::Submitted => 1,
            LeaseState::Claimable => 2,
            LeaseState::Reaped => 3,
        };
        (rank, n.name.as_str())
    });
    for node in wt_nodes {
        if matches_text(&node.name)
            || matches_text(&node.branch)
            || matches_text(node.state.as_str())
            || node.slot.as_deref().is_some_and(&matches_text)
            || node.owner.as_deref().is_some_and(&matches_text)
            || node.submitted_item_id.as_deref().is_some_and(&matches_text)
        {
            let linked_card = effective_card(&app.flywheel.cards, node);
            active_lane.push(LaneEntry::Worktree(node.clone(), linked_card.map(Box::new)));
        }
    }
    for e in &app.extra_worktrees {
        if matches_text(&e.name) || matches_text(e.label()) {
            active_lane.push(LaneEntry::Extra(e.clone()));
        }
    }

    let mut verifying_lane = Vec::new();
    for it in app
        .queue
        .items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Queued | ItemState::Testing))
    {
        if matches_text(&it.id)
            || matches_text(&it.sha)
            || it.owner.as_deref().is_some_and(&matches_text)
            || it.submitted_by.as_deref().is_some_and(&matches_text)
            || it.failure_summary.as_deref().is_some_and(&matches_text)
            || matches_text(&it.branch)
            || it.title.as_deref().is_some_and(&matches_text)
        {
            verifying_lane.push(LaneEntry::Item(it.clone()));
        }
    }

    let mut landed: Vec<_> = app.queue.items.iter()
        .filter(|i| matches!(i.state, ItemState::Landed))
        .rev()
        .filter(|it| query.is_empty() || matches_text(&it.id) || matches_text(&it.branch)
            || matches_text(&it.sha) || it.landed_sha.as_deref().is_some_and(&matches_text)
            || it.submitted_by.as_deref().is_some_and(&matches_text)
            || it.title.as_deref().is_some_and(&matches_text))
        .collect();
    landed.sort_by_key(|it| std::cmp::Reverse(it.finished_at));
    let landed_lane = landed.into_iter().take(15).cloned().map(LaneEntry::Item).collect();
    if app.view == UiView::Overview {
        verifying_lane.sort_by_key(|entry| !matches!(entry, LaneEntry::Item(it) if it.state == ItemState::Testing));
    }

    [open_lane, active_lane, verifying_lane, landed_lane]
}

pub fn selected_lane_entry(app: &AppState) -> Option<LaneEntry> {
    let lanes = build_lanes(app);
    let lane = &lanes[app.active_lane.min(3)];
    if lane.is_empty() {
        return None;
    }
    let idx = app.lane_selected[app.active_lane.min(3)].min(lane.len() - 1);
    Some(lane[idx].clone())
}

/// Below this width the 4 swimlane columns get too cramped; render one stacked column instead.
pub const NARROW_COLS: u16 = 90;

pub fn render_swimlanes_body(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    if area.width < NARROW_COLS {
        render_narrow_body(f, area, app);
        return;
    }
    let has_decisions = !app.flywheel.decisions.is_empty();
    let constraints = if has_decisions {
        vec![
            Constraint::Length(1),
            Constraint::Percentage(55),
            Constraint::Min(6),
        ]
    } else {
        vec![Constraint::Percentage(58), Constraint::Min(6)]
    };
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints(constraints)
        .split(area);

    let (lanes_area, detail_area) = if has_decisions {
        render_decisions_banner(f, rows[0], &app.flywheel.decisions);
        (rows[1], rows[2])
    } else {
        (rows[0], rows[1])
    };

    let lanes = build_lanes(app);
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
        ])
        .split(lanes_area);

    let titles = [
        (" OPEN / FAIL ", YELLOW),
        (" WORKTREES ", CYAN),
        (" VERIFYING ", BLUE),
        (" LANDED ", GREEN),
    ];

    for lane_idx in 0..4 {
        let (title, accent) = titles[lane_idx];
        let is_active_lane = app.active_lane == lane_idx;
        let items = &lanes[lane_idx];
        let sel = app.lane_selected[lane_idx].min(items.len().saturating_sub(1));

        let border_col = if is_active_lane { accent } else { BORDER };
        let batch_suffix = if lane_idx == 2 {
            app.queue.active_batch.as_ref().map(|ab| {
                if ab.items.len() > 1 {
                    format!("· batch #{} ({} together) ", ab.batch_number, ab.items.len())
                } else {
                    format!("· batch #{} ", ab.batch_number)
                }
            }).unwrap_or_default()
        } else {
            String::new()
        };
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(border_col))
            .title(Span::styled(
                format!("{title}({}) {batch_suffix}", items.len()),
                Style::default().fg(accent).add_modifier(Modifier::BOLD),
            ));

        let list_items: Vec<ListItem<'_>> = if items.is_empty() {
            vec![ListItem::new(Line::from(Span::styled(
                " (empty)",
                Style::default().fg(GRAY),
            )))]
        } else {
            items
                .iter()
                .enumerate()
                .map(|(i, entry)| format_lane_item(entry, is_active_lane && i == sel, &app.flywheel.cards))
                .collect()
        };

        f.render_widget(List::new(list_items).block(block), cols[lane_idx]);
    }

    render_bottom_inspector(f, detail_area, app, selected_lane_entry(app).as_ref());
}

/// Clip `name`/`meta` so `marker+glyph+name  meta` fits `width` columns; names keep priority.
fn fit_row(name: &str, meta: &str, width: usize) -> (String, String) {
    let clip = |s: &str, n: usize| -> String {
        if s.chars().count() <= n {
            s.to_string()
        } else if n == 0 {
            String::new()
        } else {
            let mut t: String = s.chars().take(n.saturating_sub(1)).collect();
            t.push('…');
            t
        }
    };
    let nl = name.chars().count();
    let ml = meta.chars().count();
    if nl + 2 + ml <= width {
        return (name.to_string(), meta.to_string());
    }
    // Keep the whole name when possible and shrink meta; otherwise split the room.
    let min_meta = 8.min(ml);
    if nl + 2 + min_meta <= width {
        return (name.to_string(), clip(meta, width - nl - 2));
    }
    let meta_room = min_meta.min(width / 3);
    let name_room = width.saturating_sub(meta_room + 2);
    (clip(name, name_room), clip(meta, meta_room))
}

fn render_narrow_body(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(62), Constraint::Min(7)])
        .split(area);
    let lanes = build_lanes(app);
    let titles = [
        ("OPEN / FAIL", YELLOW),
        ("WORKTREES", CYAN),
        ("VERIFYING", BLUE),
        ("LANDED", GREEN),
    ];
    let width = (rows[0].width as usize).saturating_sub(5).max(10);
    let mut items: Vec<ListItem<'static>> = Vec::new();
    let mut selected_flat = 0usize;
    for (li, (title, accent)) in titles.iter().enumerate() {
        let is_active = app.active_lane == li;
        let batch_suffix = if li == 2 {
            app.queue.active_batch.as_ref().map(|ab| {
                if ab.items.len() > 1 {
                    format!(" · batch #{} ({} together)", ab.batch_number, ab.items.len())
                } else {
                    format!(" · batch #{}", ab.batch_number)
                }
            }).unwrap_or_default()
        } else {
            String::new()
        };
        items.push(ListItem::new(Line::from(vec![
            Span::styled(
                format!(" {title} "),
                Style::default().fg(*accent).add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!("({}){batch_suffix}", lanes[li].len()), Style::default().fg(GRAY)),
        ])));
        if lanes[li].is_empty() {
            items.push(ListItem::new(Line::from(Span::styled("   (none)", Style::default().fg(GRAY)))));
            continue;
        }
        let sel = app.lane_selected[li].min(lanes[li].len() - 1);
        for (i, entry) in lanes[li].iter().enumerate() {
            let is_sel = is_active && i == sel;
            if is_sel {
                selected_flat = items.len();
            }
            let (glyph, primary, _, brief, col) = entry_parts(entry, &app.flywheel.cards);
            let (name, meta) = fit_row(&primary, &brief, width);
            let bg = if is_sel { SELECTION_BG } else { Color::Reset };
            items.push(ListItem::new(Line::from(vec![
                Span::styled(if is_sel { "▸" } else { " " }, Style::default().fg(WHITE).bg(bg)),
                Span::styled(format!("{glyph} "), Style::default().fg(col).bg(bg).add_modifier(Modifier::BOLD)),
                Span::styled(name, Style::default().fg(WHITE).bg(bg)),
                Span::styled(format!("  {meta}"), Style::default().fg(GRAY).bg(bg)),
            ])));
        }
    }
    let mut state = ListState::default().with_selected(Some(selected_flat));
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(BORDER))
        .title(Span::styled(
            " ←/→ section · ↑/↓ item · v wide ",
            Style::default().fg(OFF_WHITE),
        ));
    f.render_stateful_widget(List::new(items).block(block), rows[0], &mut state);
    render_bottom_inspector(f, rows[1], app, selected_lane_entry(app).as_ref());
}

fn render_decisions_banner(f: &mut Frame<'_>, area: Rect, decisions: &[DecisionItem]) {
    let first = decisions.first().map(|d| d.title.as_str()).unwrap_or("");
    let line = Line::from(vec![
        Span::styled(
            format!(" ⚠ {} PENDING DECISION(S) ", decisions.len()),
            Style::default()
                .fg(SURFACE_0)
                .bg(YELLOW)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(format!(" {first}  "), Style::default().fg(YELLOW)),
        Span::styled("[press D to review]", Style::default().fg(GRAY)),
    ]);
    f.render_widget(Paragraph::new(line), area);
}

/// `(glyph, primary, wide meta, narrow meta, accent)` for one lane entry.
fn entry_parts(entry: &LaneEntry, cards: &[FlywheelCard]) -> (&'static str, String, String, String, Color) {
    match entry {
        LaneEntry::Card(c) => {
            let tag = if c.track > 0 {
                format!("T{}/{}", c.track, c.priority)
            } else {
                c.priority.clone()
            };
            let owner = if c.owner.is_empty() { "-" } else { c.owner.as_str() };
            let glyph = if c.status == "blocked" { "!" } else { "○" };
            (
                glyph,
                format!("{} {}", c.id, c.title),
                format!("  {tag} · {owner}"),
                owner.to_string(),
                if c.status == "blocked" { RED } else { YELLOW },
            )
        }
        LaneEntry::Worktree(n, card) => {
            let alert = !n.landed && (n.expired || n.state == LeaseState::Claimable);
            let (glyph, col) = if n.landed {
                ("✓", GREEN)
            } else if alert {
                ("!", if n.state == LeaseState::Claimable { RED } else { YELLOW })
            } else {
                match n.state {
                    LeaseState::Active => (live_spinner(), CYAN),
                    LeaseState::Submitted => ("◐", BLUE),
                    LeaseState::Claimable => ("!", RED),
                    LeaseState::Reaped => ("·", GRAY),
                }
            };
            let mut parts: Vec<String> = Vec::new();
            if let Some(c) = card {
                if c.track > 0 {
                    parts.push(format!("T{}", c.track));
                }
            }
            parts.push(n.state.as_str().to_string());
            if let Some(slot) = n.slot.as_deref() {
                parts.push(slot.to_string());
            }
            if let Some(owner) = n.owner.as_deref() {
                parts.push(owner.to_string());
            }
            if let Some(ttl) = format_ttl_remaining(n, now_unix()) {
                parts.push(ttl);
            }
            if let Some(item_id) = n.submitted_item_id.as_deref() {
                parts.push(format!("mq:{item_id}"));
            }
            let owner = n.owner.as_deref().unwrap_or("-");
            let state_word = match n.queue_state.as_deref() {
                Some(q) if n.submitted_item_id.is_some() => q.to_uppercase(),
                _ => n.state.as_str().to_uppercase(),
            };
            let brief = if alert {
                format!("{owner} · expired")
            } else {
                format!("{owner} · {state_word}")
            };
            let primary = match card {
                Some(c) if !c.id.is_empty() => format!("[{}] {}", c.id, n.name),
                _ => n.name.clone(),
            };
            (glyph, primary, format!("  {}", parts.join(" · ")), brief, col)
        }
        LaneEntry::Extra(e) => {
            let (glyph, col) = match e.kind {
                ExtraKind::Parked => ("○", GRAY),
                ExtraKind::Unmanaged if e.dirty > 0 => ("◇", YELLOW),
                ExtraKind::Unmanaged => ("◇", GRAY),
            };
            let mut meta = e.label().to_string();
            if e.dirty > 0 {
                meta = format!("{meta} · {} changed", e.dirty);
            }
            (glyph, e.name.clone(), format!("  {meta}"), e.label().to_string(), col)
        }
        LaneEntry::Item(it) => {
            let (glyph, col) = match it.state {
                ItemState::Testing => (live_spinner(), BLUE),
                ItemState::Queued => ("○", BLUE),
                ItemState::Landed => ("✓", GREEN),
                ItemState::Quarantined(_) => ("✗", RED),
            };
            let label = it
                .title
                .as_deref()
                .filter(|t| !t.is_empty())
                .unwrap_or(&it.slug)
                .to_string();
            let label = match card_for_item(cards, it) {
                Some(c) => format!("[{}] {label}", c.id),
                None => label,
            };
            let sha = &it.sha[..8.min(it.sha.len())];
            let (meta, brief) = match it.verify_secs {
                Some(s) => (format!("  {sha} · {s:.1}s"), format!("{sha} · {s:.0}s")),
                None => (format!("  {sha}"), sha.to_string()),
            };
            (glyph, label, meta, brief, col)
        }
    }
}

fn format_lane_item(entry: &LaneEntry, selected: bool, cards: &[FlywheelCard]) -> ListItem<'static> {
    let (prefix, primary, meta, _, accent) = entry_parts(entry, cards);
    let bg = if selected { SELECTION_BG } else { Color::Reset };
    let line1 = Line::from(vec![
        Span::styled(
            if selected { "▸" } else { " " },
            Style::default().fg(WHITE).bg(bg),
        ),
        Span::styled(
            format!("{prefix} "),
            Style::default().fg(accent).bg(bg).add_modifier(Modifier::BOLD),
        ),
        Span::styled(primary, Style::default().fg(WHITE).bg(bg)),
    ]);
    let line2 = Line::from(Span::styled(meta, Style::default().fg(GRAY).bg(bg)));
    ListItem::new(vec![line1, line2])
}

fn card_lines(c: &FlywheelCard) -> Vec<Line<'static>> {
    let mut out = vec![Line::from(vec![
        Span::styled(" card:       ", Style::default().fg(GRAY)),
        Span::styled(
            if c.track > 0 {
                format!("{} [T{}/{}] ", c.id, c.track, c.priority)
            } else {
                format!("{} ", c.id)
            },
            Style::default().fg(PURPLE),
        ),
        Span::styled(c.title.clone(), Style::default().fg(WHITE)),
    ])];
    if !c.metric.is_empty() {
        out.push(Line::from(vec![
            Span::styled(" metric:     ", Style::default().fg(GRAY)),
            Span::styled(c.metric.clone(), Style::default().fg(YELLOW)),
        ]));
    }
    if !c.acceptance.is_empty() {
        out.push(Line::from(vec![
            Span::styled(" acceptance: ", Style::default().fg(GRAY)),
            Span::styled(c.acceptance.clone(), Style::default().fg(OFF_WHITE)),
        ]));
    }
    out
}

fn render_bottom_inspector(
    f: &mut Frame<'_>,
    area: Rect,
    app: &AppState,
    entry: Option<&LaneEntry>,
) {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(BORDER))
        .title(Span::styled(
            " INSPECTOR (Enter fullscreen diff · ←/→ lane · ↑/↓ item · v classic) ",
            Style::default().fg(OFF_WHITE).add_modifier(Modifier::BOLD),
        ));

    let lines = match entry {
        None => vec![Line::from(Span::styled(
            " No item selected in this lane. Use ← / → to switch lanes.",
            Style::default().fg(GRAY),
        ))],
        Some(LaneEntry::Card(c)) => vec![
            Line::from(vec![
                Span::styled(
                    format!(" {} ", c.id),
                    Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
                ),
                Span::styled(c.title.clone(), Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
            ]),
            Line::from(vec![
                Span::styled(" track/prio: ", Style::default().fg(GRAY)),
                Span::styled(format!("T{} / {}", c.track, c.priority), Style::default().fg(CYAN)),
                Span::styled("   owner: ", Style::default().fg(GRAY)),
                Span::styled(c.owner.clone(), Style::default().fg(WHITE)),
                Span::styled("   metric: ", Style::default().fg(GRAY)),
                Span::styled(c.metric.clone(), Style::default().fg(YELLOW)),
            ]),
            Line::from(vec![
                Span::styled(" repro:      ", Style::default().fg(GRAY)),
                Span::styled(c.repro_cmd.clone(), Style::default().fg(BLUE)),
            ]),
            Line::from(vec![
                Span::styled(" acceptance: ", Style::default().fg(GRAY)),
                Span::styled(c.acceptance.clone(), Style::default().fg(OFF_WHITE)),
            ]),
            Line::from(vec![
                Span::styled(" artifact:   ", Style::default().fg(GRAY)),
                Span::styled(c.artifact_path.clone(), Style::default().fg(GRAY)),
            ]),
        ],
        Some(LaneEntry::Extra(e)) => {
            let (badge, col) = match e.kind {
                ExtraKind::Parked => ("IDLE SLOT", GRAY),
                ExtraKind::Unmanaged if e.dirty > 0 => ("DIRTY", YELLOW),
                ExtraKind::Unmanaged => ("UNMANAGED", PURPLE),
            };
            vec![
                Line::from(vec![
                    Span::styled(
                        format!(" {badge} "),
                        Style::default().fg(SURFACE_0).bg(col).add_modifier(Modifier::BOLD),
                    ),
                    Span::raw(" "),
                    Span::styled(e.name.clone(), Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
                ]),
                Line::from(vec![
                    Span::styled(" path:    ", Style::default().fg(GRAY)),
                    Span::styled(e.path.clone(), Style::default().fg(OFF_WHITE)),
                ]),
                Line::from(vec![
                    Span::styled(" branch:  ", Style::default().fg(GRAY)),
                    Span::styled(e.branch.clone().unwrap_or_else(|| "(detached)".into()), Style::default().fg(PURPLE)),
                    Span::styled("   head: ", Style::default().fg(GRAY)),
                    Span::styled(e.head[..8.min(e.head.len())].to_string(), Style::default().fg(CYAN)),
                ]),
                Line::from(vec![
                    Span::styled(" changes: ", Style::default().fg(GRAY)),
                    Span::styled(
                        if e.dirty == 0 { "clean".to_string() } else { format!("{} uncommitted", e.dirty) },
                        Style::default().fg(if e.dirty == 0 { GREEN } else { YELLOW }),
                    ),
                ]),
            ]
        }
        Some(LaneEntry::Worktree(n, card)) => {
            let (badge, badge_col) = if n.landed {
                ("LANDED", GREEN)
            } else if n.archived {
                ("ARCHIVED", PURPLE)
            } else {
                match n.state {
                    LeaseState::Active if n.expired => ("EXPIRED", YELLOW),
                    LeaseState::Active => ("ACTIVE", CYAN),
                    LeaseState::Submitted => ("SUBMITTED", BLUE),
                    LeaseState::Claimable => ("CLAIMABLE", RED),
                    LeaseState::Reaped => ("REAPED", GRAY),
                }
            };
            let ttl_str = format_ttl_remaining(n, now_unix()).unwrap_or_else(|| "-".into());
            let ttl_col = if ttl_str == "expired" { RED } else { GREEN };
            let mut out = vec![
                Line::from(vec![
                    Span::styled(
                        format!(" {badge} "),
                        Style::default().fg(SURFACE_0).bg(badge_col).add_modifier(Modifier::BOLD),
                    ),
                    Span::raw(" "),
                    Span::styled(n.name.clone(), Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
                    Span::styled(
                        format!("  branch={}  slot={}", n.branch, n.slot.as_deref().unwrap_or("-")),
                        Style::default().fg(GRAY),
                    ),
                ]),
                Line::from(vec![
                    Span::styled(" path:       ", Style::default().fg(GRAY)),
                    Span::styled(n.display_path().to_string(), Style::default().fg(OFF_WHITE)),
                    Span::styled("   owner: ", Style::default().fg(GRAY)),
                    Span::styled(n.owner.clone().unwrap_or_else(|| "-".into()), Style::default().fg(WHITE)),
                    Span::styled("   ttl: ", Style::default().fg(GRAY)),
                    Span::styled(ttl_str, Style::default().fg(ttl_col)),
                ]),
            ];
            if let Some(ref item_id) = n.submitted_item_id {
                let qstate = n.queue_state.as_deref().unwrap_or("queued");
                out.push(Line::from(vec![
                    Span::styled(" mq item:    ", Style::default().fg(GRAY)),
                    Span::styled(item_id.clone(), Style::default().fg(BLUE)),
                    Span::styled(format!(" ({qstate})"), Style::default().fg(OFF_WHITE)),
                ]));
            }
            if let Some(ref fid) = n.failure_id {
                out.push(Line::from(vec![
                    Span::styled(" failure:    ", Style::default().fg(RED)),
                    Span::styled(fid.clone(), Style::default().fg(RED)),
                ]));
            }
            if let Some(dirty) = app.lease_dirty.get(&n.name) {
                out.push(Line::from(vec![
                    Span::styled(" changes:    ", Style::default().fg(GRAY)),
                    Span::styled(
                        if *dirty == 0 { "clean".to_string() } else { format!("{dirty} uncommitted") },
                        Style::default().fg(if *dirty == 0 { GREEN } else { YELLOW }),
                    ),
                ]));
            }
            if let Some(c) = card {
                out.extend(card_lines(c));
            }
            if n.meta.activity_log.is_some() {
                let now_line = match &app.activity {
                    Some((name, a)) if name == &n.name => a.now.as_ref().map(|e| {
                        let age = e.ts.map(|t| format!(" ({})", crate::tui::activity::age_label(now_unix().saturating_sub(t))));
                        format!("{}{}", e.text, age.unwrap_or_default())
                    }),
                    _ => None,
                };
                out.push(Line::from(vec![
                    Span::styled(" now:        ", Style::default().fg(GRAY)),
                    Span::styled(
                        now_line.unwrap_or_else(|| "(no activity yet)".into()),
                        Style::default().fg(CYAN),
                    ),
                    Span::styled("   [Enter] live activity", Style::default().fg(GRAY)),
                ]));
            }
            out
        }
        Some(LaneEntry::Item(it)) if it.state == ItemState::Testing && app.bep.is_some() => {
            let bep = app.bep.as_ref().unwrap();
            let title = app
                .title_cache
                .clone()
                .or_else(|| it.title.clone())
                .unwrap_or_else(|| it.slug.clone());
            let inner = block.inner(area);
            f.render_widget(block, area);
            if inner.height < 2 {
                return;
            }
            let spin = live_spinner();
            let rows = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Length(1), Constraint::Length(1), Constraint::Min(1)])
                .split(inner);
            let batch_info = app.queue.active_batch.as_ref().map(|ab| {
                if ab.items.len() > 1 {
                    format!("  [batch #{} · {} together]", ab.batch_number, ab.items.len())
                } else {
                    format!("  [batch #{}]", ab.batch_number)
                }
            }).unwrap_or_default();
            let hdr = Line::from(vec![
                Span::styled(
                    format!(" {spin} {} ", it.id),
                    Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
                ),
                Span::styled(title, Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
                Span::styled(batch_info, Style::default().fg(BLUE).add_modifier(Modifier::BOLD)),
                Span::styled("   [Enter] full BEP · [o] pop-out", Style::default().fg(GRAY)),
            ]);
            f.render_widget(Paragraph::new(hdr), rows[0]);
            let gauge = Gauge::default()
                .gauge_style(
                    Style::default()
                        .fg(if bep.failed > 0 { RED } else { GREEN })
                        .bg(SURFACE_0),
                )
                .ratio(bep.progress_ratio())
                .label(format!(
                    "{spin} {} · {}/{} targets · {} pass · {} fail · {} cached",
                    bep.phase, bep.accounted(), bep.targets_total, bep.passed, bep.failed, bep.cached
                ));
            f.render_widget(gauge, rows[1]);
            let mut body: Vec<Line<'static>> = Vec::new();
            if !bep.errors.is_empty() {
                body.push(Line::from(Span::styled(
                    " ERRORS",
                    Style::default().fg(RED).add_modifier(Modifier::BOLD),
                )));
                for err in &bep.errors {
                    body.push(Line::from(Span::styled(format!("   ✗ {err}"), Style::default().fg(RED))));
                }
            }
            body.push(Line::from(Span::styled(
                " RECENT TESTS",
                Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
            )));
            if bep.tests.is_empty() {
                body.push(Line::from(Span::styled(
                    "   (waiting for test results…)",
                    Style::default().fg(GRAY),
                )));
            } else {
                for t in bep.tests.iter().rev() {
                    let (sym, col) = if t.passed { ("✓", GREEN) } else { ("✗", RED) };
                    let dur = t.duration_s.map(|s| format!(" ({s:.1}s)")).unwrap_or_default();
                    let cache = if t.cached { " [cached]" } else { "" };
                    body.push(Line::from(vec![
                        Span::styled(
                            format!("   {sym} "),
                            Style::default().fg(col).add_modifier(Modifier::BOLD),
                        ),
                        Span::styled(t.label.clone(), Style::default().fg(WHITE)),
                        Span::styled(format!("{dur}{cache}"), Style::default().fg(GRAY)),
                    ]));
                }
            }
            f.render_widget(Paragraph::new(body).wrap(Wrap { trim: false }), rows[2]);
            return;
        }
        Some(LaneEntry::Item(it)) => {
            let title = app
                .title_cache
                .clone()
                .or_else(|| it.title.clone())
                .unwrap_or_else(|| it.slug.clone());
            let mut out = vec![
                Line::from(vec![
                    Span::styled(
                        format!(" {} ", it.id),
                        Style::default().fg(BLUE).add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(title, Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
                ]),
                Line::from(vec![
                    Span::styled(" branch: ", Style::default().fg(GRAY)),
                    Span::styled(it.branch.clone(), Style::default().fg(OFF_WHITE)),
                    Span::styled("   sha: ", Style::default().fg(GRAY)),
                    Span::styled(it.sha[..8.min(it.sha.len())].to_string(), Style::default().fg(CYAN)),
                    Span::styled("   verify: ", Style::default().fg(GRAY)),
                    Span::styled(
                        it.verify_secs
                            .map(|s| format!("{s:.2}s"))
                            .unwrap_or_else(|| "-".into()),
                        Style::default().fg(GREEN),
                    ),
                ]),
            ];
            if it.state == ItemState::Testing {
                if let Some(ref status_line) = app.live_verify.status_line {
                    let targets_suffix = app
                        .live_verify
                        .target_count
                        .map(|n| format!(" ({n} targets)"))
                        .unwrap_or_default();
                    out.push(Line::from(vec![
                        Span::styled(" live:   ", Style::default().fg(CYAN)),
                        Span::styled(
                            format!("{status_line}{targets_suffix}"),
                            Style::default().fg(WHITE),
                        ),
                    ]));
                }
            }
            if let Some(fail) = &it.failure_summary {
                out.push(Line::from(vec![
                    Span::styled(" failure: ", Style::default().fg(RED)),
                    Span::styled(fail.clone(), Style::default().fg(RED)),
                ]));
            }
            if matches!(it.state, ItemState::Testing) || it.state.is_active_failure() {
                if let Some(ref bep) = app.bep {
                    out.push(Line::from(vec![
                        Span::styled(" live:    ", Style::default().fg(GRAY)),
                        Span::styled(bep.summary_line(), Style::default().fg(CYAN)),
                        Span::styled("   [Enter] full BEP · [o] pop-out", Style::default().fg(GRAY)),
                    ]));
                    for err in bep.errors.iter().take(3) {
                        out.push(Line::from(Span::styled(
                            format!("   ✗ {err}"),
                            Style::default().fg(RED),
                        )));
                    }
                    if bep.tests.is_empty() {
                        out.push(Line::from(Span::styled(
                            "   (waiting for live BEP test results…)",
                            Style::default().fg(GRAY),
                        )));
                    } else {
                        for t in bep.tests.iter().rev().take(6) {
                            let (sym, col) = if t.passed { ("✓", GREEN) } else { ("✗", RED) };
                            let dur = t.duration_s.map(|s| format!(" ({s:.1}s)")).unwrap_or_default();
                            let cache = if t.cached { " [cached]" } else { "" };
                            out.push(Line::from(vec![
                                Span::styled(
                                    format!("   {sym} "),
                                    Style::default().fg(col).add_modifier(Modifier::BOLD),
                                ),
                                Span::styled(t.label.clone(), Style::default().fg(WHITE)),
                                Span::styled(format!("{dur}{cache}"), Style::default().fg(GRAY)),
                            ]));
                        }
                    }
                }
            }
            if let Some(c) = card_for_item(&app.flywheel.cards, it) {
                out.extend(card_lines(c));
            }
            for diff_line in app.diff_cache.lines().take(6) {
                let col = if diff_line.starts_with('+') {
                    GREEN
                } else if diff_line.starts_with('-') {
                    RED
                } else {
                    GRAY
                };
                out.push(Line::from(Span::styled(
                    format!(" {diff_line}"),
                    Style::default().fg(col),
                )));
            }
            out
        }
    };

    f.render_widget(Paragraph::new(lines).block(block).wrap(Wrap { trim: false }), area);
}

/// Full drill-in: GOAL (card/goal/acceptance + worktree facts), NOW, PROGRESS.
pub fn activity_overlay_lines(app: &AppState) -> Vec<Line<'static>> {
    let hdr = |t: &str, c: Color| {
        Line::from(Span::styled(format!(" {t}"), Style::default().fg(c).add_modifier(Modifier::BOLD)))
    };
    let kv = |k: &str, v: String, c: Color| {
        Line::from(vec![
            Span::styled(format!("   {k:<11}"), Style::default().fg(GRAY)),
            Span::styled(v, Style::default().fg(c)),
        ])
    };
    let Some(SelectableRow::Stack(n)) = app.current_row() else {
        return vec![Line::from(Span::styled(" Select a worktree with an activity log.", Style::default().fg(GRAY)))];
    };
    let card = effective_card(&app.flywheel.cards, &n);
    let mut out = vec![hdr("GOAL", YELLOW)];
    let tag = card.as_ref().map(|c| c.id.clone()).filter(|i| !i.is_empty());
    let goal = card.as_ref().map(|c| c.title.clone()).unwrap_or_default();
    out.push(Line::from(vec![
        Span::styled(
            format!("   {}", tag.map(|t| format!("[{t}] ")).unwrap_or_default()),
            Style::default().fg(PURPLE),
        ),
        Span::styled(if goal.is_empty() { n.name.clone() } else { goal }, Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
    ]));
    if let Some(a) = card.as_ref().map(|c| c.acceptance.clone()).filter(|a| !a.is_empty()) {
        out.push(kv("acceptance", a, OFF_WHITE));
    }
    out.push(kv("worktree", n.name.clone(), WHITE));
    out.push(kv(
        "branch",
        format!("{}  slot={}", n.branch, n.slot.as_deref().unwrap_or("-")),
        OFF_WHITE,
    ));
    out.push(kv("owner", n.owner.clone().unwrap_or_else(|| "-".into()), WHITE));
    out.push(kv(
        "ttl",
        format_ttl_remaining(&n, now_unix()).unwrap_or_else(|| "-".into()),
        GREEN,
    ));
    if let Some(d) = app.lease_dirty.get(&n.name) {
        out.push(kv(
            "changes",
            if *d == 0 { "clean".into() } else { format!("{d} uncommitted") },
            if *d == 0 { GREEN } else { YELLOW },
        ));
    }
    if let Some(id) = &n.submitted_item_id {
        out.push(kv("mq", format!("{id} ({})", n.queue_state.as_deref().unwrap_or("queued")), BLUE));
    }
    out.push(Line::from(""));
    match &app.activity {
        Some((name, a)) if name == &n.name => {
            out.push(hdr("NOW", CYAN));
            match &a.now {
                Some(e) => {
                    let age = e.ts.map(|t| crate::tui::activity::age_label(now_unix().saturating_sub(t)));
                    out.push(Line::from(vec![
                        Span::styled(format!("   {} ", e.kind), Style::default().fg(GRAY)),
                        Span::styled(e.text.clone(), Style::default().fg(WHITE)),
                    ]));
                    if let Some(age) = age {
                        out.push(kv("updated", age, GRAY));
                    }
                }
                None => out.push(kv("", "(no events yet)".into(), GRAY)),
            }
            out.push(Line::from(""));
            out.push(hdr("PROGRESS", GREEN));
            if a.progress.is_empty() {
                out.push(kv("", "(none yet)".into(), GRAY));
            }
            for e in &a.progress {
                let (g, c) = match e.kind.as_str() {
                    "blocked" => ("!", RED),
                    "done" => ("✓", GREEN),
                    _ => ("•", OFF_WHITE),
                };
                out.push(Line::from(vec![
                    Span::styled(format!("   {g} "), Style::default().fg(c)),
                    Span::styled(e.text.clone(), Style::default().fg(OFF_WHITE)),
                ]));
            }
            out.push(Line::from(""));
            out.push(kv("source", format!("{} · {}", a.format, n.meta.activity_log.clone().unwrap_or_default()), GRAY));
        }
        _ => {
            out.push(hdr("NOW", CYAN));
            out.push(kv(
                "",
                format!("(no activity read yet from {})", n.meta.activity_log.clone().unwrap_or_default()),
                GRAY,
            ));
        }
    }
    out
}

pub fn render_decisions_overlay(f: &mut Frame<'_>, app: &AppState) {
    let area = centered_rect(82, 70, f.area());
    f.render_widget(Clear, area);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(YELLOW))
        .title(Span::styled(
            " HUMAN DECISIONS (local/flywheel/decisions.md · Esc close) ",
            Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
        ));

    let mut lines = Vec::new();
    if app.flywheel.decisions.is_empty() {
        lines.push(Line::from(Span::styled(
            " ✓ No pending human decisions.",
            Style::default().fg(GREEN),
        )));
    } else {
        for (i, d) in app.flywheel.decisions.iter().enumerate() {
            lines.push(Line::from(vec![
                Span::styled(
                    format!(" [{}] ", i + 1),
                    Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
                ),
                Span::styled(d.title.clone(), Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
            ]));
            if !d.context.is_empty() {
                lines.push(Line::from(Span::styled(
                    format!("     Context: {}", d.context),
                    Style::default().fg(OFF_WHITE),
                )));
            }
            if !d.options.is_empty() {
                lines.push(Line::from(Span::styled(
                    format!("     Options: {}", d.options),
                    Style::default().fg(CYAN),
                )));
            }
            lines.push(Line::from(""));
        }
    }
    f.render_widget(Paragraph::new(lines).block(block).wrap(Wrap { trim: false }), area);
}

fn centered_rect(pct_x: u16, pct_y: u16, r: Rect) -> Rect {
    let vert = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage((100 - pct_y) / 2),
            Constraint::Percentage(pct_y),
            Constraint::Percentage((100 - pct_y) / 2),
        ])
        .split(r);
    Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage((100 - pct_x) / 2),
            Constraint::Percentage(pct_x),
            Constraint::Percentage((100 - pct_x) / 2),
        ])
        .split(vert[1])[1]
}
