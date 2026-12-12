//! Queue-first view. The list, inspector and commands share one selection, even
//! when a refresh moves the selected submission into a different section.
mod flow;
use super::swimlanes::{build_lanes, LaneEntry};
use super::{format_ttl_remaining, AppState, LeaseState};
use crate::core::state::ItemState;
use crate::engine::metrics::now_unix;
use ratatui::style::Stylize;
use ratatui::{
    layout::{Constraint, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Paragraph, Wrap},
    Frame,
};

use super::theme::*;
use ratatui::widgets::{Borders, Gauge};

fn panel(title: impl Into<Line<'static>>, border: Color) -> Block<'static> {
    Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(border))
        .title(title)
}

const TABS: [&str; 5] = ["Dashboard", "Queue", "Worktrees", "Recent", "Backlog"];

#[derive(Default)]
pub(super) struct Overview {
    pub tab: usize,
    pub index: usize,
    pub help: bool,
    pub expanded: bool,
    pub read_only: bool,
    movement: Option<(std::time::Instant, Line<'static>)>,
    pub blocked: Vec<(String, String)>,
    rows: Vec<(usize, LaneEntry)>,
    counts: [usize; 5],
}

fn identity(e: &LaneEntry) -> (u8, &str) {
    match e {
        LaneEntry::Item(i) => (0, &i.id),
        LaneEntry::Worktree(n, _) => (1, &n.name),
        LaneEntry::Extra(e) => (2, &e.path),
        LaneEntry::Card(c) => (3, &c.id),
    }
}

impl Overview {
    pub fn current(&self) -> Option<&LaneEntry> {
        self.rows.get(self.index).map(|(_, e)| e)
    }

    pub fn jump_to_batch(&mut self) -> bool {
        for state in [ItemState::Testing, ItemState::Landed] {
            if let Some(i) = self
                .rows
                .iter()
                .position(|(_, e)| matches!(e,LaneEntry::Item(it) if it.state==state))
            {
                self.index = i;
                return true;
            }
        }
        false
    }

    pub fn step(&mut self, delta: isize) {
        self.index = self
            .index
            .saturating_add_signed(delta)
            .min(self.rows.len().saturating_sub(1));
    }

    pub fn rebuild(app: &mut AppState, reset: bool) {
        let [open, trees, running, landed] = build_lanes(app);
        let (mut queue, cards): (Vec<_>, _) = open
            .into_iter()
            .partition(|e| matches!(e, LaneEntry::Item(_)));
        queue.extend(running);
        let ui = &mut app.overview;
        let mut rows = vec![];
        for (group, entries) in [(1, queue), (2, trees), (3, landed), (4, cards)] {
            ui.counts[group] = entries.len();
            if (ui.tab == 0 && group == 4 && app.search_query.is_empty())
                || (ui.tab != 0 && ui.tab != group)
            {
                continue;
            }
            for entry in entries {
                // Keep idle slots and duplicate submitted leases in Worktrees only.
                if ui.tab == 0 {
                    match &entry {
                        LaneEntry::Extra(e) if e.dirty == 0 => continue,
                        LaneEntry::Worktree(n, _)
                            if n.landed
                                || n.state == LeaseState::Reaped
                                || n.submitted_item_id.as_ref().is_some_and(|id| {
                                    rows.iter().any(
                                        |(_, e)| matches!(e, LaneEntry::Item(i) if &i.id == id),
                                    )
                                }) =>
                        {
                            continue
                        }
                        _ => {}
                    }
                }
                rows.push((group, entry));
            }
        }
        if reset {
            ui.movement = None;
        } else if ui.tab == 0 && app.search_query.is_empty() {
            ui.record_move(&rows);
        }
        ui.index = if reset {
            0
        } else {
            ui.current()
                .and_then(|old| {
                    rows.iter()
                        .position(|(_, e)| identity(e) == identity(old))
                        .or_else(|| {
                            let LaneEntry::Worktree(n, _) = old else {
                                return None;
                            };
                            rows.iter().position(|(_, e)| {
                                matches!(e,LaneEntry::Item(i)
                            if i.lease_id.as_ref()==Some(&n.name) && i.branch==n.branch)
                            })
                        })
                })
                .unwrap_or(ui.index.min(rows.len().saturating_sub(1)))
        };
        if rows.is_empty() {
            ui.expanded = false;
        }
        ui.rows = rows;
    }

    fn blocker(&self, id: &str) -> Option<&str> {
        self.blocked
            .iter()
            .find(|(item, _)| item == id)
            .map(|(_, ancestor)| ancestor.as_str())
    }
}

fn span(s: impl Into<String>, color: Color) -> Span<'static> {
    Span::styled(s.into(), Style::default().fg(color))
}

fn bold(s: impl Into<String>, color: Color) -> Span<'static> {
    span(s, color).patch_style(Style::default().add_modifier(Modifier::BOLD))
}

fn fit(text: &str, width: usize) -> String {
    let size = Span::raw(text).width();
    if size <= width {
        return format!("{text}{}", " ".repeat(width - size));
    }
    let mut out = String::new();
    let mut remaining = width.saturating_sub(1);
    for c in text.chars() {
        let w = Span::raw(&*c.encode_utf8(&mut [0; 4])).width();
        if w > remaining {
            break;
        }
        out.push(c);
        remaining -= w;
    }
    if width > 0 {
        out.push('…');
    }
    out.push_str(&" ".repeat(remaining));
    out
}

fn duration(seconds: u64) -> String {
    match seconds {
        0..=59 => format!("{seconds}s"),
        60..=3599 => format!("{}m {:02}s", seconds / 60, seconds % 60),
        3600..=86399 => format!("{}h {:02}m", seconds / 3600, seconds / 60 % 60),
        _ => format!("{}d", seconds / 86400),
    }
}

fn short(s: &str) -> &str {
    s.get(..8).unwrap_or(s)
}

fn bar(f: &mut Frame<'_>, area: Rect, line: Line<'_>) {
    f.render_widget(Paragraph::new(line), area);
}

fn header(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let q = &app.queue;
    let ui = &app.overview;
    let now = now_unix();
    let width = area.width as usize;
    let [top, tabs, pulse] = Layout::vertical([Constraint::Length(1); 3]).areas(area);
    let failures = q
        .items
        .iter()
        .filter(|i| i.state.is_active_failure())
        .count();
    let (status, color) = if q.paused {
        ("Paused", YELLOW)
    } else if q.active_batch.is_some() || q.items.iter().any(|i| i.state == ItemState::Testing) {
        ("Verifying", BLUE)
    } else if failures > 0 {
        ("Quarantine", RED)
    } else if q.items.iter().any(|i| i.state == ItemState::Queued) {
        ("Queued", YELLOW)
    } else {
        ("Idle", GREEN)
    };
    let mut right = vec![];
    if ui.read_only && width >= 60 {
        right.push(span("read only    ", OFF_WHITE));
    }
    if failures > 0 {
        right.push(bold(format!("{failures} failed   "), RED));
    }
    if !app.flywheel.decisions.is_empty() && width >= 75 {
        right.push(span(
            format!("D {} decisions   ", app.flywheel.decisions.len()),
            YELLOW,
        ));
    }
    let symbol = if status == "Idle" { "○" } else { "●" };
    right.push(bold(format!("{symbol} {} ", status.to_uppercase()), color));
    let room = width.saturating_sub(10 + right.iter().map(Span::width).sum::<usize>());
    let name = fit(&q.repo_name, room.min(Span::raw(&q.repo_name).width()));
    let branch = format!(" ({} @ {})", q.target_branch, short(&q.target_sha));
    let mut title = vec![
        bold(" git-mq ", BLUE),
        span("· ", GRAY),
        bold(name.clone(), WHITE),
        span(
            fit(&branch, room.saturating_sub(Span::raw(name).width())),
            GRAY,
        ),
    ];
    title.extend(right);
    bar(f, top, Line::from(title));

    let mut nav = vec![];
    for (i, label) in TABS.iter().enumerate() {
        let count = if i == 0 || width < 76 || (ui.tab == 0 && i != 4) {
            String::new()
        } else {
            format!(" {}", ui.counts[i])
        };
        let label = if width < 58 {
            ["All", "Q", "WT", "Done", "Plan"][i]
        } else {
            label
        };
        let t = format!(" {} {label}{count} ", i + 1);
        nav.push(if i == ui.tab {
            bold(t, SURFACE_0).bg(BLUE)
        } else {
            span(t, OFF_WHITE)
        });
    }
    f.render_widget(Paragraph::new(Line::from(nav)), tabs);
    if let Some((_, line)) = ui
        .movement
        .as_ref()
        .filter(|(start, _)| start.elapsed().as_secs() < 20)
    {
        bar(f, pulse, line.clone());
        return;
    }
    let mut info = vec![span("  ", OFF_WHITE)];
    {
        let mut bins = [0u32; 12];
        for it in q.items.iter().filter(|i| i.state == ItemState::Landed) {
            if let Some(time) = it.finished_at {
                if let Some(bin) = bins
                    .iter_mut()
                    .rev()
                    .nth((now.saturating_sub(time) / 300) as usize)
                {
                    *bin += 1;
                }
            }
        }
        let peak = bins.iter().max().copied().unwrap_or(0).max(1);
        let chart: String = bins
            .iter()
            .map(|n| {
                ['·', '▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'][(*n * 8).div_ceil(peak) as usize]
            })
            .collect();
        info.push(bold(chart, GREEN));
        info.push(span(
            format!("  {} landed in 1h", bins.iter().sum::<u32>()),
            WHITE,
        ));
        let stats = q.compute_stats();
        if stats.verify_latency.count > 0 {
            info.push(span(
                format!(
                    "    Verify   p50 {}   p95 {}",
                    duration(stats.verify_latency.p50_secs.round() as u64),
                    duration(stats.verify_latency.p95_secs.round() as u64)
                ),
                OFF_WHITE,
            ));
        }
    }
    bar(f, pulse, Line::from(info));
}

struct Row<'a> {
    state: &'a str,
    color: Color,
    title: &'a str,
    owner: &'a str,
    time: String,
}

fn describe<'a>(app: &'a AppState, entry: &'a LaneEntry, now: u64) -> Row<'a> {
    match entry {
        LaneEntry::Item(i) => {
            let (state, color) = match i.state {
                ItemState::Testing => ("Verifying", BLUE),
                ItemState::Queued if app.overview.blocker(&i.id).is_some() => ("Blocked", YELLOW),
                ItemState::Queued => ("Queued", PURPLE),
                ItemState::Landed => ("Landed", GREEN),
                ItemState::Quarantined(_) => ("Failed", RED),
            };
            Row {
                state,
                color,
                title: i
                    .title
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&i.branch),
                owner: i
                    .owner
                    .as_deref()
                    .or(i.submitted_by.as_deref())
                    .unwrap_or(""),
                time: duration(now.saturating_sub(i.finished_at.unwrap_or(i.submitted_at))),
            }
        }
        LaneEntry::Worktree(n, card) => {
            let ttl = format_ttl_remaining(n, now).unwrap_or_default();
            let (state, color) = if n.state == LeaseState::Claimable {
                ("Claimable", YELLOW)
            } else if ttl == "expired" {
                ("Expired", RED)
            } else if n.state == LeaseState::Active {
                ("Active", CYAN)
            } else {
                (n.state.as_str(), OFF_WHITE)
            };
            Row {
                state,
                color,
                title: card
                    .as_ref()
                    .map(|c| c.title.as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&n.name),
                owner: n.owner.as_deref().unwrap_or(""),
                time: ttl,
            }
        }
        LaneEntry::Extra(e) => Row {
            state: e.label(),
            color: OFF_WHITE,
            title: &e.name,
            owner: "",
            time: String::new(),
        },
        LaneEntry::Card(c) => Row {
            state: &c.status,
            color: PURPLE,
            title: &c.title,
            owner: &c.owner,
            time: c.id.clone(),
        },
    }
}

fn list(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let ui = &app.overview;
    let area = if area.height >= 5 {
        let title = if !app.search_query.is_empty() {
            "FILTER"
        } else {
            TABS[ui.tab]
        };
        let block = panel(bold(format!(" {} ", title.to_uppercase()), CYAN), BORDER);
        let inner = block.inner(area);
        f.render_widget(block, area);
        inner
    } else {
        area
    };
    let w = area.width as usize;
    let h = area.height as usize;
    if h == 0 {
        return;
    }
    if ui.rows.is_empty() {
        let msg = if !app.search_query.is_empty() {
            "No matches. Esc clears the filter."
        } else {
            [
                "Nothing in flight. Submit a branch with git mq submit.",
                "No queued, verifying or failed items.",
                "No other worktrees.",
                "No landings yet.",
                "No open backlog cards.",
            ][ui.tab]
        };
        f.render_widget(
            Paragraph::new(msg)
                .fg(OFF_WHITE)
                .wrap(Wrap { trim: true })
                .centered(),
            area.inner(ratatui::layout::Margin::new(1, 1)),
        );
        return;
    }
    let now = now_unix();
    let mut lines = vec![];
    let mut active = 0;
    let mut previous = 0;
    for (index, (group, entry)) in ui.rows.iter().enumerate() {
        if *group != previous {
            previous = *group;
            let tail = ["", "AGE", "TTL", "AGO", "ID"][*group];
            let title = ["", "QUEUE", "WORKTREES", "RECENTLY LANDED", "BACKLOG"][*group];
            let owner = if w >= 64 { "OWNER             " } else { "" };
            let label = format!("{owner}{tail:>5}  ");
            lines.push(Line::from(vec![
                bold(
                    fit(&format!("  {title}"), w.saturating_sub(label.len())),
                    OFF_WHITE,
                ),
                span(label, OFF_WHITE),
            ]));
        }
        let row = describe(app, entry, now);
        let selected = index == ui.index;
        if selected {
            active = lines.len();
        }
        let owner = if w >= 64 {
            fit(row.owner, 15)
        } else {
            String::new()
        };
        let cols = w.saturating_sub(24 + Span::raw(&owner).width());
        let mut line = Line::from(vec![
            bold(if selected { "▸ " } else { "  " }, WHITE),
            span(
                fit(
                    match entry {
                        LaneEntry::Item(i) if i.state == ItemState::Landed => short(&i.sha),
                        _ => row.state,
                    },
                    10,
                ),
                row.color,
            ),
            span(fit(row.title, cols), WHITE),
            span(format!("  {owner}"), OFF_WHITE),
            span(
                format!("{:>8}  ", row.time),
                if selected { WHITE } else { OFF_WHITE },
            ),
        ]);
        if selected {
            line = line.bg(SELECTION_BG).add_modifier(Modifier::BOLD);
        }
        lines.push(line);
    }
    let start = if active < h {
        0
    } else {
        (active - h / 2).min(lines.len().saturating_sub(h))
    };
    f.render_widget(
        Paragraph::new(lines.into_iter().skip(start).take(h).collect::<Vec<_>>()),
        area,
    );
}

fn detail(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let ui = &app.overview;
    let Some(entry) = ui.current() else {
        return;
    };
    let row = describe(app, entry, now_unix());
    let owner = if row.owner.is_empty() {
        String::new()
    } else {
        format!(" · {}", row.owner)
    };
    let block = panel(
        Line::from(vec![
            bold(" INSPECTOR ", OFF_WHITE),
            span(
                format!("{}  ·  {} / {} ", owner, ui.index + 1, ui.rows.len()),
                GRAY,
            ),
        ]),
        BORDER,
    );
    let inner = block.inner(area);
    f.render_widget(block, area);
    let mut lines = vec![Line::from(vec![
        bold(format!(" {} ", row.state.to_uppercase()), SURFACE_0).bg(row.color),
        bold(format!(" {}", row.title), WHITE),
    ])];
    let mut field = |label: &str, text: &str| {
        if !text.is_empty() {
            lines.push(Line::from(vec![
                span(format!("{label:<9}"), OFF_WHITE),
                span(text, WHITE),
            ]));
        }
    };
    match entry {
        LaneEntry::Item(i) => {
            if (app.overview.tab != 0 || !app.search_query.is_empty() || app.overview.expanded)
                && app.selected_batch.is_some()
            {
                let summary = app
                    .bep
                    .as_ref()
                    .map(|b| b.summary_line())
                    .unwrap_or_else(|| "No BEP recorded".into());
                field("Batch", &format!("#{} · {summary}", app.batch_number()));
            }
            if let Some(msg) = &i.failure_summary {
                field("Failure", msg);
            }
            if let Some(id) = ui.blocker(&i.id) {
                field("Waiting", id);
            }
            if let ItemState::Quarantined(reason) = i.state {
                field("Reason", &reason.to_string());
            }
            let mut commit = short(&i.sha).to_string();
            if let Some(sha) = &i.landed_sha {
                commit.push_str(&format!("  →  {}", short(sha)));
            }
            if let Some(v) = i.verify_secs {
                commit.push_str(&format!(
                    "   ·   verified in {}",
                    duration(v.round() as u64)
                ));
            }
            field("Commit", &commit);
            if i.state == ItemState::Testing {
                if let Some(s) = &app.live_verify.status_line {
                    field("Live", s);
                }
            }
            if let Some(impact) = &i.impact {
                let scope = match impact.mode {
                    crate::core::impact::ImpactMode::Barrier => "Full verification".into(),
                    _ => format!(
                        "{} targets of {} affected",
                        impact.verify_count, impact.affected_count
                    ),
                };
                field("Scope", &scope);
            }
            if !i.state.is_terminal() {
                field("Priority", &i.priority.to_string());
            }
            field("Branch", &i.branch);
            field("After", &i.after.join(", "));
            field("Item", &i.id);
            if let Some(cmd) = &i.repro_cmd {
                field("Repro", cmd);
            }
            field("Message", app.body_cache.trim());
        }
        LaneEntry::Worktree(n, card) => {
            if n.state == LeaseState::Claimable {
                field("Recovery", "Available to claim with git mq claim");
            }
            if let Some((_, a)) = app.activity.as_ref().filter(|(name, _)| name == &n.name) {
                if let Some(e) = &a.now {
                    field("Now", &e.text);
                }
            }
            let changes = app
                .lease_dirty
                .get(&n.name)
                .map(|n| format!("{n} uncommitted"))
                .unwrap_or_else(|| "unknown changes".into());
            field(
                "Lease",
                &format!(
                    "{}   {changes}   {}",
                    n.slot.as_deref().unwrap_or(""),
                    row.time
                ),
            );
            field("Branch", &n.branch);
            if let Some(c) = card {
                field("Goal", &c.acceptance);
                field("Repro", &c.repro_cmd);
            }
            field("After", &n.deps.join(", "));
            field("Tip", app.title_cache.as_deref().unwrap_or(""));
            field("Folder", n.display_path());
        }
        LaneEntry::Extra(e) => {
            field("Head", short(&e.head));
            field("Branch", e.branch.as_deref().unwrap_or(""));
            field("Changes", &format!("{} uncommitted", e.dirty));
            field("Folder", &e.path);
        }
        LaneEntry::Card(c) => {
            field("Card", &c.id);
            field("Goal", &c.acceptance);
            field("Metric", &c.metric);
            field("Repro", &c.repro_cmd);
            field("Artifact", &c.artifact_path);
        }
    }
    f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
}

fn footer(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let ui = &app.overview;
    let action = match ui.current() {
        Some(LaneEntry::Item(i)) if i.state.is_active_failure() => "failure",
        Some(LaneEntry::Item(i)) if i.state == ItemState::Testing => "live",
        Some(LaneEntry::Worktree(n, _)) if n.meta.activity_log.is_some() => "activity",
        Some(LaneEntry::Item(_) | LaneEntry::Worktree(..)) => "diff",
        _ => "details",
    };
    let line = if app.overlay != super::OverlayMode::None {
        Line::from(vec![
            bold("  Esc ", GREEN),
            span("back   ", WHITE),
            bold("Tab ", GREEN),
            span("next   ", WHITE),
            bold("o ", GREEN),
            span("Rex   ", WHITE),
            span(&app.status_msg, YELLOW),
        ])
    } else if app.search_mode {
        Line::from(vec![
            bold(" SEARCH ", SURFACE_0).bg(YELLOW),
            span(&app.search_query, WHITE),
            bold("▏", GREEN),
            span("   Enter keep   Esc clear", OFF_WHITE),
        ])
    } else if !app.status_msg.is_empty() {
        Line::from(bold(format!("  {}", app.status_msg), YELLOW))
    } else if ui.help || ui.expanded {
        Line::from(bold("  Esc  back", GREEN))
    } else {
        let mut hints = vec![bold(" NORMAL ", SURFACE_0).bg(BLUE)];
        if !app.search_query.is_empty() {
            hints.push(span(
                format!(" /{}   Esc clear   ", app.search_query),
                YELLOW,
            ));
        }
        for (k, v) in [
            ("↔", "stage"),
            ("↑↓", "move"),
            ("Enter", action),
            ("B", "BEP"),
            ("t", "trace"),
            ("L", "log"),
            ("/", "filter"),
            ("?", "keys"),
            ("q", "quit"),
            ("i", "info"),
            ("v", "view"),
            ("o", "Rex"),
        ] {
            if k == "↔" && (ui.tab != 0 || !app.search_query.is_empty()) {
                continue;
            }
            if k == "Enter" && ui.current().is_none() {
                continue;
            }
            if hints.iter().map(Span::width).sum::<usize>() + Span::raw(k).width() + v.len() + 3
                > area.width as usize
            {
                break;
            }
            hints.extend([span(format!(" {k} "), OFF_WHITE), span(v, GRAY)]);
        }
        Line::from(hints)
    };
    bar(f, area, line);
}

pub(super) fn render(f: &mut Frame<'_>, app: &AppState) {
    let area = f.area();

    if area.width < 36 || area.height < 8 {
        f.render_widget(
            Paragraph::new("Resize to 36×8 or larger · q quit")
                .fg(WHITE)
                .wrap(Wrap { trim: true }),
            area,
        );
        return;
    }
    let [head, body, foot] = Layout::vertical([
        Constraint::Length(3),
        Constraint::Fill(1),
        Constraint::Length(1),
    ])
    .areas(area);
    header(f, head, app);
    footer(f, foot, app);
    if app.overview.expanded {
        detail(f, body, app);
    } else if app.overview.help {
        let mut lines = vec![
            Line::from(bold("Keyboard shortcuts", GREEN)),
            Line::default(),
        ];
        for (keys, desc) in [
            ("1–5", "Choose section"),
            ("← →", "Jump between stages"),
            ("g", "Live or latest submission"),
            ("B  t", "Batch BEP or timeline"),
            ("PgUp PgDn", "Scroll BEP results"),
            ("↑ ↓  j k", "Move selection"),
            ("Home End", "First or last"),
            ("/  Esc", "Filter or clear"),
            ("Enter", "Inspect selection"),
            ("i", "Expand details"),
            ("Tab", "Cycle open inspector"),
            ("L  b", "Log or bisect tree"),
            ("f  D", "Failure or decisions"),
            ("y  Y", "Copy command or folder"),
            ("o  O", "Rex or trace viewer"),
            ("v", "Switch layout"),
            ("q", "Quit"),
        ] {
            lines.push(Line::from(vec![
                bold(format!("{keys:<12}"), BLUE),
                span(desc, WHITE),
            ]));
        }
        if !app.overview.read_only {
            lines.push(Line::from(span(
                "p pause/resume   d drain   P priority",
                YELLOW,
            )));
            lines.push(Line::from(span("r retry   x cancel", YELLOW)));
        }
        f.render_widget(
            Paragraph::new(lines).wrap(Wrap { trim: false }),
            body.inner(ratatui::layout::Margin::new(2, 1)),
        );
    } else if app.overview.tab == 0 && app.search_query.is_empty() && area.height >= 18 {
        flow::render(f, body, app);
    } else if area.width >= 110 {
        let [left, right] =
            Layout::horizontal([Constraint::Percentage(59), Constraint::Fill(1)]).areas(body);
        list(f, left, app);
        detail(f, right, app);
    } else if area.height >= 16 {
        let [top, bottom] = Layout::vertical([
            Constraint::Fill(1),
            Constraint::Length((area.height / 4).min(10)),
        ])
        .areas(body);
        list(f, top, app);
        detail(f, bottom, app);
    } else {
        list(f, body, app);
    }
}
