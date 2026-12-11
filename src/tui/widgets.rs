use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Gauge, List, ListItem, Paragraph, Wrap};
use ratatui::Frame;

use crate::core::state::{BisectNode, ItemState, Priority, QuarantineReason, QueueItem};
use crate::engine::metrics::now_unix;
use crate::engine::wt::{DagNode, LeaseState};
use crate::tui::inspect::OverlayMode;
use crate::tui::swimlanes::{self, UiView};
use crate::tui::{format_ttl_remaining, AppState, SelectableRow};

// Tokyo Night inspired palette (matching otel-explorer).
const BLUE: Color = Color::Rgb(122, 162, 247);
const CYAN_ACCENT: Color = Color::Rgb(125, 207, 255);
const PURPLE: Color = Color::Rgb(187, 154, 247);
const GREEN: Color = Color::Rgb(158, 206, 106);
const RED: Color = Color::Rgb(247, 118, 142);
const YELLOW: Color = Color::Rgb(224, 175, 104);
const WHITE: Color = Color::Rgb(192, 202, 245);
const OFF_WHITE: Color = Color::Rgb(169, 177, 214);
const GRAY: Color = Color::Rgb(86, 95, 137);
const BORDER: Color = Color::Rgb(59, 66, 97);
const SURFACE_0: Color = Color::Rgb(26, 27, 38);
const SELECTION_BG: Color = Color::Rgb(40, 52, 87);

pub fn render(f: &mut Frame<'_>, app: &AppState) {
    let batch_height = if app.queue.active_batch.is_some() { 3 } else { 2 };
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(2),
            Constraint::Length(batch_height),
            Constraint::Min(8),
            Constraint::Length(2),
        ])
        .split(f.area());

    render_header(f, chunks[0], app);
    render_active_batch(f, chunks[1], app);
    match app.view {
        UiView::Swimlanes => swimlanes::render_swimlanes_body(f, chunks[2], app),
        UiView::Classic => render_split_body(f, chunks[2], app),
    }
    render_footer(f, chunks[3], app);

    if app.overlay == OverlayMode::Decisions {
        swimlanes::render_decisions_overlay(f, app);
    } else if app.overlay != OverlayMode::None {
        render_overlay(f, app);
    }
}

fn render_header(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(1), Constraint::Length(1)])
        .split(area);

    let stats = app.queue.compute_stats();
    let short_sha = &app.queue.target_sha[..8.min(app.queue.target_sha.len())];
    let (daemon_label, daemon_color) = if app.queue.paused {
        ("⏸ PAUSED", YELLOW)
    } else if app.queue.daemon_pid.is_some() {
        ("● RUNNING", GREEN)
    } else {
        ("○ IDLE", GRAY)
    };

    let header = Line::from(vec![
        Span::styled(" git-mq ", Style::default().fg(BLUE).add_modifier(Modifier::BOLD)),
        Span::styled("· ", Style::default().fg(GRAY)),
        Span::styled(app.queue.repo_name.clone(), Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
        Span::styled(
            format!(" ({} @ {})  ", app.queue.target_branch, short_sha),
            Style::default().fg(GRAY),
        ),
        Span::styled(daemon_label, Style::default().fg(daemon_color).add_modifier(Modifier::BOLD)),
        Span::styled(
            format!(
                "   peak {}/hr · p50 {:.0}s · p99 {:.0}s · fail {:.1}%",
                stats.peak_1h_landed,
                stats.verify_latency.p50_secs,
                stats.verify_latency.p99_secs,
                stats.failure_rate * 100.0
            ),
            Style::default().fg(OFF_WHITE),
        ),
    ]);
    f.render_widget(Paragraph::new(header), rows[0]);
    render_rule(f, rows[1]);
}

fn render_active_batch(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    if let Some(batch) = &app.queue.active_batch {
        let rows = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(1),
                Constraint::Length(1),
                Constraint::Length(1),
            ])
            .split(area);

        let elapsed = now_unix().saturating_sub(batch.started_at);
        let passed = batch
            .gates
            .iter()
            .filter(|g| g.status == "passed" || g.status == "skipped")
            .count();
        let total = batch.gates.len().max(1);
        let ratio = (passed as f64 / total as f64).clamp(0.0, 1.0);
        let gauge = Gauge::default()
            .gauge_style(Style::default().fg(BLUE).bg(SURFACE_0))
            .ratio(ratio)
            .label(format!(
                "Batch #{} ({} items) · {}s · {passed}/{total} gates",
                batch.batch_number,
                batch.items.len(),
                elapsed
            ));
        f.render_widget(gauge, rows[0]);

        let mut spans = vec![Span::styled(" gates: ", Style::default().fg(GRAY))];
        for g in &batch.gates {
            let (sym, col) = match g.status.as_str() {
                "passed" | "skipped" => ("✓", GREEN),
                "failed" => ("✗", RED),
                _ => ("●", BLUE),
            };
            spans.push(Span::styled(format!("{sym} {} ", g.name), Style::default().fg(col)));
            spans.push(Span::styled(format!("({}s)  ", g.elapsed_secs), Style::default().fg(GRAY)));
        }
        f.render_widget(Paragraph::new(Line::from(spans)), rows[1]);
        render_rule(f, rows[2]);
    } else {
        let rows = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Length(1), Constraint::Length(1)])
            .split(area);
        let line = Line::from(vec![
            Span::styled(" ○ ", Style::default().fg(GRAY)),
            Span::styled(app.queue.next_action(), Style::default().fg(OFF_WHITE)),
        ]);
        f.render_widget(Paragraph::new(line), rows[0]);
        render_rule(f, rows[1]);
    }
}

fn render_split_body(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(52),
            Constraint::Length(1),
            Constraint::Percentage(48),
        ])
        .split(area);

    render_queue_tree(f, cols[0], app);
    render_vrule(f, cols[1]);
    render_inspector(f, cols[2], app);
}

fn render_queue_tree(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let selectable = app.selectable_rows();
    let current = app.current_row();
    let selected_item_id = match &current {
        Some(SelectableRow::Item(i)) => Some(i.id.as_str()),
        _ => None,
    };
    let selected_stack_name = match &current {
        Some(SelectableRow::Stack(n)) => Some(n.name.as_str()),
        _ => None,
    };

    let queued: Vec<&QueueItem> = selectable
        .iter()
        .filter_map(|r| match r {
            SelectableRow::Item(i) if matches!(i.state, ItemState::Queued | ItemState::Testing) => Some(i),
            _ => None,
        })
        .collect();
    let quarantined: Vec<&QueueItem> = selectable
        .iter()
        .filter_map(|r| match r {
            SelectableRow::Item(i) if i.state.is_active_failure() => Some(i),
            _ => None,
        })
        .collect();
    let landed: Vec<&QueueItem> = selectable
        .iter()
        .filter_map(|r| match r {
            SelectableRow::Item(i) if matches!(i.state, ItemState::Landed) => Some(i),
            _ => None,
        })
        .collect();
    let stacks = app.ordered_stack_nodes();

    let mut rows: Vec<ListItem<'_>> = Vec::new();

    push_section(&mut rows, "QUEUED / ACTIVE", queued.len(), BLUE);
    for item in queued {
        rows.push(render_item_row(item, selected_item_id));
    }

    push_section(&mut rows, "QUARANTINED", quarantined.len(), RED);
    for item in quarantined {
        rows.push(render_item_row(item, selected_item_id));
    }

    push_section(&mut rows, "WORKTREES", stacks.len() + app.extra_worktrees.len(), PURPLE);
    for (node, indent, is_last, depth) in &stacks {
        rows.push(render_stack_row(
            node,
            indent,
            *is_last,
            *depth,
            selected_stack_name == Some(node.name.as_str()),
        ));
    }

    for e in &app.extra_worktrees {
        let (glyph, col) = match e.kind {
            crate::tui::ExtraKind::Parked => ("○", GRAY),
            crate::tui::ExtraKind::Unmanaged if e.dirty > 0 => ("◇", YELLOW),
            crate::tui::ExtraKind::Unmanaged => ("◇", GRAY),
        };
        rows.push(ListItem::new(Line::from(vec![
            Span::raw("  "),
            Span::styled(format!("{glyph} "), Style::default().fg(col)),
            Span::styled(e.name.clone(), Style::default().fg(OFF_WHITE)),
            Span::styled(format!("  {}", e.label()), Style::default().fg(GRAY)),
        ])));
    }

    push_section(&mut rows, "RECENT LANDED", landed.len(), GREEN);
    for item in landed {
        rows.push(render_item_row(item, selected_item_id));
    }

    f.render_widget(List::new(rows), area);
}

fn push_section<'a>(rows: &mut Vec<ListItem<'a>>, title: &str, count: usize, color: Color) {
    rows.push(ListItem::new(Line::from(vec![
        Span::styled(
            format!(" {title} "),
            Style::default().fg(color).add_modifier(Modifier::BOLD),
        ),
        Span::styled(format!("({count})"), Style::default().fg(GRAY)),
    ])));
}

fn render_item_row<'a>(item: &QueueItem, selected_id: Option<&str>) -> ListItem<'a> {
    let is_selected = selected_id == Some(item.id.as_str());
    let (glyph, glyph_color) = match item.state {
        ItemState::Testing => ("●", BLUE),
        ItemState::Queued => ("○", OFF_WHITE),
        ItemState::Quarantined(_) => ("✗", RED),
        ItemState::Landed => ("✓", GREEN),
    };
    let prio = match item.priority {
        Priority::Urgent => Span::styled("▲▲ ", Style::default().fg(RED).add_modifier(Modifier::BOLD)),
        Priority::High => Span::styled("▲  ", Style::default().fg(YELLOW)),
        Priority::Normal => Span::raw(""),
        Priority::Low => Span::styled("▽  ", Style::default().fg(GRAY)),
    };

    let pr_title = item.title.as_deref().unwrap_or(&item.slug);
    let meta = match item.state {
        ItemState::Quarantined(r) => format!("  #{} · [{r}]", item.slug),
        ItemState::Landed => item
            .verify_secs
            .map(|s| format!("  #{} · {s:.1}s", item.slug))
            .unwrap_or_else(|| format!("  #{}", item.slug)),
        _ if !item.after.is_empty() => format!("  #{} · after:{}", item.slug, item.after.join(",")),
        _ => format!("  #{} · @{}", item.slug, item.branch),
    };

    let title_style = if is_selected {
        Style::default().fg(WHITE).add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(OFF_WHITE)
    };
    let prefix = if item.after.is_empty() { "  " } else { "  ↳ " };
    let line = Line::from(vec![
        Span::styled(prefix, Style::default().fg(PURPLE)),
        Span::styled(format!("{glyph} "), Style::default().fg(glyph_color)),
        prio,
        Span::styled(pr_title.to_string(), title_style),
        Span::styled(meta, Style::default().fg(GRAY)),
    ]);
    let mut row = ListItem::new(line);
    if is_selected {
        row = row.style(Style::default().bg(SELECTION_BG));
    }
    row
}

fn render_stack_row<'a>(
    node: &DagNode,
    indent: &str,
    is_last: bool,
    depth: usize,
    is_selected: bool,
) -> ListItem<'a> {
    let branch_glyph = if depth == 0 {
        ""
    } else if is_last {
        "└─ "
    } else {
        "├─ "
    };
    let (state_glyph, state_col) = if node.landed {
        ("✓", GREEN)
    } else if node.archived {
        ("◆", PURPLE)
    } else {
        match node.state {
            LeaseState::Active => ("●", BLUE),
            LeaseState::Submitted => ("○", OFF_WHITE),
            LeaseState::Claimable => ("⚠", RED),
            LeaseState::Reaped => ("·", GRAY),
        }
    };
    let folder = compact_path(node.display_path());
    let mut parts: Vec<String> = vec![node.state.as_str().to_string()];
    if let Some(s) = node.slot.as_deref() {
        parts.push(s.to_string());
    }
    if let Some(o) = node.owner.as_deref() {
        parts.push(o.to_string());
    }
    if let Some(ttl) = format_ttl_remaining(node, now_unix()) {
        parts.push(ttl);
    }
    if let Some(item_id) = node.submitted_item_id.as_deref() {
        parts.push(format!("mq:{item_id}"));
    }
    let tag = format!("  {}  {folder}", parts.join(" · "));

    let name_style = if is_selected {
        Style::default().fg(WHITE).add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(OFF_WHITE)
    };
    let mut row = ListItem::new(Line::from(vec![
        Span::raw("  "),
        Span::styled(format!("{indent}{branch_glyph}"), Style::default().fg(BORDER)),
        Span::styled(format!("{state_glyph} "), Style::default().fg(state_col)),
        Span::styled(node.name.clone(), name_style),
        Span::styled(tag, Style::default().fg(GRAY)),
    ]));
    if is_selected {
        row = row.style(Style::default().bg(SELECTION_BG));
    }
    row
}

fn compact_path(path: &str) -> String {
    if let Ok(home) = std::env::var("HOME") {
        if let Some(rest) = path.strip_prefix(&home) {
            return format!("~{rest}");
        }
    }
    path.to_string()
}

fn render_inspector(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    match app.current_row() {
        Some(SelectableRow::Item(item)) => render_item_inspector(f, area, app, &item),
        Some(SelectableRow::Stack(node)) => render_stack_inspector(f, area, app, &node),
        None => {
            let empty = Paragraph::new(Line::from(Span::styled(
                " Select a PR or stack to inspect.",
                Style::default().fg(GRAY),
            )));
            f.render_widget(empty, area);
        }
    }
}

fn render_item_inspector(f: &mut Frame<'_>, area: Rect, app: &AppState, item: &QueueItem) {
    let (state_label, state_color) = match item.state {
        ItemState::Testing => ("TESTING", BLUE),
        ItemState::Queued => ("OPEN", BLUE),
        ItemState::Quarantined(r) => (
            match r {
                QuarantineReason::RebaseConflict => "CONFLICT",
                QuarantineReason::GateFailed => "GATE FAILED",
                _ => "QUARANTINED",
            },
            RED,
        ),
        ItemState::Landed => ("MERGED", GREEN),
    };
    let short_sha = &item.sha[..8.min(item.sha.len())];
    let pr_title = app
        .title_cache
        .as_deref()
        .or(item.title.as_deref())
        .unwrap_or(&item.id);

    let mut lines = vec![
        Line::from(vec![
            Span::styled(
                format!(" {state_label} "),
                Style::default()
                    .fg(SURFACE_0)
                    .bg(state_color)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::raw(" "),
            Span::styled(pr_title.to_string(), Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
        ]),
        Line::from(vec![
            Span::styled(format!(" #{} ", item.id), Style::default().fg(GRAY)),
            Span::styled(item.branch.clone(), Style::default().fg(PURPLE)),
            Span::styled(" → ", Style::default().fg(GRAY)),
            Span::styled(app.queue.target_branch.clone(), Style::default().fg(GREEN)),
            Span::styled(format!("  {short_sha}"), Style::default().fg(BLUE)),
        ]),
    ];

    if let Some(ref who) = item.submitted_by {
        lines.push(Line::from(vec![
            Span::styled(" author: ", Style::default().fg(GRAY)),
            Span::styled(who.clone(), Style::default().fg(OFF_WHITE)),
        ]));
    }
    if let Some(folder) = app.linked_folder(item) {
        lines.push(Line::from(vec![
            Span::styled(" folder: ", Style::default().fg(GRAY)),
            Span::styled(compact_path(folder), Style::default().fg(BLUE)),
            Span::styled("  [Y] yank", Style::default().fg(GRAY)),
        ]));
    }
    if !item.after.is_empty() {
        lines.push(Line::from(vec![
            Span::styled(" after:  ", Style::default().fg(GRAY)),
            Span::styled(item.after.join(", "), Style::default().fg(OFF_WHITE)),
        ]));
    }
    if let Some(secs) = item.verify_secs {
        lines.push(Line::from(vec![
            Span::styled(" verify: ", Style::default().fg(GRAY)),
            Span::styled(format!("{secs:.2}s"), Style::default().fg(GREEN)),
        ]));
    }
    if !app.body_cache.is_empty() {
        lines.push(Line::from(""));
        for l in app.body_cache.lines().take(4) {
            lines.push(Line::from(Span::styled(format!(" {l}"), Style::default().fg(OFF_WHITE))));
        }
    }
    if let Some(ref summary) = item.failure_summary {
        lines.push(Line::from(""));
        lines.push(Line::from(Span::styled(format!(" {summary}"), Style::default().fg(RED))));
    }
    if item.state.is_active_failure() {
        lines.push(Line::from(vec![
            Span::styled(" actions: ", Style::default().fg(GRAY)),
            Span::styled("[r] retry  ", Style::default().fg(GREEN)),
            Span::styled("[x] discard  ", Style::default().fg(RED)),
            Span::styled("[y] copy repro  ", Style::default().fg(BLUE)),
            Span::styled("[f] full card", Style::default().fg(YELLOW)),
        ]));
    }

    lines.push(Line::from(""));
    let is_failure = !app.failure_cache.is_empty();
    let detail_title = if is_failure {
        "Failure Card (f fullscreen · y copy repro)"
    } else {
        "Commit Diff (Enter fullscreen)"
    };
    lines.push(Line::from(Span::styled(
        format!(" {detail_title}"),
        Style::default().fg(BLUE).add_modifier(Modifier::BOLD),
    )));
    let body = if is_failure { &app.failure_cache } else { &app.diff_cache };
    for l in body.lines().take(24) {
        lines.push(if is_failure {
            highlight_json_line(l, " ")
        } else {
            highlight_diff_line(l, " ")
        });
    }

    f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), area);
}

fn render_stack_inspector(f: &mut Frame<'_>, area: Rect, app: &AppState, node: &DagNode) {
    let (label, col) = if node.landed {
        ("LANDED", GREEN)
    } else if node.archived {
        ("ARCHIVED", PURPLE)
    } else {
        match node.state {
            LeaseState::Active => ("ACTIVE", BLUE),
            LeaseState::Submitted => ("SUBMITTED", OFF_WHITE),
            LeaseState::Claimable => ("CLAIMABLE", RED),
            LeaseState::Reaped => ("REAPED", GRAY),
        }
    };

    let mut lines = vec![
        Line::from(vec![
            Span::styled(
                format!(" {label} "),
                Style::default().fg(SURFACE_0).bg(col).add_modifier(Modifier::BOLD),
            ),
            Span::raw(" "),
            Span::styled(node.name.clone(), Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
        ]),
        Line::from(vec![
            Span::styled(" folder: ", Style::default().fg(GRAY)),
            Span::styled(compact_path(node.display_path()), Style::default().fg(BLUE)),
            Span::styled("  [y] yank", Style::default().fg(GRAY)),
        ]),
        Line::from(vec![
            Span::styled(" branch: ", Style::default().fg(GRAY)),
            Span::styled(node.branch.clone(), Style::default().fg(PURPLE)),
        ]),
    ];
    if let Some(ref slot) = node.slot {
        lines.push(Line::from(vec![
            Span::styled(" slot:   ", Style::default().fg(GRAY)),
            Span::styled(
                format!("{slot} ({})", compact_path(&node.path)),
                Style::default().fg(OFF_WHITE),
            ),
        ]));
    }
    if let Some(ref owner) = node.owner {
        lines.push(Line::from(vec![
            Span::styled(" owner:  ", Style::default().fg(GRAY)),
            Span::styled(owner.clone(), Style::default().fg(WHITE)),
        ]));
    }
    if let Some(ttl) = format_ttl_remaining(node, now_unix()) {
        let ttl_col = if ttl == "expired" { RED } else { GREEN };
        lines.push(Line::from(vec![
            Span::styled(" ttl:    ", Style::default().fg(GRAY)),
            Span::styled(ttl, Style::default().fg(ttl_col)),
        ]));
    }
    if let Some(ref item_id) = node.submitted_item_id {
        let qstate = node.queue_state.as_deref().unwrap_or("queued");
        lines.push(Line::from(vec![
            Span::styled(" mq:     ", Style::default().fg(GRAY)),
            Span::styled(item_id.clone(), Style::default().fg(BLUE)),
            Span::styled(format!(" ({qstate})"), Style::default().fg(OFF_WHITE)),
        ]));
    }

    if !node.from.is_empty() {
        lines.push(Line::from(vec![
            Span::styled(" from:   ", Style::default().fg(GRAY)),
            Span::styled(node.from.join(", "), Style::default().fg(OFF_WHITE)),
        ]));
    }
    if !node.dependents.is_empty() {
        lines.push(Line::from(vec![
            Span::styled(" children:", Style::default().fg(GRAY)),
            Span::styled(format!(" {}", node.dependents.join(", ")), Style::default().fg(OFF_WHITE)),
        ]));
    }
    if let Some(ref title) = app.title_cache {
        lines.push(Line::from(""));
        lines.push(Line::from(Span::styled(
            format!(" {title}"),
            Style::default().fg(WHITE).add_modifier(Modifier::BOLD),
        )));
    }
    if !app.body_cache.is_empty() {
        for l in app.body_cache.lines().take(4) {
            lines.push(Line::from(Span::styled(format!(" {l}"), Style::default().fg(OFF_WHITE))));
        }
    }

    lines.push(Line::from(""));
    lines.push(Line::from(Span::styled(
        " Head Diff (Enter fullscreen)",
        Style::default().fg(BLUE).add_modifier(Modifier::BOLD),
    )));
    for l in app.diff_cache.lines().take(20) {
        lines.push(highlight_diff_line(l, " "));
    }

    f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), area);
}

fn highlight_diff_line(line: &str, prefix: &str) -> Line<'static> {
    if line.starts_with("commit ") || line.starts_with("diff --git ") || line.starts_with("index ") {
        return Line::from(Span::styled(
            format!("{prefix}{line}"),
            Style::default().fg(BLUE).add_modifier(Modifier::BOLD),
        ));
    }
    if line.starts_with("Author:") || line.starts_with("Date:") {
        return Line::from(Span::styled(format!("{prefix}{line}"), Style::default().fg(GRAY)));
    }
    if line.starts_with("@@") {
        return Line::from(Span::styled(format!("{prefix}{line}"), Style::default().fg(PURPLE)));
    }
    if line.starts_with("+++") || line.starts_with("---") {
        return Line::from(Span::styled(
            format!("{prefix}{line}"),
            Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
        ));
    }
    if line.starts_with('+') {
        return Line::from(Span::styled(format!("{prefix}{line}"), Style::default().fg(GREEN)));
    }
    if line.starts_with('-') {
        return Line::from(Span::styled(format!("{prefix}{line}"), Style::default().fg(RED)));
    }
    if let Some((path, stat)) = line.split_once(" | ") {
        let mut spans = vec![
            Span::styled(format!("{prefix}{path}"), Style::default().fg(WHITE)),
            Span::styled(" | ", Style::default().fg(GRAY)),
        ];
        for ch in stat.chars() {
            let col = match ch {
                '+' => GREEN,
                '-' => RED,
                _ => OFF_WHITE,
            };
            spans.push(Span::styled(ch.to_string(), Style::default().fg(col)));
        }
        return Line::from(spans);
    }
    Line::from(Span::styled(format!("{prefix}{line}"), Style::default().fg(OFF_WHITE)))
}

fn highlight_json_line(line: &str, prefix: &str) -> Line<'static> {
    let trimmed = line.trim_start();
    let indent = &line[..line.len() - trimmed.len()];
    if let Some(colon_idx) = trimmed.find("\":") {
        if trimmed.starts_with('"') {
            let key = &trimmed[..colon_idx + 1];
            let rest = &trimmed[colon_idx + 1..];
            let val_trimmed = rest.trim_start_matches(':').trim_start();
            let val_color = if val_trimmed.starts_with('"') {
                GREEN
            } else if val_trimmed.starts_with('{') || val_trimmed.starts_with('[') {
                GRAY
            } else {
                YELLOW
            };
            return Line::from(vec![
                Span::raw(format!("{prefix}{indent}")),
                Span::styled(key.to_string(), Style::default().fg(BLUE)),
                Span::styled(": ", Style::default().fg(GRAY)),
                Span::styled(val_trimmed.to_string(), Style::default().fg(val_color)),
            ]);
        }
    }
    Line::from(Span::styled(format!("{prefix}{line}"), Style::default().fg(GRAY)))
}

fn highlight_log_line(line: &str) -> Line<'static> {
    let lower = line.to_lowercase();
    let color = if lower.contains("error") || lower.contains("fail") || lower.contains("panic") {
        RED
    } else if lower.contains("warn") {
        YELLOW
    } else if lower.contains("pass") || lower.contains("landed") || lower.contains(" ok") {
        GREEN
    } else {
        OFF_WHITE
    };
    Line::from(Span::styled(line.to_string(), Style::default().fg(color)))
}

fn render_footer(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(1), Constraint::Length(1)])
        .split(area);
    render_rule(f, rows[0]);

    let line = if app.search_mode {
        Line::from(vec![
            Span::styled(
                " SEARCH ",
                Style::default().fg(SURFACE_0).bg(YELLOW).add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!(" /{}", app.search_query), Style::default().fg(WHITE)),
            Span::styled("▏  (Enter keep · Esc clear)", Style::default().fg(GRAY)),
        ])
    } else {
        let filter_badge = if app.search_query.is_empty() {
            String::new()
        } else {
            format!("  filter:\"{}\"", app.search_query)
        };
        let status = if app.status_msg.is_empty() {
            String::new()
        } else {
            format!("  · {}", app.status_msg)
        };
        Line::from(vec![
            Span::styled(
                " NORMAL ",
                Style::default().fg(SURFACE_0).bg(BLUE).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                " j/k nav · / filter · y copy · Y yank folder · d drain · r retry · x cancel · b bisect · l log · q quit",
                Style::default().fg(GRAY),
            ),
            Span::styled(filter_badge, Style::default().fg(YELLOW)),
            Span::styled(status, Style::default().fg(OFF_WHITE)),
        ])
    };
    f.render_widget(Paragraph::new(line), rows[1]);
}

fn render_rule(f: &mut Frame<'_>, area: Rect) {
    let width = area.width as usize;
    let line = "─".repeat(width);
    f.render_widget(Paragraph::new(Span::styled(line, Style::default().fg(BORDER))), area);
}

fn render_vrule(f: &mut Frame<'_>, area: Rect) {
    let lines: Vec<Line<'_>> = (0..area.height)
        .map(|_| Line::from(Span::styled("│", Style::default().fg(BORDER))))
        .collect();
    f.render_widget(Paragraph::new(lines), area);
}

fn render_overlay(f: &mut Frame<'_>, app: &AppState) {
    let area = centered_rect(86, 78, f.area());
    f.render_widget(Clear, area);

    if app.overlay == OverlayMode::Activity {
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(CYAN_ACCENT))
            .style(Style::default().bg(SURFACE_0).fg(WHITE))
            .title(Span::styled(
                " Live Activity [Tab: git diff · Esc / Enter close] ",
                Style::default().fg(CYAN_ACCENT).add_modifier(Modifier::BOLD),
            ));
        let lines = swimlanes::activity_overlay_lines(app);
        f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }).block(block), area);
        return;
    }

    if app.overlay == OverlayMode::LiveBep {
        render_bep_overlay(f, area, app);
        return;
    }
    if app.overlay == OverlayMode::Timeline {
        render_timeline_overlay(f, area, app);
        return;
    }

    let (title, content) = match app.overlay {
        OverlayMode::BisectTree => {
            let tree = app
                .queue
                .active_batch
                .as_ref()
                .and_then(|b| b.bisect_tree.as_ref())
                .or(app.queue.last_bisect_tree.as_ref());
            let rendered = match tree {
                Some(node) => format_bisect_tree(node, 0),
                None => "No bisect tree recorded yet.".into(),
            };
            (" Bisect Tree [b / Esc] ", rendered)
        }
        OverlayMode::LiveLog => {
            let mut header_parts = Vec::new();
            if let Some(ref b) = app.queue.active_batch {
                header_parts.push(format!("Batch #{}", b.batch_number));
                if let Some(ref g) = app.live_verify.gate_name {
                    header_parts.push(format!("gate={g}"));
                }
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                let elapsed = now.saturating_sub(b.started_at);
                header_parts.push(format!("elapsed={elapsed}s"));
                if let Some(n) = app.live_verify.target_count {
                    header_parts.push(format!("targets={n}"));
                }
                header_parts.push(format!("items={}", b.items.join(", ")));
            }
            let body = if header_parts.is_empty() {
                app.log_cache.clone()
            } else {
                format!("{}\n{}\n{}", header_parts.join(" · "), "─".repeat(60), app.log_cache)
            };
            (" Live Gate Log [Tab: diff · Enter / Esc close] ", body)
        }
        OverlayMode::FailureJson => (" Failure Card <=2 KB [f / Esc] ", app.failure_cache.clone()),
        OverlayMode::DiffPreview => (" Commit Diff Preview [Tab: BEP/activity · Enter / Esc] ", app.diff_cache.clone()),
        OverlayMode::None
        | OverlayMode::Decisions
        | OverlayMode::Activity
        | OverlayMode::LiveBep
        | OverlayMode::Timeline => return,
    };

    let lines: Vec<Line<'_>> = match app.overlay {
        OverlayMode::LiveLog => content.lines().map(highlight_log_line).collect(),
        OverlayMode::FailureJson => content.lines().map(|l| highlight_json_line(l, "")).collect(),
        OverlayMode::DiffPreview => content.lines().map(|l| highlight_diff_line(l, "")).collect(),
        _ => content
            .lines()
            .map(|l| Line::from(Span::styled(l.to_string(), Style::default().fg(WHITE))))
            .collect(),
    };

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(BLUE))
        .style(Style::default().bg(SURFACE_0).fg(WHITE))
        .title(Span::styled(title, Style::default().fg(BLUE).add_modifier(Modifier::BOLD)));
    let widget = Paragraph::new(lines).wrap(Wrap { trim: false }).block(block);
    f.render_widget(widget, area);
}

fn render_bep_overlay(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(BLUE))
        .style(Style::default().bg(SURFACE_0).fg(WHITE))
        .title(Span::styled(
            " Live BEP [Tab: raw log -> diff · o: pop-out · Esc close] ",
            Style::default().fg(BLUE).add_modifier(Modifier::BOLD),
        ));
    let inner = block.inner(area);
    f.render_widget(block, area);

    let Some(ref bep) = app.bep else {
        f.render_widget(
            Paragraph::new(" No live BEP summary yet. Press Tab for raw log."),
            inner,
        );
        return;
    };

    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(1), Constraint::Length(1), Constraint::Min(3)])
        .split(inner);

    let gauge = Gauge::default()
        .gauge_style(Style::default().fg(if bep.failed > 0 { RED } else { GREEN }).bg(SURFACE_0))
        .ratio(bep.progress_ratio())
        .label(format!(
            "{} · {}/{} targets · {} pass · {} fail · {} cached",
            bep.phase, bep.completed, bep.targets_total, bep.passed, bep.failed, bep.cached
        ));
    f.render_widget(gauge, rows[0]);

    let mut lines: Vec<Line<'static>> = Vec::new();
    if !bep.errors.is_empty() {
        lines.push(Line::from(Span::styled(
            " ERRORS",
            Style::default().fg(RED).add_modifier(Modifier::BOLD),
        )));
        for err in &bep.errors {
            lines.push(Line::from(Span::styled(format!("   ✗ {err}"), Style::default().fg(RED))));
        }
        lines.push(Line::from(""));
    }
    lines.push(Line::from(Span::styled(
        " RECENT TESTS",
        Style::default().fg(CYAN_ACCENT).add_modifier(Modifier::BOLD),
    )));
    if bep.tests.is_empty() {
        lines.push(Line::from(Span::styled("   (waiting for test results…)", Style::default().fg(GRAY))));
    }
    for t in bep.tests.iter().rev() {
        let (sym, col) = if t.passed { ("✓", GREEN) } else { ("✗", RED) };
        let dur = t.duration_s.map(|s| format!(" ({s:.1}s)")).unwrap_or_default();
        let cache = if t.cached { " [cached]" } else { "" };
        lines.push(Line::from(vec![
            Span::styled(format!("   {sym} "), Style::default().fg(col).add_modifier(Modifier::BOLD)),
            Span::styled(t.label.clone(), Style::default().fg(WHITE)),
            Span::styled(format!("{dur}{cache}"), Style::default().fg(GRAY)),
        ]));
    }
    f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), rows[2]);
}

fn render_timeline_overlay(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let sort_lbl = if app.timeline_sort_by_dur { "duration" } else { "start" };
    let title = match &app.timeline {
        Some(tl) => format!(
            " Waterfall Timeline · Batch #{} · {:.1}s ({}) · sort:{sort_lbl} [s toggle · Tab next · Esc close] ",
            tl.batch_number, tl.total_s, tl.source
        ),
        None => " Waterfall Timeline [Tab next · Esc close] ".into(),
    };
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(CYAN_ACCENT))
        .style(Style::default().bg(SURFACE_0).fg(WHITE))
        .title(Span::styled(title, Style::default().fg(CYAN_ACCENT).add_modifier(Modifier::BOLD)));
    let inner = block.inner(area);
    f.render_widget(block, area);

    let Some(ref tl) = app.timeline else {
        f.render_widget(
            Paragraph::new(" No profile.gz or BEP timeline available for this batch."),
            inner,
        );
        return;
    };

    let bar_w = (inner.width as usize).saturating_sub(52).clamp(12, 48);
    let mid_s = tl.total_s / 2.0;
    let ruler = format!(
        " [0.0s{:^w$}{:.1}s]  span",
        format!("{mid_s:.1}s"),
        tl.total_s,
        w = bar_w.saturating_sub(10).max(4)
    );
    let mut lines: Vec<Line<'static>> = vec![Line::from(Span::styled(ruler, Style::default().fg(GRAY)))];

    let mut spans = tl.spans.clone();
    if app.timeline_sort_by_dur {
        spans.sort_by(|a, b| b.dur_s.partial_cmp(&a.dur_s).unwrap_or(std::cmp::Ordering::Equal));
    } else {
        spans.sort_by(|a, b| a.start_s.partial_cmp(&b.start_s).unwrap_or(std::cmp::Ordering::Equal));
    }

    let max_rows = (inner.height as usize).saturating_sub(1);
    for sp in spans.into_iter().take(max_rows) {
        let s_col = ((sp.start_s / tl.total_s) * bar_w as f64).floor() as usize;
        let e_col = (((sp.start_s + sp.dur_s) / tl.total_s) * bar_w as f64).ceil() as usize;
        let s_idx = s_col.min(bar_w.saturating_sub(1));
        let e_idx = e_col.max(s_idx + 1).min(bar_w);

        let pre = "░".repeat(s_idx);
        let mid = "█".repeat(e_idx - s_idx);
        let post = "░".repeat(bar_w - e_idx);

        let col = match sp.kind {
            crate::tui::timeline::SpanKind::Compile => CYAN_ACCENT,
            crate::tui::timeline::SpanKind::QueueWait => YELLOW,
            crate::tui::timeline::SpanKind::TestPass => GREEN,
            crate::tui::timeline::SpanKind::TestFail => RED,
            crate::tui::timeline::SpanKind::Analysis => GRAY,
        };
        lines.push(Line::from(vec![
            Span::raw(" "),
            Span::styled(pre, Style::default().fg(BORDER)),
            Span::styled(mid, Style::default().fg(col)),
            Span::styled(post, Style::default().fg(BORDER)),
            Span::styled(format!(" {:>5.1}s ", sp.dur_s), Style::default().fg(WHITE)),
            Span::styled(sp.label, Style::default().fg(OFF_WHITE)),
        ]));
    }
    f.render_widget(Paragraph::new(lines), inner);
}

pub fn format_bisect_tree(node: &BisectNode, depth: usize) -> String {
    let indent = "  ".repeat(depth);
    let badge = match node.outcome.as_str() {
        "landed" => "✓ LANDED",
        "quarantined" => "✗ QUARANTINED",
        "bisected" => "✗ BISECTED",
        other => other,
    };
    let mut lines = vec![format!("{indent}[{}]  {badge}", node.items.join(", "))];
    for child in &node.children {
        lines.push(format_bisect_tree(child, depth + 1));
    }
    lines.join("\n")
}

fn centered_rect(percent_x: u16, percent_y: u16, area: Rect) -> Rect {
    let vert = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage((100 - percent_y) / 2),
            Constraint::Percentage(percent_y),
            Constraint::Percentage((100 - percent_y) / 2),
        ])
        .split(area);
    Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage((100 - percent_x) / 2),
            Constraint::Percentage(percent_x),
            Constraint::Percentage((100 - percent_x) / 2),
        ])
        .split(vert[1])[1]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::state::{QuarantineReason, QueueState};
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    fn sample_app() -> AppState {
        let mut queue = QueueState {
            repo_name: "sc-rs".into(),
            target_branch: "master".into(),
            target_sha: "1234567890abcdef".into(),
            ..Default::default()
        };
        queue.items.push(QueueItem {
            id: "api-1".into(),
            slug: "api".into(),
            branch: "feat/api".into(),
            sha: "abcdef123456".into(),
            ref_name: "refs/mq/queue/api-1".into(),
            priority: Priority::High,
            after: vec![],
            submitted_at: 100,
            finished_at: None,
            verify_secs: None,
            landed_sha: None,
            state: ItemState::Queued,
            failure_summary: None,
            repro_cmd: None,
            base_sha: None,
            lease_id: Some("api".into()),
            submitted_by: Some("agent-1".into()),
            session: None,
            title: Some("feat(api): add rate limiting".into()),
            impact: None,
            owner: None,
            owner_expires_at: None,
            owner_transfers: 0,
        });
        queue.items.push(QueueItem {
            id: "bad-2".into(),
            slug: "bad".into(),
            branch: "feat/bad".into(),
            sha: "deadbeef1234".into(),
            ref_name: "refs/mq/failed/bad-2".into(),
            priority: Priority::Normal,
            after: vec![],
            submitted_at: 100,
            finished_at: Some(120),
            verify_secs: Some(12.3),
            landed_sha: None,
            state: ItemState::Quarantined(QuarantineReason::GateFailed),
            failure_summary: Some("cargo test failed".into()),
            repro_cmd: None,
            base_sha: None,
            lease_id: None,
            submitted_by: None,
            session: None,
            title: Some("fix(auth): broken token check".into()),
            impact: None,
            owner: None,
            owner_expires_at: None,
            owner_transfers: 0,
        });
        AppState {
            queue,
            dag: crate::engine::wt::DagReport {
                nodes: vec![
                    DagNode {
                        name: "auth".into(),
                        state: LeaseState::Submitted,
                        landed: false,
                        archived: false,
                        path: "/tmp/auth".into(),
                        branch: "auth".into(),
                        from: vec![],
                        deps: vec![],
                        dependents: vec!["api".into()],
                        owner: None,
                        session: None,
                        origin_session: None,
                        expires_at: 0,
                        expired: false,
                        submitted_item_id: None,
                        queue_state: None,
                        failure_id: None,
                        slot: None,
                        alias_path: None,
                        meta: Default::default(),
                    },
                    DagNode {
                        name: "api".into(),
                        state: LeaseState::Active,
                        landed: false,
                        archived: false,
                        path: "/tmp/api".into(),
                        branch: "api".into(),
                        from: vec!["auth".into()],
                        deps: vec!["auth".into()],
                        dependents: vec![],
                        owner: None,
                        session: None,
                        origin_session: None,
                        expires_at: 0,
                        expired: false,
                        submitted_item_id: None,
                        queue_state: None,
                        failure_id: None,
                        slot: None,
                        alias_path: None,
                        meta: Default::default(),
                    },
                ],
                ..Default::default()
            },
            extra_worktrees: vec![],
            lease_dirty: Default::default(),
            activity: None,
            bep: None,
            timeline: None,
            timeline_sort_by_dur: true,
            flywheel: crate::tui::swimlanes::FlywheelSnapshot::default(),
            view: UiView::Classic,
            active_lane: 1,
            lane_selected: [0; 4],
            selected: 0,
            overlay: OverlayMode::None,
            search_mode: false,
            search_query: String::new(),
            status_msg: "Ready".into(),
            inspected_key: Some("item:api-1".into()),
            title_cache: Some("feat(api): add rate limiting".into()),
            body_cache: "Adds per-IP token bucket.".into(),
            diff_cache: "+ added line\n- removed line".into(),
            failure_cache: String::new(),
            log_cache: String::new(),
            live_verify: crate::tui::inspect::LiveVerifyStatus::default(),
        }
    }

    #[test]
    fn renders_cleanly_on_standard_and_compact_terminals() {
        let mut app = sample_app();
        for view in [UiView::Classic, UiView::Swimlanes] {
            app.view = view;
            for (w, h) in [(120, 36), (60, 18)] {
                let mut terminal = Terminal::new(TestBackend::new(w, h)).unwrap();
                terminal.draw(|f| render(f, &app)).unwrap();
            }
        }
    }

    #[test]
    fn search_query_filters_items_and_stacks_and_resolves_folder() {
        let mut app = sample_app();
        // 2 queue items + 2 stack nodes
        assert_eq!(app.selectable_rows().len(), 4);
        assert_eq!(app.linked_folder(&app.queue.items[0]), Some("/tmp/api"));

        app.search_query = "rate limiting".into();
        let filtered = app.selectable_rows();
        assert_eq!(filtered.len(), 1);
    }

    #[test]
    fn syntax_highlighters_style_diff_json_and_logs() {
        let diff = highlight_diff_line(" src/main.rs | 4 ++--", "");
        assert!(diff.spans.len() >= 4);
        let json = highlight_json_line(r#"  "gate": "verify","#, "");
        assert_eq!(json.spans[1].style.fg, Some(BLUE));
        assert_eq!(json.spans[3].style.fg, Some(GREEN));
        let log = highlight_log_line("ERROR: test failed");
        assert_eq!(log.spans[0].style.fg, Some(RED));
    }

    #[test]
    fn tui_hides_cancelled_items_from_quarantined_section() {
        let mut app = sample_app();
        app.queue.items.push(QueueItem {
            id: "cancelled-3".into(),
            slug: "cancelled".into(),
            branch: "feat/cancelled".into(),
            sha: "000011112222".into(),
            ref_name: "refs/mq/queue/cancelled-3".into(),
            priority: Priority::Normal,
            after: vec![],
            submitted_at: 105,
            finished_at: Some(106),
            verify_secs: None,
            landed_sha: None,
            state: ItemState::Quarantined(QuarantineReason::Cancelled),
            failure_summary: Some("cancelled by user".into()),
            repro_cmd: None,
            base_sha: None,
            lease_id: None,
            submitted_by: None,
            session: None,
            title: Some("chore: superseded".into()),
            impact: None,
            owner: None,
            owner_expires_at: None,
            owner_transfers: 0,
        });
        let rows = app.selectable_rows();
        let item_ids: Vec<&str> = rows
            .iter()
            .filter_map(|r| match r {
                crate::tui::SelectableRow::Item(it) => Some(it.id.as_str()),
                _ => None,
            })
            .collect();
        assert!(item_ids.contains(&"bad-2"));
        assert!(!item_ids.contains(&"cancelled-3"));
    }

    #[test]
    fn format_ttl_remaining_and_worktree_json_row() {
        let now = 10_000u64;
        let mk = |state: LeaseState, expires_at: u64, expired: bool| DagNode {
            name: "feat-x".into(),
            state,
            landed: false,
            archived: false,
            path: "/tmp/wt-slot-1".into(),
            branch: "wt/feat-x".into(),
            from: vec![],
            deps: vec![],
            dependents: vec![],
            owner: Some("builder-qb".into()),
            session: None,
            origin_session: None,
            expires_at,
            expired,
            submitted_item_id: Some("feat-x-12345678".into()),
            queue_state: Some("testing".into()),
            failure_id: None,
            slot: Some("wt-slot-1".into()),
            alias_path: Some("/tmp/feat-x".into()),
            meta: Default::default(),
        };

        assert_eq!(
            format_ttl_remaining(&mk(LeaseState::Active, now + 45, false), now),
            Some("45s".into())
        );
        assert_eq!(
            format_ttl_remaining(&mk(LeaseState::Active, now + 15 * 60, false), now),
            Some("15m".into())
        );
        assert_eq!(
            format_ttl_remaining(&mk(LeaseState::Active, now + 3900, false), now),
            Some("1h05m".into())
        );
        assert_eq!(
            format_ttl_remaining(&mk(LeaseState::Active, now - 10, true), now),
            Some("expired".into())
        );
        assert_eq!(
            format_ttl_remaining(&mk(LeaseState::Reaped, now + 600, false), now),
            None
        );

        let row = crate::tui::WorktreeUiRow::from_dag_node(
            &mk(LeaseState::Submitted, now + 600, false),
            now,
        );
        let v = serde_json::to_value(&row).unwrap();
        assert_eq!(v["slug"], "feat-x");
        assert_eq!(v["state"], "submitted");
        assert_eq!(v["slot"], "wt-slot-1");
        assert_eq!(v["owner"], "builder-qb");
        assert_eq!(v["ttl_remaining_secs"], 600);
        assert_eq!(v["submitted_item_id"], "feat-x-12345678");
    }

    #[test]
    fn swimlanes_and_classic_render_all_worktree_states_and_metadata() {
        let mut app = sample_app();
        let future = now_unix() + 20 * 60;
        app.dag.nodes[0].owner = Some("builder-web".into());
        app.dag.nodes[0].slot = Some("wt-slot-2".into());
        app.dag.nodes[0].submitted_item_id = Some("auth-deadbeef".into());
        app.dag.nodes[0].queue_state = Some("testing".into());
        app.dag.nodes[1].owner = Some("builder-qb".into());
        app.dag.nodes[1].slot = Some("wt-slot-1".into());
        app.dag.nodes[1].expires_at = future;
        app.dag.nodes.push(DagNode {
            name: "stale-claim".into(),
            state: LeaseState::Claimable,
            landed: false,
            archived: false,
            path: "/tmp/stale-claim".into(),
            branch: "wt/stale-claim".into(),
            from: vec![],
            deps: vec![],
            dependents: vec![],
            owner: Some("custodian".into()),
            session: None,
            origin_session: None,
            expires_at: 1,
            expired: true,
            submitted_item_id: None,
            queue_state: None,
            failure_id: None,
            slot: Some("wt-slot-3".into()),
            alias_path: None,
            meta: Default::default(),
        });

        let lanes = crate::tui::swimlanes::build_lanes(&app);
        // Active first, then Submitted, then Claimable.
        assert_eq!(lanes[1].len(), 3);
        let names: Vec<&str> = lanes[1]
            .iter()
            .filter_map(|e| match e {
                crate::tui::swimlanes::LaneEntry::Worktree(n, _) => Some(n.name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(names, vec!["api", "auth", "stale-claim"]);

        // Render Swimlanes and check WORKTREES panel text is present.
        app.view = UiView::Swimlanes;
        let mut terminal = Terminal::new(TestBackend::new(140, 36)).unwrap();
        terminal.draw(|f| render(f, &app)).unwrap();
        let buf = terminal.backend().buffer();
        let screen: String = buf
            .content()
            .iter()
            .map(|c| c.symbol())
            .collect::<Vec<_>>()
            .join("");
        assert!(screen.contains("WORKTREES (3)"));
        assert!(screen.contains("builder-qb"));
        assert!(screen.contains("wt-slot-1"));
        assert!(screen.contains("stale-claim"));

        // Render Classic and check WORKTREES section + metadata appear above landed items.
        app.view = UiView::Classic;
        terminal.draw(|f| render(f, &app)).unwrap();
        let buf = terminal.backend().buffer();
        let screen: String = buf
            .content()
            .iter()
            .map(|c| c.symbol())
            .collect::<Vec<_>>()
            .join("");
        assert!(screen.contains("WORKTREES (3)"));
        assert!(screen.contains("mq:auth-deadbeef"));
    }

    fn screen_text(terminal: &Terminal<TestBackend>) -> Vec<String> {
        let buf = terminal.backend().buffer();
        let w = buf.area.width as usize;
        buf.content()
            .chunks(w)
            .map(|row| row.iter().map(|c| c.symbol()).collect::<String>())
            .collect()
    }

    fn with_extras(app: &mut AppState) {
        use crate::tui::{ExtraKind, ExtraWorktree};
        app.extra_worktrees = vec![
            ExtraWorktree {
                name: "wt-publish".into(),
                path: "/tmp/wt-publish".into(),
                branch: None,
                head: "754536c5aaaa".into(),
                kind: ExtraKind::Unmanaged,
                dirty: 3,
            },
            ExtraWorktree {
                name: "wt-slot-4".into(),
                path: "/tmp/wt-slot-4".into(),
                branch: None,
                head: "754536c5aaaa".into(),
                kind: ExtraKind::Parked,
                dirty: 0,
            },
        ];
    }

    #[test]
    fn narrow_pane_stacks_full_slug_owner_and_parked_unmanaged_rows() {
        let mut app = sample_app();
        app.dag.nodes[1].owner = Some("builder-qb".into());
        app.dag.nodes[1].expires_at = now_unix() + 600;
        with_extras(&mut app);
        app.view = UiView::Swimlanes;
        let mut terminal = Terminal::new(TestBackend::new(54, 40)).unwrap();
        terminal.draw(|f| render(f, &app)).unwrap();
        let rows = screen_text(&terminal);
        let find = |needle: &str| rows.iter().find(|r| r.contains(needle)).cloned();
        let api = find("api").expect("api row");
        assert!(api.contains("builder-qb"), "owner on same row: {api}");
        assert!(find("WORKTREES (4)").is_some());
        assert!(find("wt-publish").unwrap().contains("dirty"));
        assert!(find("wt-slot-4").unwrap().contains("idle"));
        // Stacked: no four-column border run like "┐┌".
        assert!(!rows.iter().any(|r| r.contains("┐┌")));
    }

    #[test]
    fn wide_terminal_keeps_four_swimlane_columns_with_extras() {
        let mut app = sample_app();
        with_extras(&mut app);
        app.view = UiView::Swimlanes;
        let mut terminal = Terminal::new(TestBackend::new(140, 36)).unwrap();
        terminal.draw(|f| render(f, &app)).unwrap();
        let rows = screen_text(&terminal);
        assert!(rows.iter().any(|r| r.contains("┐┌")));
        assert!(rows.iter().any(|r| r.contains("WORKTREES (4)")));
        assert!(rows.iter().any(|r| r.contains("wt-slot-4")));
    }

    #[test]
    fn classic_view_lists_extras_and_json_row_kinds() {
        let mut app = sample_app();
        with_extras(&mut app);
        app.view = UiView::Classic;
        let mut terminal = Terminal::new(TestBackend::new(120, 36)).unwrap();
        terminal.draw(|f| render(f, &app)).unwrap();
        let rows = screen_text(&terminal);
        assert!(rows.iter().any(|r| r.contains("WORKTREES (4)")));
        assert!(rows.iter().any(|r| r.contains("wt-slot-4") && r.contains("idle")));

        let parked = crate::tui::WorktreeUiRow::from_extra(&app.extra_worktrees[1]);
        let v = serde_json::to_value(&parked).unwrap();
        assert_eq!(v["kind"], "parked");
        assert_eq!(v["status"], "idle");
        assert_eq!(v["slot"], "wt-slot-4");
        assert!(v.get("state").is_none());
        let dirty = serde_json::to_value(crate::tui::WorktreeUiRow::from_extra(&app.extra_worktrees[0])).unwrap();
        assert_eq!(dirty["kind"], "unmanaged");
        assert_eq!(dirty["status"], "dirty");
        assert_eq!(dirty["dirty"], 3);
    }

    #[test]
    fn flywheel_card_joins_worktree_and_queue_rows_and_inspector() {
        use crate::tui::swimlanes::{FlywheelCard, LaneEntry};
        let mut app = sample_app();
        app.dag.nodes[1].owner = Some("d3d9-bringup".into());
        app.dag.nodes[1].alias_path = Some("/tmp/local/api".into());
        app.flywheel.cards.push(FlywheelCard {
            id: "FW-0006".into(),
            track: 2,
            priority: "p1".into(),
            status: "open".into(),
            title: "Bring up trial".into(),
            metric: "F0 launch".into(),
            acceptance: "certify F2".into(),
            artifact_path: "local/api".into(),
            owner: "d3d9-bringup".into(),
            ..Default::default()
        });
        app.lease_dirty.insert("api".into(), 2);
        app.view = UiView::Swimlanes;
        // Row (narrow) shows [FW-0006] slug owner STATE.
        let mut term = Terminal::new(TestBackend::new(70, 40)).unwrap();
        term.draw(|f| render(f, &app)).unwrap();
        let rows = screen_text(&term);
        let row = rows.iter().find(|r| r.contains("[FW-0006]")).expect("card tag in row");
        assert!(row.contains("api") && row.contains("d3d9-bringup") && row.contains("ACTIVE"), "{row}");
        // Unmatched worktree has no tag clutter.
        assert!(!rows.iter().any(|r| r.contains("[FW-0006] auth")));
        // Inspector (select api in worktree lane) shows card + changes.
        app.active_lane = 1;
        app.lane_selected[1] = 0;
        assert!(matches!(
            crate::tui::swimlanes::selected_lane_entry(&app),
            Some(LaneEntry::Worktree(ref n, Some(_))) if n.name == "api"
        ));
        let mut term = Terminal::new(TestBackend::new(140, 40)).unwrap();
        term.draw(|f| render(f, &app)).unwrap();
        let text = screen_text(&term).join("\n");
        assert!(text.contains("Bring up trial") && text.contains("F0 launch") && text.contains("certify F2"));
        assert!(text.contains("2 uncommitted"));
    }

    #[test]
    fn activity_drill_in_shows_goal_now_progress_and_tab_hint() {
        use crate::tui::activity;
        let mut app = sample_app();
        app.view = UiView::Swimlanes;
        app.active_lane = 1;
        app.lane_selected[1] = 0; // "api" (Active) sorts first
        app.dag.nodes[1].owner = Some("d3d9-bringup".into());
        app.dag.nodes[1].meta.card = Some("FW-0006".into());
        app.dag.nodes[1].meta.goal = Some("Halo F0 unblock".into());
        app.dag.nodes[1].meta.acceptance = Some("F0 launches".into());
        app.dag.nodes[1].meta.activity_log = Some("/tmp/x.jsonl".into());
        app.lease_dirty.insert("api".into(), 4);
        let log = [
            r#"{"ts":1,"kind":"step","text":"read skill"}"#,
            r#"{"ts":2,"kind":"done","text":"api-gaps ran"}"#,
            r#"{"ts":3,"kind":"thought","text":"compiling runner"}"#,
        ]
        .join("\n");
        app.activity = Some(("api".into(), activity::parse(&log)));

        // Bottom inspector summary (wide) shows card tag + now line.
        let mut term = Terminal::new(TestBackend::new(140, 40)).unwrap();
        term.draw(|f| render(f, &app)).unwrap();
        let text = screen_text(&term).join("\n");
        assert!(text.contains("[FW-0006]") && text.contains("compiling runner"));

        // Drill-in overlay.
        app.overlay = OverlayMode::Activity;
        term.draw(|f| render(f, &app)).unwrap();
        let text = screen_text(&term).join("\n");
        for needle in [
            "GOAL", "Halo F0 unblock", "F0 launches", "d3d9-bringup", "4 uncommitted", "NOW",
            "compiling runner", "PROGRESS", "read skill", "api-gaps ran", "Tab: git diff",
        ] {
            assert!(text.contains(needle), "missing {needle:?} in\n{text}");
        }
        // Tab flips to diff preview title.
        app.overlay = OverlayMode::DiffPreview;
        term.draw(|f| render(f, &app)).unwrap();
        assert!(screen_text(&term).join("\n").contains("Tab: BEP/activity"));
    }

    #[test]
    fn live_bep_overlay_renders_progress_tests_and_errors() {
        let mut app = sample_app();
        app.bep = Some(crate::tui::bep::parse_bep_ndjson(
            &[
                r#"{"id":{"targetConfigured":{"label":"//a:t1"}},"configured":{}}"#,
                r#"{"id":{"targetCompleted":{"label":"//a:t1"}},"completed":{"success":true}}"#,
                r#"{"id":{"testResult":{"label":"//a:t1"}},"testResult":{"status":"PASSED","testAttemptDurationMillis":"1200"}}"#,
                r#"{"progress":{"stderr":"ERROR: //a:t2 failed\n"}}"#,
            ]
            .join("\n"),
        ));
        app.overlay = OverlayMode::LiveBep;
        let mut term = Terminal::new(TestBackend::new(120, 30)).unwrap();
        term.draw(|f| render(f, &app)).unwrap();
        let text = screen_text(&term).join("\n");
        assert!(text.contains("Live BEP"), "{text}");
        assert!(text.contains("//a:t1"), "{text}");
        assert!(text.contains("ERROR: //a:t2 failed"), "{text}");
    }

    #[test]
    fn waterfall_timeline_overlay_renders_gantt_bars_and_sort_toggle() {
        let mut app = sample_app();
        app.timeline = crate::tui::timeline::parse_chrome_trace(
            r#"{"traceEvents":[
                {"cat":"action processing","name":"Compiling Rust rlib starlift_emit (36 files)","ts":0,"dur":38500000},
                {"cat":"Remote execution queuing time","name":"queue","ts":5000000,"dur":12000000}
            ]}"#,
            360,
        );
        app.overlay = OverlayMode::Timeline;
        let mut term = Terminal::new(TestBackend::new(120, 24)).unwrap();
        term.draw(|f| render(f, &app)).unwrap();
        let text = screen_text(&term).join("\n");
        assert!(text.contains("Waterfall Timeline"), "{text}");
        assert!(text.contains("Batch #360"), "{text}");
        assert!(text.contains("38.5s"), "{text}");
        assert!(text.contains("█"), "{text}");
    }

    #[test]
    fn swimlane_up_down_traverses_across_non_empty_lanes() {
        let mut app = sample_app();
        // Lane 0 has 2 items, lane 1 is empty, lane 2 has 1 item, lane 3 has 2 items.
        let lens = [2, 0, 1, 2];
        app.active_lane = 0;
        app.lane_selected = [0, 0, 0, 0];

        app.step_swimlane_selection(lens, 1);
        assert_eq!((app.active_lane, app.lane_selected[0]), (0, 1));
        // Down at end of lane 0 skips empty lane 1 -> lane 2 item 0.
        app.step_swimlane_selection(lens, 1);
        assert_eq!((app.active_lane, app.lane_selected[2]), (2, 0));
        // Down at end of lane 2 -> lane 3 item 0.
        app.step_swimlane_selection(lens, 1);
        assert_eq!((app.active_lane, app.lane_selected[3]), (3, 0));
        // Up at start of lane 3 -> lane 2 last item (0).
        app.step_swimlane_selection(lens, -1);
        assert_eq!((app.active_lane, app.lane_selected[2]), (2, 0));
        // Up at start of lane 2 skips empty lane 1 -> lane 0 last item (1).
        app.step_swimlane_selection(lens, -1);
        assert_eq!((app.active_lane, app.lane_selected[0]), (0, 1));
    }
}
