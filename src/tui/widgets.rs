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

use super::theme::*;

pub fn render(f: &mut Frame<'_>, app: &AppState) {
    app.bep_scroll.begin_frame();
    app.overlay_scroll.begin_frame();
    app.click_map.begin_frame();
    if app.view == UiView::Overview {
        super::overview::render(f, app);
    } else {
        render_legacy(f, app);
    }
    if app.help && app.view != UiView::Overview {
        render_help_overlay(f, app);
    } else if app.overlay == OverlayMode::Decisions {
        swimlanes::render_decisions_overlay(f, app);
    } else if app.overlay != OverlayMode::None {
        render_overlay(f, app);
    }
    if let Some(ref menu) = app.context_menu {
        render_context_menu(f, app, menu);
    }
}

fn render_context_menu(f: &mut Frame<'_>, app: &AppState, menu: &super::polish::ContextMenu) {
    let area = menu.popup_rect(f.area());
    if area.width < 4 || area.height < 3 {
        return;
    }
    app.click_map.set_modal(area);
    f.render_widget(Clear, area);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(BLUE))
        .style(Style::default().bg(SURFACE_0).fg(WHITE))
        .title(Span::styled(
            menu.title.clone(),
            Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
        ));
    let inner = block.inner(area);
    let inner_w = inner.width as usize;
    let mut lines = Vec::with_capacity(menu.items.len());
    for (idx, item) in menu.items.iter().enumerate() {
        let selected = idx == menu.selected;
        let y = inner.y.saturating_add(idx as u16);
        if y < inner.bottom() && inner.width > 0 {
            app.click_map.push(
                Rect::new(inner.x, y, inner.width, 1),
                super::polish::ClickTarget::MenuItem(idx),
            );
        }
        let prefix = if selected { "▸ " } else { "  " };
        let fg = if item.danger {
            RED
        } else if selected {
            CYAN
        } else {
            WHITE
        };
        let shortcut_fg = if selected { WHITE } else { GRAY };
        let used = prefix.len() + item.label.len() + item.shortcut.len() + 1;
        let pad = " ".repeat(inner_w.saturating_sub(used).max(1));
        let mut line = Line::from(vec![
            Span::styled(prefix, Style::default().fg(CYAN).add_modifier(Modifier::BOLD)),
            Span::styled(item.label, Style::default().fg(fg)),
            Span::raw(pad),
            Span::styled(item.shortcut, Style::default().fg(shortcut_fg)),
            Span::raw(" "),
        ]);
        if selected {
            line = line.style(Style::default().bg(SELECTION_BG).add_modifier(Modifier::BOLD));
        }
        lines.push(line);
    }
    f.render_widget(Paragraph::new(lines).block(block), area);
}

fn render_legacy(f: &mut Frame<'_>, app: &AppState) {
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
    if app.view == UiView::Swimlanes {
        swimlanes::render_swimlanes_body(f, chunks[2], app);
    } else {
        render_split_body(f, chunks[2], app);
    }
    render_footer(f, chunks[3], app);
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

    let quarantined = app
        .queue
        .items
        .iter()
        .filter(|i| i.state.is_active_failure())
        .count();
    let claimable = app
        .dag
        .nodes
        .iter()
        .filter(|n| {
            n.state == LeaseState::Claimable
                || (n.expired && !n.landed && n.state != LeaseState::Reaped)
        })
        .count();

    let mut spans = vec![
        Span::styled(" git-mq ", Style::default().fg(BLUE).add_modifier(Modifier::BOLD)),
        Span::styled("· ", Style::default().fg(GRAY)),
        Span::styled(app.queue.repo_name.clone(), Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
        Span::styled(
            format!(" ({} @ {})  ", app.queue.target_branch, short_sha),
            Style::default().fg(GRAY),
        ),
        Span::styled(daemon_label, Style::default().fg(daemon_color).add_modifier(Modifier::BOLD)),
    ];
    if quarantined > 0 {
        spans.push(Span::raw("  "));
        spans.push(Span::styled(
            format!(" {quarantined} QUARANTINED "),
            Style::default().fg(SURFACE_0).bg(RED).add_modifier(Modifier::BOLD),
        ));
    }
    if claimable > 0 {
        spans.push(Span::raw("  "));
        spans.push(Span::styled(
            format!(" {claimable} CLAIMABLE "),
            Style::default().fg(SURFACE_0).bg(YELLOW).add_modifier(Modifier::BOLD),
        ));
    }
    spans.push(Span::styled(
        format!(
            "   peak {}/hr · p50 {:.0}s · p99 {:.0}s · fail {:.1}%",
            stats.peak_1h_landed,
            stats.verify_latency.p50_secs,
            stats.verify_latency.p99_secs,
            stats.failure_rate * 100.0
        ),
        Style::default().fg(OFF_WHITE),
    ));
    let header = Line::from(spans);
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
    let mut row_targets: Vec<Option<usize>> = Vec::new();
    let mut row_idx: usize = 0;

    push_section(&mut rows, "QUEUED / ACTIVE", queued.len(), BLUE);
    row_targets.push(None);
    for item in queued {
        rows.push(render_item_row(item, selected_item_id));
        row_targets.push(Some(row_idx));
        row_idx += 1;
    }

    push_section(&mut rows, "QUARANTINED", quarantined.len(), RED);
    row_targets.push(None);
    for item in quarantined {
        rows.push(render_item_row(item, selected_item_id));
        row_targets.push(Some(row_idx));
        row_idx += 1;
    }

    push_section(&mut rows, "WORKTREES", stacks.len() + app.extra_worktrees.len(), PURPLE);
    row_targets.push(None);
    for (node, indent, is_last, depth) in &stacks {
        rows.push(render_stack_row(
            node,
            indent,
            *is_last,
            *depth,
            selected_stack_name == Some(node.name.as_str()),
        ));
        row_targets.push(Some(row_idx));
        row_idx += 1;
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
        row_targets.push(None);
    }

    push_section(&mut rows, "RECENT LANDED", landed.len(), GREEN);
    row_targets.push(None);
    for item in landed {
        rows.push(render_item_row(item, selected_item_id));
        row_targets.push(Some(row_idx));
        row_idx += 1;
    }

    let mut y = area.y;
    for (item, target) in rows.iter().zip(row_targets.iter()) {
        let h = item.height() as u16;
        if let Some(idx) = target {
            if y < area.bottom() && h > 0 && area.width > 0 {
                app.click_map.push(
                    Rect::new(area.x, y, area.width, h.min(area.bottom().saturating_sub(y))),
                    super::polish::ClickTarget::ClassicRow(*idx),
                );
            }
        }
        y = y.saturating_add(h);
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

    let line = if let Some(ref confirm) = app.pending_confirm {
        Line::from(vec![
            Span::styled(
                " CONFIRM ",
                Style::default().fg(SURFACE_0).bg(RED).add_modifier(Modifier::BOLD),
            ),
            Span::raw(" "),
            Span::styled(confirm.prompt(), Style::default().fg(YELLOW).add_modifier(Modifier::BOLD)),
        ])
    } else if app.search_mode {
        Line::from(vec![
            Span::styled(
                " SEARCH ",
                Style::default().fg(SURFACE_0).bg(YELLOW).add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!(" /{}", app.search_query), Style::default().fg(WHITE)),
            Span::styled("▏  (Enter keep · Esc clear)", Style::default().fg(GRAY)),
        ])
    } else if let Some(toast) = app.active_toast() {
        Line::from(vec![
            Span::styled(
                toast.badge(),
                Style::default().fg(SURFACE_0).bg(toast.color()).add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!(" {}", toast.msg), Style::default().fg(WHITE)),
        ])
    } else {
        let mut spans = vec![Span::styled(
            " NORMAL ",
            Style::default().fg(SURFACE_0).bg(BLUE).add_modifier(Modifier::BOLD),
        )];
        if !app.search_query.is_empty() {
            spans.push(Span::styled(
                format!(" filter:\"{}\" · Esc clear ·", app.search_query),
                Style::default().fg(YELLOW),
            ));
        }
        let pairs: &[(&str, &str)] = if app.overlay != OverlayMode::None {
            &[
                ("Esc", "close"),
                ("j/k", "scroll"),
                ("g/G", "top/end"),
                ("Tab", "cycle"),
                ("o", "Rex"),
            ]
        } else {
            &[
                ("j/k", "nav"),
                ("/", "filter"),
                ("Enter", "inspect"),
                ("v", "view"),
                ("B", "BEP"),
                ("t", "trace"),
                ("d", "drain"),
                ("r", "retry"),
                ("x", "cancel"),
                ("y", "copy"),
                ("?", "help"),
                ("q", "quit"),
            ]
        };
        let mut used: usize = spans.iter().map(Span::width).sum();
        let max_w = area.width as usize;
        for (k, v) in pairs {
            let chunk_w = k.len() + v.len() + 3;
            if used + chunk_w > max_w {
                break;
            }
            spans.push(Span::styled(format!(" {k} "), Style::default().fg(OFF_WHITE)));
            spans.push(Span::styled((*v).to_string(), Style::default().fg(GRAY)));
            used += chunk_w;
        }
        Line::from(spans)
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

fn render_help_overlay(f: &mut Frame<'_>, app: &AppState) {
    let area = centered_rect(72, 74, f.area());
    app.click_map.set_modal(area);
    f.render_widget(Clear, area);
    let view_name = match app.view {
        UiView::Overview => "Overview",
        UiView::Swimlanes => "Swimlanes",
        UiView::Classic => "Classic",
    };
    let mut lines = vec![Line::default()];
    for (keys, desc) in super::polish::key_help_entries(app.view, app.overview.read_only) {
        lines.push(Line::from(vec![
            Span::styled(
                format!("  {keys:<12}"),
                Style::default().fg(BLUE).add_modifier(Modifier::BOLD),
            ),
            Span::styled(desc, Style::default().fg(WHITE)),
        ]));
    }
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(GREEN))
        .style(Style::default().bg(SURFACE_0).fg(WHITE))
        .title(Span::styled(
            format!(" Keyboard Shortcuts ({view_name}) [? / Esc close] "),
            Style::default().fg(GREEN).add_modifier(Modifier::BOLD),
        ));
    f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }).block(block), area);
}

fn render_overlay(f: &mut Frame<'_>, app: &AppState) {
    let area = centered_rect(86, 78, f.area());
    app.click_map.set_modal(area);
    f.render_widget(Clear, area);

    if app.overlay == OverlayMode::StackDag {
        super::stack_dag::render(f, area, app);
        return;
    }

    if app.overlay == OverlayMode::Activity {
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(CYAN))
            .style(Style::default().bg(SURFACE_0).fg(WHITE))
            .title(Span::styled(
                " Live Activity [Tab: git diff · j/k scroll · Esc / Enter close] ",
                Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
            ));
        let lines = swimlanes::activity_overlay_lines(app);
        let inner = block.inner(area);
        let offset = app.overlay_scroll.record(area, inner.height as usize, lines.len());
        f.render_widget(
            Paragraph::new(lines)
                .wrap(Wrap { trim: false })
                .scroll((offset.min(u16::MAX as usize) as u16, 0))
                .block(block),
            area,
        );
        render_overlay_scroll_badge(f, area, app);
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
            if let Some(b) = app.selected_active() {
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
            if header_parts.is_empty() {
                if let Some(number) = app.selected_batch { header_parts.push(format!("Batch #{number}")); }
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
        | OverlayMode::Timeline
        | OverlayMode::StackDag => return,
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
    let inner = block.inner(area);
    let offset = app.overlay_scroll.record(area, inner.height as usize, lines.len());
    let widget = Paragraph::new(lines)
        .wrap(Wrap { trim: false })
        .scroll((offset.min(u16::MAX as usize) as u16, 0))
        .block(block);
    f.render_widget(widget, area);
    render_overlay_scroll_badge(f, area, app);
}

fn render_overlay_scroll_badge(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    if area.width <= 4 || area.height < 2 {
        return;
    }
    if let Some(label) = app.overlay_scroll.position_label() {
        let text = format!(" j/k · g/G  {label} ");
        let shown = if text.len() + 2 > area.width as usize {
            format!(" {label} ")
        } else {
            text
        };
        let border = Rect::new(area.x + 1, area.bottom() - 1, area.width - 2, 1);
        f.render_widget(Line::styled(shown, CYAN).right_aligned(), border);
    }
}

fn render_bep_overlay(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(BLUE))
        .style(Style::default().bg(SURFACE_0).fg(WHITE))
        .title(Span::styled(
            format!(" {} BEP · Batch #{}  [Tab timeline · L log · o Rex · Esc] ",
                if app.selected_active().is_some() { "Live" } else { "Selected" },
                app.batch_number()),
            Style::default().fg(BLUE).add_modifier(Modifier::BOLD),
        ));
    let inner = block.inner(area);
    f.render_widget(block, area);

    let Some(ref bep) = app.bep else {
        f.render_widget(
            Paragraph::new(" No BEP summary yet. Press L for raw log."),
            inner,
        );
        return;
    };

    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Min(3),
        ])
        .split(inner);

    let spin = match bep.success { Some(true) => "✓", Some(false) => "×", None => live_spinner() };
    let pct = (bep.progress_ratio() * 100.0).round() as u32;
    let status_line = Line::from(vec![
        Span::styled(format!(" {spin} "), Style::default().fg(CYAN).add_modifier(Modifier::BOLD)),
        Span::styled(bep.phase.clone(), Style::default().fg(WHITE).add_modifier(Modifier::BOLD)),
        Span::styled(
            format!(" · {}/{} ({pct}%) · ", bep.accounted(), bep.targets_total),
            Style::default().fg(GRAY),
        ),
        Span::styled(format!("{}✓", bep.passed), Style::default().fg(GREEN)),
        Span::styled(" ", Style::default()),
        Span::styled(
            format!("{}✗", bep.failed),
            Style::default().fg(if bep.failed > 0 { RED } else { GRAY }),
        ),
        Span::styled(format!(" {}⚡", bep.cached), Style::default().fg(GRAY)),
    ]);
    f.render_widget(Paragraph::new(status_line), rows[0]);

    let gauge = Gauge::default()
        .gauge_style(Style::default().fg(if bep.failed > 0 { RED } else { GREEN }).bg(SURFACE_0))
        .ratio(bep.progress_ratio())
        .label(format!("{pct}%"));
    if bep.targets_total > 0 {
        f.render_widget(gauge, rows[1]);
    }
    if bep.skipped > 0 {
        f.render_widget(Paragraph::new(format!(" {} completed · {} skipped", bep.completed,bep.skipped)).style(Style::default().fg(OFF_WHITE)),rows[2]);
    }

    render_bep_results(f, area, rows[3], app, bep, true);
}

pub(super) fn render_bep_results(
    f: &mut Frame<'_>, panel: Rect, body: Rect, app: &AppState, bep: &super::bep::BepSnapshot, expanded: bool,
) {
    let mut lines: Vec<Line<'static>> = Vec::new();
    if !bep.errors.is_empty() {
        lines.push(Line::from(Span::styled(
            " ERRORS",
            Style::default().fg(RED).add_modifier(Modifier::BOLD),
        )));
        for err in bep.errors.iter().rev() {
            lines.push(Line::from(Span::styled(format!("   ✗ {err}"), Style::default().fg(RED))));
        }
        lines.push(Line::from(""));
    }
    lines.push(Line::from(Span::styled(
        " RECENT TESTS",
        Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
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
    let results = Paragraph::new(lines).wrap(Wrap { trim: false });
    let total = results.line_count(body.width);
    let (pane, hint) = if expanded {
        (&app.bep_scroll.details, "↑↓ scroll · PgUp/PgDn · Home/End")
    } else {
        (&app.bep_scroll.preview, "PgUp/PgDn")
    };
    let first = super::bep_scroll::BepScroll::window(pane, f, panel, body, total, hint);
    f.render_widget(results.scroll((first as u16, 0)), body);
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
        .border_style(Style::default().fg(CYAN))
        .style(Style::default().bg(SURFACE_0).fg(WHITE))
        .title(Span::styled(title, Style::default().fg(CYAN).add_modifier(Modifier::BOLD)));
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
        " [0s {:^w$} {:.1}s]  span",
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
            crate::tui::timeline::SpanKind::Compile => CYAN,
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
            task_id: None,
            submitted_by: Some("agent-1".into()),
            session: None,
            title: Some("feat(api): add rate limiting".into()),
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
            task_id: None,
            submitted_by: None,
            session: None,
            title: Some("fix(auth): broken token check".into()),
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
                        locks: vec![],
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
                        locks: vec![],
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
            bep_scroll: Default::default(),
            overlay_scroll: Default::default(),
            click_map: Default::default(),
            selected_batch: None,
            timeline: None,
            timeline_sort_by_dur: true,
            flywheel: crate::tui::swimlanes::FlywheelSnapshot::default(),
            overview: Default::default(),
            view: UiView::Classic,
            active_lane: 1,
            lane_selected: [0; 4],
            selected: 0,
            stack_dag_selected: 0,
            overlay: OverlayMode::None,
            help: false,
            search_mode: false,
            search_query: String::new(),
            status_msg: "Ready".into(),
            toast: None,
            pending_confirm: None,
            context_menu: None,
            pending_action: None,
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
            task_id: None,
            submitted_by: None,
            session: None,
            title: Some("chore: superseded".into()),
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
            locks: vec![],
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
            locks: vec![],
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

    #[test]
    fn overview_keeps_selection_when_items_move_and_searches_older_landings() {
        use crate::tui::overview::Overview;
        let mut app = sample_app();
        app.view = UiView::Overview;
        Overview::rebuild(&mut app, true);
        assert_eq!(app.current_item().unwrap().id, "bad-2");
        app.overview.step(1);
        assert_eq!(app.current_item().unwrap().id, "api-1");
        app.queue.items[0].state = ItemState::Landed;
        app.queue.items[0].finished_at = Some(200);
        Overview::rebuild(&mut app, false);
        assert_eq!(app.current_item().unwrap().id, "api-1");
        for i in 0..20 {
            let mut it = app.queue.items[0].clone();
            it.id = format!("other-{i}");
            it.submitted_by = None;
            it.finished_at = Some(300-i);
            app.queue.items.push(it);
        }
        app.overview.tab = 3;
        Overview::rebuild(&mut app, true);
        assert_eq!(app.current_item().unwrap().id, "other-0");
        app.search_query = "agent-1".into();
        Overview::rebuild(&mut app, true);
        assert_eq!(app.current_item().unwrap().id, "api-1");
        app.search_query = "no-such-match".into();
        Overview::rebuild(&mut app, true);
        assert!(app.current_row().is_none());
    }

    #[test]
    fn overview_shows_failures_blockers_and_verification_at_both_widths() {
        use crate::core::state::{ActiveBatch, GateProgress};
        use crate::tui::overview::Overview;
        let mut app = sample_app();
        app.view = UiView::Overview;
        app.overview.read_only = true;
        app.status_msg.clear();
        app.selected_batch = Some(43);
        app.queue.active_batch = Some(ActiveBatch {
            batch_number: 43,
            items: vec!["testing".into()],
            started_at: now_unix(),
            base_sha: "1234".into(),
            current_gate: Some("unit".into()),
            gates: vec![GateProgress { name: "unit".into(), status: "running".into(), elapsed_secs: 2 }],
            bisect_tree: None,
            fast_lane_overtakes: 0,
        });
        app.overview.blocked.push(("api-1".into(), "bad-2".into()));
        app.queue.items[0].title = Some("界".repeat(120));
        Overview::rebuild(&mut app, true);
        for (w, h) in [(80, 24), (136, 36), (36, 8), (22, 6)] {
            let mut term = Terminal::new(TestBackend::new(w, h)).unwrap();
            term.draw(|f| render(f, &app)).unwrap();
            if w >= 80 {
                let text = screen_text(&term).join("\n");
                for expected in ["Batch #43", "unit", "read only", "Blocked", "cargo test failed", "Enter failure"] {
                    assert!(text.contains(expected), "missing {expected} at {w}×{h}\n{text}");
                }
            }
        }
    }

    #[test]
    fn pipeline_tracks_submission_and_shows_selected_bep() {
        use crate::tui::overview::Overview;
        let mut app = sample_app();
        app.view = UiView::Overview;
        app.status_msg.clear();
        let mut submission = app.queue.items.remove(0);
        submission.branch = "api".into();
        app.queue.items.clear();
        Overview::rebuild(&mut app, true);
        assert!(matches!(app.current_row(), Some(SelectableRow::Stack(n)) if n.name == "api"));
        app.dag.nodes[1].submitted_item_id = Some(submission.id.clone());
        app.queue.items.push(submission);
        app.selected_batch = Some(14);
        app.bep = Some(crate::tui::bep::parse_bep_ndjson(
            r#"{"configured":{}}
{"configured":{}}
{"completed":{"success":true}}
{"id":{"testResult":{"label":"//lib:spec"}},"testResult":{"status":"PASSED"}}"#
        ));
        Overview::rebuild(&mut app, false);
        assert_eq!(app.current_item().unwrap().id, "api-1");
        app.queue.items[0].state = ItemState::Testing;
        Overview::rebuild(&mut app, false);
        assert_eq!(app.current_item().unwrap().state, ItemState::Testing);
        for (width, height) in [(80,24),(135,35)] {
            let mut term = Terminal::new(TestBackend::new(width, height)).unwrap();
            term.draw(|f| render(f, &app)).unwrap();
            let text = screen_text(&term).join("\n");
            for needle in ["Queued  →  Verifying", "WORKTREES (1)", "QUEUED (0)", "VERIFYING (1)",
                "LANDED (0)", "Batch #14", "BEP", "50%", "1 / 2 targets", "//lib:spec"] {
                assert!(text.contains(needle), "missing {needle}\n{text}");
            }
        }
        app.overview.move_stage(false);
        assert!(matches!(app.current_row(), Some(SelectableRow::Stack(_))));
        app.overview.move_stage(true);
        assert_eq!(app.current_item().unwrap().id, "api-1");
    }

    #[test]
    fn selected_batch_drives_bep_log_and_trace_even_with_a_different_live_batch() {
        use crate::tui::{batch::BatchReader, overview::Overview, MqPaths};
        use crate::core::state::ActiveBatch;
        let dir = tempfile::tempdir().unwrap();
        let paths = MqPaths::from_common_dir(dir.path());
        paths.ensure_dirs().unwrap();
        std::fs::write(&paths.events_file, concat!(
            "{\"ts\":122,\"kind\":\"quarantined\",\"item_id\":\"bad-2\",\"batch_number\":4}\n",
            "{\"ts\":123,\"kind\":\"landed\",\"item_id\":\"api-1\",\"batch_number\":5}\n",
        )).unwrap();
        for n in [4,5,6] {
            let stem = format!("batch-{n}-verify");
            std::fs::write(paths.logs_dir.join(format!("{stem}.log")), format!("log {n}\n")).unwrap();
            let event = serde_json::json!({
                "id":{"testResult":{"label":format!("//test:{n}")}},
                "testResult":{"status":"PASSED","testAttemptDurationMillis":"100"}
            });
            std::fs::write(paths.logs_dir.join(format!("{stem}.summary.json")), event.to_string()).unwrap();
        }
        let mut app = sample_app();
        app.view = UiView::Overview;
        app.overlay = OverlayMode::Timeline;
        app.queue.items[0].state = ItemState::Landed;
        let mut testing = app.queue.items[0].clone();
        testing.id = "testing".into();
        testing.state = ItemState::Testing;
        app.queue.items.push(testing);
        app.queue.active_batch = Some(ActiveBatch {
            batch_number: 6, items: vec!["testing".into()], started_at: 124,
            gates: vec![], base_sha: "abc123".into(), current_gate: Some("verify".into()), bisect_tree: None, fast_lane_overtakes: 0,
        });
        let mut reader = BatchReader::default();
        Overview::rebuild(&mut app,true);
        for (expected,refresh) in [(4,true),(6,false),(5,false)] {
            reader.sync(&mut app,&paths,refresh);
            assert_eq!(app.selected_batch,Some(expected));
            assert_eq!(app.bep.as_ref().unwrap().tests[0].label,format!("//test:{expected}"));
            assert_eq!(app.log_cache,format!("log {expected}"));
            assert_eq!(app.timeline.as_ref().unwrap().batch_number,expected);
            if expected == 4 {
                assert!(app.overview.jump_to_batch());
            } else {
                app.overview.move_stage(true);
            }
        }
        // From quarantine jump once more to the worktree column.
        app.overview.move_stage(true);
        reader.sync(&mut app,&paths,false);
        assert!(app.bep.is_none() && app.timeline.is_none() && app.log_cache.is_empty());
        assert!(app.selected_batch.is_none());
        app.overview.jump_to_batch();
        reader.sync(&mut app,&paths,false);
        assert_eq!(app.selected_batch,Some(6));
        app.queue.items[2].state = ItemState::Queued;
        Overview::rebuild(&mut app,false);
        reader.sync(&mut app,&paths,false);
        assert!(app.selected_batch.is_none());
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
        app.dag.nodes[1].meta.group = Some("FW-0006".into());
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
    fn bep_scroll_keeps_selection_and_pins_progress_in_both_views() {
        use crate::tui::{bep::parse_bep_ndjson, overview::Overview};
        use crossterm::event::{KeyCode, KeyModifiers, MouseEvent, MouseEventKind};

        let mut app = sample_app();
        app.view = UiView::Overview;
        Overview::rebuild(&mut app, true);
        let selected = app.overview.index;
        app.selected_batch = Some(14);
        let mut events = String::from("{\"configured\":{}}\n{\"completed\":{\"success\":true}}\n");
        for n in 0..50 {
            events.push_str(&format!(
                "{{\"id\":{{\"testResult\":{{\"label\":\"//test:{n:02}\"}}}},\"testResult\":{{\"status\":\"PASSED\"}}}}\n"
            ));
        }
        app.bep = Some(parse_bep_ndjson(&events));
        let mut term = Terminal::new(TestBackend::new(80, 24)).unwrap();
        let mut draw = |app: &AppState| {
            term.draw(|f| render(f, app)).unwrap();
            screen_text(&term)
        };
        let rows = draw(&app);
        let row = rows.iter().position(|l| l.contains("//test:49")).unwrap();
        assert!(!app.scroll_bep(KeyCode::Down));
        let mut wheel = MouseEvent {
            kind: MouseEventKind::ScrollDown,
            column: 5,
            row: 0,
            modifiers: KeyModifiers::NONE,
        };
        app.wheel_bep(wheel);
        assert_eq!(draw(&app)[row], rows[row]);
        wheel.row = row as u16;
        app.wheel_bep(wheel);
        assert!(draw(&app)[row].contains("//test:48"));
        assert!(app.scroll_bep(KeyCode::PageDown));
        assert!(draw(&app)[row].contains("//test:47"));
        // An incoming test must not displace the result being read.
        events.push_str(r#"{"id":{"testResult":{"label":"//test:50"}},"testResult":{"status":"PASSED"}}"#);
        app.bep = Some(parse_bep_ndjson(&events));
        assert!(draw(&app)[row].contains("//test:47"));

        app.overlay = OverlayMode::LiveBep;
        assert!(draw(&app).join("\n").contains("//test:50"));
        for key in [KeyCode::Char('j'), KeyCode::Up, KeyCode::End, KeyCode::Down] {
            assert!(app.scroll_bep(key));
        }
        let bottom = draw(&app).join("\n");
        assert!(bottom.contains("//test:00") && bottom.contains("100%"), "{bottom}");
        assert!(!bottom.contains("//test:50"));
        assert!(app.scroll_bep(KeyCode::Home));
        assert!(draw(&app).join("\n").contains("//test:50"));
        app.overlay = OverlayMode::None;
        assert!(draw(&app)[row].contains("//test:47"));
        assert_eq!(app.overview.index, selected);
    }

    #[test]
    fn live_bep_overlay_renders_progress_tests_and_errors() {
        let mut app = sample_app();
        app.selected_batch = Some(8);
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
        assert!(text.contains("Selected BEP"), "{text}");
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

    #[test]
    fn polish_toast_confirm_and_universal_help_render_across_views() {
        use crate::tui::overview::Overview;
        use crate::tui::polish::{PendingConfirm, ToastKind};

        let mut app = sample_app();
        let mut term = Terminal::new(TestBackend::new(90, 24)).unwrap();

        // 1. Toast renders visibly without being clipped behind key hints.
        app.set_toast(ToastKind::Ok, "Re-enqueued api-1");
        for view in [UiView::Classic, UiView::Swimlanes, UiView::Overview] {
            app.view = view;
            if view == UiView::Overview {
                Overview::rebuild(&mut app, true);
            }
            term.draw(|f| render(f, &app)).unwrap();
            let text = screen_text(&term).join("\n");
            assert!(text.contains("OK") && text.contains("Re-enqueued api-1"), "{view:?}:\n{text}");
        }

        // 2. Inline destructive confirm renders in footer with stacked count.
        app.pending_confirm = Some(PendingConfirm {
            item_id: "api-1".into(),
            stacked_dependents: 2,
        });
        for view in [UiView::Classic, UiView::Overview] {
            app.view = view;
            term.draw(|f| render(f, &app)).unwrap();
            let text = screen_text(&term).join("\n");
            assert!(
                text.contains("CONFIRM") && text.contains("Cancel api-1 (+2 stacked)? [y/N]"),
                "{view:?}:\n{text}"
            );
        }
        app.pending_confirm = None;

        // 3. Universal '?' help works in Swimlanes and Classic as well as Overview.
        app.help = true;
        for view in [UiView::Swimlanes, UiView::Classic, UiView::Overview] {
            app.view = view;
            term.draw(|f| render(f, &app)).unwrap();
            let text = screen_text(&term).join("\n");
            assert!(text.contains("Switch layout"), "{view:?}:\n{text}");
        }
    }

    #[test]
    fn polish_stable_selection_survives_refresh_insertions() {
        let mut app = sample_app();
        app.view = UiView::Classic;
        // Select the second item ("auth-2" or stack node) and capture key.
        app.selected = 1;
        let key = app.selection_key().expect("selection key");

        // Insert a brand-new queued item at the front of the queue (shifting indices +1).
        let mut newcomer = app.queue.items[0].clone();
        newcomer.id = "new-0".into();
        newcomer.branch = "feat/new-0".into();
        app.queue.items.insert(0, newcomer);

        app.restore_selection(Some(&key));
        assert_eq!(app.selection_key().as_deref(), Some(key.as_str()));
        assert_eq!(app.selected, 2);
    }

    #[test]
    fn polish_overlay_scroll_and_main_list_mouse_wheel() {
        use crossterm::event::{KeyCode, KeyModifiers, MouseEvent, MouseEventKind};

        let mut app = sample_app();
        app.view = UiView::Classic;
        app.overlay = OverlayMode::LiveLog;
        app.log_cache = (1..=60)
            .map(|i| format!("log-line-{i:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut term = Terminal::new(TestBackend::new(80, 20)).unwrap();
        term.draw(|f| render(f, &app)).unwrap();
        let top = screen_text(&term).join("\n");
        assert!(top.contains("log-line-01"), "{top}");
        assert!(top.contains("/ 60"), "{top}");

        // Scroll to end with 'G'
        assert!(app.overlay_scroll.handle_key(KeyCode::Char('G'), KeyModifiers::SHIFT));
        term.draw(|f| render(f, &app)).unwrap();
        let bottom = screen_text(&term).join("\n");
        assert!(bottom.contains("log-line-60"), "{bottom}");
        assert!(!bottom.contains("log-line-01"), "{bottom}");

        // Close overlay and verify mouse wheel scrolls main list selection.
        app.overlay = OverlayMode::None;
        app.selected = 0;
        app.handle_mouse_scroll(MouseEvent {
            kind: MouseEventKind::ScrollDown,
            column: 10,
            row: 10,
            modifiers: KeyModifiers::NONE,
        });
        assert_eq!(app.selected, 1);
    }

    #[test]
    fn polish_attention_pills_adaptive_poll_and_esc_cascade() {
        use crate::tui::overview::Overview;
        use crate::tui::polish::{PendingConfirm, ACTIVE_POLL_INTERVAL, IDLE_POLL_INTERVAL};

        let mut app = sample_app();
        // Idle when nothing is testing and no active_batch.
        assert_eq!(app.poll_interval(), IDLE_POLL_INTERVAL);
        app.queue.items[0].state = ItemState::Testing;
        assert_eq!(app.poll_interval(), ACTIVE_POLL_INTERVAL);

        // Attention pills in header: sample_app has 1 quarantined item; mark a node claimable.
        app.dag.nodes[1].state = LeaseState::Claimable;
        let mut term = Terminal::new(TestBackend::new(120, 24)).unwrap();
        app.view = UiView::Classic;
        term.draw(|f| render(f, &app)).unwrap();
        let classic = screen_text(&term).join("\n");
        assert!(classic.contains("1 QUARANTINED"), "{classic}");
        assert!(classic.contains("1 CLAIMABLE"), "{classic}");

        app.view = UiView::Overview;
        Overview::rebuild(&mut app, true);
        term.draw(|f| render(f, &app)).unwrap();
        let ov = screen_text(&term).join("\n");
        assert!(ov.contains("1 failed") && ov.contains("1 claimable"), "{ov}");

        // Esc cascade unwinds one layer per call.
        app.pending_confirm = Some(PendingConfirm {
            item_id: "api-1".into(),
            stacked_dependents: 0,
        });
        app.help = true;
        app.overlay = OverlayMode::LiveLog;
        app.search_query = "api".into();

        assert!(app.handle_esc());
        assert!(app.pending_confirm.is_none() && app.help);
        assert!(app.handle_esc());
        assert!(!app.help && app.overlay == OverlayMode::LiveLog);
        assert!(app.handle_esc());
        assert!(app.overlay == OverlayMode::None && app.search_query == "api");
        assert!(app.handle_esc());
        assert!(app.search_query.is_empty());
        assert!(!app.handle_esc());
    }

    #[test]
    fn polish_mouse_clicks_select_tabs_rows_lanes_double_click_and_dismiss_modals() {
        use std::time::{Duration, Instant};
        use crate::tui::overview::Overview;

        let mut app = sample_app();
        let mut term = Terminal::new(TestBackend::new(120, 28)).unwrap();

        // 1. Overview: click tab "2 Queue" switches tab from 0 -> 1.
        app.view = UiView::Overview;
        Overview::rebuild(&mut app, true);
        term.draw(|f| render(f, &app)).unwrap();
        let tab_line = screen_text(&term)[1].clone();
        let queue_col = tab_line.find("2 Queue").expect("Queue tab") as u16 + 1;
        let t0 = Instant::now();
        assert!(app.handle_left_click(queue_col, 1, t0));
        assert_eq!(app.overview.tab, 1);

        // 2. Overview list: click second row in the left list pane selects index 1; double-click opens inspector.
        term.draw(|f| render(f, &app)).unwrap();
        let rows = screen_text(&term);
        let second_row = rows
            .iter()
            .position(|l| {
                let left: String = l.chars().take(60).collect();
                left.contains("feat/api") || left.contains("api-1") || left.contains("rate limiting")
            })
            .expect("second list row") as u16;
        assert!(app.handle_left_click(6, second_row, t0 + Duration::from_secs(1)));
        assert_eq!(app.overview.index, 1);
        assert_eq!(app.overlay, OverlayMode::None);
        assert!(app.handle_left_click(6, second_row, t0 + Duration::from_millis(1150)));
        assert_ne!(app.overlay, OverlayMode::None);

        // 3. Clicking outside the open overlay dismisses it.
        term.draw(|f| render(f, &app)).unwrap();
        assert!(app.handle_left_click(0, 0, t0 + Duration::from_secs(2)));
        assert_eq!(app.overlay, OverlayMode::None);

        // 4. Swimlanes: clicking a lane column switches active_lane.
        app.view = UiView::Swimlanes;
        app.active_lane = 0;
        term.draw(|f| render(f, &app)).unwrap();
        // Column 1 (WORKTREES) starts at 25% of width 120 -> x = 35, y = 8.
        assert!(app.handle_left_click(35, 8, t0 + Duration::from_secs(3)));
        assert_eq!(app.active_lane, 1);

        // 5. Classic: clicking a row selects it.
        app.view = UiView::Classic;
        app.selected = 0;
        term.draw(|f| render(f, &app)).unwrap();
        let classic = screen_text(&term);
        let q_row = classic
            .iter()
            .position(|l| {
                let left: String = l.chars().take(60).collect();
                left.contains("feat/auth") || left.contains("broken token")
            })
            .expect("quarantined row") as u16;
        assert!(app.handle_left_click(5, q_row, t0 + Duration::from_secs(4)));
        assert_eq!(app.selected, 1);
    }

    #[test]
    fn polish_right_click_opens_context_menu_and_clicking_item_queues_action() {
        use std::time::Instant;
        use crate::tui::polish::ContextAction;

        let mut app = sample_app();
        app.view = UiView::Classic;
        app.selected = 0;
        let mut term = Terminal::new(TestBackend::new(120, 28)).unwrap();
        term.draw(|f| render(f, &app)).unwrap();

        // Right-click on the quarantined row ("feat/auth"): selects it AND opens context menu.
        let classic = screen_text(&term);
        let q_row = classic
            .iter()
            .position(|l| {
                let left: String = l.chars().take(60).collect();
                left.contains("feat/auth") || left.contains("broken token")
            })
            .expect("quarantined row") as u16;
        assert!(app.handle_right_click(8, q_row));
        assert_eq!(app.selected, 1);
        assert!(app.context_menu.is_some());

        // Render the floating context menu and verify context-sensitive actions appear.
        term.draw(|f| render(f, &app)).unwrap();
        let screen = screen_text(&term);
        let joined = screen.join("\n");
        assert!(joined.contains("Retry Submission"), "{joined}");
        assert!(joined.contains("Cancel…"), "{joined}");

        // Left-click "Retry Submission" inside the menu -> queues ContextAction::Retry and closes menu.
        let retry_row = screen
            .iter()
            .position(|l| l.contains("Retry Submission"))
            .expect("Retry Submission row") as u16;
        let retry_col = screen[retry_row as usize]
            .find("Retry Submission")
            .expect("Retry col") as u16
            + 2;
        assert!(app.handle_left_click(retry_col, retry_row, Instant::now()));
        assert!(app.context_menu.is_none());
        assert_eq!(app.pending_action, Some(ContextAction::Retry));

        // Right-click again and click outside to dismiss without queuing an action.
        app.pending_action = None;
        assert!(app.handle_right_click(20, q_row));
        term.draw(|f| render(f, &app)).unwrap();
        assert!(app.handle_left_click(0, 0, Instant::now()));
        assert!(app.context_menu.is_none());
        assert!(app.pending_action.is_none());
    }

    #[test]
    fn polish_context_menu_hover_updates_selection_and_uses_truthful_rex_labels() {
        use crossterm::event::{KeyModifiers, MouseEvent, MouseEventKind};

        let mut app = sample_app();
        app.view = UiView::Classic;
        let mut term = Terminal::new(TestBackend::new(120, 28)).unwrap();
        term.draw(|f| render(f, &app)).unwrap();

        // Quarantined item "bad-2" has no linked worktree and no gate log -> "View Commit in Rex".
        let classic = screen_text(&term);
        let q_row = classic
            .iter()
            .position(|l| {
                let left: String = l.chars().take(60).collect();
                left.contains("feat/bad") || left.contains("broken token")
            })
            .expect("quarantined row") as u16;
        assert!(app.handle_right_click(8, q_row));
        term.draw(|f| render(f, &app)).unwrap();
        let screen = screen_text(&term);
        let joined = screen.join("\n");
        assert!(joined.contains("View Commit in Rex"), "{joined}");
        assert!(!joined.contains("Open in Rex"), "{joined}");

        // Hovering over "Cancel…" updates menu.selected to that row.
        let cancel_row = screen
            .iter()
            .position(|l| l.contains("Cancel…"))
            .expect("Cancel row") as u16;
        let cancel_col = screen[cancel_row as usize]
            .find("Cancel…")
            .expect("Cancel col") as u16
            + 1;
        let hover = MouseEvent {
            kind: MouseEventKind::Moved,
            column: cancel_col,
            row: cancel_row,
            modifiers: KeyModifiers::NONE,
        };
        assert!(app.handle_mouse(hover));
        let sel = app.context_menu.as_ref().unwrap().selected;
        assert_eq!(
            app.context_menu.as_ref().unwrap().items[sel].label,
            "Cancel…"
        );
        // Hovering over the same row again is a no-op (returns false to avoid extra redraws).
        assert!(!app.handle_mouse(hover));

        // Right-click-drag over another menu row also updates hover selection.
        let retry_row = screen
            .iter()
            .position(|l| l.contains("Retry Submission"))
            .expect("Retry row") as u16;
        let drag = MouseEvent {
            kind: MouseEventKind::Drag(crossterm::event::MouseButton::Right),
            column: cancel_col,
            row: retry_row,
            modifiers: KeyModifiers::NONE,
        };
        assert!(app.handle_mouse(drag));
        let sel = app.context_menu.as_ref().unwrap().selected;
        assert_eq!(
            app.context_menu.as_ref().unwrap().items[sel].label,
            "Retry Submission"
        );

        // On queued item "api-1" (which has linked worktree "api"), menu offers "Open Worktree in Rex".
        app.context_menu = None;
        app.selected = 0;
        let menu = app.build_context_menu(10, 5);
        assert!(menu.items.iter().any(|i| i.label == "Open Worktree in Rex"));

        // When a batch is selected, menu offers "Open Verification in Rex" and "Open in otel-explorer".
        app.selected_batch = Some(42);
        let batched = app.build_context_menu(10, 5);
        assert!(batched.items.iter().any(|i| i.label == "Open Verification in Rex"));
        assert!(batched.items.iter().any(|i| i.label == "Open in otel-explorer"));
    }

    #[test]
    fn polish_stack_dag_overlay_renders_tree_navigates_and_jumps() {
        let mut app = sample_app();
        app.view = UiView::Classic;
        app.selected = 0;

        // Open Stack & Dependency DAG overlay ('S'): shows tree connectors for stacked worktrees.
        app.open_stack_dag();
        assert_eq!(app.overlay, OverlayMode::StackDag);

        let mut term = Terminal::new(TestBackend::new(110, 24)).unwrap();
        term.draw(|f| render(f, &app)).unwrap();
        let text = screen_text(&term).join("\n");
        assert!(text.contains("Stack & Dependency DAG"), "{text}");
        assert!(text.contains("auth"), "{text}");
        assert!(text.contains("└─") || text.contains("├─"), "{text}");

        // Navigate down to "auth" and jump to it.
        app.stack_dag_selected = 0;
        let rows = crate::tui::stack_dag::build_rows(&app);
        let auth_pos = rows
            .iter()
            .position(|r| r.lease_name.as_deref() == Some("auth"))
            .expect("auth in stack dag");
        app.stack_dag_selected = auth_pos;
        assert!(app.jump_to_stack_dag_selection());
        assert_eq!(app.overlay, OverlayMode::None);
        assert!(matches!(
            app.current_row(),
            Some(SelectableRow::Stack(n)) if n.name == "auth"
        ));
    }

    #[test]
    fn polish_overview_and_stack_dag_display_worktree_goal_and_owner_identity() {
        use crate::tui::overview::Overview;

        let mut app = sample_app();
        app.dag.nodes[0].meta.goal = Some("Fix D3D9 resize".into());
        app.dag.nodes[0].owner = Some("gemini-neon".into());
        app.view = UiView::Overview;
        app.overview.tab = 2; // Worktrees tab
        Overview::rebuild(&mut app, true);

        let mut term = Terminal::new(TestBackend::new(120, 24)).unwrap();
        term.draw(|f| render(f, &app)).unwrap();
        let text = screen_text(&term).join("\n");
        assert!(text.contains("Fix D3D9 resize"), "{text}");
        assert!(text.contains("gemini-neon"), "{text}");

        // Selecting that worktree also shows Goal + Identity in the Inspector.
        app.overview.step(1);
        term.draw(|f| render(f, &app)).unwrap();
        let detail = screen_text(&term).join("\n");
        assert!(detail.contains("Identity") && detail.contains("gemini-neon"), "{detail}");

        app.open_stack_dag();
        term.draw(|f| render(f, &app)).unwrap();
        let dag_text = screen_text(&term).join("\n");
        assert!(dag_text.contains("Fix D3D9 resize"), "{dag_text}");
    }
}
