//! The same submission moves from left to right. Quarantine is a separate
//! branch off verification, never counted as queued or landed.
use super::*;
use crate::tui::SelectableRow;

const STAGES: [&str; 5] = ["Worktrees", "Queued", "Verifying", "Landed", "Quarantine"];
const COLORS: [Color; 5] = [CYAN, YELLOW, BLUE, GREEN, RED];

fn stage(entry: &LaneEntry) -> usize {
    match entry {
        LaneEntry::Item(i) => match i.state {
            ItemState::Queued => 1,
            ItemState::Testing => 2,
            ItemState::Landed => 3,
            ItemState::Quarantined(_) => 4,
        },
        _ => 0,
    }
}

impl Overview {
    // Compare actual refreshes only. Filtering and changing tabs are not moves.
    pub(super) fn record_move(&mut self, rows: &[(usize, LaneEntry)]) {
        let before: std::collections::HashMap<_, _> = self
            .rows
            .iter()
            .map(|(_, e)| (identity(e), stage(e)))
            .collect();
        for (_, entry) in rows {
            let LaneEntry::Item(item) = entry else {
                continue;
            };
            let from = before.get(&identity(entry)).copied().or_else(|| {
                if item.state.is_terminal() {
                    return None;
                }
                before.get(&(1, item.lease_id.as_deref()?)).copied()
            });
            let to = stage(entry);
            if let Some(from) = from.filter(|s| *s != to) {
                self.movement = Some((
                    std::time::Instant::now(),
                    Line::from(vec![
                        bold(format!("  {}  ", short(&item.sha)), WHITE),
                        span(STAGES[from], COLORS[from]),
                        bold("  →  ", OFF_WHITE),
                        bold(STAGES[to], COLORS[to]),
                        span(
                            format!("    {}", item.title.as_deref().unwrap_or(&item.branch)),
                            WHITE,
                        ),
                    ]),
                ));
                break;
            }
        }
    }

    pub fn move_stage(&mut self, forward: bool) {
        let Some(current) = self.current().map(stage) else {
            return;
        };
        for distance in 1..5 {
            let next = (current + if forward { distance } else { 5 - distance }) % 5;
            if let Some(i) = self.rows.iter().position(|(_, e)| stage(e) == next) {
                self.index = i;
                return;
            }
        }
    }
}

fn board(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let ui = &app.overview;
    let now = now_unix();
    let mut columns: [Vec<_>; 5] = Default::default();
    for (index, (_, e)) in ui.rows.iter().enumerate() {
        columns[stage(e)].push((index, e));
    }
    let [main, failed] = Layout::vertical([
        Constraint::Fill(1),
        Constraint::Length(u16::from(!columns[4].is_empty())),
    ])
    .areas(area);
    let lanes = Layout::horizontal([Constraint::Fill(1); 4]).split(main);
    for (s, col) in lanes.iter().copied().enumerate() {
        let entries = &columns[s];
        let w = col.width.saturating_sub(2) as usize;
        let active = entries.iter().position(|(i, _)| *i == ui.index);
        let accent = COLORS[s];
        let count = if s == 3 {
            app.queue
                .items
                .iter()
                .filter(|i| i.state == ItemState::Landed)
                .count()
        } else {
            entries.len()
        };
        let arrow = if s < 3 { " → " } else { " " };
        let title = format!(" {} ({count}){arrow}", STAGES[s].to_uppercase());
        let block = panel(
            bold(title, accent),
            if active.is_some() { accent } else { BORDER },
        );
        let mut lines = Vec::new();
        if entries.is_empty() {
            let (one, two) = match s {
                0 => ("No active leases", "git mq wt new"),
                1 => ("Nothing waiting", "git mq submit"),
                2 => ("No batch running", "Gates idle"),
                _ => ("No landings yet", ""),
            };
            lines.push(Line::from(span(format!(" {one}"), GRAY)));
            lines.push(Line::from(span(format!(" {two}"), GRAY)));
        } else {
            let inner = block.inner(col);
            let height = main.height.saturating_sub(2) as usize;
            let stride = if height >= 6 { 2 } else { 1 };
            let slots = (height / stride).max(1);
            let start = active.unwrap_or(0).saturating_sub(slots - 1);
            for (slot_i, (index, e)) in entries.iter().skip(start).take(slots).enumerate() {
                let y = inner.y.saturating_add((slot_i * stride) as u16);
                let h = (stride as u16).min(inner.bottom().saturating_sub(y));
                if h > 0 && inner.width > 0 {
                    app.click_map.push(
                        Rect::new(inner.x, y, inner.width, h),
                        crate::tui::polish::ClickTarget::OverviewRow(*index),
                    );
                }
                let selected = *index == ui.index;
                let row = describe(app, e, now);
                let glyph = match e {
                    LaneEntry::Worktree(n, _) if n.state == LeaseState::Claimable || n.expired => {
                        "!"
                    }
                    LaneEntry::Worktree(n, _) if n.state == LeaseState::Active => live_spinner(),
                    LaneEntry::Item(i) if i.state == ItemState::Testing => live_spinner(),
                    LaneEntry::Item(i) if i.state == ItemState::Landed => "✓",
                    _ => "○",
                };
                let mut title = Line::from(vec![
                    span(if selected { "▸" } else { " " }, WHITE),
                    bold(
                        format!("{glyph} "),
                        if glyph == "!" { YELLOW } else { accent },
                    ),
                    span(fit(row.title, w.saturating_sub(3)), WHITE),
                ]);
                let (info, color) = match e {
                    LaneEntry::Worktree(n, _) if n.state == LeaseState::Claimable || n.expired => {
                        (row.state.to_string(), YELLOW)
                    }
                    LaneEntry::Item(i) if ui.blocker(&i.id).is_some() => ("Blocked".into(), YELLOW),
                    LaneEntry::Item(i) if s == 3 => (short(&i.sha).to_string(), GREEN),
                    _ if row.owner.is_empty() => (row.state.to_string(), accent),
                    _ => (row.owner.to_string(), accent),
                };
                let time = if w >= 24 {
                    row.time
                } else {
                    row.time.split_whitespace().next().unwrap_or("").to_string()
                };
                let mut meta = Line::from(vec![
                    span(" ", OFF_WHITE),
                    span(fit(&info, w.saturating_sub(time.len() + 3)), color),
                    span(format!(" {time} "), GRAY),
                ]);
                if selected {
                    title = title.bg(SELECTION_BG);
                    meta = meta.bg(SELECTION_BG);
                }
                lines.push(title);
                if stride == 2 {
                    lines.push(meta);
                }
            }
            if lines.len() < height && entries.len() > slots {
                lines.push(Line::from(span(
                    format!(" {}–{} of {}", start + 1, start + slots, entries.len()),
                    OFF_WHITE,
                )));
            }
        }
        f.render_widget(Paragraph::new(lines).block(block), col);
    }
    if let Some((i, e)) = columns[4]
        .iter()
        .find(|(i, _)| *i == ui.index)
        .or(columns[4].first())
    {
        app.click_map.push(failed, crate::tui::polish::ClickTarget::OverviewRow(*i));
        let row = describe(app, e, now);
        bar(
            f,
            failed,
            Line::from(vec![
                bold(if *i == ui.index { "▸" } else { " " }, RED),
                bold(format!("↳ Quarantine {}   ", columns[4].len()), RED),
                span(row.title, WHITE),
            ]),
        );
    }
}

fn verification(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let w = area.width.saturating_sub(2) as usize;
    if app.selected_batch.is_none() {
        let message = match app.current_row() {
            Some(SelectableRow::Item(i)) if i.state == ItemState::Queued => {
                "Waiting for a verification batch."
            }
            Some(SelectableRow::Stack(_)) => "No verification batch for this worktree.",
            _ => "No verification batch for this selection.",
        };
        let block = panel(bold(" BEP ", BLUE), BORDER);
        f.render_widget(
            Paragraph::new(Line::from(vec![
                span(format!(" {message}  "), OFF_WHITE),
                bold("g", CYAN),
                span(" live or latest", GRAY),
            ]))
            .block(block)
            .wrap(Wrap { trim: true }),
            area,
        );
        return;
    }
    let mut head = vec![];
    if let Some(b) = app.selected_active() {
        head.push(bold(format!(" ● Batch #{}  ", b.batch_number), BLUE));
        head.push(span(
            format!("{}  ", duration(now_unix().saturating_sub(b.started_at))),
            WHITE,
        ));
        for g in &b.gates {
            let (symbol, color) = match g.status.as_str() {
                "passed" => ("✓", GREEN),
                "failed" => ("×", RED),
                "skipped" => ("–", OFF_WHITE),
                "running" => ("▶", BLUE),
                _ if b.current_gate.as_ref() == Some(&g.name) => ("▶", BLUE),
                _ => ("○", OFF_WHITE),
            };
            if head.iter().map(Span::width).sum::<usize>() + g.name.len() + 20 > w {
                head.push(span("… ", OFF_WHITE));
                break;
            }
            head.push(span(format!("{symbol} {}  ", g.name), color));
        }
    } else {
        head.push(bold(format!(" Batch #{} · ", app.batch_number()), WHITE));
    }
    let mut lines = vec![];
    let mut gauge = None;
    if let Some(bep) = &app.bep {
        let color = if bep.success == Some(false) || bep.failed > 0 || !bep.errors.is_empty() {
            RED
        } else if bep.success == Some(true) {
            GREEN
        } else {
            BLUE
        };
        let state = match bep.success {
            Some(true) => "Passed",
            Some(false) => "Failed",
            None => &bep.phase,
        };
        head.push(bold(format!("BEP · {state} "), color));
        let ratio = bep.progress_ratio();
        if bep.targets_total > 0 {
            let counts = format!("{} / {} targets", bep.accounted(), bep.targets_total);
            let skipped = if bep.skipped > 0 {
                format!("  {} skipped", bep.skipped)
            } else {
                String::new()
            };
            gauge = Some(
                Gauge::default()
                    .gauge_style(Style::default().fg(color).bg(SURFACE_0))
                    .ratio(ratio)
                    .label(format!("{:.0}% · {counts}{skipped}", ratio * 100.0)),
            );
        }
        lines.push(Line::from(vec![
            bold(format!(" {} passed", bep.passed), GREEN),
            bold(
                format!("    {} failed", bep.failed),
                if bep.failed > 0 { RED } else { OFF_WHITE },
            ),
            span(format!("    {} cached", bep.cached), BLUE),
        ]));
    } else {
        head.push(bold("GATE LOG ", CYAN));
        if app.selected_active().is_some() {
            lines.push(Line::from(span(
                " Gate output · waiting for BEP events",
                OFF_WHITE,
            )));
            let rows = area.height.saturating_sub(2) as usize;
            let tail = &app.live_verify.tail_lines;
            for line in tail.iter().skip(tail.len().saturating_sub(rows)) {
                lines.push(Line::from(span(format!(" {line}"), WHITE)));
            }
        } else {
            lines.push(Line::from(span(
                " No BEP events recorded. L opens the gate log.",
                OFF_WHITE,
            )));
        }
    }
    let block = panel(Line::from(head), BORDER);
    let inner = block.inner(area);
    f.render_widget(block, area);
    let [meter, events] = Layout::vertical([
        Constraint::Length(u16::from(gauge.is_some())),
        Constraint::Fill(1),
    ])
    .areas(inner);
    if let Some(gauge) = gauge {
        f.render_widget(gauge, meter);
    }
    if let Some(bep) = &app.bep {
        let [counts, body] =
            Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(events);
        f.render_widget(Paragraph::new(lines), counts);
        let height = usize::from(body.height);
        let first = crate::tui::bep_scroll::BepScroll::window(
            &app.bep_scroll.preview,
            f,
            area,
            body,
            bep.errors.len() + bep.tests.len(),
            "PgUp/PgDn",
        );
        let mut lines = Vec::with_capacity(height.min(1024));
        for error in bep.errors.iter().rev().skip(first).take(height) {
            lines.push(Line::from(span(format!(" × {error}"), RED)));
        }
        for t in bep
            .tests
            .iter()
            .rev()
            .skip(first.saturating_sub(bep.errors.len()))
            .take(height - lines.len())
        {
            let (sym, c) = if t.passed {
                (" ✓ ", GREEN)
            } else {
                (" × ", RED)
            };
            let suffix = if t.cached {
                "cached".into()
            } else {
                t.duration_s.map(|d| format!("{d:.1}s")).unwrap_or_default()
            };
            lines.push(Line::from(vec![
                span(sym, c),
                span(fit(&t.label, w.saturating_sub(5 + suffix.len())), WHITE),
                span(format!(" {suffix}"), OFF_WHITE),
            ]));
        }
        f.render_widget(Paragraph::new(lines), body);
    } else {
        f.render_widget(Paragraph::new(lines), events);
    }
}

pub(super) fn render(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let wide = area.width >= 110;
    let lower = if app.selected_batch.is_none() && !wide {
        8
    } else if wide {
        (area.height * 2 / 5).max(6)
    } else {
        (area.height / 2).clamp(8, 14)
    };
    let [top, bottom] =
        Layout::vertical([Constraint::Fill(1), Constraint::Length(lower)]).areas(area);
    if area.width >= 72 {
        board(f, top, app);
    } else {
        let [head, body] =
            Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(top);
        bar(
            f,
            head,
            Line::from(bold(" Work → Queue → Verify → Land", BLUE)),
        );
        list(f, body, app);
    }
    let [build, selection] = if wide {
        Layout::horizontal([Constraint::Percentage(54), Constraint::Fill(1)])
            .spacing(1)
            .areas(bottom)
    } else {
        Layout::vertical([
            Constraint::Fill(1),
            Constraint::Length(if app.selected_batch.is_none() {
                5
            } else {
                (lower / 2).min(6)
            }),
        ])
        .areas(bottom)
    };
    verification(f, build, app);
    detail(f, selection, app);
}
