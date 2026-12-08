use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Gauge, List, ListItem, Paragraph, Wrap};
use ratatui::Frame;

use crate::core::state::{BisectNode, ItemState, Priority};
use crate::engine::daemon::now_unix;
use crate::tui::inspect::OverlayMode;
use crate::tui::AppState;

pub fn render(f: &mut Frame<'_>, app: &AppState) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(6),
            Constraint::Min(7),
            Constraint::Length(6),
            Constraint::Length(3),
        ])
        .split(f.area());

    render_header(f, chunks[0], app);
    render_active_batch(f, chunks[1], app);
    render_middle(f, chunks[2], app);
    render_quarantined(f, chunks[3], app);
    render_footer(f, chunks[4], app);

    if app.overlay != OverlayMode::None {
        render_overlay(f, app);
    }
}

fn render_header(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let stats = app.queue.compute_stats();
    let short_sha = &app.queue.target_sha[..8.min(app.queue.target_sha.len())];
    let daemon = if app.queue.paused {
        "PAUSED".to_string()
    } else if let Some(pid) = app.queue.daemon_pid {
        format!("RUNNING (pid {pid})")
    } else {
        "IDLE".to_string()
    };
    let line = Line::from(vec![
        Span::styled(
            format!(" git-mq · {} ", app.queue.repo_name),
            Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!("({} @ {})  ", app.queue.target_branch, short_sha)),
        Span::styled(
            format!("daemon: {daemon}  "),
            Style::default().fg(if app.queue.paused {
                Color::Yellow
            } else {
                Color::Green
            }),
        ),
        Span::raw(format!("{:.1} landed/hr", stats.landed_per_hr)),
    ]);
    let block = Block::default().borders(Borders::ALL).title("Status");
    f.render_widget(Paragraph::new(line).block(block), area);
}

fn render_active_batch(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let block = Block::default().borders(Borders::ALL).title("Active Batch");
    if let Some(batch) = &app.queue.active_batch {
        let inner = block.inner(area);
        f.render_widget(block, area);
        let rows = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Length(1), Constraint::Min(1)])
            .split(inner);

        let elapsed = now_unix().saturating_sub(batch.started_at);
        let passed = batch.gates.iter().filter(|g| g.status == "passed" || g.status == "skipped").count();
        let total = batch.gates.len().max(1);
        let ratio = (passed as f64 / total as f64).clamp(0.0, 1.0);
        let gauge = Gauge::default()
            .gauge_style(Style::default().fg(Color::Green))
            .ratio(ratio)
            .label(format!(
                "Batch #{} ({} item(s)) · elapsed {}s · {passed}/{total} gates",
                batch.batch_number,
                batch.items.len(),
                elapsed
            ));
        f.render_widget(gauge, rows[0]);

        let gates_line = batch
            .gates
            .iter()
            .map(|g| format!("[{}: {} ({}s)]", g.name, g.status, g.elapsed_secs))
            .collect::<Vec<_>>()
            .join(" ");
        let body = format!("items: {}\n{gates_line}", batch.items.join(", "));
        f.render_widget(Paragraph::new(body), rows[1]);
    } else {
        let msg = format!("Idle · {}", app.queue.next_action());
        f.render_widget(Paragraph::new(msg).block(block), area);
    }
}

fn render_middle(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(area);

    let selected_id = app.current_item().map(|i| i.id);

    let queued_items: Vec<ListItem<'_>> = app
        .queue
        .items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Queued | ItemState::Testing))
        .map(|i| {
            let badge = match i.priority {
                Priority::Urgent => "▲▲ [URGENT] ",
                Priority::High => "▲  [HIGH]   ",
                Priority::Normal => "·           ",
                Priority::Low => "▽  [LOW]    ",
            };
            let after = if i.after.is_empty() {
                String::new()
            } else {
                format!(" (after:{})", i.after.join(","))
            };
            let mut style = Style::default();
            if selected_id.as_deref() == Some(i.id.as_str()) {
                style = style.bg(Color::DarkGray).add_modifier(Modifier::BOLD);
            }
            ListItem::new(format!("{badge}{}{after}", i.id)).style(style)
        })
        .collect();

    let queued_list = List::new(queued_items).block(
        Block::default()
            .borders(Borders::ALL)
            .title(format!("Queued ({})", app.queue.items.iter().filter(|i| matches!(i.state, ItemState::Queued | ItemState::Testing)).count())),
    );
    f.render_widget(queued_list, cols[0]);

    let landed_items: Vec<ListItem<'_>> = app
        .queue
        .items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Landed))
        .rev()
        .take(10)
        .map(|i| {
            let sha = i.landed_sha.as_deref().unwrap_or(&i.sha);
            let short = &sha[..8.min(sha.len())];
            let secs = i.verify_secs.map(|s| format!(" ({s:.1}s)")).unwrap_or_default();
            ListItem::new(format!("✓ {short}  {}{secs}", i.id))
                .style(Style::default().fg(Color::Green))
        })
        .collect();

    let landed_list = List::new(landed_items).block(
        Block::default()
            .borders(Borders::ALL)
            .title("Recent Landed"),
    );
    f.render_widget(landed_list, cols[1]);
}

fn render_quarantined(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let selected_id = app.current_item().map(|i| i.id);
    let failed: Vec<ListItem<'_>> = app
        .queue
        .items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Quarantined(_)))
        .map(|i| {
            let reason = match i.state {
                ItemState::Quarantined(r) => r.to_string(),
                _ => String::new(),
            };
            let summary = i.failure_summary.as_deref().unwrap_or("");
            let mut style = Style::default().fg(Color::Red);
            if selected_id.as_deref() == Some(i.id.as_str()) {
                style = style.bg(Color::DarkGray).add_modifier(Modifier::BOLD);
            }
            ListItem::new(format!("✗ {}  [{reason}]  {summary}", i.id)).style(style)
        })
        .collect();

    let list = List::new(failed).block(
        Block::default()
            .borders(Borders::ALL)
            .title("Quarantined / Failed"),
    );
    f.render_widget(list, area);
}

fn render_footer(f: &mut Frame<'_>, area: Rect, app: &AppState) {
    let text = format!(
        "[d] Drain  [p] Pause/Resume  [r] Retry  [P] Priority  [x] Cancel  [b] Bisect  [l] Log  [f] Failure JSON  [y] Copy repro  [Enter] Diff  [q] Quit\n{}",
        app.status_msg
    );
    let block = Block::default().borders(Borders::ALL);
    f.render_widget(Paragraph::new(text).block(block), area);
}

fn render_overlay(f: &mut Frame<'_>, app: &AppState) {
    let area = centered_rect(84, 76, f.area());
    f.render_widget(Clear, area);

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
            ("Bisect Tree [b / Esc]", rendered)
        }
        OverlayMode::LiveLog => ("Live Verify Log [l / Esc]", app.log_cache.clone()),
        OverlayMode::FailureJson => ("Failure Card <=2 KB [f / Esc]", app.failure_cache.clone()),
        OverlayMode::DiffPreview => ("Commit Diff Preview [Enter / Esc]", app.diff_cache.clone()),
        OverlayMode::None => return,
    };

    let widget = Paragraph::new(content)
        .wrap(Wrap { trim: false })
        .block(Block::default().borders(Borders::ALL).title(title));
    f.render_widget(widget, area);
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
