pub mod inspect;
pub mod widgets;

use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ratatui::backend::CrosstermBackend;
use ratatui::Terminal;
use std::io;
use std::time::{Duration, Instant};

use crate::core::state::{ItemState, QueueItem, QueueState};
use crate::engine::config::load_trusted_config;
use crate::engine::daemon::{
    bump_item_priority, cancel_item, load_state, retry_item, set_queue_paused,
};
use crate::engine::drain::{drain_once, DrainOptions};
use crate::engine::git::GitRepo;
use crate::engine::lock::MqPaths;
use crate::tui::inspect::{copy_to_clipboard, OverlayMode};

pub struct AppState {
    pub queue: QueueState,
    pub selected: usize,
    pub overlay: OverlayMode,
    pub status_msg: String,
    pub diff_cache: String,
    pub failure_cache: String,
    pub log_cache: String,
}

impl AppState {
    pub fn selectable_items(&self) -> Vec<&QueueItem> {
        let mut out: Vec<&QueueItem> = self
            .queue
            .items
            .iter()
            .filter(|i| matches!(i.state, ItemState::Queued | ItemState::Testing))
            .collect();
        out.extend(
            self.queue
                .items
                .iter()
                .filter(|i| matches!(i.state, ItemState::Quarantined(_))),
        );
        out.extend(
            self.queue
                .items
                .iter()
                .filter(|i| matches!(i.state, ItemState::Landed))
                .rev()
                .take(10),
        );
        out
    }

    pub fn current_item(&self) -> Option<QueueItem> {
        let list = self.selectable_items();
        if list.is_empty() {
            return None;
        }
        let idx = self.selected.min(list.len() - 1);
        Some(list[idx].clone())
    }
}

pub fn run_tui(repo: &GitRepo, paths: &MqPaths) -> Result<()> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let res = run_loop(&mut terminal, repo, paths);

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;
    res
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
        selected: 0,
        overlay: OverlayMode::None,
        status_msg: "Ready".into(),
        diff_cache: String::new(),
        failure_cache: String::new(),
        log_cache: String::new(),
    };

    let mut last_refresh = Instant::now() - Duration::from_secs(1);

    loop {
        if last_refresh.elapsed() >= Duration::from_millis(500) {
            app.queue = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
            if app.overlay == OverlayMode::LiveLog {
                app.log_cache = inspect::read_tail_log(&paths.current_log, 40);
            }
            let max_len = app.selectable_items().len();
            if max_len > 0 && app.selected >= max_len {
                app.selected = max_len - 1;
            }
            last_refresh = Instant::now();
        }

        terminal.draw(|f| widgets::render(f, &app))?;

        if event::poll(Duration::from_millis(100))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                match key.code {
                    KeyCode::Char('q') => break,
                    KeyCode::Esc => app.overlay = OverlayMode::None,
                    KeyCode::Up | KeyCode::Char('k') => {
                        app.selected = app.selected.saturating_sub(1);
                    }
                    KeyCode::Down | KeyCode::Char('j') => {
                        let len = app.selectable_items().len();
                        if len > 0 {
                            app.selected = (app.selected + 1).min(len - 1);
                        }
                    }
                    KeyCode::Char('b') => {
                        app.overlay = toggle(app.overlay, OverlayMode::BisectTree);
                    }
                    KeyCode::Char('l') => {
                        app.overlay = toggle(app.overlay, OverlayMode::LiveLog);
                        app.log_cache = inspect::read_tail_log(&paths.current_log, 40);
                    }
                    KeyCode::Char('f') => {
                        app.overlay = toggle(app.overlay, OverlayMode::FailureJson);
                        app.failure_cache = inspect::read_failure_card(paths, app.current_item().as_ref());
                    }
                    KeyCode::Enter => {
                        app.overlay = toggle(app.overlay, OverlayMode::DiffPreview);
                        app.diff_cache = match app.current_item() {
                            Some(it) => repo
                                .show_diff_summary(&it.sha)
                                .unwrap_or_else(|e| format!("unable to load diff: {e}")),
                            None => "No item selected.".into(),
                        };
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
                    KeyCode::Char('y') => {
                        if let Some(it) = app.current_item() {
                            let cmd = it.repro_cmd.unwrap_or_else(|| {
                                format!("git checkout {}", &it.sha[..8.min(it.sha.len())])
                            });
                            app.status_msg = if copy_to_clipboard(&cmd) {
                                format!("Copied: {cmd}")
                            } else {
                                format!("Repro: {cmd}")
                            };
                        }
                    }
                    _ => {}
                }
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
