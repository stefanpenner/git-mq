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
use crate::engine::wt::{self, DagReport};
use crate::tui::inspect::{copy_to_clipboard, OverlayMode};

pub struct AppState {
    pub queue: QueueState,
    pub dag: DagReport,
    pub selected: usize,
    pub overlay: OverlayMode,
    pub search_mode: bool,
    pub search_query: String,
    pub status_msg: String,
    pub inspected_id: Option<String>,
    pub diff_cache: String,
    pub failure_cache: String,
    pub log_cache: String,
}

impl AppState {
    pub fn selectable_items(&self) -> Vec<&QueueItem> {
        let query = self.search_query.trim().to_lowercase();
        let matches_query = |i: &&QueueItem| {
            query.is_empty()
                || i.id.to_lowercase().contains(&query)
                || i.branch.to_lowercase().contains(&query)
                || i.failure_summary
                    .as_deref()
                    .is_some_and(|s| s.to_lowercase().contains(&query))
        };

        let mut out: Vec<&QueueItem> = self
            .queue
            .items
            .iter()
            .filter(|i| matches!(i.state, ItemState::Queued | ItemState::Testing))
            .filter(matches_query)
            .collect();
        out.extend(
            self.queue
                .items
                .iter()
                .filter(|i| matches!(i.state, ItemState::Quarantined(_)))
                .filter(matches_query),
        );
        out.extend(
            self.queue
                .items
                .iter()
                .filter(|i| matches!(i.state, ItemState::Landed))
                .filter(matches_query)
                .rev()
                .take(15),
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

fn sync_inspector_cache(app: &mut AppState, repo: &GitRepo, paths: &MqPaths) {
    let curr = app.current_item();
    let curr_id = curr.as_ref().map(|i| i.id.clone());
    if curr_id == app.inspected_id {
        return;
    }
    app.inspected_id = curr_id;
    match curr {
        Some(it) => {
            app.failure_cache = if matches!(it.state, ItemState::Quarantined(_)) {
                inspect::read_failure_card(paths, Some(&it))
            } else {
                String::new()
            };
            app.diff_cache = repo
                .show_diff_summary(&it.sha)
                .unwrap_or_else(|e| format!("unable to load diff: {e}"));
        }
        None => {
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
        selected: 0,
        overlay: OverlayMode::None,
        search_mode: false,
        search_query: String::new(),
        status_msg: String::new(),
        inspected_id: None,
        diff_cache: String::new(),
        failure_cache: String::new(),
        log_cache: String::new(),
    };

    let mut last_refresh = Instant::now() - Duration::from_secs(1);

    loop {
        if last_refresh.elapsed() >= Duration::from_millis(500) {
            app.queue = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
            app.dag = wt::wt_dag(repo, paths).unwrap_or_default();
            if app.overlay == OverlayMode::LiveLog {
                app.log_cache = inspect::read_tail_log(&paths.current_log, 40);
            }
            let max_len = app.selectable_items().len();
            if max_len > 0 && app.selected >= max_len {
                app.selected = max_len - 1;
            }
            sync_inspector_cache(&mut app, repo, paths);
            last_refresh = Instant::now();
        }

        terminal.draw(|f| widgets::render(f, &app))?;

        if event::poll(Duration::from_millis(100))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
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
                    sync_inspector_cache(&mut app, repo, paths);
                    continue;
                }

                match key.code {
                    KeyCode::Char('q') => break,
                    KeyCode::Esc => {
                        if app.overlay != OverlayMode::None {
                            app.overlay = OverlayMode::None;
                        } else if !app.search_query.is_empty() {
                            app.search_query.clear();
                            app.selected = 0;
                        }
                    }
                    KeyCode::Char('/') => {
                        app.search_mode = true;
                        app.overlay = OverlayMode::None;
                    }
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
