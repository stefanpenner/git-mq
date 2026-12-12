//! Resolve diagnostics by submission. A batch can contain several submissions,
//! and another batch can be verifying while a historical item is selected.
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};

use super::{bep::BepReader, inspect, timeline, AppState, MqPaths, OverlayMode, SelectableRow};
use crate::core::state::{ActiveBatch, EventRecord, ItemState, QueueItem};

#[derive(Default)]
pub(super) struct BatchReader {
    offset: u64,
    history: HashMap<String, (u64, u64, String)>,
    readers: Vec<(u64, BepReader)>,
    viewing_timeline: bool,
    was_live: bool,
}

impl BatchReader {
    fn update(&mut self, paths: &MqPaths) -> std::io::Result<()> {
        let mut file = File::open(&paths.events_file)?;
        let len = file.metadata()?.len();
        if len < self.offset {
            self.history.clear();
            self.offset = 0;
        }
        if len == self.offset {
            return Ok(());
        }
        file.seek(SeekFrom::Start(self.offset))?;
        let mut input = BufReader::new(file);
        let mut line = String::new();
        while input.read_line(&mut line)? > 0 {
            if !line.ends_with('\n') {
                break;
            }
            if let Ok(event) = serde_json::from_str::<EventRecord>(&line) {
                if let (Some(id), Some(batch)) = (event.item_id, event.batch_number) {
                    if matches!(event.kind.as_str(), "landed" | "quarantined") {
                        self.history.insert(id, (batch, event.ts, event.kind));
                    }
                }
            }
            self.offset += line.len() as u64;
            line.clear();
        }
        Ok(())
    }

    fn resolve(&self, app: &AppState, it: &QueueItem) -> Option<u64> {
        match &it.state {
            ItemState::Testing => app
                .queue
                .active_batch
                .as_ref()
                .filter(|b| b.items.contains(&it.id))
                .map(|b| b.batch_number),
            ItemState::Queued => None,
            ItemState::Quarantined(reason)
                if !matches!(
                    reason,
                    crate::core::state::QuarantineReason::GateFailed
                        | crate::core::state::QuarantineReason::Timeout
                ) =>
            {
                None
            }
            _ => {
                let (batch, ts, kind) = self.history.get(&it.id)?;
                (*ts >= it.submitted_at && kind == it.state.label()).then_some(*batch)
            }
        }
    }

    pub fn sync(&mut self, app: &mut AppState, paths: &MqPaths, refresh: bool) {
        if refresh && self.update(paths).is_err() {
            self.history.clear();
            self.offset = 0;
        }
        let batch = match app.current_row() {
            Some(SelectableRow::Item(i)) => self.resolve(app, &i),
            Some(SelectableRow::Stack(n)) => n
                .submitted_item_id
                .as_ref()
                .and_then(|id| app.queue.items.iter().find(|i| &i.id == id))
                .and_then(|i| self.resolve(app, i)),
            None => None,
        }
        .filter(|n| *n > 0);
        let previous = app.selected_batch;
        app.selected_batch = batch;
        let live = app.selected_active().is_some();
        let changed = previous != batch || self.was_live != live;
        self.was_live = live;
        if previous != batch {
            app.bep_scroll = Default::default();
        }
        if changed {
            app.timeline = None;
            app.bep = None;
            app.log_cache.clear();
            app.live_verify = Default::default();
        }
        let entering_timeline = app.overlay == OverlayMode::Timeline && !self.viewing_timeline;
        self.viewing_timeline = app.overlay == OverlayMode::Timeline;
        let Some(number) = batch else {
            if matches!(
                app.overlay,
                OverlayMode::LiveBep | OverlayMode::LiveLog | OverlayMode::Timeline
            ) {
                app.overlay = OverlayMode::None;
                app.status_msg = "No batch for this selection · g jumps to live or latest".into();
            }
            return;
        };
        if changed || refresh {
            // Keep a small working set so going back and forth between large
            // completed BEP streams doesn't reparse them on every key press.
            let mut reader = self
                .readers
                .iter()
                .position(|(n, _)| *n == number)
                .map(|index| self.readers.remove(index).1)
                .unwrap_or_default();
            app.bep = reader.poll(paths, number);
            self.readers.insert(0, (number, reader));
            self.readers.truncate(8);
            if let Some(active) = app.selected_active() {
                app.live_verify = inspect::load_live_verify_status(paths, Some(active));
                app.log_cache = app.live_verify.tail_lines.join("\n");
            } else if changed || app.live_verify.batch_number != Some(number) {
                app.live_verify = Default::default();
                app.live_verify.batch_number = Some(number);
                app.log_cache.clear();
                if let Some(path) = archived_log(paths, number) {
                    app.log_cache = inspect::read_tail_log(&path, 30);
                    app.live_verify.log_path = Some(path);
                }
            }
            if app.log_cache.is_empty() {
                app.log_cache = format!("No gate log available for batch #{number}.");
            }
        }
        if app.overlay == OverlayMode::Timeline && (changed || entering_timeline) {
            app.timeline = timeline::load_batch_timeline(paths, number);
        }
    }
}

/// Custom gate names use the same batch prefix. Prefer the verify log,
/// otherwise open the most recently written gate for this batch only.
fn archived_log(paths: &MqPaths, number: u64) -> Option<std::path::PathBuf> {
    let prefix = format!("batch-{number}-");
    let verify = paths.logs_dir.join(format!("{prefix}verify.log"));
    if verify.is_file() {
        return Some(verify);
    }
    std::fs::read_dir(&paths.logs_dir)
        .ok()?
        .flatten()
        .filter(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name.starts_with(&prefix) && name.ends_with(".log")
        })
        .max_by_key(|entry| entry.metadata().and_then(|m| m.modified()).ok())
        .map(|entry| entry.path())
}

impl AppState {
    pub(super) fn selected_active(&self) -> Option<&ActiveBatch> {
        self.queue
            .active_batch
            .as_ref()
            .filter(|b| Some(b.batch_number) == self.selected_batch)
    }

    pub(super) fn batch_number(&self) -> u64 {
        self.selected_batch.unwrap_or(0)
    }
}
