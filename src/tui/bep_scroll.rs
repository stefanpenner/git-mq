//! BEP keeps separate positions for the compact list and wrapped details.
use std::cell::Cell;

use crossterm::event::{KeyCode, MouseEvent, MouseEventKind};
use ratatui::{
    layout::{Position, Rect},
    text::Line,
    Frame,
};

use super::{theme::CYAN, AppState, OverlayMode};

#[derive(Default, Clone, Copy)]
pub(super) struct Viewport {
    panel: Rect,
    height: usize,
    total: usize,
    first: usize,
}

#[derive(Default)]
pub(super) struct BepScroll {
    pub preview: Cell<Viewport>,
    pub details: Cell<Viewport>,
}

impl BepScroll {
    // Only accept wheel events inside a pane drawn in the current frame.
    pub fn begin_frame(&self) {
        for pane in [&self.preview, &self.details] {
            pane.set(Viewport {
                panel: Rect {
                    height: 0,
                    ..pane.get().panel
                },
                ..pane.get()
            });
        }
    }

    pub fn window(
        pane: &Cell<Viewport>,
        f: &mut Frame<'_>,
        panel: Rect,
        body: Rect,
        total: usize,
        hint: &str,
    ) -> usize {
        let old = pane.get();
        let height = usize::from(body.height);
        // Follow new results at the top. Keep older results still while reading.
        let first = if old.first > 0 && old.panel.width == panel.width {
            old.first.saturating_add(total.saturating_sub(old.total))
        } else {
            old.first
        }
        .min(total.saturating_sub(height));
        pane.set(Viewport {
            panel,
            height,
            total,
            first,
        });
        if total > height && height > 0 && panel.width > 2 {
            let range = if height == 1 {
                format!("{} / {total}", first + 1)
            } else {
                format!("{}–{} / {total}", first + 1, first + height)
            };
            let mut label = format!(" {hint}  {range} ");
            if label.len() + 2 > panel.width as usize {
                label = format!(" {range} ");
            }
            let border = Rect::new(panel.x + 1, panel.bottom() - 1, panel.width - 2, 1);
            f.render_widget(Line::styled(label, CYAN).right_aligned(), border);
        }
        first
    }
}

impl AppState {
    fn bep_pane(&self) -> Option<&Cell<Viewport>> {
        match self.overlay {
            OverlayMode::None => Some(&self.bep_scroll.preview),
            OverlayMode::LiveBep => Some(&self.bep_scroll.details),
            _ => None,
        }
    }

    pub(super) fn scroll_bep(&self, key: KeyCode) -> bool {
        let expanded = self.overlay == OverlayMode::LiveBep;
        let Some(pane) = self.bep_pane() else {
            return false;
        };
        let mut view = pane.get();
        if view.panel.is_empty() {
            return expanded
                && matches!(
                    key,
                    KeyCode::Home
                        | KeyCode::End
                        | KeyCode::Up
                        | KeyCode::Down
                        | KeyCode::Char('k' | 'j')
                );
        }
        let end = view.total.saturating_sub(view.height);
        view.first = match key {
            KeyCode::PageUp => view.first.saturating_sub(view.height),
            KeyCode::PageDown => (view.first + view.height).min(end),
            KeyCode::Home if expanded => 0,
            KeyCode::End if expanded => end,
            KeyCode::Up | KeyCode::Char('k') if expanded => view.first.saturating_sub(1),
            KeyCode::Down | KeyCode::Char('j') if expanded => (view.first + 1).min(end),
            _ => return false,
        };
        pane.set(view);
        true
    }

    pub(super) fn wheel_bep(&self, mouse: MouseEvent) {
        let Some(pane) = self.bep_pane() else { return };
        let mut view = pane.get();
        if !view.panel.contains(Position::new(mouse.column, mouse.row)) {
            return;
        }
        let step = view.height.min(3);
        view.first = match mouse.kind {
            MouseEventKind::ScrollUp => view.first.saturating_sub(step),
            MouseEventKind::ScrollDown => {
                (view.first + step).min(view.total.saturating_sub(view.height))
            }
            _ => return,
        };
        pane.set(view);
    }
}
