//! Shared Tokyo Night colors and activity indicator used by every git-mq view.
use ratatui::style::Color;

pub(super) const BLUE: Color = Color::Rgb(122, 162, 247);
pub(super) const CYAN: Color = Color::Rgb(125, 207, 255);
pub(super) const PURPLE: Color = Color::Rgb(187, 154, 247);
pub(super) const GREEN: Color = Color::Rgb(158, 206, 106);
pub(super) const RED: Color = Color::Rgb(247, 118, 142);
pub(super) const YELLOW: Color = Color::Rgb(224, 175, 104);
pub(super) const WHITE: Color = Color::Rgb(192, 202, 245);
pub(super) const OFF_WHITE: Color = Color::Rgb(169, 177, 214);
pub(super) const GRAY: Color = Color::Rgb(86, 95, 137);
pub(super) const BORDER: Color = Color::Rgb(59, 66, 97);
pub(super) const SURFACE_0: Color = Color::Rgb(26, 27, 38);
pub(super) const SELECTION_BG: Color = Color::Rgb(40, 52, 87);

pub(super) fn live_spinner() -> &'static str {
    const SPINNER: &[&str] = &["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
    let idx = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() / 120)
        .unwrap_or(0) as usize)
        % SPINNER.len();
    SPINNER[idx]
}
