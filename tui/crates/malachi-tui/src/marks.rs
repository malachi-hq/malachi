//! The characters the interface draws itself with, apart from the shapes of the states.

use malachi_tui_core::state::Glyphs;
use ratatui::symbols::border;

/// One set of them.
#[derive(Debug)]
pub(crate) struct Marks {
    /// Before the row the keys act on.
    pub selected: &'static str,
    /// The keys to either side.
    pub sides: &'static str,
    /// Between a section and what is open in it.
    pub into: &'static str,
    /// Where a text was cut.
    pub cut: &'static str,
    /// A bar and what it leaves, in a cell.
    pub full: &'static str,
    pub empty: &'static str,
    /// The heights of a chart's column, from the least.
    pub heights: &'static [&'static str],
    /// Before a range, when others of the same parent follow and when none does.
    pub branch: &'static str,
    pub last_branch: &'static str,
    /// Under a range whose siblings follow.
    pub trunk: &'static str,
    pub ascending: &'static str,
    pub descending: &'static str,
    /// Beside what is missing from a list.
    pub hole: &'static str,
    /// In place of a character of a secret.
    pub hidden: &'static str,
    pub border: border::Set<'static>,
}

const UNICODE: Marks = Marks {
    selected: "▸",
    sides: "← →",
    into: "›",
    cut: "…",
    full: "█",
    empty: "·",
    heights: &["▁", "▂", "▃", "▄", "▅", "▆", "▇", "█"],
    branch: "├ ",
    last_branch: "└ ",
    trunk: "│ ",
    ascending: "↑",
    descending: "↓",
    hole: "┄",
    hidden: "•",
    border: border::PLAIN,
};

const ASCII: Marks = Marks {
    selected: ">",
    sides: "left right",
    into: ">",
    cut: "~",
    full: "#",
    empty: ".",
    heights: &["_", ".", "-", "=", "+", "*", "%", "#"],
    branch: "|-",
    last_branch: "`-",
    trunk: "| ",
    ascending: "^",
    descending: "v",
    hole: "-",
    hidden: "*",
    border: border::Set {
        top_left: "+",
        top_right: "+",
        bottom_left: "+",
        bottom_right: "+",
        vertical_left: "|",
        vertical_right: "|",
        horizontal_top: "-",
        horizontal_bottom: "-",
    },
};

impl Marks {
    pub(crate) const fn of(glyphs: Glyphs) -> &'static Self {
        match glyphs {
            Glyphs::Ascii => &ASCII,
            Glyphs::Nerd | Glyphs::Unicode => &UNICODE,
        }
    }
}
