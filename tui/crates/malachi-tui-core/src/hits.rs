//! What is under each cell of the frame on the screen, so that a click means what the operator sees.

use ratatui::layout::{Position, Rect};

use crate::command::Command;

/// What a click on an area does. Each of them has a key that does the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// Runs a command.
    Command(Command),
    /// Shows a view of the screen, from 0.
    View(usize),
    /// Focuses a panel or a field, from 0.
    Panel(usize),
    /// Selects a row of a panel, or opens it if it is the selected one.
    Row {
        /// The panel, from 0.
        panel: usize,
        /// The row, from 0, of all the panel has.
        row: usize,
    },
    /// Sorts a panel by a column.
    Column {
        /// The panel, from 0.
        panel: usize,
        /// The column, from 0, of all the panel has.
        column: usize,
    },
}

/// The areas of one frame. Filled while it is drawn.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Hits {
    areas: Vec<(Rect, Target)>,
    // where a modal lies: nothing under it or beside it can be reached
    modal: Option<Rect>,
}

impl Hits {
    /// Says what `area` does. A later area lies over an earlier one.
    pub fn add(&mut self, area: Rect, target: Target) {
        if !area.is_empty() {
            self.areas.push((area, target));
        }
    }

    /// Puts a modal over `area`: from here on only what is added next can be reached.
    pub fn cover(&mut self, area: Rect) {
        self.areas.clear();
        self.modal = Some(area);
    }

    /// Forgets everything, for a frame that is not on the screen any more.
    pub fn clear(&mut self) {
        *self = Self::default();
    }

    /// What a click on a cell does.
    #[must_use]
    pub fn at(&self, column: u16, row: u16) -> Option<Target> {
        let at = Position { x: column, y: row };
        if self.modal.is_some_and(|modal| !modal.contains(at)) {
            return None;
        }
        self.areas.iter().rev().find(|(area, _)| area.contains(at)).map(|(_, target)| *target)
    }

    /// Everything a click can do in this frame.
    pub fn targets(&self) -> impl Iterator<Item = (Rect, Target)> {
        self.areas.iter().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_click_means_what_is_drawn_on_top() {
        let mut hits = Hits::default();
        hits.add(Rect::new(0, 0, 80, 24), Target::Panel(0));
        hits.add(Rect::new(2, 3, 10, 1), Target::Row { panel: 0, row: 7 });
        hits.add(Rect::new(0, 0, 0, 0), Target::View(1));
        assert_eq!(hits.at(11, 3), Some(Target::Row { panel: 0, row: 7 }));
        assert_eq!(hits.at(12, 3), Some(Target::Panel(0)));
        assert_eq!(hits.at(80, 3), None);
        assert_eq!(hits.targets().count(), 2);
    }

    #[test]
    fn nothing_beside_a_modal_can_be_reached() {
        let mut hits = Hits::default();
        hits.add(Rect::new(0, 0, 80, 24), Target::Panel(0));
        hits.cover(Rect::new(10, 5, 20, 10));
        hits.add(Rect::new(0, 6, 80, 1), Target::Command(Command::Help));
        assert_eq!(hits.at(12, 6), Some(Target::Command(Command::Help)));
        assert_eq!((hits.at(0, 6), hits.at(12, 7)), (None, None));
        hits.clear();
        assert_eq!(hits, Hits::default());
    }
}
