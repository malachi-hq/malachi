//! What the operator did to a table: the filter, the order, the row in hand, and how far it is scrolled. It outlives
//! every refresh of the rows.

use unicode_width::UnicodeWidthStr as _;

use crate::page::{Cell, Row, Table};

/// A column wider than this gives up the rest before another column is left out.
const ENOUGH: usize = 40;
/// Columns are this far apart.
pub(crate) const GAP: usize = 2;
/// Narrower than this a column says nothing.
const LEAST: usize = 6;

/// The state of one table, or of one text that scrolls.
#[derive(Clone, Debug, Default)]
pub(crate) struct Held {
    pub filter: String,
    /// The column sorted by, and whether backwards.
    pub sort: Option<(usize, bool)>,
    selected: Option<String>,
    at: usize,
    /// The first line in view.
    pub top: usize,
    /// How many lines are in view, as it was last drawn.
    pub height: usize,
    /// The rows left by the filter, in order, by their place in the table.
    pub shown: Vec<usize>,
    /// What each column would take.
    pub widths: Vec<usize>,
}

impl Held {
    /// Takes in the rows of a table that was read again, or whose filter or order changed.
    pub(crate) fn arrange(&mut self, table: &Table) {
        let needle = self.filter.trim().to_lowercase();
        let wanted = |row: &Row| needle.is_empty() || row.cells.iter().any(|cell| says(cell, &needle));
        self.shown = table.rows.iter().enumerate().filter(|(_, row)| wanted(row)).map(|(at, _)| at).collect();
        self.sort = self.sort.filter(|(column, _)| *column < table.columns.len());
        if let Some((column, reversed)) = self.sort {
            let cell = |row: &usize| table.rows.get(*row).and_then(|row| row.cells.get(column));
            self.shown.sort_by(|one, two| match (cell(one), cell(two)) {
                (Some(one), Some(two)) => one.compare(two, reversed),
                (one, two) => two.is_some().cmp(&one.is_some()),
            });
        }
        self.widths = widths(table);
        // beside the title it is sorted by there is a mark
        if let Some((column, _)) = self.sort
            && let (Some(width), Some(column)) = (self.widths.get_mut(column), table.columns.get(column))
        {
            *width = (*width).max(column.title.width() + 1);
        }
        // the row in hand stays in hand wherever it went; one that is gone leaves its place to the next
        let is_selected = |row: &usize| table.rows.get(*row).map(|row| &row.id) == self.selected.as_ref();
        let at = self.shown.iter().position(is_selected).unwrap_or(self.at);
        self.select(table, at);
    }

    /// Takes the row `at` of the ones shown in hand, or the last when there are fewer.
    pub(crate) fn select(&mut self, table: &Table, at: usize) {
        self.at = at.min(self.shown.len().saturating_sub(1));
        self.selected = self.row(table).map(|row| row.id.clone());
        self.follow();
    }

    /// Moves the row in hand by `by` rows.
    pub(crate) fn step(&mut self, table: &Table, by: isize) {
        self.select(table, self.at.saturating_add_signed(by));
    }

    /// Moves the text by `by` lines, of `lines`.
    pub(crate) fn scroll(&mut self, lines: usize, by: isize) {
        self.top = self.top.saturating_add_signed(by).min(lines.saturating_sub(self.height));
    }

    pub(crate) fn at(&self) -> usize {
        self.at
    }

    /// The row in hand.
    pub(crate) fn row<'a>(&self, table: &'a Table) -> Option<&'a Row> {
        table.rows.get(*self.shown.get(self.at)?)
    }

    /// The rows in view, as it was last drawn.
    pub(crate) fn in_view<'a>(&'a self, table: &'a Table) -> impl Iterator<Item = &'a Row> {
        self.shown.iter().skip(self.top).take(self.height).filter_map(|row| table.rows.get(*row))
    }

    /// Makes `height` rows the ones in view, with the one in hand among them.
    pub(crate) fn fit(&mut self, height: usize) {
        self.height = height;
        self.follow();
    }

    fn follow(&mut self) {
        // it was not drawn yet, so nothing is in view
        if self.height > 0 {
            let last = self.shown.len().saturating_sub(self.height);
            self.top = self.top.clamp((self.at + 1).saturating_sub(self.height), self.at).min(last);
        }
    }

    /// Sorts by the next column, and after the last as the node gave it.
    pub(crate) fn sort_next(&mut self, columns: usize) {
        self.sort = match self.sort {
            None if columns > 0 => Some((0, false)),
            Some((column, _)) if column + 1 < columns => Some((column + 1, false)),
            _ => None,
        };
    }

    pub(crate) fn reverse(&mut self) {
        self.sort = Some(self.sort.map_or((0, true), |(column, reversed)| (column, !reversed)));
    }

    /// Sorts by `column`, and backwards when it already was.
    pub(crate) fn sort_by(&mut self, column: usize) {
        let again = self.sort.is_some_and(|(by, reversed)| by == column && !reversed);
        self.sort = Some((column, again));
    }

    /// The columns there is `room` for and the width of each, by their place in the table.
    pub(crate) fn fitting(&self, table: &Table, room: usize) -> Vec<(usize, usize)> {
        let mut kept: Vec<(usize, usize)> = self.widths.iter().copied().enumerate().collect();
        let taken = |kept: &[(usize, usize)], most: usize| {
            kept.iter().map(|(_, width)| (*width).min(most) + GAP).sum::<usize>().saturating_sub(GAP)
        };
        while taken(&kept, ENOUGH) > room {
            let spare = |(column, _): &(usize, usize)| table.columns.get(*column).map_or(0, |column| column.spare);
            let Some(least) = kept.iter().map(spare).max().filter(|spare| *spare > 0) else { break };
            kept.retain(|column| spare(column) != least);
        }
        // the widest gives way first, so a long name never costs another column its figures
        while taken(&kept, usize::MAX) > room {
            let over = taken(&kept, usize::MAX) - room;
            let Some((_, width)) = kept.iter_mut().max_by_key(|(_, width)| *width) else { break };
            if *width <= LEAST {
                break;
            }
            let next = *width;
            *width = next.saturating_sub(over.min(next.div_ceil(8))).max(LEAST);
        }
        // a bar takes what is left
        let left = room.saturating_sub(taken(&kept, usize::MAX));
        let is_bar = |column: usize| {
            table.rows.first().and_then(|row| row.cells.get(column)).is_some_and(|cell| cell.bar.is_some())
        };
        if let Some((_, width)) = kept.iter_mut().find(|(column, _)| is_bar(*column)) {
            *width += left;
        }
        kept
    }
}

fn says(cell: &Cell, needle: &str) -> bool {
    cell.text.to_lowercase().contains(needle)
}

fn widths(table: &Table) -> Vec<usize> {
    let mut widths: Vec<usize> = table.columns.iter().map(|column| column.title.width()).collect();
    for row in table.rows.iter().filter(|row| row.cells.len() == table.columns.len()) {
        for (width, cell) in widths.iter_mut().zip(&row.cells) {
            *width = (*width).max(cell.width());
        }
    }
    widths
}

impl Cell {
    pub(crate) fn width(&self) -> usize {
        self.text.width() + if self.state.is_some() { 2 } else { 0 }
    }
}

#[cfg(test)]
mod tests {
    use malachi_client::text::SafeText;

    use super::*;
    use crate::page::Column;

    fn table(rows: &[(&str, i128)]) -> Table {
        let column = |title: &str, spare| Column { title: SafeText::new(title), right: false, spare };
        let row = |(name, count): &(&str, i128)| Row {
            id: (*name).to_owned(),
            cells: vec![Cell::plain(name), Cell::number(*count, &count.to_string())],
            opens: None,
        };
        Table { columns: vec![column("Name", 0), column("Count", 1)], rows: rows.iter().map(row).collect() }
    }

    fn names<'a>(held: &Held, table: &'a Table) -> Vec<&'a str> {
        held.shown.iter().map(|row| table.rows[*row].id.as_str()).collect()
    }

    #[test]
    fn the_row_in_hand_stays_in_hand_while_the_rows_change() {
        let mut held = Held::default();
        let before = table(&[("a", 1), ("b", 2), ("c", 3)]);
        held.arrange(&before);
        held.step(&before, 1);
        let after = table(&[("0", 1), ("a", 1), ("b", 2), ("c", 3)]);
        held.arrange(&after);
        assert_eq!((held.at(), held.row(&after).unwrap().id.as_str()), (2, "b"));
        let without = table(&[("0", 1), ("a", 1), ("c", 3)]);
        held.arrange(&without);
        assert_eq!(held.row(&without).unwrap().id, "c", "its place goes to the next");
        held.arrange(&table(&[]));
        assert!(held.row(&table(&[])).is_none());
    }

    #[test]
    fn a_table_is_filtered_and_ordered() {
        let table = table(&[("orders-2", 30), ("orders-10", 4), ("clicks", 100)]);
        let mut held = Held { filter: " ORD ".to_owned(), ..Held::default() };
        held.arrange(&table);
        assert_eq!(names(&held, &table), ["orders-2", "orders-10"]);
        held.filter.clear();
        let mut orders = Vec::new();
        for _ in 0..3 {
            held.sort_next(2);
            held.arrange(&table);
            orders.push(names(&held, &table));
        }
        assert_eq!(orders[0], ["clicks", "orders-2", "orders-10"]);
        assert_eq!(orders[1], ["orders-10", "orders-2", "clicks"]);
        assert_eq!(orders[2], ["orders-2", "orders-10", "clicks"], "as the node gave them");
        held.sort_by(1);
        held.sort_by(1);
        held.arrange(&table);
        assert_eq!((held.sort, names(&held, &table)[0]), (Some((1, true)), "clicks"));
        held.reverse();
        assert_eq!(held.sort, Some((1, false)));
        held.sort = Some((9, false));
        held.arrange(&table);
        assert_eq!(held.sort, None);
    }

    #[test]
    fn the_row_in_hand_is_always_in_view() {
        let rows: Vec<_> = (0..50).map(|row| (row.to_string(), row)).collect();
        let table = table(&rows.iter().map(|(name, row)| (name.as_str(), *row)).collect::<Vec<_>>());
        let mut held = Held::default();
        held.arrange(&table);
        held.fit(10);
        for (by, top, at) in [(5, 0, 5), (10, 6, 15), (-3, 6, 12), (-8, 4, 4), (100, 40, 49), (-100, 0, 0)] {
            held.step(&table, by);
            assert_eq!((held.top, held.at()), (top, at), "{by}");
        }
        held.step(&table, 49);
        held.fit(30);
        assert_eq!(held.top, 20, "a taller window leaves no empty rows");
        assert_eq!(held.in_view(&table).count(), 30);
        held.scroll(100, 200);
        assert_eq!(held.top, 70);
    }

    #[test]
    fn a_narrow_table_leaves_out_columns_whole_and_then_cuts_the_widest() {
        let long = "x".repeat(60);
        let table = table(&[(&long, 1), ("b", 12345)]);
        let mut held = Held::default();
        held.arrange(&table);
        assert_eq!(held.fitting(&table, 100), [(0, 60), (1, 5)]);
        assert_eq!(held.fitting(&table, 50), [(0, 43), (1, 5)], "the name gives way before a column goes");
        assert_eq!(held.fitting(&table, 30), [(0, 30)]);
        assert_eq!(held.fitting(&table, 1), [(0, LEAST)]);
    }
}
