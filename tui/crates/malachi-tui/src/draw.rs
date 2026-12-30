//! How a panel is drawn, and what a click on each part of it does.

use malachi_client::text::SafeText;
use malachi_tui_core::state::Glyphs;
use malachi_tui_core::{Hits, Target, Theme};
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Widget as _};
use unicode_width::{UnicodeWidthChar as _, UnicodeWidthStr as _};

use crate::marks::Marks;
use crate::page::{Body, Cell, Entry, Field, Panel, Series, Table};
use crate::table::{GAP, Held};

/// Everything drawing needs besides what to draw.
pub(crate) struct Painter<'a> {
    pub buffer: &'a mut Buffer,
    pub hits: &'a mut Hits,
    pub theme: &'a Theme,
    pub marks: &'static Marks,
}

/// A panel made ready for its width: how tall it wants to be is known before anything is drawn.
pub(crate) struct Laid<'a> {
    panel: &'a Panel,
    over: Vec<Line<'a>>,
    middle: Middle<'a>,
    under: Vec<Line<'a>>,
    /// The first of its spots, in the order `tab` goes through them.
    pub spot: usize,
}

enum Middle<'a> {
    Lines(Vec<Line<'a>>),
    Table(&'a Table),
    Text(Vec<&'a str>),
    Form(&'a [Field], Vec<Part>),
}

/// A piece of a form, where it lies in it.
struct Part {
    field: usize,
    row: usize,
    column: usize,
    width: usize,
    piece: Piece,
}

enum Piece {
    Label,
    Option(usize),
    Text,
}

/// How tall a chart's rows are where there is room.
const TALL: usize = 3;
/// The room of a text field.
const TYPED: usize = 24;
const LONG_TYPED: usize = 44;

impl<'a> Laid<'a> {
    pub(crate) fn new(panel: &'a Panel, width: usize, tall: bool, spot: usize, theme: &Theme, marks: &Marks) -> Self {
        let width = width.saturating_sub(4);
        let mut over = Vec::new();
        for (state, text) in &panel.notices {
            for (at, line) in wrap(text, width.saturating_sub(2)).into_iter().enumerate() {
                let shape = if at == 0 { state.shape(theme.glyphs).to_string() } else { " ".to_owned() };
                over.push(Line::from(vec![Span::styled(shape + " ", theme.state(*state)), Span::raw(line)]));
            }
        }
        if !panel.strip.is_empty() {
            let items = panel.strip.iter().map(|cell| spans(cell, theme)).collect();
            over.extend(flow(items, 3, width));
            if !matches!(panel.body, Body::Nothing) {
                over.push(Line::default());
            }
        }
        let middle = match &panel.body {
            Body::Nothing => Middle::Lines(Vec::new()),
            Body::Table(table) => Middle::Table(table),
            Body::Text(lines) => Middle::Text(lines.iter().flat_map(|line| folded(line, width)).collect()),
            Body::Form(fields) => Middle::Form(fields, places(fields, width)),
            Body::Facts(facts) => Middle::Lines(facts_in(facts, width, theme, marks)),
            Body::Chart(series) => {
                let rows = if tall { TALL } else { 1 };
                Middle::Lines(chart(series, width, rows, theme, marks))
            }
            Body::Said(said) => Middle::Lines(
                said.iter()
                    .flat_map(|cell| {
                        let room = width.saturating_sub(if cell.state.is_some() { 2 } else { 0 });
                        wrap(&cell.text, room).into_iter().enumerate().map(|(at, line)| {
                            let state = cell.state.filter(|_| at == 0);
                            let indent = if cell.state.is_some() && at > 0 { "  " } else { "" };
                            Line::from(spans(
                                &Cell { state, text: SafeText::new(&format!("{indent}{line}")), ..cell.clone() },
                                theme,
                            ))
                        })
                    })
                    .collect(),
            ),
        };
        let mut under = Vec::new();
        for note in &panel.notes {
            under.extend(wrap(note, width).into_iter().map(|line| Line::styled(line, theme.muted())));
        }
        if !under.is_empty() && !matches!(panel.body, Body::Nothing) {
            under.insert(0, Line::default());
        }
        Self { panel, over, middle, under, spot }
    }

    /// The height it wants and the least it can do with, its border included.
    pub(crate) fn heights(&self, held: Option<&Held>) -> (usize, usize) {
        let around = 2 + self.over.len() + self.under.len();
        let (wanted, least) = match &self.middle {
            Middle::Lines(lines) => (lines.len(), lines.len()),
            Middle::Table(table) => {
                let titles = usize::from(has_titles(table));
                let rows = held.map_or(table.rows.len(), |held| held.shown.len()).max(1);
                (titles + rows, titles + rows.min(3))
            }
            Middle::Text(lines) => (lines.len(), lines.len().min(3)),
            Middle::Form(_, parts) => {
                let rows = parts.iter().map(|part| part.row + 1).max().unwrap_or(0);
                (rows, rows)
            }
        };
        // what explains the data goes before the data does
        (around + wanted, (2 + self.over.len() + least).min(around + wanted))
    }
}

fn has_titles(table: &Table) -> bool {
    table.columns.iter().any(|column| !column.title.is_empty())
}

impl Painter<'_> {
    /// Ends the frame. A terminal said to have ASCII alone gets none of the punctuation this program adds, wherever it
    /// was written; the names and the texts of others stay as they are.
    pub(crate) fn finish(self) {
        if self.theme.glyphs != Glyphs::Ascii {
            return;
        }
        for cell in &mut self.buffer.content {
            match cell.symbol() {
                "…" => cell.set_symbol("~"),
                "·" => cell.set_symbol("-"),
                _ => continue,
            };
        }
    }

    /// Writes `text` from a cell on, in at most `room` cells, and answers how many it took. What does not fit is cut,
    /// and the cut shows.
    pub(crate) fn put(&mut self, x: u16, y: u16, room: usize, text: &str, style: Style) -> u16 {
        let text = cut(text, room, self.marks);
        let (end, _) = self.buffer.set_stringn(x, y, text, room, style);
        end.saturating_sub(x)
    }

    pub(crate) fn line(&mut self, area: Rect, line: &Line<'_>) {
        self.buffer.set_line(area.x, area.y, line, area.width);
    }

    /// The box of a panel. Answers what is inside.
    pub(crate) fn frame(&mut self, area: Rect, title: &str, corner: &str, focused: bool) -> Rect {
        let border = if focused { self.theme.accent() } else { self.theme.border() };
        Block::new().borders(Borders::ALL).border_set(self.marks.border).border_style(border).render(area, self.buffer);
        let room = usize::from(area.width).saturating_sub(6);
        let corner_room = corner.width().min(room);
        // the name is text, and lies on the border: without a colour of its own it would keep the border's faint one
        let name = if focused { self.theme.accent() } else { self.theme.base().remove_modifier(Modifier::DIM) };
        let style = name.patch(self.theme.title());
        if !title.is_empty() {
            let title = format!(" {} ", cut(title, room.saturating_sub(corner_room + 3).max(1), self.marks));
            self.put(area.x + 1, area.y, room + 2, &title, style);
        }
        if !corner.is_empty() {
            let corner = format!(" {} ", cut(corner, corner_room, self.marks));
            let x = area.right().saturating_sub(columns(corner.width()) + 1);
            self.put(x, area.y, corner.width(), &corner, self.theme.muted());
        }
        let inner = area.width.saturating_sub(4);
        Rect { x: area.x + 2, y: area.y + 1, width: inner, height: area.height.saturating_sub(2) }
    }

    /// Draws a panel. `focus` is the spot the keys act on, and `held` the state of the table or text in it.
    pub(crate) fn panel(&mut self, area: Rect, laid: &Laid<'_>, focus: usize, held: Option<&mut Held>, no_match: &str) {
        let takes_keys = !matches!(laid.middle, Middle::Lines(_));
        let in_form =
            matches!(&laid.middle, Middle::Form(fields, _) if (laid.spot..laid.spot + fields.len()).contains(&focus));
        let focused = takes_keys && (laid.spot == focus || in_form);
        if takes_keys && !matches!(laid.middle, Middle::Form(..)) {
            self.hits.add(area, Target::Panel(laid.spot));
        }
        let corner = match held.as_deref().filter(|held| !held.filter.is_empty()) {
            Some(held) => format!("/{}  {} / {}", SafeText::new(&held.filter), held.shown.len(), laid.panel.corner),
            None => laid.panel.corner.to_string(),
        };
        let mut inner = self.frame(area, &laid.panel.title, &corner, focused);
        if matches!(laid.middle, Middle::Text(_)) {
            let width = columns(laid.panel.corner.width()).min(area.width);
            let corner = Rect { x: area.right().saturating_sub(width + 2), y: area.y, width, height: 1 };
            self.hits.add(corner, Target::Column { panel: laid.spot, column: 0 });
        }
        for line in &laid.over {
            self.next_line(&mut inner, line);
        }
        // the notes stay only while the rows leave them room: all of them, or enough of a long list
        let rows = match &laid.middle {
            Middle::Table(table) => {
                let rows = held.as_deref().map_or(table.rows.len(), |held| held.shown.len());
                usize::from(has_titles(table)) + rows.clamp(1, 8)
            }
            Middle::Text(lines) => lines.len().min(8),
            Middle::Lines(_) | Middle::Form(..) => 0,
        };
        let spare = usize::from(inner.height).saturating_sub(rows);
        let under = if spare >= laid.under.len() { laid.under.as_slice() } else { &[] };
        let middle = Rect { height: inner.height.saturating_sub(columns(under.len())), ..inner };
        let used = match &laid.middle {
            Middle::Lines(lines) => {
                let mut left = middle;
                for line in lines {
                    self.next_line(&mut left, line);
                }
                lines.len()
            }
            Middle::Table(table) => {
                held.map_or(0, |held| self.table(middle, table, held, laid.spot, focused, no_match))
            }
            Middle::Text(lines) => held.map_or(0, |held| self.text(middle, lines, held)),
            Middle::Form(fields, parts) => self.form(middle, fields, parts, laid.spot, focus),
        };
        let used = columns(used).min(middle.height);
        let mut left = Rect { y: middle.y + used, height: inner.height - used, ..inner };
        for line in under {
            self.next_line(&mut left, line);
        }
    }

    fn next_line(&mut self, left: &mut Rect, line: &Line<'_>) {
        if left.height > 0 {
            self.line(*left, line);
            (left.y, left.height) = (left.y + 1, left.height - 1);
        }
    }

    fn cell(&mut self, x: u16, y: u16, room: usize, cell: &Cell, right: bool) {
        if let Some(part) = cell.bar {
            let full = portion(part, room);
            self.put(x, y, room, &self.marks.full.repeat(full), self.theme.series(0));
            return;
        }
        let taken = cell.width().min(room);
        let mut x = if right { x + columns(room - taken) } else { x };
        let mut left = room;
        if let Some(state) = cell.state {
            self.put(x, y, 1, &state.shape(self.theme.glyphs).to_string(), self.theme.state(state));
            (x, left) = (x + 2, room.saturating_sub(2));
        }
        let style = if cell.muted { self.theme.muted() } else { Style::new() };
        self.put(x, y, left, &cell.text, style);
    }

    fn table(
        &mut self,
        area: Rect,
        table: &Table,
        held: &mut Held,
        spot: usize,
        focused: bool,
        no_match: &str,
    ) -> usize {
        let titles = has_titles(table);
        held.fit(usize::from(area.height).saturating_sub(usize::from(titles)));
        if area.is_empty() {
            return 0;
        }
        let kept = held.fitting(table, usize::from(area.width).saturating_sub(2));
        let mut y = area.y;
        if titles {
            let mut x = area.x + 2;
            for (at, width) in &kept {
                let Some(column) = table.columns.get(*at) else { continue };
                let mark = match held.sort {
                    Some((by, reversed)) if by == *at => {
                        if reversed {
                            self.marks.descending
                        } else {
                            self.marks.ascending
                        }
                    }
                    _ => "",
                };
                let title = format!("{}{mark}", cut(&column.title, width - mark.width().min(*width), self.marks));
                let shift = if column.right { width.saturating_sub(title.width()) } else { 0 };
                self.put(x + columns(shift), y, *width, &title, self.theme.title());
                let place = Rect { x, y, width: columns(*width), height: 1 }.intersection(area);
                self.hits.add(place, Target::Column { panel: spot, column: *at });
                x += columns(width + GAP);
            }
            y += 1;
        }
        if held.shown.is_empty() {
            self.put(area.x, y, usize::from(area.width), no_match, self.theme.muted());
            return usize::from(titles) + 1;
        }
        let first = held.top;
        for (at, row) in held.shown.iter().enumerate().skip(first).take(held.height) {
            let Some(row) = table.rows.get(*row) else { continue };
            let line = Rect { x: area.x, y, width: area.width, height: 1 };
            let mut bars: Vec<Rect> = Vec::new();
            match row.cells.as_slice() {
                [only] if table.columns.len() > 1 => {
                    self.cell(area.x + 2, y, usize::from(area.width).saturating_sub(2), only, false);
                }
                cells => {
                    let mut x = area.x + 2;
                    for (column, width) in &kept {
                        let right = table.columns.get(*column).is_some_and(|column| column.right);
                        if let Some(cell) = cells.get(*column) {
                            self.cell(x, y, *width, cell, right);
                            if cell.bar.is_some() {
                                bars.push(Rect { x, y, width: columns(*width), height: 1 });
                            }
                        }
                        x += columns(width + GAP);
                    }
                }
            }
            if focused && at == held.at() {
                self.put(area.x, y, 1, self.marks.selected, Style::new());
                let selected = self.theme.selected();
                for place in line.positions() {
                    let Some(cell) = self.buffer.cell_mut(place) else { continue };
                    // reversed, what is full of a bar would look empty
                    let block =
                        !cell.symbol().is_ascii() && [self.marks.full, self.marks.empty].contains(&cell.symbol());
                    if !block && !bars.iter().any(|bar| bar.contains(place)) {
                        cell.set_style(selected);
                    }
                }
            }
            self.hits.add(line, Target::Row { panel: spot, row: at });
            y += 1;
        }
        usize::from(titles) + held.shown.len().saturating_sub(first).min(held.height)
    }

    fn text(&mut self, area: Rect, lines: &[&str], held: &mut Held) -> usize {
        held.height = area.height.into();
        // how many lines it folds into is known only here
        held.shown = (0..lines.len()).collect();
        held.scroll(lines.len(), 0);
        for (y, line) in (area.y..area.bottom()).zip(lines.iter().skip(held.top)) {
            self.buffer.set_stringn(area.x, y, line, area.width.into(), Style::new());
        }
        lines.len()
    }

    fn form(&mut self, area: Rect, fields: &[Field], parts: &[Part], spot: usize, focus: usize) -> usize {
        let mut rows = 0;
        for part in parts {
            rows = rows.max(part.row + 1);
            let y = area.y + columns(part.row);
            let Some(field) = fields.get(part.field).filter(|_| y < area.bottom()) else { continue };
            let x = area.x + columns(part.column);
            let focused = spot + part.field == focus;
            let place = Rect { x, y, width: columns(part.width), height: 1 }.intersection(area);
            match (&part.piece, &field.entry) {
                (Piece::Label, _) => {
                    let mark = if focused { self.marks.selected } else { " " };
                    self.put(x, y, 1, mark, self.theme.accent());
                    let style = if focused { self.theme.accent() } else { self.theme.muted() };
                    self.put(x + 2, y, part.width.saturating_sub(2), &field.label, style);
                    self.hits.add(place, Target::Panel(spot + part.field));
                }
                (Piece::Option(option), Entry::Choice { options, at }) => {
                    let Some(name) = options.get(*option) else { continue };
                    let chosen = option == at;
                    let shown = if chosen { format!("[{name}]") } else { format!(" {name} ") };
                    let style = if chosen { self.theme.title() } else { Style::new() };
                    self.put(x, y, part.width, &shown, style);
                    self.hits.add(place, Target::Row { panel: spot + part.field, row: *option });
                }
                (Piece::Text, Entry::Text { value, caret, empty }) => {
                    self.typed(place, value, *caret, empty, focused);
                    self.hits.add(place, Target::Panel(spot + part.field));
                }
                _ => {}
            }
        }
        rows
    }

    /// A line being typed. The part around the caret shows when it is longer than its place.
    pub(crate) fn typed(&mut self, area: Rect, value: &str, caret: usize, empty: &str, focused: bool) {
        if area.is_empty() {
            return;
        }
        let room = usize::from(area.width);
        self.buffer.set_stringn(area.x, area.y, "_".repeat(room), room, self.theme.muted());
        if value.is_empty() && !focused {
            self.put(area.x, area.y, room, empty, self.theme.muted());
            return;
        }
        let shown: Vec<char> = SafeText::new(value).chars().collect();
        let width = |chars: &[char]| chars.iter().map(|char| char.width().unwrap_or(0)).sum::<usize>();
        let before = shown.get(..caret).unwrap_or(&shown);
        // as much before the caret as fits with it
        let mut taken = 1;
        let fits = |char: &&char| {
            taken += char.width().unwrap_or(0);
            taken <= room
        };
        let from = before.len() - before.iter().rev().take_while(fits).count();
        let part: String = shown.iter().skip(from).collect();
        self.buffer.set_stringn(area.x, area.y, part, room, Style::new());
        if focused {
            let x = area.x + columns(width(before.get(from..).unwrap_or(&[])));
            let caret = Rect { x, y: area.y, width: 1, height: 1 }.intersection(area);
            self.buffer.set_style(caret, self.theme.selected());
        }
    }
}

/// Terminals are never as wide or as tall as a `u16` counts; what is longer is cut long before.
pub(crate) fn columns(count: usize) -> u16 {
    u16::try_from(count).unwrap_or(u16::MAX)
}

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss, reason = "of a window")]
fn portion(part: f64, room: usize) -> usize {
    // however small, what there is shows
    ((part.clamp(0.0, 1.0) * room as f64).round() as usize).max(usize::from(part > 0.0)).min(room)
}

/// A value as styled text.
pub(crate) fn spans(cell: &Cell, theme: &Theme) -> Vec<Span<'static>> {
    let shape = cell.state.map(|state| Span::styled(format!("{} ", state.shape(theme.glyphs)), theme.state(state)));
    let style = if cell.muted { theme.muted() } else { Style::new() };
    shape.into_iter().chain([Span::styled(cell.text.to_string(), style)]).collect()
}

/// Lays pieces side by side, `gap` apart, over as many lines as it takes.
pub(crate) fn flow(items: Vec<Vec<Span<'static>>>, gap: usize, room: usize) -> Vec<Line<'static>> {
    let mut lines: Vec<Line<'static>> = Vec::new();
    for item in items {
        let width: usize = item.iter().map(Span::width).sum();
        match lines.last_mut() {
            Some(line) if line.width() + gap + width <= room => {
                line.spans.push(Span::raw(" ".repeat(gap)));
                line.spans.extend(item);
            }
            _ => lines.push(Line::from(item)),
        }
    }
    lines
}

/// `text` cut to `room` cells, with a mark where it was cut.
pub(crate) fn cut(text: &str, room: usize, marks: &Marks) -> String {
    if text.width() <= room {
        return text.to_owned();
    }
    let start = folded(text, room.saturating_sub(marks.cut.width())).next().unwrap_or_default();
    if room == 0 { String::new() } else { format!("{start}{}", marks.cut) }
}

/// `text` over lines of at most `room` cells, broken between words, or within one that is longer than a line.
pub(crate) fn wrap(text: &str, room: usize) -> Vec<String> {
    let mut lines = vec![String::new()];
    for word in text.split_whitespace() {
        for (at, part) in folded(word, room.max(1)).enumerate() {
            let Some(line) = lines.last_mut() else { break };
            let space = usize::from(!line.is_empty());
            if at == 0 && line.width() + space + part.width() <= room {
                line.push_str(if space == 1 { " " } else { "" });
                line.push_str(part);
            } else if line.is_empty() {
                line.push_str(part);
            } else {
                lines.push(part.to_owned());
            }
        }
    }
    lines
}

/// The pieces of at most `room` cells that `text` is made of, in order. An empty text is one empty piece.
fn folded(text: &str, room: usize) -> impl Iterator<Item = &str> {
    let mut left = Some(text);
    std::iter::from_fn(move || {
        let text = left?;
        let mut width = 0;
        let end = text.char_indices().find(|(at, char)| {
            width += char.width().unwrap_or(0);
            // a character wider than the room is a piece all the same, or there would be no end
            width > room && *at > 0
        });
        let (piece, rest) = text.split_at(end.map_or(text.len(), |(at, _)| at));
        left = Some(rest).filter(|rest| !rest.is_empty());
        Some(piece)
    })
}

/// Past this width the facts of a panel lie in two columns.
const TWO: usize = 100;

fn facts_in(facts: &[(SafeText, Cell)], width: usize, theme: &Theme, marks: &Marks) -> Vec<Line<'static>> {
    let label = facts.iter().map(|(label, _)| label.width()).max().unwrap_or(0).min(width / 2);
    let by_two = width >= TWO && facts.len() > 4;
    let rows = if by_two { facts.len().div_ceil(2) } else { facts.len() };
    let room = if by_two { width / 2 - GAP } else { width };
    let fact = |at: usize| -> Vec<Span<'static>> {
        let Some((name, value)) = facts.get(at) else { return Vec::new() };
        let name = cut(name, label, marks);
        let pad = " ".repeat(label - name.width().min(label) + GAP);
        let left = room.saturating_sub(label + GAP + if value.state.is_some() { 2 } else { 0 });
        let value = Cell { text: SafeText::new(&cut(&value.text, left, marks)), ..value.clone() };
        let mut line = vec![Span::styled(name + &pad, theme.muted())];
        line.extend(spans(&value, theme));
        line
    };
    let line = |row: usize| {
        let mut left = fact(row);
        if by_two {
            let taken: usize = left.iter().map(Span::width).sum();
            left.push(Span::raw(" ".repeat((width / 2).saturating_sub(taken))));
            left.extend(fact(row + rows));
        }
        Line::from(left)
    };
    (0..rows).map(line).collect()
}

/// Bars of `rows` lines for each series, between its name and its last value. All of them share one scale.
fn chart(series: &[Series], width: usize, rows: usize, theme: &Theme, marks: &Marks) -> Vec<Line<'static>> {
    let label = series.iter().map(|one| one.label.width()).max().unwrap_or(0);
    let last = series.iter().map(|one| one.last.width()).max().unwrap_or(0);
    let room = width.saturating_sub(label + last + 1 + GAP);
    let most = series.iter().flat_map(|one| one.points.iter().flatten()).copied().fold(0.0, f64::max);
    let steps = marks.heights.len();
    let mut lines = Vec::new();
    for (at, one) in series.iter().enumerate() {
        let points = spread(&one.points, room);
        for row in 0..rows {
            let under = (rows - 1 - row) * steps;
            let bar = |point: &Option<f64>| {
                // what was not measured is a hole, and what was is never one, however small
                let Some(value) = point else { return " " };
                let height = if most > 0.0 { portion(value / most, rows * steps).max(1) } else { 1 };
                match height.saturating_sub(under).min(steps) {
                    0 => " ",
                    height => marks.heights.get(height - 1).copied().unwrap_or(" "),
                }
            };
            let bars: String = points.iter().map(bar).collect();
            let blank = " ".repeat(room.saturating_sub(points.len()));
            let (name, value) =
                if row == 0 { (one.label.to_string(), one.last.to_string()) } else { Default::default() };
            lines.push(Line::from(vec![
                Span::styled(format!("{name:label$} "), theme.muted()),
                Span::styled(bars, theme.series(at)),
                Span::raw(format!("{blank}{:gap$}{value:>last$}", "", gap = GAP)),
            ]));
        }
    }
    lines
}

// As many points as there is room for: each repeated while there is room, or several made one by their mean. A mean
// that lacks one of its points is not known.
fn spread(points: &[Option<f64>], room: usize) -> Vec<Option<f64>> {
    if points.is_empty() || room == 0 {
        return Vec::new();
    }
    if points.len() <= room {
        let times = room / points.len();
        return points.iter().flat_map(|point| std::iter::repeat_n(*point, times)).collect();
    }
    let group = |at: usize| {
        let group = points.get(at * points.len() / room..(at + 1) * points.len() / room).unwrap_or(&[]);
        let sum: Option<f64> = group.iter().copied().sum();
        sum.map(|sum| sum / f64::from(columns(group.len()).max(1)))
    };
    (0..room).map(group).collect()
}

fn places(fields: &[Field], width: usize) -> Vec<Part> {
    // when each field has a line of its own, what is chosen lines up
    let stacked = fields.iter().all(|field| field.first);
    let longest = fields.iter().map(|field| field.label.width()).max().unwrap_or(0);
    let mut parts = Vec::new();
    let (mut row, mut column) = (0, 0);
    for (at, field) in fields.iter().enumerate() {
        let label = 2 + if stacked { longest } else { field.label.width() } + 2;
        let widths: Vec<usize> = match &field.entry {
            Entry::Choice { options, .. } => options.iter().map(|option| option.width() + 2).collect(),
            Entry::Text { .. } => vec![if field.first { LONG_TYPED } else { TYPED }],
        };
        let whole = label + widths.iter().sum::<usize>();
        if column > 0 && (field.first || column + 2 + whole > width) {
            (row, column) = (row + 1, 0);
        } else if column > 0 {
            column += 2;
        }
        parts.push(Part { field: at, row, column, width: label, piece: Piece::Label });
        column += label;
        for (option, wanted) in widths.into_iter().enumerate() {
            if column + wanted > width && option > 0 {
                (row, column) = (row + 1, label);
            }
            let piece = if matches!(field.entry, Entry::Text { .. }) { Piece::Text } else { Piece::Option(option) };
            parts.push(Part { field: at, row, column, width: wanted, piece });
            column += wanted;
        }
    }
    parts
}

#[cfg(test)]
mod tests {
    use malachi_tui_core::state::{Glyphs, State};
    use malachi_tui_core::theme::{Background, Depth, Scheme};

    use super::*;
    use crate::page::{Column, Row};

    #[test]
    fn text_is_broken_between_words_and_long_words_within() {
        assert_eq!(wrap("a  range\nends here", 10), ["a range", "ends here"]);
        assert_eq!(wrap("abcdefgh ij", 3), ["abc", "def", "gh", "ij"]);
        assert_eq!(wrap("x abcdef", 4), ["x", "abcd", "ef"]);
        assert_eq!(wrap("", 4), [""]);
        assert_eq!(wrap("ab", 0), ["a", "b"]);
        assert_eq!(wrap("記録", 3), ["記", "録"]);
    }

    #[test]
    fn a_line_longer_than_its_place_shows_the_part_around_the_caret() {
        let theme = Theme::new(Depth::Ansi16, Scheme::Dark, Background::Terminal, Glyphs::Unicode);
        let marks = Marks::of(Glyphs::Unicode);
        // what is shown, and where the caret is
        let typed = |value: &str, caret| {
            let area = Rect { x: 0, y: 0, width: 5, height: 1 };
            let (mut buffer, mut hits) = (Buffer::empty(area), Hits::default());
            Painter { buffer: &mut buffer, hits: &mut hits, theme: &theme, marks }.typed(area, value, caret, "", true);
            let shown: String = (0..5).map(|x| buffer[(x, 0)].symbol()).collect();
            let mut plain = Buffer::empty(area);
            plain.set_style(area, theme.selected());
            let looks = plain[(0, 0)].modifier;
            (shown, (0..5).filter(|x| buffer[(*x, 0)].modifier.contains(looks)).collect::<Vec<u16>>())
        };
        assert_eq!(typed("abc", 3), ("abc__".to_owned(), vec![3]));
        assert_eq!(typed("abcdefgh", 8), ("efgh_".to_owned(), vec![4]));
        assert_eq!(typed("abcdefgh", 6), ("cdefg".to_owned(), vec![4]));
        assert_eq!(typed("abcdefgh", 0), ("abcde".to_owned(), vec![0]));
        // two columns each, and none is cut in half
        assert_eq!(typed("記録記録", 4).1, [4]);
        assert_eq!(typed("a記録記", 4).1, [4]);
    }

    #[test]
    fn a_cut_shows() {
        let marks = Marks::of(Glyphs::Unicode);
        assert_eq!(cut("orders", 6, marks), "orders");
        assert_eq!(cut("orders", 4, marks), "ord…");
        assert_eq!(cut("記録記録", 4, marks), "記…");
        assert_eq!(cut("orders", 0, marks), "");
    }

    #[test]
    fn a_chart_spreads_its_points_and_keeps_its_holes() {
        let points = [Some(1.0), None, Some(3.0), Some(5.0)];
        assert_eq!(spread(&points, 9).len(), 8);
        assert_eq!(spread(&points, 2), [None, Some(4.0)]);
        assert_eq!(spread(&[], 5), []);
        assert_eq!(spread(&points, 0), []);
    }

    #[test]
    fn a_chart_never_draws_a_measure_as_a_hole() {
        let marks = Marks::of(Glyphs::Unicode);
        let theme = Theme::new(Depth::None, Scheme::Dark, Background::Terminal, Glyphs::Unicode);
        let one = |points| Series { label: SafeText::new("a"), points, last: SafeText::new("9") };
        let drawn = |points: Vec<Option<f64>>, rows| -> Vec<String> {
            chart(&[one(points)], 9, rows, &theme, marks).iter().map(ToString::to_string).collect()
        };
        assert_eq!(drawn(vec![Some(0.0), None, Some(1.0), Some(8.0)], 1), ["a ▁ ▁█  9"]);
        assert_eq!(drawn(vec![Some(0.0), Some(8.0)], 2), ["a   ██  9", "  ▁▁██   "]);
        assert_eq!(drawn(vec![Some(0.0); 4], 1), ["a ▁▁▁▁  9"], "nothing at all is still a measure");
    }

    #[test]
    fn the_name_of_a_panel_is_as_plain_as_text_and_the_row_the_keys_act_on_is_one_colour_but_for_its_bar() {
        let marks = Marks::of(Glyphs::Unicode);
        for depth in [Depth::Truecolor, Depth::Ansi256, Depth::Ansi16, Depth::None] {
            for scheme in [Scheme::Dark, Scheme::Light] {
                let theme = Theme::new(depth, scheme, Background::Painted, Glyphs::Unicode);
                let row = vec![
                    Cell::state(State::Active, SafeText::new("on")),
                    Cell::muted(SafeText::new("m")),
                    Cell::bar(1.0),
                ];
                let table = Table {
                    columns: vec![Column::default(), Column::default(), Column::default()],
                    rows: vec![Row { cells: row, ..Row::default() }],
                };
                let keys = SafeText::new(&format!("{}{} 0x00", marks.full, marks.empty));
                let ranges = Table {
                    columns: vec![Column::default()],
                    rows: vec![Row { cells: vec![Cell::text(keys)], ..Row::default() }],
                };
                let mut held = Held::default();
                held.arrange(&table);
                let area = Rect { x: 0, y: 0, width: 40, height: 4 };
                let (mut buffer, mut hits) = (Buffer::empty(area), Hits::default());
                buffer.set_style(area, theme.base());
                let mut painter = Painter { buffer: &mut buffer, hits: &mut hits, theme: &theme, marks };
                painter.frame(area, "Nodes", "", false);
                painter.table(Rect { y: 1, height: 1, ..area }, &table, &mut held, 0, true, "");
                painter.table(Rect { y: 2, height: 1, ..area }, &ranges, &mut held, 0, true, "");
                let turned = |x| buffer[(x, 2)].modifier.contains(Modifier::REVERSED);
                assert_eq!([turned(2), turned(3), turned(4), turned(5)], [false, false, true, true]);

                let plain = theme.base().fg;
                assert_eq!(buffer[(2, 0)].symbol(), "N");
                assert_eq!(buffer[(2, 0)].style().fg, plain, "{depth:?} {scheme:?}");
                assert!(!buffer[(2, 0)].modifier.contains(Modifier::DIM));
                assert_eq!(buffer[(0, 0)].style().fg, theme.border().fg);

                let line: Vec<_> = (0..40).map(|x| buffer[(x, 1)].clone()).collect();
                let (bar, rest): (Vec<_>, Vec<_>) = line.into_iter().partition(|cell| cell.symbol() == marks.full);
                assert_ne!(bar.len(), 0);
                assert!(bar.iter().all(|cell| {
                    cell.style().fg == theme.series(0).fg && !cell.modifier.contains(Modifier::REVERSED)
                }));
                assert!(rest.iter().all(|cell| {
                    cell.style().fg == plain
                        && cell.modifier.contains(Modifier::REVERSED)
                        && !cell.modifier.contains(Modifier::DIM)
                }));
            }
        }
    }

    #[test]
    fn a_part_of_a_bar_is_never_nothing() {
        assert_eq!([portion(0.0, 10), portion(0.001, 10), portion(0.5, 10), portion(7.0, 10)], [0, 1, 5, 10]);
    }
}
