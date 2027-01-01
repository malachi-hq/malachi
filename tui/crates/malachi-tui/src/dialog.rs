//! How the dialog of a change looks: what it says at each step, line by line, and where each part of it is clicked.

use malachi_client::api::{Change, SendRecordPlanPlanRecord};
use malachi_client::catalog::{Catalog, Values};
use malachi_client::failure::Failure;
use malachi_client::format;
use malachi_client::text::SafeText;
use malachi_tui_core::{State, Target};
use ratatui::layout::Rect;
use ratatui::style::Style;
use serde_json::Value;
use unicode_width::UnicodeWidthStr as _;

use crate::app::OVER;
use crate::change::{Button, Consequence, Dialog, Done, Draft, Form, Planned, Policies, Slot, Step, Written};
use crate::draw::{Painter, columns, wrap};
use crate::line::Line;
use crate::window::window;

/// Of the box, its border included.
const WIDTH: u16 = 66;
/// Lines of a value, and policies, that show at once.
const LINES: usize = 8;
/// The room of a header's name.
const NAME: usize = 20;

/// One piece of a line of the dialog.
struct Piece {
    column: usize,
    room: usize,
    shows: Shows,
    /// What a click on it is on: a slot, and one of its options.
    click: Option<(Slot, Option<usize>)>,
}

enum Shows {
    Text(String, Look),
    State(State),
    /// Text being typed, with the caret before this character.
    Typed(String, usize),
}

#[derive(Clone, Copy, PartialEq)]
enum Look {
    Plain,
    Muted,
    Strong,
    /// What the keys act on.
    Focused,
}

/// The lines of a dialog, as they are written one after the other.
struct Lines<'a> {
    dialog: &'a Dialog,
    catalog: &'static Catalog,
    width: usize,
    /// Where what a label names starts.
    column: usize,
    rows: Vec<Vec<Piece>>,
    /// The line the keys act on.
    focused: usize,
    arrow: &'static str,
}

pub(crate) fn draw(painter: &mut Painter<'_>, area: Rect, dialog: &Dialog, catalog: &'static Catalog) {
    let width = usize::from(WIDTH.min(area.width)).saturating_sub(4);
    let mut lines = Lines::new(dialog, catalog, width, painter.marks.into);
    lines.write();
    let buttons = if dialog.buttons().is_empty() { 0 } else { 2 };
    let height = columns(lines.rows.len() + buttons + 2);
    let title = lines.title();
    let inner = window(painter, area, WIDTH, height, &title);
    let room = usize::from(inner.height).saturating_sub(buttons);
    // what the keys act on shows, whatever the height there is
    let top = (lines.focused + 2).saturating_sub(room).min(lines.rows.len().saturating_sub(room));
    let slots = dialog.slots();
    let at = |slot: Slot| slots.iter().position(|one| *one == slot);
    for (y, line) in (inner.y..).zip(lines.rows.iter().skip(top).take(room)) {
        for piece in line {
            let focused = piece.click.is_some_and(|(slot, _)| slot == dialog.focus);
            let place = Rect { x: inner.x + columns(piece.column), y, width: columns(piece.room), height: 1 };
            let place = place.intersection(inner);
            draw_piece(painter, place, piece, focused);
            if let Some((slot, option)) = piece.click
                && let Some(at) = at(slot)
            {
                let target =
                    option.map_or(Target::Row { panel: OVER, row: at }, |column| Target::Column { panel: at, column });
                painter.hits.add(place, target);
            }
        }
    }
    if buttons > 0 && inner.height > 0 {
        draw_buttons(painter, Rect { y: inner.bottom() - 1, height: 1, ..inner }, dialog, catalog, &slots);
    }
}

fn draw_piece(painter: &mut Painter<'_>, place: Rect, piece: &Piece, focused: bool) {
    let room = usize::from(place.width);
    match &piece.shows {
        Shows::Text(text, look) => {
            let style = match look {
                Look::Plain => Style::new(),
                Look::Muted => painter.theme.muted(),
                Look::Strong => painter.theme.title(),
                Look::Focused => painter.theme.accent(),
            };
            painter.put(place.x, place.y, room, text, style);
        }
        Shows::State(state) => {
            painter.put(
                place.x,
                place.y,
                1,
                &state.shape(painter.theme.glyphs).to_string(),
                painter.theme.state(*state),
            );
        }
        Shows::Typed(text, caret) => painter.typed(place, text, *caret, "", focused),
    }
}

fn draw_buttons(painter: &mut Painter<'_>, area: Rect, dialog: &Dialog, catalog: &Catalog, slots: &[Slot]) {
    let on_one = matches!(dialog.focus, Slot::Button(_));
    let shown: Vec<_> = dialog
        .buttons()
        .iter()
        .map(|button| {
            let focused = dialog.focus == Slot::Button(*button);
            let is_way_out = matches!(button, Button::Cancel | Button::Close);
            let label = SafeText::new(catalog.text(label(*button, dialog)));
            // where no button is in focus, the first that is reached changes nothing, and is the one marked
            let marked = if focused || (!on_one && is_way_out) { format!("[{label}]") } else { format!(" {label} ") };
            (*button, marked, focused)
        })
        .collect();
    let whole: usize = shown.iter().map(|(_, label, _)| label.width() + 2).sum();
    let mut x = area.x + columns(usize::from(area.width).saturating_sub(whole.saturating_sub(2)));
    for (button, label, focused) in shown {
        let style = match () {
            () if focused => painter.theme.selected(),
            () if button == Button::Apply && !dialog.can_apply() => painter.theme.muted(),
            () => Style::new(),
        };
        let place = Rect { x, width: columns(label.width()), ..area }.intersection(area);
        painter.put(x, area.y, place.width.into(), &label, style);
        if let Some(row) = slots.iter().position(|slot| *slot == Slot::Button(button)) {
            painter.hits.add(place, Target::Row { panel: OVER, row });
        }
        x += columns(label.width() + 2);
    }
}

fn label(button: Button, dialog: &Dialog) -> &'static str {
    match (button, &dialog.form) {
        (Button::Edit, _) => "tui.change.edit",
        (Button::Cancel, _) => "mutation.cancel",
        (Button::Preview, _) => "mutation.preview",
        (Button::Apply, Form::Send(_)) => "send.send",
        (Button::Apply, Form::Bind(_)) => "mutation.apply",
        (Button::Apply, Form::Delete) => "tui.change.delete",
        (Button::Close, _) => "common.close",
        (Button::Open, _) => "tui.change.open",
        (Button::Look, _) => "send.look",
        (Button::Again, _) => "mutation.preview_again",
    }
}

/// A line of a value as it shows, with a tab as two spaces, and where the caret is in it.
fn shown(line: &str, caret: usize) -> (String, usize) {
    let tabs = line.chars().take(caret).filter(|char| *char == '\t').count();
    (line.replace('\t', "  "), caret + tabs)
}

/// Where one line is typed.
fn typed(column: usize, room: usize, slot: Slot, line: &str, caret: usize) -> Piece {
    let (text, caret) = shown(line, caret);
    Piece { column, room, shows: Shows::Typed(text, caret), click: Some((slot, None)) }
}

fn written(value: &Value, none: &str) -> String {
    match value {
        Value::Null => none.to_owned(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

impl<'a> Lines<'a> {
    fn new(dialog: &'a Dialog, catalog: &'static Catalog, width: usize, arrow: &'static str) -> Self {
        let labels = match (&dialog.step, &dialog.form) {
            (Step::Filling(_), Form::Send(_)) => ["record.key", "record.value", "record.headers"].as_slice(),
            (Step::Planned { .. }, Form::Send(_)) => {
                &["send.goes_to", "record.key", "record.value", "record.headers", "send.expires"]
            }
            _ => &[],
        };
        let column = labels.iter().map(|label| catalog.text(label).width() + 2).max().unwrap_or(0);
        Self { dialog, catalog, width, column, rows: Vec::new(), focused: 0, arrow }
    }

    fn t(&self, key: &str) -> SafeText {
        SafeText::new(self.catalog.text(key))
    }

    fn title(&self) -> SafeText {
        let key = match self.dialog.form {
            Form::Send(_) => "send.record_to",
            Form::Bind(_) => "policy.bind_what",
            Form::Delete => "topic.delete_what",
        };
        self.catalog.fill(key, &[("topic", &self.dialog.topic)])
    }

    fn line(&mut self, pieces: Vec<Piece>) {
        if pieces.iter().any(|piece| piece.click.is_some_and(|(slot, _)| slot == self.dialog.focus)) {
            self.focused = self.rows.len();
        }
        self.rows.push(pieces);
    }

    fn blank(&mut self) {
        self.rows.push(Vec::new());
    }

    fn piece(&self, column: usize, text: impl Into<String>, look: Look) -> Piece {
        Piece { column, room: self.width.saturating_sub(column), shows: Shows::Text(text.into(), look), click: None }
    }

    fn say(&mut self, text: &str, look: Look) {
        for line in wrap(text, self.width) {
            let piece = self.piece(0, line, look);
            self.line(vec![piece]);
        }
    }

    /// Says how something stands, with its shape before it and the rest under it.
    fn outcome(&mut self, state: State, heading: &str, rest: &[SafeText]) {
        let mut shape = Some(Piece { column: 0, room: 1, shows: Shows::State(state), click: None });
        let rest = rest.iter().map(|text| (&**text, Look::Plain));
        for (text, look) in std::iter::once((heading, Look::Strong)).chain(rest) {
            for line in wrap(text, self.width.saturating_sub(2)) {
                let text = self.piece(2, line, look);
                self.line(shape.take().into_iter().chain([text]).collect());
            }
        }
    }

    fn label(&self, key: &str, focused: bool) -> Piece {
        let look = if focused { Look::Focused } else { Look::Muted };
        Piece { room: self.column.saturating_sub(1), ..self.piece(0, self.t(key), look) }
    }

    fn fact(&mut self, key: &str, value: &str) {
        let pieces = vec![self.label(key, false), self.piece(self.column, value, Look::Plain)];
        self.line(pieces);
    }

    /// A few words to choose one of, on the line of `label`.
    fn choice(&mut self, label: &str, slot: Slot, options: &[&str]) {
        let mut pieces = vec![self.label(label, self.dialog.focus == slot)];
        let mut column = self.column;
        for (at, option) in options.iter().enumerate() {
            let option = self.t(option);
            let is_chosen = self.dialog.chosen(slot) == Some(at);
            let (text, look) =
                if is_chosen { (format!("[{option}]"), Look::Strong) } else { (format!(" {option} "), Look::Plain) };
            let look = if is_chosen && self.dialog.focus == slot { Look::Focused } else { look };
            let room = text.width();
            pieces.push(Piece { room, click: Some((slot, Some(at))), ..self.piece(column, text, look) });
            column += room;
        }
        self.line(pieces);
    }

    fn write(&mut self) {
        let dialog = self.dialog;
        match &dialog.step {
            Step::Filling(wrong) => {
                match &dialog.form {
                    Form::Send(draft) => self.draft(draft),
                    Form::Bind(policy) => self.policies(policy.as_deref()),
                    Form::Delete => {}
                }
                if let Some(wrong) = wrong {
                    self.blank();
                    let wrong = self.t(wrong);
                    self.outcome(State::Damaged, &wrong, &[]);
                }
            }
            Step::Asking => {
                let asking = self.t("mutation.previewing");
                self.say(&asking, Look::Muted);
            }
            Step::Planned { planned, confirm } => self.plan(planned, confirm),
            Step::Making { leaving } => {
                let key = if matches!(dialog.form, Form::Send(_)) { "send.sending" } else { "mutation.applying" };
                let making = self.t(key);
                let warning = leaving.then(|| self.t("tui.change.leaving"));
                self.outcome(State::Unknown, &making, warning.as_slice());
            }
            Step::Done(done) => self.done(done),
            Step::Refused(failure) => {
                let heading = self.t("mutation.refused_heading");
                let said = self.said(failure);
                self.outcome(State::Damaged, &heading, &said);
            }
            Step::Stale(problem) => self.stale(problem),
            Step::Unknown(failure) => {
                let sends = matches!(dialog.form, Form::Send(_));
                let (heading, hint) = if sends {
                    ("send.unknown", "send.unknown_hint")
                } else {
                    ("mutation.unknown_heading", "mutation.unknown_hint")
                };
                let (heading, hint) = (self.t(heading), self.t(hint));
                let mut said = self.said(failure);
                if matches!(failure, Failure::Refused(_)) {
                    // the words of a refusal say to try again, which is what must not be done
                    said.remove(0);
                }
                said.insert(usize::from(matches!(failure, Failure::Unreachable(_))), hint);
                self.outcome(State::Unknown, &heading, &said);
            }
        }
    }

    fn said(&self, failure: &Failure) -> Vec<SafeText> {
        let said = failure.said(self.catalog);
        std::iter::once(said.message).chain(said.detail).collect()
    }

    fn draft(&mut self, draft: &Draft) {
        let (left, room) = (self.column, self.width.saturating_sub(self.column));
        self.choice("record.key", Slot::KeyAs, &["payload.text", "tui.change.base64", "send.no_key"]);
        if draft.key_as != Written::None {
            let key = typed(left, room, Slot::Key, draft.key.text(), draft.key.caret());
            self.line(vec![key]);
        }
        self.blank();
        self.choice("record.value", Slot::ValueAs, &["payload.text", "tui.change.base64"]);
        self.value(&draft.value);
        self.blank();
        if draft.headers.is_empty() {
            let add = self.add_header();
            let label = self.label("record.headers", self.dialog.focus == Slot::AddHeader);
            self.line(vec![label, add]);
            return;
        }
        self.choice("record.headers", Slot::HeadersAs, &["payload.text", "tui.change.base64"]);
        for (at, (name, value)) in draft.headers.iter().enumerate() {
            let name = typed(left, NAME, Slot::Name(at), name.text(), name.caret());
            let from = left + NAME + 1;
            let room = self.width.saturating_sub(from);
            let value = typed(from, room, Slot::Holds(at), value.text(), value.caret());
            self.line(vec![name, value]);
        }
        let add = self.add_header();
        self.line(vec![add]);
    }

    fn add_header(&self) -> Piece {
        let look = if self.dialog.focus == Slot::AddHeader { Look::Focused } else { Look::Plain };
        let text = format!("+ {}", self.t("send.add_header"));
        Piece { click: Some((Slot::AddHeader, None)), ..self.piece(self.column, text, look) }
    }

    fn value(&mut self, value: &Line) {
        let (at, column) = value.place();
        let lines: Vec<&str> = value.text().split('\n').collect();
        let first = (at + 1).saturating_sub(LINES);
        let start = self.rows.len();
        for (row, line) in lines.iter().enumerate().skip(first).take(LINES) {
            let is_here = row == at;
            let room = self.width.saturating_sub(self.column);
            let mut one = typed(self.column, room, Slot::Value, line, if is_here { column } else { 0 });
            if !is_here {
                // the caret is on one line alone, and a click here is on the text all the same
                let Shows::Typed(text, _) = &one.shows else { continue };
                one.shows = Shows::Text(SafeText::new(text).into(), Look::Plain);
            }
            let mut pieces = vec![one];
            if row == first && lines.len() > LINES {
                let place = Piece {
                    room: self.column.saturating_sub(1),
                    ..self.piece(0, format!("{}/{}", at + 1, lines.len()), Look::Muted)
                };
                pieces.push(place);
            }
            self.line(pieces);
        }
        if self.dialog.focus == Slot::Value {
            self.focused = start + at - first;
        }
    }

    fn policies(&mut self, chosen: Option<&str>) {
        let offered = self.dialog.offered();
        match &self.dialog.policies {
            Policies::Loading => {
                let what = self.t("policies.title");
                let loading = self.catalog.fill("common.loading", &[("what", &what)]);
                self.say(&loading, Look::Muted);
            }
            Policies::Unread(failure) => {
                let said = self.said(failure);
                if let Some((first, rest)) = said.split_first() {
                    self.outcome(State::Damaged, first, rest);
                }
            }
            Policies::Read(_) => {
                let at = offered.iter().position(|name| *name == chosen);
                let first = at.map_or(0, |at| (at + 1).saturating_sub(LINES));
                let start = self.rows.len();
                for (row, name) in offered.iter().enumerate().skip(first).take(LINES) {
                    let is_chosen = at == Some(row);
                    let name = name.map_or_else(|| self.t("tui.change.no_policy"), SafeText::new);
                    let mark = if is_chosen { format!("[{name}]") } else { format!(" {name} ") };
                    let look = match (is_chosen, self.dialog.focus == Slot::Policy) {
                        (true, true) => Look::Focused,
                        (true, false) => Look::Strong,
                        _ => Look::Plain,
                    };
                    let piece = Piece { click: Some((Slot::Policy, Some(row))), ..self.piece(0, mark, look) };
                    self.line(vec![piece]);
                }
                if self.dialog.focus == Slot::Policy {
                    self.focused = start + at.unwrap_or(0) - first;
                }
            }
        }
    }

    fn plan(&mut self, planned: &Planned, confirm: &Line) {
        let last = match planned {
            Planned::Send(preview) => {
                self.record(&preview.plan.plan.record);
                "confirm.sent_at_once"
            }
            Planned::Bind(preview) => {
                self.changes(&preview.plan.plan.changes);
                "confirm.at_once"
            }
            Planned::Delete(_) => "confirm.no_undo",
        };
        if matches!(planned, Planned::Bind(_)) && !planned.consequences().is_empty() {
            self.blank();
        }
        for consequence in planned.consequences() {
            let text = match &consequence {
                Consequence::Text(key, name, value) => self.catalog.fill(key, &[(name, value)]),
                Consequence::Count(key, count, names) => self.catalog.count(key, *count, &[("names", names)]),
            };
            for (at, line) in wrap(&text, self.width.saturating_sub(2)).into_iter().enumerate() {
                let line = format!("{} {line}", if at == 0 { "-" } else { " " });
                let piece = self.piece(0, line, Look::Plain);
                self.line(vec![piece]);
            }
        }
        self.blank();
        let last = self.t(last);
        self.say(&last, Look::Plain);
        if planned.asks_name() {
            self.blank();
            self.confirm(confirm);
        }
    }

    // The name to type, beside what asks for it when both fit on a line.
    fn confirm(&mut self, confirm: &Line) {
        let asks = self.catalog.fill("confirm.type_name", &[("name", &self.dialog.topic)]);
        let (column, room) = (asks.width() + 2, self.dialog.topic.width().max(15) + 1);
        let mut line = Vec::new();
        let column = if column + room <= self.width {
            line.push(self.piece(0, asks, Look::Plain));
            column
        } else {
            self.say(&asks, Look::Plain);
            0
        };
        line.push(typed(column, room.min(self.width), Slot::Confirm, confirm.text(), confirm.caret()));
        self.line(line);
    }

    fn record(&mut self, record: &SendRecordPlanPlanRecord) {
        let range = self.catalog.fill("send.to_range", &[("range", &format::int(record.range))]);
        self.fact("send.goes_to", &range);
        let key = record.key_bytes.map_or_else(|| self.t("record.no_key").into(), format::bytes);
        self.fact("record.key", &key);
        self.fact("record.value", &format::bytes(record.value_bytes));
        let headers = format!("{}, {}", format::int(record.headers), format::bytes(record.headers_bytes));
        self.fact("record.headers", if record.headers == 0 { "0" } else { &headers });
        let expires = record.ttl_ms.map_or_else(
            || self.t("send.no_expiry"),
            |ms| self.catalog.fill("send.expires_in", &[("duration", &format::duration(format::float(ms)))]),
        );
        self.fact("send.expires", &expires);
    }

    fn changes(&mut self, changes: &[Change]) {
        if changes.is_empty() {
            let nothing = self.t("mutation.no_changes");
            self.say(&nothing, Look::Muted);
        }
        let none = self.t("tui.change.none");
        for change in changes {
            self.say(&SafeText::new(&format!("{} · {}", change.object, change.field)), Look::Muted);
            let line = format!("{} {} {}", written(&change.from, &none), self.arrow, written(&change.to, &none));
            self.say(&SafeText::new(&line), Look::Plain);
        }
    }

    fn done(&mut self, done: &Done) {
        let (heading, rest) = match done {
            Done::Sent(sent) => {
                let range = self.catalog.fill("tui.change.sent", &[("range", &format::int(sent.result.range))]);
                let cursor = SafeText::new(&format!("{} {}", self.t("cursor.label"), sent.result.cursor));
                (range, vec![cursor])
            }
            Done::Bound(_) | Done::Deleted(_) => {
                let title = self.title();
                (self.catalog.fill("mutation.done", &[("what", &title)]), Vec::new())
            }
        };
        self.outcome(State::Active, &heading, &rest);
    }

    fn stale(&mut self, problem: &malachi_client::api::Problem) {
        let name = match self.dialog.form {
            Form::Send(_) => "topics.records.send",
            Form::Bind(_) => "topics.policy.bind",
            Form::Delete => "topics.delete",
        };
        let restored = problem.members.get("reason").is_some_and(|reason| reason == "changed_and_restored");
        let mut rest = vec![self.t(if restored { "mutation.changed_and_restored" } else { "mutation.stale_hint" })];
        let none = self.t("tui.change.none");
        for change in problem.members.get("changes").and_then(Value::as_array).into_iter().flatten() {
            let path: Vec<&str> = change["path"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
            let key = format!("mutation.changed.{name}.{}", path.join("."));
            let what = match () {
                () if path.is_empty() => self.t("mutation.changed.everything"),
                () if self.catalog.has(&key) => self.t(&key),
                () => SafeText::new(&path.join(" ")),
            };
            let (was, now) = (written(&change["expected"], &none), written(&change["actual"], &none));
            let values: Values<'_> = &[("was", &was), ("now", &now)];
            let moved = self.catalog.fill("mutation.was_now", values);
            rest.push(SafeText::new(&format!("{what}: {moved}")));
        }
        let heading = self.t("mutation.stale_heading");
        self.outcome(State::Fenced, &heading, &rest);
    }
}
