use std::collections::BTreeSet;

use malachi_client::api::{
    Bytes, Header, Record, RecordDetail, ScanDoneReason, SearchRecords, SearchRecordsKeyEncoding, SearchRecordsSeek,
};
use malachi_client::format::{self, Zone};
use malachi_client::payload::{hex_dump, indent_json};
use malachi_client::scan::{Row as Found, Scan, Status, Trouble};
use malachi_client::text::{SafeText, Text};
use malachi_client::wire::Int;
use malachi_tui_core::State;

use super::{Chosen, Ctx, bytes, chosen, int, length};
use crate::line::Line;
use crate::page::{Ask, Body, Cell, Entry, Field, Go, Page, Panel, Row, Table};
use crate::store::Question;

/// Where a search starts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Seek {
    #[default]
    Latest,
    Earliest,
    Timestamp,
    AtCursor,
    AfterCursor,
}

impl Seek {
    /// Every one, in the order offered.
    const ALL: [Self; 5] = [Self::Latest, Self::Earliest, Self::Timestamp, Self::AtCursor, Self::AfterCursor];

    /// As the node is asked for it.
    const fn asked(self) -> SearchRecordsSeek {
        match self {
            Self::Latest => SearchRecordsSeek::Latest,
            Self::Earliest => SearchRecordsSeek::Earliest,
            Self::Timestamp => SearchRecordsSeek::Timestamp,
            Self::AtCursor => SearchRecordsSeek::AtCursor,
            Self::AfterCursor => SearchRecordsSeek::AfterCursor,
        }
    }
}

/// What a form lacks to be a search.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lacks {
    Time,
    Cursor,
    Range,
}

impl Lacks {
    /// What says so: a key of the catalogue.
    const fn key(self) -> &'static str {
        match self {
            Self::Time => "tui.records.time_needed",
            Self::Cursor => "tui.records.cursor_needed",
            Self::Range => "tui.records.range_needed",
        }
    }
}

const LIMITS: [u32; 3] = [50, 100, 500];
/// How much of a value that is not text is dumped.
const DUMPED: usize = 4096;

/// The form and the search, which stay while the operator looks at other sections.
#[derive(Debug, Default)]
pub(crate) struct Kept {
    pub find: Find,
    pub scan: Scan,
    pub lacks: Option<Lacks>,
}

/// What the form of Records holds.
#[derive(Clone, Debug)]
pub(crate) struct Find {
    seek: Seek,
    at: Line,
    cursor: Line,
    prefix: bool,
    key: Line,
    base64: bool,
    range: Line,
    limit: usize,
}

impl Default for Find {
    fn default() -> Self {
        Self {
            seek: Seek::default(),
            at: Line::default(),
            cursor: Line::default(),
            prefix: false,
            key: Line::default(),
            base64: false,
            range: Line::default(),
            limit: 1,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Slot {
    Seek,
    At,
    Cursor,
    Match,
    Key,
    Encoding,
    Range,
    Limit,
}

impl Find {
    /// A form that starts at `cursor`.
    pub(crate) fn at_cursor(cursor: &str) -> Self {
        Self { seek: Seek::AtCursor, cursor: Line::new(cursor), ..Self::default() }
    }

    /// A form that looks among the latest for a record with this key.
    pub(crate) fn with_key(key: &Bytes) -> Self {
        Self {
            key: Line::new(key.data.raw()),
            base64: key.encoding == malachi_client::api::BytesEncoding::Base64,
            ..Self::default()
        }
    }

    fn slots(&self) -> Vec<Slot> {
        let start = match self.seek {
            Seek::Timestamp => Some(Slot::At),
            Seek::AtCursor | Seek::AfterCursor => Some(Slot::Cursor),
            Seek::Latest | Seek::Earliest => None,
        };
        let rest = [Slot::Match, Slot::Key, Slot::Encoding, Slot::Range, Slot::Limit];
        std::iter::once(Slot::Seek).chain(start).chain(rest).collect()
    }

    /// The line typed in the field `at`, when it is one that takes text.
    pub(crate) fn line(&mut self, at: usize) -> Option<&mut Line> {
        match self.slots().get(at)? {
            Slot::At => Some(&mut self.at),
            Slot::Cursor => Some(&mut self.cursor),
            Slot::Key => Some(&mut self.key),
            Slot::Range => Some(&mut self.range),
            Slot::Seek | Slot::Match | Slot::Encoding | Slot::Limit => None,
        }
    }

    /// Takes an option of the field `at`.
    pub(crate) fn choose(&mut self, at: usize, option: usize) {
        match self.slots().get(at) {
            Some(Slot::Seek) => self.seek = Seek::ALL.get(option).copied().unwrap_or(self.seek),
            Some(Slot::Match) => self.prefix = option == 1,
            Some(Slot::Encoding) => self.base64 = option == 1,
            Some(Slot::Limit) => self.limit = option.min(LIMITS.len() - 1),
            _ => {}
        }
    }

    /// What to ask the node, or what is missing.
    pub(crate) fn query(&self, topic: &str, zone: &Zone) -> Result<SearchRecords, Lacks> {
        let typed = |line: &Line| Some(line.text().to_owned()).filter(|text| !text.is_empty());
        let slots = self.slots();
        let at = if slots.contains(&Slot::At) {
            Some(format::moment(self.at.text(), zone).ok_or(Lacks::Time)?)
        } else {
            None
        };
        let cursor = if slots.contains(&Slot::Cursor) {
            Some(self.cursor.text().trim().to_owned())
                .filter(|cursor| !cursor.is_empty())
                .map(Some)
                .ok_or(Lacks::Cursor)?
        } else {
            None
        };
        let range = match self.range.text().trim() {
            "" => None,
            range => Some(range.parse().map_err(|_| Lacks::Range)?),
        };
        let (key, key_prefix) = if self.prefix { (None, typed(&self.key)) } else { (typed(&self.key), None) };
        let encoded = self.base64 && !self.key.text().is_empty();
        Ok(SearchRecords {
            topic: topic.to_owned(),
            seek: Some(self.seek.asked()),
            at,
            cursor,
            key,
            key_prefix,
            key_encoding: encoded.then_some(SearchRecordsKeyEncoding::Base64),
            range,
            limit: LIMITS.get(self.limit).copied(),
            max_inline_bytes: None,
            next: None,
            tail: None,
        })
    }

    fn fields(&self, ctx: &Ctx<'_>) -> Vec<Field> {
        let field = |slot: Slot| {
            let choice = |options: Vec<SafeText>, at| Entry::Choice { options, at };
            let text = |line: &Line, empty: &str| Entry::Text {
                value: line.text().to_owned(),
                caret: line.caret(),
                empty: if empty.is_empty() { SafeText::default() } else { ctx.t(empty) },
            };
            let (label, entry) = match slot {
                Slot::Seek => {
                    let options = Seek::ALL.map(|seek| ctx.t(&format!("records.seek_{}", seek.asked().word()))).into();
                    ("records.seek", choice(options, Seek::ALL.iter().position(|seek| *seek == self.seek).unwrap_or(0)))
                }
                Slot::At => ("tui.records.at", text(&self.at, "tui.records.time_shape")),
                Slot::Cursor => ("cursor.label", text(&self.cursor, "")),
                Slot::Match => {
                    let options = vec![ctx.t("records.key_exact"), ctx.t("records.key_prefix")];
                    ("records.match", choice(options, usize::from(self.prefix)))
                }
                Slot::Key => ("record.key", text(&self.key, "records.any_key")),
                Slot::Encoding => {
                    let options = vec![ctx.t("payload.text"), SafeText::new("Base64")];
                    ("records.key_encoding", choice(options, usize::from(self.base64)))
                }
                Slot::Range => ("range.label", text(&self.range, "records.every_range")),
                Slot::Limit => {
                    let options = LIMITS.iter().map(|limit| SafeText::new(&limit.to_string())).collect();
                    ("records.limit", choice(options, self.limit))
                }
            };
            Field {
                label: ctx.fill(label, &[("zone", &ctx.zone.name())]),
                entry,
                first: matches!(slot, Slot::Seek | Slot::At | Slot::Cursor | Slot::Match),
            }
        };
        self.slots().into_iter().map(field).collect()
    }
}

pub(super) fn page(ctx: &Ctx<'_>) -> Page {
    let mut page = Page { note: Some(ctx.t("tui.records.note")), ..Page::default() };
    match chosen(ctx, &mut page, "nav.records") {
        Chosen::None(panel) => page.rows = vec![vec![panel]],
        Chosen::Topic(_) => {
            let find = Panel {
                title: ctx.t("records.find"),
                corner: ctx.t("tui.records.enter"),
                body: Body::Form(ctx.records.find.fields(ctx)),
                notices: ctx.records.lacks.iter().map(|lack| (State::Damaged, ctx.t(lack.key()))).collect(),
                ..Panel::default()
            };
            page.rows = vec![vec![find], vec![results(ctx, &ctx.records.scan)]];
        }
    }
    page
}

fn results(ctx: &Ctx<'_>, scan: &Scan) -> Panel {
    let title = ctx.t("records.results");
    if scan.status == Status::Idle {
        let body = ctx.nothing("records.idle", Some("records.idle_hint"));
        return Panel { title, body, ..Panel::default() };
    }
    let mut notices = Vec::new();
    match &scan.status {
        Status::Failed(Trouble::Midway(key)) => notices.push((State::Damaged, ctx.t(key.raw()))),
        Status::Failed(Trouble::Failure(failure)) => {
            let said = failure.said(ctx.catalog);
            let detail = said.detail.map_or_default(|detail| format!(" ({detail})"));
            notices.push((State::Damaged, SafeText::new(&format!("{}{detail}", said.message))));
        }
        _ => {}
    }
    let mut ranges = BTreeSet::new();
    ranges.extend(scan.rows.iter().filter_map(|row| match row {
        Found::Record(record) => Some(record.range),
        _ => None,
    }));
    let mut notes = Vec::new();
    if scan.approximate {
        notes.push(ctx.t("records.approximate"));
    }
    if ranges.len() > 1 {
        notes.push(ctx.t("records.several_ranges"));
    }
    let body = match scan.status {
        _ if !scan.rows.is_empty() => table(ctx, &scan.rows),
        Status::Done(ScanDoneReason::Exhausted) => ctx.nothing("records.none", Some("records.none_hint")),
        Status::Running | Status::Failed(_) => Body::Nothing,
        _ => ctx.nothing("records.none_yet", Some("records.none_yet_hint")),
    };
    let corner = SafeText::new(&format::int(scan.matching.into()));
    Panel { title, corner, strip: strip(ctx, scan), notices, body, notes, ..Panel::default() }
}

// How a search stands and what it read, never as a percentage: nobody knows how much there is to read. Only one of
// the endings is the end of the data.
fn strip(ctx: &Ctx<'_>, scan: &Scan) -> Vec<Cell> {
    let running = scan.status == Status::Running;
    let (state, key) = match &scan.status {
        Status::Running => (State::Active, "scan.running".to_owned()),
        Status::Done(ScanDoneReason::Exhausted) => (State::Sealed, "scan.exhausted".to_owned()),
        Status::Done(reason) => (State::Fenced, format!("scan.{}", reason.word())),
        Status::Failed(_) => (State::Damaged, "scan.failed".to_owned()),
        Status::Idle | Status::Stopped => (State::Unknown, "scan.stopped".to_owned()),
    };
    let mut strip = vec![Cell::state(state, ctx.t(&key))];
    if let Some(phase) = scan.phase.as_ref().filter(|_| running) {
        let ranges: Vec<_> = phase.ranges.iter().map(|range| format::int(*range)).collect();
        let key = if phase.seeking { "scan.seeking" } else { "scan.reading" };
        strip.push(Cell::muted(ctx.fill(key, &[("ranges", &ranges.join(", "))])));
    }
    let figure = |label: &str, value: &Cell| Cell::plain(&format!("{} {}", ctx.t(label), value.text));
    strip.extend([
        figure("scan.matching", &int(scan.matching.into())),
        figure("scan.scanned", &int(scan.totals.scanned)),
        figure("scan.consumed", &bytes(scan.totals.consumed)),
        figure("scan.elapsed", &super::milliseconds(scan.totals.elapsed_ms)),
    ]);
    let next = match scan.status {
        Status::Running => Some("scan.stop"),
        Status::Done(ScanDoneReason::Limit) => Some("scan.next"),
        Status::Done(ScanDoneReason::Exhausted | ScanDoneReason::Revoked) => None,
        _ => Some("scan.continue"),
    };
    let key = ctx.keymap.keys(malachi_tui_core::Command::Stop).next();
    strip.extend(next.zip(key).map(|(next, key)| Cell::muted(SafeText::new(&format!("{key} {}", ctx.t(next))))));
    strip
}

fn table(ctx: &Ctx<'_>, found: &[Found]) -> Body {
    let columns = ctx.columns([
        ("record.key", false, 0),
        ("record.written", false, 0),
        ("range.label", true, 0),
        ("record.size", true, 0),
        ("record.value", false, 0),
        ("cursor.label", false, 1),
    ]);
    let row = |(at, row): (usize, &Found)| match row {
        Found::Record(record) => Row {
            id: record.cursor.raw().to_owned(),
            cells: vec![
                preview(ctx, record.key.as_ref(), "record.no_key"),
                written(ctx, record.timestamp.as_ref(), record.timestamp_ms, !ctx.wide),
                int(record.range),
                bytes(record.size),
                preview(ctx, record.value.as_ref(), "record.not_shown"),
                super::shown(&record.cursor),
            ],
            opens: Some(Go::Record(at)),
        },
        Found::Gap(gap) => {
            let cause = match gap.reason.raw() {
                reason @ ("expired" | "purged" | "lost" | "ttl") => ctx.t(&format!("records.gap_{reason}")),
                other => SafeText::new(other),
            };
            let range = ctx.fill("records.gap", &[("range", &format::int(gap.range))]);
            let dropped = gap.dropped.map_or_else(
                || ctx.t("records.gap_unknown"),
                |count| {
                    let key = if gap.exact { "records.gap_count" } else { "records.gap_at_most" };
                    ctx.fill(key, &[("count", &format::int(count))])
                },
            );
            seam(ctx, at, &format!("{range}, {cause}, {dropped}"))
        }
        Found::Seam(split) => {
            let opened: Vec<_> = split.opened.iter().map(|range| format::int(*range)).collect();
            let values: [(&str, &dyn std::fmt::Display); 2] =
                [("range", &format::int(split.range)), ("opened", &opened.join(", "))];
            seam(ctx, at, &ctx.fill("records.seam", &values))
        }
    };
    Body::Table(Table { columns, rows: found.iter().enumerate().map(row).collect() })
}

// where records are missing, or where a range ended and others go on
fn seam(ctx: &Ctx<'_>, at: usize, text: &str) -> Row {
    let hole = ctx.marks().hole;
    Row {
        id: format!("\n{at}"),
        cells: vec![Cell::muted(SafeText::new(&format!("{hole} {text} {hole}")))],
        opens: None,
    }
}

fn preview(ctx: &Ctx<'_>, bytes: Option<&Bytes>, none: &str) -> Cell {
    match bytes {
        None => Cell::muted(ctx.t(none)),
        Some(bytes) if bytes.data.is_empty() => Cell::muted(ctx.t("payload.empty")),
        Some(bytes) => Cell::plain(&bytes.preview()),
    }
}

// When the producer says it wrote the record: a date, or the bare number when no calendar holds it.
fn written(ctx: &Ctx<'_>, at: Option<&Text>, ms: Int, short: bool) -> Cell {
    let Some(at) = at else { return Cell::number(ms, &format!("{} ms", format::int(ms))) };
    let time = format::time(at.raw(), ctx.zone);
    // without the year and the offset, which the open record shows
    let part = if short { time.get(5..19).map(|part| part.replace('T', " ")) } else { None };
    Cell::number(ms, &part.unwrap_or(time))
}

/// Which form a key or a value is read in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Shown {
    /// The first that fits.
    #[default]
    Fitting,
    Json,
    Text,
    Hex,
}

impl Shown {
    /// The forms that fit `bytes`, and the JSON laid out when it is JSON.
    fn of(bytes: &Bytes) -> (Vec<Self>, Option<String>) {
        let json = bytes.text().and_then(indent_json);
        let forms = json.iter().map(|_| Self::Json).chain(bytes.text().map(|_| Self::Text)).chain([Self::Hex]);
        (forms.collect(), json)
    }

    const fn label(self) -> &'static str {
        match self {
            Self::Json => "payload.json",
            Self::Text => "payload.text",
            Self::Fitting | Self::Hex => "payload.hex",
        }
    }

    fn at(self, forms: &[Self]) -> usize {
        forms.iter().position(|form| *form == self).unwrap_or(0)
    }

    /// All of `bytes` in this form, or in the first that fits them when this one does not.
    fn whole(self, bytes: &Bytes) -> String {
        let (forms, json) = Self::of(bytes);
        match (forms.get(self.at(&forms)), json, bytes.text()) {
            (Some(Self::Json), Some(json), _) => json,
            (Some(Self::Text), _, Some(text)) => text.to_owned(),
            _ => hex_dump(&bytes.bytes()).join("\n"),
        }
    }

    /// The form before or after this one, of those that fit `bytes`.
    pub(crate) fn turned(self, bytes: &Bytes, back: bool) -> Self {
        let (forms, _) = Self::of(bytes);
        let step = if back { forms.len() - 1 } else { 1 };
        forms.get((self.at(&forms) + step) % forms.len()).copied().unwrap_or(self)
    }
}

/// What a record holds, whether it came whole with the list or was asked for on its own.
#[derive(Clone, Copy)]
struct Parts<'a> {
    timestamp: Option<&'a Text>,
    timestamp_ms: Int,
    range: Int,
    size: Int,
    key: Option<&'a Bytes>,
    value: Option<&'a Bytes>,
    headers: &'a [Header],
}

impl<'a> Parts<'a> {
    // a value too large for the list may still fit in an answer of its own
    fn of(record: &'a Record, whole: Option<&'a RecordDetail>) -> Self {
        Self {
            timestamp: record.timestamp.as_ref(),
            timestamp_ms: record.timestamp_ms,
            range: record.range,
            size: record.size,
            key: record.key.as_ref(),
            value: record.value.as_ref().or_else(|| whole?.value.as_ref()),
            headers: &record.headers,
        }
    }
}

fn question(topic: &str, record: &Record) -> Question {
    Question::Record { topic: topic.to_owned(), cursor: record.cursor.raw().to_owned() }
}

/// The bytes of the key and of the value a record's page shows, in the order `tab` reaches them.
pub(crate) fn value_of<'a>(store: &'a crate::store::Store, topic: &str, record: &'a Record) -> [Option<&'a Bytes>; 2] {
    let parts = Parts::of(record, store.look::<RecordDetail>(&question(topic, record)).data);
    [parts.key, parts.value]
}

/// A part of a record there is to copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecordPart {
    Key,
    Value,
    /// The value of the header at this place.
    Header(usize),
}

impl RecordPart {
    /// What says that it was sent to the clipboard, and what says that it is too large to be: keys of the catalogue.
    pub(crate) const fn said(self) -> (&'static str, &'static str) {
        match self {
            Self::Key => ("tui.copied.key", "tui.copied.key_too_large"),
            Self::Value => ("tui.copied.value", "tui.copied.value_too_large"),
            Self::Header(_) => ("tui.copied.header", "tui.copied.header_too_large"),
        }
    }

    /// All of it, in the form it is read in.
    pub(crate) fn whole(
        self,
        store: &crate::store::Store,
        topic: &str,
        record: &Record,
        forms: [Shown; 2],
    ) -> Option<String> {
        let [key, value] = value_of(store, topic, record);
        match self {
            Self::Key => Some(forms[0].whole(key?)),
            Self::Value => Some(forms[1].whole(value?)),
            Self::Header(at) => Some(record.headers.get(at)?.value.whole()),
        }
    }
}

/// One record in full.
pub(super) fn record(ctx: &Ctx<'_>, topic: &str, record: &Record, forms: [Shown; 2]) -> Page {
    let question = question(topic, record);
    let look = ctx.store.look::<RecordDetail>(&question);
    let parts = Parts::of(record, look.data);
    let facts = Panel {
        title: SafeText::new(&format!("{} · {topic}", ctx.t("record.label"))),
        body: Body::Facts(vec![
            (ctx.t("record.written"), written(ctx, parts.timestamp, parts.timestamp_ms, false)),
            (ctx.t("range.label"), int(parts.range)),
            (ctx.t("record.size"), bytes(parts.size)),
            (ctx.t("cursor.label"), super::shown(&record.cursor)),
        ]),
        ..Panel::default()
    };
    let key = parts.key.map_or_else(
        || Panel { body: Body::Said(vec![Cell::muted(ctx.t("record.no_key"))]), ..Panel::default() },
        |key| payload(ctx, key, forms[0]),
    );
    let value = match (parts.value, look.failure) {
        (Some(value), _) => payload(ctx, value, forms[1]),
        // it is still being asked for
        (None, None) if look.data.is_none() => ctx.panel(ctx.t("record.value"), &look, |_, _| {}),
        (None, _) => {
            let size = format::bytes(parts.size);
            let body = Body::Said(vec![Cell::text(ctx.fill("tui.record.too_large", &[("size", &size)]))]);
            Panel { body, ..Panel::default() }
        }
    };
    let mut panels =
        vec![facts, Panel { title: ctx.t("record.key"), ..key }, Panel { title: ctx.t("record.value"), ..value }];
    if !parts.headers.is_empty() {
        let row = |(at, header): (usize, &Header)| Row {
            id: at.to_string(),
            cells: vec![
                preview(ctx, Some(&header.name), "payload.empty"),
                preview(ctx, Some(&header.value), "payload.empty"),
            ],
            opens: None,
        };
        let table = Table {
            columns: ctx.columns([("record.header_name", false, 0), ("record.value", false, 0)]),
            rows: parts.headers.iter().enumerate().map(row).collect(),
        };
        let corner = SafeText::new(&format::int(length(parts.headers.len())));
        panels.push(Panel { title: ctx.t("record.headers"), corner, body: Body::Table(table), ..Panel::default() });
    }
    Page {
        crumbs: vec![SafeText::new(topic), record.cursor.shown()],
        note: Some(ctx.t("tui.record.note")),
        // a record never changes, and each time it is read is an entry in the audit log
        asks: if record.value.is_none() { vec![Ask::once(question)] } else { Vec::new() },
        ..Page::of(panels)
    }
}

fn payload(ctx: &Ctx<'_>, bytes: &Bytes, form: Shown) -> Panel {
    if bytes.data.is_empty() {
        return Panel { body: Body::Said(vec![Cell::muted(ctx.t("payload.empty"))]), ..Panel::default() };
    }
    let (forms, json) = Shown::of(bytes);
    let at = form.at(&forms);
    let named = forms.iter().enumerate().map(|(one, form)| {
        let label = ctx.t(form.label());
        if one == at { format!("[{label}]") } else { label.into() }
    });
    let corner = SafeText::new(&named.collect::<Vec<_>>().join(" "));
    let text = bytes.text().unwrap_or_default();
    let mut notes = Vec::new();
    let lines = match forms.get(at) {
        Some(Shown::Json) => SafeText::lines(&json.unwrap_or_default()),
        Some(Shown::Text) => SafeText::lines(text),
        _ => {
            let all = bytes.bytes();
            let start = all.get(..DUMPED).unwrap_or(&all);
            if all.len() > DUMPED {
                let (shown, size) = (format::bytes(length(DUMPED)), format::bytes(length(all.len())));
                notes.push(ctx.fill("payload.cut", &[("shown", &shown), ("size", &size)]));
            }
            hex_dump(start).iter().map(|line| SafeText::new(line)).collect()
        }
    };
    Panel { corner, body: Body::Text(lines), notes, ..Panel::default() }
}

#[cfg(test)]
mod tests {
    use malachi_client::api::BytesEncoding;

    use super::*;

    fn asked(find: &Find) -> Result<SearchRecords, Lacks> {
        find.query("orders", &Zone::default())
    }

    #[test]
    fn a_form_as_it_opens_asks_for_the_latest() {
        let query = asked(&Find::default()).unwrap();
        assert_eq!((query.seek, query.limit), (Some(SearchRecordsSeek::Latest), Some(100)));
        assert_eq!((query.at, query.cursor, query.key, query.range), (None, None, None, None));
    }

    #[test]
    fn a_form_asks_for_what_was_typed() {
        let mut find = Find::default();
        find.choose(0, 2);
        assert_eq!(asked(&find), Err(Lacks::Time));
        find.line(1).unwrap().insert("2026-12-28 12:00:00");
        find.choose(2, 1);
        find.line(3).unwrap().insert("b3JkZXI=");
        find.choose(4, 1);
        find.line(5).unwrap().insert("x");
        assert_eq!(asked(&find), Err(Lacks::Range));
        find.line(5).unwrap().press(malachi_tui_core::Key::Backspace);
        find.line(5).unwrap().insert("3");
        find.choose(6, 2);
        let query = asked(&find).unwrap();
        assert_eq!(query.at.as_deref(), Some("2026-12-28T12:00:00Z"));
        assert_eq!((query.key, query.key_prefix.as_deref()), (None, Some("b3JkZXI=")));
        assert_eq!(query.key_encoding, Some(SearchRecordsKeyEncoding::Base64));
        assert_eq!((query.range, query.limit), (Some(3), Some(500)));
    }

    #[test]
    fn a_form_filled_from_a_position_starts_there() {
        let query = asked(&Find::at_cursor("3.7fB9")).unwrap();
        assert_eq!((query.seek, query.cursor.as_deref()), (Some(SearchRecordsSeek::AtCursor), Some("3.7fB9")));
        assert_eq!(asked(&Find::at_cursor(" ")), Err(Lacks::Cursor));
        let mut find = Find::default();
        assert!(find.line(0).is_none() && find.line(99).is_none());
    }

    #[test]
    fn a_value_is_offered_only_in_the_forms_it_has() {
        let bytes = |encoding, data: &str| Bytes { encoding, data: data.into() };
        let json = bytes(BytesEncoding::Utf8, "{\"a\":1}");
        assert_eq!(Shown::of(&json).0, [Shown::Json, Shown::Text, Shown::Hex]);
        assert_eq!(Shown::Fitting.turned(&json, false), Shown::Text);
        assert_eq!(Shown::Fitting.turned(&json, true), Shown::Hex);
        assert_eq!(Shown::Hex.turned(&json, false), Shown::Json);
        let raw = bytes(BytesEncoding::Base64, "AP8=");
        assert_eq!(Shown::of(&raw).0, [Shown::Hex]);
        assert_eq!(Shown::Json.turned(&raw, false), Shown::Hex);
        assert_eq!(Shown::Fitting.whole(&json), "{\n  \"a\": 1\n}");
        assert_eq!(Shown::Text.whole(&json), "{\"a\":1}");
        assert_eq!(Shown::Hex.whole(&json), hex_dump(b"{\"a\":1}").join("\n"));
        assert_eq!(Shown::Json.whole(&raw), hex_dump(&[0, 0xff]).join("\n"));
    }
}
