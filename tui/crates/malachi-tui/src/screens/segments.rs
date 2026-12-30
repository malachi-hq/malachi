use malachi_client::api::{Segment, SegmentCopyCondition, SegmentState};
use malachi_client::format;
use malachi_client::listing::Listing;
use malachi_client::text::SafeText;
use malachi_client::wire::Int;
use malachi_tui_core::State;

use super::{Chosen, Ctx, bytes, chosen, counted, counting, int, length, of, shown};
use crate::page::{Ask, Body, Cell, Go, Page, Panel, Place, Row, Table};
use crate::store::Question;

pub(super) fn page(ctx: &Ctx<'_>) -> Page {
    let mut page = Page::default();
    let topic = match chosen(ctx, &mut page, "nav.segments") {
        Chosen::Topic(topic) => topic,
        Chosen::None(panel) => {
            page.rows = vec![vec![panel]];
            return page;
        }
    };
    let question = Question::Segments(topic.clone());
    let list = ctx.store.look::<Listing<Segment>>(&question).data;
    let count = |wanted: fn(&Segment) -> bool| counted(list, |list| counting(&list.rows, wanted));
    let mut under = ctx.figure("metric.under_replicated", &count(|segment| segment.under_replicated == Some(true)));
    // whether a segment has all its copies is not known when a node that holds one did not answer
    if list.is_some_and(|list| list.rows.iter().any(|segment| segment.under_replicated.is_none())) {
        under.verdict = Some((State::Unknown, ctx.t("segments.some_unmeasured")));
    }
    page.figures.extend([
        ctx.figure("nav.segments", &list.map_or_else(|| "…".to_owned(), |list| format::total(&list.total))),
        ctx.figure("metric.active_segments", &count(|segment| segment.state == SegmentState::Active)),
        under,
        ctx.figure("metric.damaged", &count(is_damaged)),
    ]);
    page.rows = vec![vec![inventory(ctx, &topic)]];
    page.asking(vec![Ask::every(10, question)])
}

fn is_damaged(segment: &Segment) -> bool {
    let bad = [SegmentCopyCondition::Damaged, SegmentCopyCondition::Failed];
    segment.copies.iter().any(|copy| copy.conditions.iter().any(|condition| bad.contains(condition)))
}

/// The segments of a topic.
pub(super) fn inventory(ctx: &Ctx<'_>, topic: &str) -> Panel {
    let columns = ctx.columns([
        ("segment.label", false, 0),
        ("common.state", false, 0),
        ("segment.records", true, 1),
        ("segment.bytes", true, 0),
        ("segment.format", false, 4),
        ("segment.copies", true, 0),
        ("segment.primary", false, 2),
        ("segment.opened", false, 3),
    ]);
    let question = Question::Segments(topic.to_owned());
    let empty = ctx.nothing("segments.empty", None);
    ctx.list(ctx.t("nav.segments"), &question, columns, empty, |segments: &[Segment]| {
        let row = |segment: &Segment| Row {
            id: name(segment),
            cells: vec![
                Cell::plain(&name(segment)),
                ctx.state(segment.health.label.raw().split('+')),
                settled(ctx, segment, segment.length, int),
                settled(ctx, segment, segment.byte_size, bytes),
                Cell::plain(segment.format.word()),
                of(counting(&segment.copies, |copy| is_intact(&copy.conditions)), length(segment.copies.len())),
                ctx.known(segment.primary.as_ref(), shown),
                ctx.known(segment.opened_at.as_ref(), |at| ctx.time(at)),
            ],
            opens: Some(Go::Inside(Place::Segment { topic: topic.to_owned(), name: name(segment) })),
        };
        segments.iter().map(row).collect()
    })
}

/// `range:segment`.
pub(super) fn name(segment: &Segment) -> String {
    let id = segment.segment.map_or_else(|| "?".to_owned(), format::int);
    format!("{}:{id}", format::int(segment.range))
}

fn is_intact(conditions: &[SegmentCopyCondition]) -> bool {
    conditions.iter().all(|condition| matches!(condition, SegmentCopyCondition::Active | SegmentCopyCondition::Sealed))
}

// A segment's size, which is settled when it is sealed.
fn settled(ctx: &Ctx<'_>, segment: &Segment, value: Option<Int>, show: fn(Int) -> Cell) -> Cell {
    if value.is_none() && segment.state == SegmentState::Active {
        return Cell::unknown(ctx.t("segment.still_open"));
    }
    ctx.known(value, show)
}

/// One segment, with each of its copies.
pub(super) fn segment(ctx: &Ctx<'_>, topic: &str, called: &str) -> Page {
    let question = Question::Segments(topic.to_owned());
    let look = ctx.store.look::<Listing<Segment>>(&question);
    let found = look.data.and_then(|list| list.rows.iter().find(|segment| name(segment) == called));
    let title = SafeText::new(&format!("{} {called}", ctx.t("segment.label")));
    let mut panels = vec![ctx.panel(title, &look, |_, panel| {
        panel.body = found.map_or_else(
            || ctx.nothing("segment.gone", Some("segment.gone_hint")),
            |segment| Body::Facts(facts(ctx, segment)),
        );
    })];
    panels.extend(found.map(|segment| copies(ctx, segment)));
    Page { crumbs: vec![SafeText::new(topic), SafeText::new(called)], ..Page::of(panels) }
        .asking(vec![Ask::every(10, question)])
}

fn facts(ctx: &Ctx<'_>, segment: &Segment) -> Vec<(SafeText, Cell)> {
    let time = |at: Option<&_>| ctx.known(at, |at| ctx.time(at));
    let sealed = if segment.state == SegmentState::Active {
        Cell::unknown(ctx.t("segment.still_open"))
    } else {
        time(segment.sealed_at.as_ref())
    };
    vec![
        (ctx.t("common.state"), ctx.state(segment.health.label.raw().split('+'))),
        (ctx.t("range.label"), int(segment.range)),
        (ctx.t("segment.format"), Cell::plain(segment.format.word())),
        (ctx.t("segment.records"), settled(ctx, segment, segment.length, int)),
        (ctx.t("segment.bytes"), settled(ctx, segment, segment.byte_size, bytes)),
        (ctx.t("segment.opened"), time(segment.opened_at.as_ref())),
        (ctx.t("segment.sealed"), sealed),
        (ctx.t("segment.lost"), int(segment.lost.iter().map(|lost| lost.count).sum())),
    ]
}

fn copies(ctx: &Ctx<'_>, segment: &Segment) -> Panel {
    let columns = ctx.columns([("node.label", false, 0), ("common.state", false, 0), ("segment.copy_role", false, 0)]);
    let row = |copy: &malachi_client::api::SegmentCopy| {
        let role = if segment.primary.as_ref() == Some(&copy.node) { "segment.primary" } else { "segment.replica" };
        Row {
            id: copy.node.raw().to_owned(),
            cells: vec![
                shown(&copy.node),
                ctx.state(copy.conditions.iter().map(SegmentCopyCondition::word)),
                Cell::text(ctx.t(role)),
            ],
            opens: None,
        }
    };
    let intact = segment.copies.iter().all(|copy| is_intact(&copy.conditions));
    Panel {
        title: ctx.t("segment.copies"),
        body: Body::Table(Table { columns, rows: segment.copies.iter().map(row).collect() }),
        notes: if intact { Vec::new() } else { vec![ctx.t("segment.copies_note")] },
        ..Panel::default()
    }
}
