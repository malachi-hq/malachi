use malachi_client::api::{Policies, PolicyFields, PolicyValue, StateCounts, Topic, TopicListing, TopicPolicy};
use malachi_client::format;
use malachi_client::listing::Listing;
use malachi_client::sections::Section;
use malachi_client::text::{SafeText, Text};
use malachi_client::wire::{Int, Plain};

use super::{Ctx, bytes, consumers, counted, int, joined, length, more, of, ranges, segments, shown};
use crate::page::{Ask, Body, Cell, Column, Figure, Go, Page, Panel, Place, Row, Table};
use crate::store::Question;

/// What a topic without a policy of its own follows.
const GLOBAL: &str = "global";

pub(super) fn page(ctx: &Ctx<'_>, view: usize) -> Page {
    let views = vec![ctx.t(Section::Topics.label()), ctx.t("policies.title")];
    if view == 0 {
        return Page { views, figures: figures(ctx), ..Page::of(vec![topics(ctx)]) }
            .asking(vec![Ask::every(10, Question::Topics)]);
    }
    Page { views, ..Page::of(vec![policies(ctx)]) }.asking(vec![Ask::every(30, Question::Policies)])
}

fn figures(ctx: &Ctx<'_>) -> Vec<Figure> {
    let list = ctx.store.look::<Listing<TopicListing>>(&Question::Topics).data;
    // what the pages not read yet hold is not in these sums, and the figure says so
    let sum = |part: fn(&TopicListing) -> Int| counted(list, |list| list.rows.iter().map(part).sum());
    let sealed_bytes = list.map_or_else(
        || "…".to_owned(),
        |list| format!("{}{}", format::bytes(list.rows.iter().map(|topic| topic.bytes).sum()), more(list)),
    );
    let ranges = format!("{}/{}", sum(|topic| topic.ranges.active), sum(|topic| topic.ranges.total));
    vec![
        ctx.figure("nav.topics", &list.map_or_else(|| "…".to_owned(), |list| format::total(&list.total))),
        ctx.figure("metric.active_ranges", if list.is_some() { &ranges } else { "…" }),
        ctx.figure("metric.sealed_segments", &sum(sealed)),
        ctx.figure("common.sealed_bytes", &sealed_bytes),
    ]
}

fn sealed(topic: &TopicListing) -> Int {
    topic.segments.total - topic.segments.active
}

fn topics(ctx: &Ctx<'_>) -> Panel {
    let columns = ctx.columns([
        ("topic.label", false, 0),
        ("common.state", false, 0),
        ("policy.label", false, 1),
        ("topics.ranges", true, 0),
        ("topics.segments", true, 4),
        ("common.sealed_bytes", true, 0),
        ("nav.consumers", true, 2),
        ("topics.violations", true, 3),
    ]);
    let empty = ctx.nothing("topics.empty", Some("topics.empty_hint"));
    ctx.list(ctx.t(Section::Topics.label()), &Question::Topics, columns, empty, |topics: &[TopicListing]| {
        let row = |topic: &TopicListing| Row {
            id: topic.name.raw().to_owned(),
            cells: vec![
                shown(&topic.name),
                ctx.state([topic.state.raw()]),
                policy(topic.policy.as_ref()),
                of(topic.ranges.active, topic.ranges.total),
                of(sealed(topic), topic.segments.total),
                bytes(topic.bytes),
                int(length(topic.groups.len())),
                ctx.known(topic.domain_violations, int),
            ],
            opens: Some(Go::Inside(Place::Topic(topic.name.raw().to_owned()))),
        };
        topics.iter().map(row).collect()
    })
}

fn policy(name: Option<&Text>) -> Cell {
    name.map_or_else(|| Cell::muted(SafeText::new(GLOBAL)), shown)
}

fn policies(ctx: &Ctx<'_>) -> Panel {
    let title = ctx.t("policies.title");
    ctx.panel(title, &ctx.store.look::<Policies>(&Question::Policies), |data, panel| {
        panel.corner = SafeText::new(&format::int(length(data.policies.len())));
        let row = |policy: &malachi_client::api::Policy| Row {
            id: policy.name.raw().to_owned(),
            cells: vec![shown(&policy.name), Cell::plain(&sets(ctx, &policy.fields))],
            opens: None,
        };
        panel.body = if data.policies.is_empty() {
            ctx.nothing("policies.empty", Some("policies.empty_hint"))
        } else {
            let columns = ctx.columns([("policy.label", false, 0), ("policy.sets", false, 0)]);
            Body::Table(Table { columns, rows: data.policies.iter().map(row).collect() })
        };
    })
}

fn sets(ctx: &Ctx<'_>, fields: &PolicyFields) -> String {
    let field = |(field, value): (&Text, &PolicyValue)| format!("{field} = {}", setting(ctx, field.raw(), value));
    fields.iter().map(field).collect::<Vec<_>>().join(", ")
}

// a policy's value with its unit, which its name ends in
fn setting(ctx: &Ctx<'_>, field: &str, value: &PolicyValue) -> String {
    match value {
        Plain::Null => ctx.t("policy.off").into(),
        Plain::List(texts) if texts.is_empty() => "[]".to_owned(),
        Plain::List(texts) => joined(texts, ", ").into(),
        Plain::Text(text) => text.to_string(),
        Plain::Int(ms) if field.ends_with("_ms") => format::duration(format::float(*ms)),
        Plain::Int(size) if field.ends_with("bytes") => format::bytes(*size),
        Plain::Int(value) => format::int(*value),
    }
}

/// One topic, over views of its own.
pub(super) fn topic(ctx: &Ctx<'_>, name: &str, view: usize) -> Page {
    let views = ["nav.overview", "nav.ranges", "nav.segments", "nav.consumers", "policy.label"];
    let topic = name.to_owned();
    let (panels, ask) = match view {
        0 => (vec![facts(ctx, name)], Ask::every(10, Question::Topics)),
        1 => (vec![ranges::lineage_panel(ctx, name)], Ask::every(10, Question::Ranges(topic))),
        2 => (vec![segments::inventory(ctx, name)], Ask::every(10, Question::Segments(topic))),
        3 => {
            let question = Question::Groups(Some(topic));
            (vec![consumers::groups(ctx, &question, false)], Ask::every(10, question))
        }
        _ => (in_force(ctx, name), Ask::every(30, Question::TopicPolicy(topic))),
    };
    Page { crumbs: vec![SafeText::new(name)], views: views.map(|view| ctx.t(view)).into(), ..Page::of(panels) }
        .asking(vec![ask])
}

fn facts(ctx: &Ctx<'_>, name: &str) -> Panel {
    let look = ctx.store.look::<Listing<TopicListing>>(&Question::Topics);
    ctx.panel(SafeText::new(name), &look, |list, panel| {
        let listed = list.rows.iter().find(|topic| topic.name.raw() == name);
        // a topic past the pages read is still in the live view, which lacks only what the listing measures
        let live = ctx.live.topics.get(name);
        let Some((topic, violations)) =
            listed.map(|topic| (summary(topic), topic.domain_violations)).or_else(|| Some((live?.clone(), None)))
        else {
            panel.body = if list.has_more {
                Body::Said(vec![ctx.unknown()])
            } else {
                ctx.nothing("topic.gone", Some("topic.gone_hint"))
            };
            return;
        };
        let both = |counts: &StateCounts| format::int(counts.active + counts.sealed);
        let formats =
            format!("batch {}, record {}", both(&topic.segment_formats.batch), both(&topic.segment_formats.record));
        let sealed = topic.segments.total - topic.segments.active;
        panel.body = Body::Facts(vec![
            (ctx.t("common.state"), ctx.state([topic.state.raw()])),
            (ctx.t("policy.label"), policy(topic.policy.as_ref())),
            (ctx.t("topic.keyspace"), int(topic.keyspace_size)),
            (ctx.t("topics.ranges"), of(topic.ranges.active, topic.ranges.total)),
            (ctx.t("topics.segments"), of(sealed, topic.segments.total)),
            (ctx.t("topic.formats"), Cell::plain(&formats)),
            (ctx.t("common.sealed_bytes"), bytes(topic.bytes)),
            (ctx.t("topics.violations"), ctx.known(violations, int)),
        ]);
    })
}

fn summary(topic: &TopicListing) -> Topic {
    Topic {
        name: topic.name.clone(),
        state: topic.state.clone(),
        keyspace_size: topic.keyspace_size,
        policy: topic.policy.clone(),
        ranges: topic.ranges.clone(),
        segments: topic.segments.clone(),
        segment_formats: topic.segment_formats.clone(),
        bytes: topic.bytes,
        groups: topic.groups.clone(),
    }
}

fn in_force(ctx: &Ctx<'_>, name: &str) -> Vec<Panel> {
    let look = ctx.store.look::<TopicPolicy>(&Question::TopicPolicy(name.to_owned()));
    let followed = ctx.panel(ctx.t("policy.label"), &look, |data, panel| {
        let mut facts = vec![
            (ctx.t("policy.label"), policy(data.policy.as_ref())),
            (ctx.t("policy.resolution"), shown(&data.resolution)),
        ];
        if !data.unknown_groups.is_empty() {
            facts.push((ctx.t("policy.unknown_groups"), Cell::text(joined(&data.unknown_groups, ", "))));
        }
        panel.body = Body::Facts(facts);
    });
    let Some(data) = look.data else { return vec![followed] };
    let columns: Vec<Column> =
        ctx.columns([("policy.field", false, 0), ("policy.value", false, 0), ("policy.origin", false, 0)]);
    let row = |rule: &malachi_client::api::Effective| Row {
        id: rule.field.raw().to_owned(),
        cells: vec![shown(&rule.field), Cell::plain(&setting(ctx, rule.field.raw(), &rule.value)), shown(&rule.origin)],
        opens: None,
    };
    let table = Table { columns, rows: data.effective.iter().map(row).collect() };
    vec![followed, Panel { title: ctx.t("policy.in_force"), body: Body::Table(table), ..Panel::default() }]
}
