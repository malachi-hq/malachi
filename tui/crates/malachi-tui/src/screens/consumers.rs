use malachi_client::api::{Estimate, Group, GroupDetail, GroupPosition};
use malachi_client::format;
use malachi_client::listing::Listing;
use malachi_client::sections::Section;
use malachi_client::text::SafeText;
use malachi_client::wire::{Int, Plain};
use malachi_tui_core::State;

use super::{Ctx, counted, counting, int, length, milliseconds, shown};
use crate::page::{Ask, Body, Cell, Go, Page, Panel, Place, Row, Table};
use crate::store::Question;

pub(super) fn page(ctx: &Ctx<'_>) -> Page {
    let question = Question::Groups(None);
    let list = ctx.store.look::<Listing<Group>>(&question).data;
    let count = |wanted: fn(&Group) -> bool| counted(list, |list| counting(&list.rows, wanted));
    let figures = vec![
        ctx.figure("nav.consumers", &list.map_or_else(|| "…".to_owned(), |list| format::total(&list.total))),
        ctx.figure("metric.with_members", &count(|group| group.members > 0)),
        ctx.figure("metric.no_members", &count(|group| group.members == 0)),
    ];
    Page { figures, ..Page::of(vec![groups(ctx, &question, true)]) }.asking(vec![Ask::every(10, question)])
}

/// A list of groups. `standing` adds how far behind each is, which costs a request for each row in view.
pub(super) fn groups(ctx: &Ctx<'_>, question: &Question, standing: bool) -> Panel {
    let mut columns = ctx.columns([
        ("group.label", false, 0),
        ("topic.label", false, 0),
        ("group.members", true, 0),
        ("group.committed", true, 2),
        ("group.generation", true, 1),
        ("group.standing", false, 0),
    ]);
    if !standing {
        columns.pop();
    }
    let empty = ctx.nothing("groups.empty", Some("groups.empty_hint"));
    ctx.list(ctx.t(Section::Consumers.label()), question, columns, empty, |groups: &[Group]| {
        let row = |group: &Group| {
            let mut cells = vec![
                shown(&group.group),
                shown(&group.topic),
                int(group.members),
                int(group.committed_ranges),
                ctx.known(group.generation, int),
            ];
            let (name, topic) = (group.group.raw().to_owned(), group.topic.raw().to_owned());
            if standing {
                let question = Question::Standing { group: name.clone(), topic: topic.clone() };
                cells.push(standing_of(ctx, &question));
            }
            Row { id: format!("{name}\n{topic}"), cells, opens: Some(Go::Inside(Place::Group { group: name, topic })) }
        };
        groups.iter().map(row).collect()
    })
}

/// The question a row of the list has of its own, from the row's id.
pub(crate) fn asked_by(row: &str) -> Option<Ask> {
    let (group, topic) = row.split_once('\n')?;
    Some(Ask::every(30, Question::Standing { group: group.to_owned(), topic: topic.to_owned() }))
}

fn standing_of(ctx: &Ctx<'_>, question: &Question) -> Cell {
    let look = ctx.store.look::<GroupDetail>(question);
    let Some(detail) = look.data else {
        return if look.failure.is_some() { ctx.unknown() } else { Cell::unknown(SafeText::new("…")) };
    };
    // nothing committed is not nothing behind
    if detail.positions.is_empty() {
        return Cell::unknown(ctx.t("group.no_position"));
    }
    behind(ctx, &detail.positions)
}

// The records behind over every range, `~` for an estimate, and the headroom of the worst one.
fn behind(ctx: &Ctx<'_>, positions: &[GroupPosition]) -> Cell {
    let records: Option<Vec<&Estimate>> =
        positions.iter().map(|position| position.behind.as_ref()?.records.as_ref()).collect();
    let mut cell = match records {
        None => Cell::unknown(ctx.t("group.behind_unknown")),
        Some(records) => {
            let count: Int = records.iter().map(|records| records.count).sum();
            let estimate = records.iter().any(|records| records.estimate);
            let count_shown = estimated(&Estimate { count, estimate }, format::int);
            Cell::number(count, &ctx.fill("group.behind", &[("count", &count_shown)]))
        }
    };
    let headrooms = positions.iter().filter_map(|position| Some(position.headroom.as_ref()?.state.word()));
    if let Some(worst) = headrooms.max_by_key(|word| State::of(word)) {
        cell.state = Some(State::of(worst));
        cell.text = SafeText::new(&format!("{} {}", ctx.state([worst]).text, cell.text));
        cell.muted = false;
    }
    cell
}

fn estimated(amount: &Estimate, show: fn(Int) -> String) -> String {
    format!("{}{}", if amount.estimate { "~" } else { "" }, show(amount.count))
}

/// One group on one topic.
pub(super) fn group(ctx: &Ctx<'_>, name: &str, topic: &str) -> Page {
    let question = Question::Group { group: name.to_owned(), topic: topic.to_owned() };
    let look = ctx.store.look::<GroupDetail>(&question);
    let on = format!("{name} · {}", ctx.fill("group.on_topic", &[("topic", &topic)]));
    let mut panels = vec![ctx.panel(SafeText::new(&on), &look, |data, panel| {
        let ago = |age| {
            let age = format::duration(format::float(age));
            Cell::text(ctx.fill("common.ago", &[("age", &age)]))
        };
        panel.body = Body::Facts(vec![
            (ctx.t("group.coordinator"), ctx.known(data.coordinator.as_ref(), shown)),
            (ctx.t("group.generation"), ctx.known(data.generation, int)),
            (ctx.t("group.last_commit"), ctx.known(data.last_commit_age_ms, ago)),
        ]);
    })];
    panels.extend(look.data.map(|data| positions(ctx, data)));
    panels.extend(look.data.map(|data| members(ctx, data)));
    Page { crumbs: vec![SafeText::new(name)], ..Page::of(panels) }.asking(vec![Ask::every(30, question)])
}

fn positions(ctx: &Ctx<'_>, data: &GroupDetail) -> Panel {
    let title = ctx.t("group.positions");
    if data.positions.is_empty() {
        let body = ctx.nothing("group.no_position", Some("group.no_position_hint"));
        return Panel { title, body, ..Panel::default() };
    }
    let columns = ctx.columns([
        ("range.label", true, 0),
        ("cursor.label", false, 1),
        ("group.headroom", false, 0),
        ("group.records_behind", true, 0),
        ("group.bytes_behind", true, 2),
        ("group.time_lag", true, 0),
    ]);
    let row = |position: &GroupPosition| {
        let cursor = position.cursor.as_ref();
        let headroom = ctx.known(position.headroom.as_ref(), |headroom| {
            let mut cell = ctx.state([headroom.state.word()]);
            if let Some(reason) = &headroom.reason {
                cell.text = SafeText::new(&format!("{} {}", cell.text, ctx.t(&format!("headroom.{}", reason.word()))));
            }
            cell
        });
        let behind = position.behind.as_ref();
        let amount = |amount: Option<&Estimate>, show| {
            ctx.known(amount, |amount| Cell::number(amount.count, &estimated(amount, show)))
        };
        Row {
            id: position.range.to_string(),
            cells: vec![
                int(position.range),
                cursor.map_or_else(|| Cell::muted(ctx.t("cursor.start")), shown),
                headroom,
                amount(behind.and_then(|behind| behind.records.as_ref()), format::int),
                amount(behind.map(|behind| &behind.sealed_bytes), format::bytes),
                ctx.known(position.time_lag_ms, milliseconds),
            ],
            opens: cursor
                .filter(|_| Section::Records.open_to(ctx.me))
                .map(|cursor| Go::Records { topic: data.topic.raw().to_owned(), cursor: cursor.raw().to_owned() }),
        }
    };
    Panel {
        title,
        body: Body::Table(Table { columns, rows: data.positions.iter().map(row).collect() }),
        notes: vec![ctx.t("group.positions_note")],
        ..Panel::default()
    }
}

fn members(ctx: &Ctx<'_>, data: &GroupDetail) -> Panel {
    let title = ctx.t("group.members");
    if data.members.is_empty() {
        return Panel { title, body: ctx.nothing("group.no_members", None), ..Panel::default() };
    }
    let columns = ctx.columns([("group.member", false, 0), ("nav.ranges", false, 0), ("group.idle", true, 0)]);
    let row = |member: &malachi_client::api::GroupMember| {
        let ranges: Vec<String> = member.ranges.iter().map(plain).collect();
        Row {
            id: member.member.raw().to_owned(),
            cells: vec![shown(&member.member), Cell::plain(&ranges.join(", ")), milliseconds(member.idle_ms)],
            opens: None,
        }
    };
    let corner = SafeText::new(&format::int(length(data.members.len())));
    let table = Table { columns, rows: data.members.iter().map(row).collect() };
    Panel { title, corner, body: Body::Table(table), ..Panel::default() }
}

fn plain(value: &Plain) -> String {
    match value {
        Plain::Null => "-".to_owned(),
        Plain::Int(value) => value.to_string(),
        Plain::Text(text) => text.to_string(),
        Plain::List(texts) => super::joined(texts, " ").into(),
    }
}
