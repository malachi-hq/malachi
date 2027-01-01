use malachi_client::api::{Resource, Signal, SignalAction, SignalSeverity, SignalState, Signals};
use malachi_client::format;
use malachi_client::sections::Section;
use malachi_client::text::SafeText;
use malachi_client::wire::Int;

use super::{Ctx, counting, int, length};
use crate::page::{Ask, Body, Cell, Go, Page, Panel, Row, Table};
use crate::store::Question;

pub(super) fn page(ctx: &Ctx<'_>) -> Page {
    let look = ctx.store.look::<Signals>(&Question::Signals);
    let count = |wanted: fn(&Signal) -> bool| {
        look.data.map_or_else(|| "…".to_owned(), |data| format::int(counting(&data.signals, wanted)))
    };
    let figures = vec![
        ctx.figure("signals.errors", &count(|signal| fires_as(signal, &SignalSeverity::Error))),
        ctx.figure("signals.warnings", &count(|signal| fires_as(signal, &SignalSeverity::Warning))),
        ctx.figure("common.not_measured", &count(|signal| signal.state == SignalState::NotMeasured)),
        ctx.figure("signals.well", &count(|signal| signal.state == SignalState::Ok)),
    ];
    let panel = ctx.panel(ctx.t(Section::Signals.label()), &look, |data, panel| list(ctx, data, panel));
    Page { figures, ..Page::of(vec![panel]) }.asking(vec![Ask::every(15, Question::Signals)])
}

fn fires_as(signal: &Signal, severity: &SignalSeverity) -> bool {
    signal.state == SignalState::Firing && signal.severity == *severity
}

fn list(ctx: &Ctx<'_>, data: &Signals, panel: &mut Panel) {
    panel.corner = SafeText::new(&format::int(length(data.signals.len())));
    let window = format::duration(format::float(data.window_seconds) * 1000.0);
    panel.notes.push(ctx.fill("signals.window", &[("window", &window)]));
    let columns = ctx.columns([
        ("signals.label", false, 0),
        ("common.state", false, 0),
        ("signals.count", true, 0),
        ("signals.where", false, 2),
        ("common.actions", false, 1),
    ]);
    let row = |signal: &Signal| {
        let firing = signal.state == SignalState::Firing;
        let state = if firing { signal.severity.word() } else { signal.state.word() };
        let places: Vec<_> = signal.resources.iter().map(place).collect();
        let actions: Vec<String> = signal.actions.iter().map(|action| does(ctx, action).into()).collect();
        let count = if signal.state == SignalState::NotMeasured { ctx.unknown() } else { int(signal.count) };
        Row {
            id: signal.key.word().to_owned(),
            cells: vec![
                Cell::text(name(ctx, signal)),
                ctx.state([state]),
                count,
                Cell::plain(&places.join("; ")),
                Cell::plain(&if signal.state == SignalState::Ok { String::new() } else { actions.join(", ") }),
            ],
            opens: leads(signal),
        }
    };
    let rows: Vec<_> = by_urgency(&data.signals).into_iter().map(row).collect();
    panel.body =
        if rows.is_empty() { ctx.nothing("signals.empty", None) } else { Body::Table(Table { columns, rows }) };
}

/// What fires first, by how bad it is; then what nobody could measure; then what is well.
pub(super) fn by_urgency(signals: &[Signal]) -> Vec<&Signal> {
    let rank = |signal: &&Signal| {
        let state = match signal.state {
            SignalState::Firing => 0,
            SignalState::NotMeasured => 1,
            SignalState::Ok => 3,
            // a state this build does not know is nothing to call well
            SignalState::Other(_) => 2,
        };
        let severity = match signal.severity {
            SignalSeverity::Error => 0,
            SignalSeverity::Warning => 1,
            _ => 2,
        };
        (state, severity)
    };
    let mut sorted: Vec<_> = signals.iter().collect();
    sorted.sort_by_key(rank);
    sorted
}

/// What a signal says, in the reader's language.
pub(super) fn name(ctx: &Ctx<'_>, signal: &Signal) -> SafeText {
    in_words(ctx, "signals", signal.key.word())
}

fn does(ctx: &Ctx<'_>, action: &SignalAction) -> SafeText {
    in_words(ctx, "action", action.word())
}

// a word newer than the catalogue shows as itself
fn in_words(ctx: &Ctx<'_>, family: &str, word: &str) -> SafeText {
    let key = format!("{family}.{word}");
    if ctx.catalog.has(&key) { ctx.t(&key) } else { SafeText::new(word) }
}

// what a signal is about, as names the operator can look up
fn place(resource: &Resource) -> String {
    let part = |id: Option<Int>| id.map(|id| id.to_string());
    let of_topic: Vec<String> =
        [resource.topic.as_ref().map(ToString::to_string), part(resource.range), part(resource.segment)]
            .into_iter()
            .flatten()
            .collect();
    let below = match (&resource.release, &resource.rollback_floor) {
        (Some(release), Some(floor)) => Some(format!("{release} < {floor}")),
        (release, _) => release.as_ref().map(ToString::to_string),
    };
    let named = |text: Option<&malachi_client::text::Text>| text.map(ToString::to_string);
    let parts = [
        Some(of_topic.join(":")),
        named(resource.node.as_ref()),
        named(resource.machine.as_ref()),
        named(resource.member.as_ref()),
        below,
    ];
    parts.into_iter().flatten().filter(|part| !part.is_empty()).collect::<Vec<_>>().join(" ")
}

/// Where a signal can be looked into: the first of its actions that has a screen here.
pub(super) fn leads(signal: &Signal) -> Option<Go> {
    if signal.state == SignalState::Ok {
        return None;
    }
    let topic =
        signal.resources.iter().find_map(|resource| resource.topic.as_ref()).map(|topic| topic.raw().to_owned());
    signal.actions.iter().find_map(|action| {
        let (section, view) = match action {
            SignalAction::OpenRanges | SignalAction::OpenBlockedRanges => (Section::Ranges, 0),
            SignalAction::OpenSegments => (Section::Segments, 0),
            SignalAction::OpenConsumers => (Section::Consumers, 0),
            SignalAction::OpenTopics => (Section::Topics, 0),
            SignalAction::OpenPolicies => (Section::Topics, 1),
            SignalAction::OpenCluster | SignalAction::CheckNodes => (Section::Cluster, 0),
            SignalAction::FinishUpgrade => (Section::Cluster, 2),
            // on the machine itself, where no screen reaches
            SignalAction::CheckDisk | SignalAction::ReadLogs | SignalAction::Other(_) => return None,
        };
        Some(Go::To { section, view, topic: topic.clone() })
    })
}
