use std::collections::BTreeMap;

use malachi_client::api::{Cluster, ClusterNodeStatus, HistorySeries, MetricsHistory, SignalState, Signals};
use malachi_client::format::{self, float};
use malachi_client::rates::{Point, last_rate, last_value, rates};
use malachi_client::sections::Section;
use malachi_client::text::SafeText;
use malachi_client::wire::Int;
use malachi_tui_core::State;

use super::{Ctx, bytes, int, length, shown, signals};
use crate::page::{Ask, Body, Cell, Figure, Go, Page, Panel, Place, Row, Series, Table};
use crate::store::{Look, Question, WINDOW};

/// The seconds each point of the chart stands for.
const STEP: Int = 5;
/// How many topics the disk panel names.
const LARGEST: usize = 8;

pub(super) fn page(ctx: &Ctx<'_>) -> Page {
    let history = ctx.store.look::<MetricsHistory>(&Question::History);
    Page {
        figures: figures(ctx, &history),
        rows: vec![vec![throughput(ctx, &history)], vec![disk(ctx), firing(ctx)], vec![nodes(ctx, &history)]],
        asks: vec![
            Ask::every(10, Question::History),
            Ask::every(10, Question::Cluster),
            Ask::every(15, Question::Signals),
        ],
        ..Page::default()
    }
}

fn figures(ctx: &Ctx<'_>, history: &Look<'_, MetricsHistory>) -> Vec<Figure> {
    let mut alive = ctx.figure("overview.nodes_alive", "…");
    if let Some(cluster) = ctx.store.look::<Cluster>(&Question::Cluster).data {
        let up = cluster.nodes.iter().filter(|node| node.status == ClusterNodeStatus::Alive).count();
        alive.value = SafeText::new(&format!("{up}/{}", cluster.nodes.len()));
        alive.verdict = (up != cluster.nodes.len()).then(|| (State::Damaged, ctx.t("overview.node_missing")));
    }
    let topics = ctx.live.topics.values();
    let known = |value: String| if ctx.live.loaded { value } else { "…".to_owned() };
    let active: Int = topics.clone().map(|topic| topic.ranges.active).sum();
    let ranges: Int = topics.clone().map(|topic| topic.ranges.total).sum();
    let sealed: Int = topics.clone().map(|topic| topic.bytes).sum();
    let left_out = history.coverage.as_ref().is_some_and(|coverage| {
        !coverage.unanswered_nodes.is_empty() || !coverage.unsupported_nodes.is_empty() || coverage.membership_unread
    });
    let rate = |label, series| {
        let value = history.data.map_or_else(|| "…".to_owned(), |history| rate(ctx, history, &series));
        let mut figure = ctx.figure(label, &value);
        figure.verdict = left_out.then(|| (State::Unknown, ctx.t("overview.nodes_left_out")));
        figure
    };
    vec![
        alive,
        ctx.figure("nav.topics", &known(format::int(length(topics.len())))),
        ctx.figure("metric.active_ranges", &known(format!("{}/{}", format::int(active), format::int(ranges)))),
        ctx.figure("common.sealed_bytes", &known(format::bytes(sealed))),
        rate("overview.produced", HistorySeries::OperationsRecordsProduced),
        rate("overview.consumed", HistorySeries::OperationsRecordsConsumed),
    ]
}

// the last rate every node was measured at
fn rate(ctx: &Ctx<'_>, history: &MetricsHistory, series: &HistorySeries) -> String {
    last_rate(&rates(history, series, STEP)).map_or_else(
        || ctx.t("common.not_measured").into(),
        |rate| format!("{} {}", format::int(rounded(rate)), ctx.t("unit.records_s")),
    )
}

#[allow(clippy::cast_possible_truncation, reason = "the cast saturates, far above any rate")]
fn rounded(value: f64) -> Int {
    value.round() as Int
}

fn throughput(ctx: &Ctx<'_>, history: &Look<'_, MetricsHistory>) -> Panel {
    let mut panel = ctx.panel(ctx.t("overview.throughput"), history, |history, panel| {
        let [produced, consumed] = [HistorySeries::OperationsRecordsProduced, HistorySeries::OperationsRecordsConsumed]
            .map(|series| (rates(history, &series, STEP), rate(ctx, history, &series)));
        let (made, taken) = aligned(&produced.0, &consumed.0);
        panel.body = if made.len() < 2 {
            ctx.nothing("overview.no_history", Some("overview.no_history_hint"))
        } else {
            let series =
                |label, points, last: String| Series { label: ctx.t(label), points, last: SafeText::new(&last) };
            Body::Chart(vec![
                series("overview.produced", made, produced.1),
                series("overview.consumed", taken, consumed.1),
            ])
        };
    });
    let window = format::duration(WINDOW.as_secs_f64() * 1000.0);
    panel.corner = ctx.fill("overview.window", &[("window", &window)]);
    panel
}

// Two rates on one time axis; a step only one of them has is not measured in the other.
fn aligned(one: &[Point], two: &[Point]) -> (Vec<Option<f64>>, Vec<Option<f64>>) {
    let mut steps = BTreeMap::<Int, (Option<f64>, Option<f64>)>::new();
    for point in one {
        steps.entry(point.at).or_default().0 = point.value;
    }
    for point in two {
        steps.entry(point.at).or_default().1 = point.value;
    }
    // the step still being filled would always look like a fall
    steps.pop_last();
    steps.into_values().unzip()
}

fn disk(ctx: &Ctx<'_>) -> Panel {
    let mut largest: Vec<_> = ctx.live.topics.values().collect();
    largest.sort_by_key(|topic| std::cmp::Reverse(topic.bytes));
    let most = largest.first().map_or(1, |topic| topic.bytes.max(1));
    let row = |topic: &&malachi_client::api::Topic| Row {
        id: topic.name.raw().to_owned(),
        cells: vec![shown(&topic.name), Cell::bar(float(topic.bytes) / float(most)), bytes(topic.bytes)],
        opens: Some(Go::Inside(Place::Topic(topic.name.raw().to_owned()))),
    };
    let rows: Vec<_> = largest.iter().take(LARGEST).map(row).collect();
    let title = ctx.t("overview.disk");
    let body = if !ctx.live.loaded && !ctx.live.available {
        ctx.nothing("live.unavailable", None)
    } else if !ctx.live.loaded {
        Body::Said(vec![Cell::muted(ctx.fill("common.loading", &[("what", &title)]))])
    } else if rows.is_empty() {
        ctx.nothing("topics.empty", Some("topics.empty_hint"))
    } else {
        Body::Table(Table { columns: ctx.columns([("", false, 0), ("", false, 0), ("", true, 0)]), rows })
    };
    Panel { title, body, ..Panel::default() }
}

fn firing(ctx: &Ctx<'_>) -> Panel {
    let look = ctx.store.look::<Signals>(&Question::Signals);
    ctx.panel(ctx.t(Section::Signals.label()), &look, |data, panel| {
        let sorted = signals::by_urgency(&data.signals);
        let firing = sorted.iter().filter(|signal| signal.state == SignalState::Firing);
        let rows: Vec<_> = firing
            .map(|signal| Row {
                id: signal.key.word().to_owned(),
                cells: vec![
                    ctx.state([signal.severity.word()]),
                    Cell::text(signals::name(ctx, signal)),
                    int(signal.count),
                ],
                opens: signals::leads(signal),
            })
            .collect();
        panel.body = if rows.is_empty() {
            Body::Said(vec![Cell::muted(ctx.t("signals.none_firing"))])
        } else {
            Body::Table(Table { columns: ctx.columns([("", false, 0), ("", false, 0), ("", true, 0)]), rows })
        };
        let unmeasured = data.signals.iter().filter(|signal| signal.state == SignalState::NotMeasured).count();
        if unmeasured > 0 {
            panel.notes.push(ctx.fill("signals.unmeasured", &[("count", &unmeasured)]));
        }
    })
}

fn nodes(ctx: &Ctx<'_>, history: &Look<'_, MetricsHistory>) -> Panel {
    let mut columns = ctx.columns([
        ("node.label", false, 0),
        ("node.processes", true, 3),
        ("node.run_queue", true, 0),
        ("node.memory", true, 0),
        ("node.flushes", true, 4),
        ("", true, 0),
        ("", true, 1),
        ("", true, 2),
    ]);
    for (column, title) in columns.iter_mut().skip(5).zip(["flush p50", "flush p99", "flush p999"]) {
        column.title = SafeText::new(title);
    }
    let bare = Look { data: history.data, coverage: None, failure: history.failure };
    ctx.panel(ctx.t("overview.nodes"), &bare, |history, panel| {
        let row = |node: &malachi_client::api::MetricsHistoryNode| {
            let measured = |series, show: fn(f64) -> String| {
                ctx.known(last_value(node, &series), |value| Cell::measure(value, &show(value)))
            };
            // with no flush in the window there is no latency, and zero would read as a very fast one
            let flushed = last_value(node, &HistorySeries::StorageFlushCount).is_some_and(|count| count > 0.0);
            let latency = |series| {
                if flushed { measured(series, |us| format::duration(us / 1000.0)) } else { ctx.unknown() }
            };
            Row {
                id: node.node.raw().to_owned(),
                cells: vec![
                    shown(&node.node),
                    measured(HistorySeries::ProcessCount, |count| format::int(rounded(count))),
                    measured(HistorySeries::RunQueue, |count| format::int(rounded(count))),
                    measured(HistorySeries::MemoryTotalMb, |mb| format::bytes(rounded(mb * 1024.0 * 1024.0))),
                    measured(HistorySeries::StorageFlushCount, |count| format::int(rounded(count))),
                    latency(HistorySeries::StorageFlushP50Us),
                    latency(HistorySeries::StorageFlushP99Us),
                    latency(HistorySeries::StorageFlushP999Us),
                ],
                opens: Some(Go::To { section: Section::Cluster, view: 0, topic: None }),
            }
        };
        panel.body = Body::Table(Table { columns, rows: history.nodes.iter().map(row).collect() });
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_only_one_rate_has_is_a_hole_in_the_other_and_the_last_is_left_out() {
        let point = |at, value| Point { at, value: Some(value) };
        let (one, two) =
            aligned(&[point(0, 1.0), point(5, 2.0), point(15, 9.0)], &[point(5, 3.0), point(10, 4.0), point(15, 9.0)]);
        assert_eq!(one, [Some(1.0), Some(2.0), None]);
        assert_eq!(two, [None, Some(3.0), Some(4.0)]);
        assert_eq!(aligned(&[], &[]), (Vec::new(), Vec::new()));
    }
}
