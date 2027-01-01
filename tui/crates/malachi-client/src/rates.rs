//! What the cluster does per second, from the counters each node keeps.

use std::collections::{BTreeMap, BTreeSet};

use crate::api::{HistorySeries, MetricsHistory, MetricsHistoryNode};
use crate::wire::Int;

/// A rate at a moment.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Point {
    /// Seconds since 1970, where the step starts.
    pub at: Int,
    /// Units per second, or nothing when some node says nothing about the step.
    pub value: Option<f64>,
}

#[derive(Clone, Copy, Default)]
struct Grown {
    amount: f64,
    seconds: Int,
}

/// The growth of each node's own counter, added up over steps of `step` seconds. A step some node of the answer says
/// nothing about is unknown, never the sum of the others, and a counter that went back is a node that restarted, whose
/// step starts again from there. A node that did not answer is not in it at all: what the answer lacks is for the
/// screen to say.
#[must_use]
pub fn rates(history: &MetricsHistory, series: &HistorySeries, step: Int) -> Vec<Point> {
    let step = step.max(1);
    let nodes: Vec<_> = history.nodes.iter().map(|node| growth(node, series, step)).collect();
    let steps: BTreeSet<Int> = nodes.iter().flat_map(BTreeMap::keys).copied().collect();
    let rate = |at| {
        nodes.iter().try_fold(0.0, |sum, node| {
            let Grown { amount, seconds } = node.get(&at).filter(|grown| grown.seconds > 0)?;
            Some(sum + amount / float(*seconds))
        })
    };
    steps.into_iter().map(|at| Point { at, value: rate(at) }).collect()
}

fn growth(node: &MetricsHistoryNode, series: &HistorySeries, step: Int) -> BTreeMap<Int, Grown> {
    let mut steps = BTreeMap::<Int, Grown>::new();
    let mut previous: Option<(Int, f64)> = None;
    for (at, value) in node.timestamps.iter().zip(values(node, series)) {
        let Some(value) = *value else { continue };
        if let Some((since, before)) = previous.filter(|(_, before)| value >= *before) {
            let grown = steps.entry(at.div_euclid(step) * step).or_default();
            grown.amount += value - before;
            grown.seconds += at - since;
        }
        previous = Some((*at, value));
    }
    steps
}

fn values<'a>(node: &'a MetricsHistoryNode, series: &HistorySeries) -> &'a [Option<f64>] {
    node.series.get(series.word()).map_or(&[], Vec::as_slice)
}

/// The last step whose every node was measured.
#[must_use]
pub fn last_rate(points: &[Point]) -> Option<f64> {
    points.iter().rev().find_map(|point| point.value)
}

/// The last value of a series one node measured.
#[must_use]
pub fn last_value(node: &MetricsHistoryNode, series: &HistorySeries) -> Option<f64> {
    values(node, series).iter().rev().find_map(|value| *value)
}

#[allow(clippy::cast_precision_loss, reason = "seconds of a window, far below what a float holds")]
fn float(seconds: Int) -> f64 {
    seconds as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(timestamps: &[Int], values: &[Option<f64>]) -> MetricsHistoryNode {
        MetricsHistoryNode {
            node: "n".into(),
            timestamps: timestamps.to_vec(),
            series: BTreeMap::from([(HistorySeries::OperationsRecordsProduced.word().into(), values.to_vec())]),
        }
    }

    fn rate(nodes: Vec<MetricsHistoryNode>) -> Vec<(Int, Option<f64>)> {
        let history = MetricsHistory {
            window_seconds: 300,
            series: Vec::new(),
            nodes,
            unanswered_nodes: Vec::new(),
            unsupported_nodes: Vec::new(),
            membership: None,
        };
        let points = rates(&history, &HistorySeries::OperationsRecordsProduced, 10);
        points.into_iter().map(|point| (point.at, point.value)).collect()
    }

    #[test]
    fn the_growth_of_every_node_is_added_up() {
        let one = node(&[0, 5, 10, 15], &[Some(0.0), Some(50.0), Some(100.0), Some(200.0)]);
        let other = node(&[2, 7, 12, 17], &[Some(7.0), Some(17.0), Some(27.0), Some(27.0)]);
        assert_eq!(rate(vec![one, other]), [(0, Some(12.0)), (10, Some(16.0))]);
    }

    #[test]
    fn a_step_one_node_is_silent_about_is_unknown() {
        let one = node(&[0, 5, 15], &[Some(0.0), Some(50.0), Some(100.0)]);
        let silent = node(&[0, 5, 15], &[Some(0.0), Some(5.0), None]);
        assert_eq!(rate(vec![one.clone(), silent]), [(0, Some(11.0)), (10, None)]);
        assert_eq!(rate(vec![one, node(&[], &[])]), [(0, None), (10, None)]);
        assert_eq!(rate(vec![]), []);
    }

    #[test]
    fn a_counter_that_went_back_starts_again() {
        let restarted = node(&[0, 5, 10, 15], &[Some(100.0), Some(200.0), Some(10.0), Some(60.0)]);
        assert_eq!(rate(vec![restarted]), [(0, Some(20.0)), (10, Some(10.0))]);
    }

    #[test]
    fn the_last_that_was_measured() {
        let gone_quiet = node(&[0, 5, 10], &[Some(1.0), Some(2.0), None]);
        assert_eq!(last_value(&gone_quiet, &HistorySeries::OperationsRecordsProduced), Some(2.0));
        assert_eq!(last_value(&gone_quiet, &HistorySeries::RunQueue), None);
        let point = |at, value| Point { at, value };
        assert_eq!(last_rate(&[point(0, Some(1.0)), point(10, Some(3.0)), point(20, None)]), Some(3.0));
        assert_eq!(last_rate(&[point(0, None)]), None);
    }
}
