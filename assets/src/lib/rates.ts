import type { HistorySeries, MetricsHistory } from "../generated/api";

export type RatePoint = { at: number; value: number | null };

/**
 * What the cluster did per second, from the counter each node keeps: the growth of each node's own counter, added
 * up over steps of `step` seconds. A step some node of the answer says nothing about is unknown, never the sum of the
 * others, and a counter that went back is a node that restarted, whose step starts again from there. A node that did
 * not answer is not in it at all: what the answer lacks is for the screen to say.
 */
export function rates({ nodes }: MetricsHistory, series: HistorySeries, step: number): RatePoint[] {
  const perNode = nodes.map(({ timestamps, series: values }) => {
    const grown = new Map<number, { amount: number; seconds: number }>();
    let previous: { at: number; value: number } | null = null;
    timestamps.forEach((time, index) => {
      const value = values[series]?.[index] ?? null;
      const at = Number(time);
      if (value === null) return;
      if (previous && value >= previous.value) {
        const bucket = Math.floor(at / step) * step;
        const { amount, seconds } = grown.get(bucket) ?? { amount: 0, seconds: 0 };
        grown.set(bucket, { amount: amount + value - previous.value, seconds: seconds + at - previous.at });
      }
      previous = { at, value };
    });
    return grown;
  });
  const buckets = [...new Set(perNode.flatMap((grown) => [...grown.keys()]))].sort((a, b) => a - b);
  return buckets.map((bucket) => {
    const measured = perNode.map((grown) => grown.get(bucket));
    const value = measured.some((part) => !part?.seconds)
      ? null
      : measured.reduce((sum, part) => sum + (part ? part.amount / part.seconds : 0), 0);
    return { at: bucket * 1000, value };
  });
}

/** The last step whose every node was measured. */
export function lastRate(points: RatePoint[]): number | null {
  return points.findLast(({ value }) => value !== null)?.value ?? null;
}

/** The last value of a series one node measured. */
export function lastValue(node: MetricsHistory["nodes"][number], series: HistorySeries): number | null {
  return node.series[series]?.findLast((value) => value !== null) ?? null;
}
