import { lazy, Suspense } from "react";
import { Link } from "react-router";
import { Answer } from "../components/malachi/answer";
import { type Column, DataTable } from "../components/malachi/data-table";
import type { LinePoint } from "../components/malachi/line-chart";
import { EmptyState, lacksNodes } from "../components/malachi/notices";
import { Page } from "../components/malachi/page";
import { MetricStrip, Panel } from "../components/malachi/panel";
import { StateBadge } from "../components/malachi/state";
import { Skeleton } from "../components/ui/skeleton";
import type { HistorySeries, MetricsHistory, Topic } from "../generated/api";
import { formatBytes, formatDuration, formatInt } from "../lib/format";
import { type Translator, useI18n } from "../lib/i18n";
import { live } from "../lib/live";
import { useRead } from "../lib/queries";
import { lastRate, lastValue, type RatePoint, rates } from "../lib/rates";
import { useStore } from "../lib/store";
import { to } from "../sections";
import { known, useColumns } from "./columns";
import { signalsEveryMs, signalsOf } from "./signals";

const LineChart = lazy(async () => ({ default: (await import("../components/malachi/line-chart")).LineChart }));

const windowSeconds = 300;
const stepSeconds = 5;
const series = [
  "operations.records_produced",
  "operations.records_consumed",
  "process_count",
  "run_queue",
  "memory.total_mb",
  "storage_flush.count",
  "storage_flush.p50_us",
  "storage_flush.p99_us",
  "storage_flush.p999_us",
] as const satisfies HistorySeries[];

const useHistory = () =>
  useRead("/api/v1/metrics/history", {
    query: { window: windowSeconds, series: series.join(",") },
    every: 10_000,
  });

export function OverviewScreen() {
  const { t } = useI18n();
  const history = useHistory();
  return (
    <Page title={t("nav.overview")}>
      <Figures history={history.data} />
      <Panel
        title={t("overview.throughput")}
        meta={t("overview.window", { window: formatDuration(windowSeconds * 1000) })}
      >
        <Answer
          query={history}
          what={t("overview.throughput")}
          coverage={(data) => data}
          loading={<Skeleton className="h-60" />}
        >
          {(data) => <Throughput history={data} />}
        </Answer>
      </Panel>
      <div className="grid items-start gap-4 lg:grid-cols-2">
        <DiskByTopic />
        <Firing />
      </div>
      <Panel title={t("overview.nodes")} flush>
        <Answer query={history} what={t("overview.nodes")}>
          {(data) => <NodesNow history={data} />}
        </Answer>
      </Panel>
    </Page>
  );
}

const rateText = (value: number | null) => (value === null ? null : formatInt(Math.round(value)));

function Figures({ history }: { history: MetricsHistory | undefined }) {
  const { t } = useI18n();
  const { topics, loaded } = useStore(live);
  const cluster = useRead("/api/v1/cluster", { every: 10_000 });
  const nodes = cluster.data?.nodes;
  const alive = nodes?.filter(({ status }) => status === "alive").length;
  const sum = (part: (topic: Topic) => number | bigint) =>
    topics.reduce((total, topic) => total + BigInt(part(topic)), 0n);
  const figure = (value: string) => (loaded ? value : "…");
  const rate = (name: HistorySeries) => (history ? rateText(lastRate(rates(history, name, stepSeconds))) : "…");
  const partial = history && lacksNodes(history) ? t("overview.nodes_left_out") : undefined;
  return (
    <MetricStrip
      items={[
        {
          label: t("overview.nodes_alive"),
          value: alive === undefined ? "…" : formatInt(alive),
          of: nodes ? formatInt(nodes.length) : undefined,
          verdict: nodes && alive !== nodes.length ? t("overview.node_missing") : undefined,
          verdictState: "damaged",
        },
        { label: t("nav.topics"), value: figure(formatInt(topics.length)) },
        {
          label: t("metric.active_ranges"),
          value: figure(formatInt(sum(({ ranges }) => ranges.active))),
          of: loaded ? formatInt(sum(({ ranges }) => ranges.total)) : undefined,
        },
        { label: t("common.sealed_bytes"), value: figure(formatBytes(sum(({ bytes }) => bytes))) },
        {
          label: t("overview.produced"),
          value: rate("operations.records_produced"),
          unit: t("unit.records_s"),
          verdict: partial,
          verdictState: "unknown",
        },
        {
          label: t("overview.consumed"),
          value: rate("operations.records_consumed"),
          unit: t("unit.records_s"),
          verdict: partial,
          verdictState: "unknown",
        },
      ]}
    />
  );
}

/** Two rates on one time axis; a step only one of them has is unknown in the other. */
export function joinRates(produced: RatePoint[], consumed: RatePoint[]): LinePoint[] {
  const points = new Map<number, LinePoint>();
  const blank = (at: number) => points.get(at) ?? { at, produced: null, consumed: null };
  for (const { at, value } of produced) points.set(at, { ...blank(at), produced: value });
  for (const { at, value } of consumed) points.set(at, { ...blank(at), consumed: value });
  // the step still being filled would always look like a fall
  return [...points.values()].sort((a, b) => a.at - b.at).slice(0, -1);
}

function Throughput({ history }: { history: MetricsHistory }) {
  const { t } = useI18n();
  const points = joinRates(
    rates(history, "operations.records_produced", stepSeconds),
    rates(history, "operations.records_consumed", stepSeconds),
  );
  if (points.length < 2) {
    return <EmptyState title={t("overview.no_history")} description={t("overview.no_history_hint")} />;
  }
  return (
    <Suspense fallback={<Skeleton className="h-60" />}>
      <LineChart
        label={t("overview.throughput")}
        unit={t("unit.records_s")}
        points={points}
        series={[
          { id: "produced", label: t("overview.produced"), color: "var(--chart-1)" },
          { id: "consumed", label: t("overview.consumed"), color: "var(--chart-2)", dash: "6 3" },
        ]}
      />
    </Suspense>
  );
}

const shownTopics = 8;

function DiskByTopic() {
  const { t } = useI18n();
  const { topics, loaded, available } = useStore(live);
  const largest = [...topics].sort((a, b) => Number(b.bytes) - Number(a.bytes)).slice(0, shownTopics);
  const most = Math.max(1, Number(largest[0]?.bytes ?? 0));
  return (
    <Panel
      title={t("overview.disk")}
      actions={
        <Link to={to("topics")} className="text-sm font-medium underline underline-offset-4">
          {t("overview.all_topics")}
        </Link>
      }
    >
      {!loaded && !available ? (
        <EmptyState title={t("live.unavailable")} />
      ) : !loaded ? (
        <Skeleton className="h-40" />
      ) : largest.length === 0 ? (
        <EmptyState title={t("topics.empty")} description={t("topics.empty_hint")} />
      ) : (
        <ul className="grid gap-2.5">
          {largest.map(({ name, bytes }) => (
            <li key={name}>
              <Link
                to={to("topic", { topic: name })}
                className="grid gap-1 rounded-sm outline-none focus-visible:ring-3 focus-visible:ring-ring/50"
              >
                <span className="flex justify-between gap-3 text-sm">
                  <span className="truncate font-mono">{name}</span>
                  <span className="font-mono text-muted-foreground tabular-nums">{formatBytes(bytes)}</span>
                </span>
                <span className="h-1.5 overflow-hidden rounded-full bg-muted">
                  <span className="block h-full bg-chart-1" style={{ width: `${(Number(bytes) / most) * 100}%` }} />
                </span>
              </Link>
            </li>
          ))}
        </ul>
      )}
    </Panel>
  );
}

function Firing() {
  const { t } = useI18n();
  const signals = useRead("/api/v1/signals", { every: signalsEveryMs });
  return (
    <Panel
      title={t("nav.signals")}
      actions={
        <Link to={to("signals")} className="text-sm font-medium underline underline-offset-4">
          {t("overview.all_signals")}
        </Link>
      }
    >
      <Answer query={signals} what={t("nav.signals")} coverage={(data) => data}>
        {(data) => {
          const firing = signalsOf(data).filter(({ state }) => state === "firing");
          const unmeasured = data.signals.filter(({ state }) => state === "not_measured").length;
          return (
            <div className="grid gap-3">
              {firing.length === 0 ? (
                <p className="text-base">{t("signals.none_firing")}</p>
              ) : (
                <ul className="grid gap-2.5">
                  {firing.map(({ key, severity, count }) => (
                    <li key={key} className="flex items-center gap-3">
                      <StateBadge words={[severity]} />
                      <span className="min-w-0 flex-1">{t(`signals.${key}`)}</span>
                      <span className="font-mono text-sm tabular-nums">{formatInt(count)}</span>
                    </li>
                  ))}
                </ul>
              )}
              {unmeasured > 0 ? (
                <p className="text-sm text-muted-foreground">{t("signals.unmeasured", { count: unmeasured })}</p>
              ) : null}
            </div>
          );
        }}
      </Answer>
    </Panel>
  );
}

type NodeNow = MetricsHistory["nodes"][number];
const micros = (us: number) => formatDuration(us / 1000);

const nodeColumns = ({ t }: Translator): Column<NodeNow>[] => {
  const measured = (id: string, header: string, name: HistorySeries, format: (value: number) => string) => ({
    id,
    header,
    value: (node: NodeNow) => lastValue(node, name),
    cell: (node: NodeNow) => known(lastValue(node, name), format),
    numeric: true,
  });
  const quantile = (id: string, name: HistorySeries): Column<NodeNow> => {
    // with no flush in the window there is no latency, and zero would read as a very fast one
    const value = (node: NodeNow) => (lastValue(node, "storage_flush.count") ? lastValue(node, name) : null);
    return { ...measured(id, `flush ${id}`, name, micros), value, cell: (node) => known(value(node), micros) };
  };
  return [
    { id: "node", header: t("node.label"), value: ({ node }) => node, mono: true },
    measured("processes", t("node.processes"), "process_count", formatInt),
    measured("run_queue", t("node.run_queue"), "run_queue", formatInt),
    measured("memory", t("node.memory"), "memory.total_mb", (mb) => formatBytes(Math.round(mb * 1024 * 1024))),
    measured("flushes", t("node.flushes"), "storage_flush.count", formatInt),
    quantile("p50", "storage_flush.p50_us"),
    quantile("p99", "storage_flush.p99_us"),
    quantile("p999", "storage_flush.p999_us"),
  ];
};

function NodesNow({ history }: { history: MetricsHistory }) {
  const { t } = useI18n();
  const columns = useColumns(nodeColumns);
  return <DataTable label={t("overview.nodes")} columns={columns} rows={history.nodes} rowId={({ node }) => node} />;
}
