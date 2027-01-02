import { ActivityIcon } from "lucide-react";
import { Link } from "react-router";
import { type Column, ListPanel } from "../components/malachi/data-table";
import { EmptyState } from "../components/malachi/notices";
import { Page } from "../components/malachi/page";
import { MetricStrip } from "../components/malachi/panel";
import { StateBadge } from "../components/malachi/state";
import type { Resource, Signal, Signals } from "../generated/api";
import { formatDuration, formatInt } from "../lib/format";
import { type Translator, useI18n } from "../lib/i18n";
import { useRead, useRows } from "../lib/queries";
import { to } from "../sections";
import { useColumns } from "./columns";

export const signalsEveryMs = 15_000;

/** What fires first, by how bad it is; then what nobody could measure; then what is well. */
export function byUrgency(a: Signal, b: Signal): number {
  const states = ["firing", "not_measured", "ok"];
  const severities = ["error", "warning", "info"];
  return (
    states.indexOf(a.state) - states.indexOf(b.state) || severities.indexOf(a.severity) - severities.indexOf(b.severity)
  );
}

export const signalsOf = ({ signals }: Signals) => [...signals].sort(byUrgency);

export function SignalsScreen() {
  const { t } = useI18n();
  const query = useRows(useRead("/api/v1/signals", { every: signalsEveryMs }), signalsOf);
  const columns = useColumns(signalColumns);
  const rows = query.data?.rows;
  const count = (counted: (signal: Signal) => boolean) => (rows ? formatInt(rows.filter(counted).length) : "…");
  return (
    <Page title={t("nav.signals")}>
      <MetricStrip
        items={[
          {
            label: t("signals.errors"),
            value: count(({ state, severity }) => state === "firing" && severity === "error"),
          },
          {
            label: t("signals.warnings"),
            value: count(({ state, severity }) => state === "firing" && severity === "warning"),
          },
          { label: t("common.not_measured"), value: count(({ state }) => state === "not_measured") },
          { label: t("signals.well"), value: count(({ state }) => state === "ok") },
        ]}
      />
      <ListPanel
        title={t("nav.signals")}
        query={query}
        columns={columns}
        rowId={({ key }) => key}
        footer={<Window query={query.data?.coverage as Signals | undefined} />}
        empty={<EmptyState icon={ActivityIcon} title={t("signals.empty")} />}
      />
    </Page>
  );
}

function Window({ query }: { query: Signals | undefined }) {
  const { t } = useI18n();
  if (!query) return null;
  return (
    <span className="font-sans">
      {t("signals.window", { window: formatDuration(Number(query.window_seconds) * 1000) })}
    </span>
  );
}

const signalColumns = ({ t }: Translator): Column<Signal>[] => [
  {
    id: "actions",
    header: t("common.actions"),
    value: ({ actions }) => actions.join(" "),
    cell: ({ actions, resources, state }) =>
      state === "ok" ? null : (
        <span className="flex flex-wrap gap-x-3 gap-y-1 py-1">
          {actions.map((action) => (
            <ActionLink key={action} action={action} topic={resources.find(({ topic }) => topic)?.topic} />
          ))}
        </span>
      ),
  },
  {
    id: "signal",
    header: t("signals.label"),
    value: ({ key }) => t(`signals.${key}`),
    wrap: true,
  },
  {
    id: "state",
    header: t("common.state"),
    value: ({ state, severity }) => (state === "firing" ? severity : state),
    cell: ({ state, severity }) => <StateBadge words={[state === "firing" ? severity : state]} />,
    facet: true,
  },
  {
    id: "count",
    header: t("signals.count"),
    value: ({ count, state }) => (state === "not_measured" ? null : count),
    numeric: true,
  },
  {
    id: "where",
    header: t("signals.where"),
    value: ({ resources }) => resources.map(where).join("; "),
    wrap: true,
    mono: true,
  },
];

/** What a signal is about, as names the operator can look up. */
export function where({ node, topic, range, segment, machine, member, release, rollback_floor }: Resource): string {
  const place = [topic, range, segment].filter((part) => part !== undefined && part !== null).join(":");
  const below = release && rollback_floor ? `${release} < ${rollback_floor}` : release;
  return [place, node, machine, member, below].filter(Boolean).join(" ");
}

type Action = Signal["actions"][number];

function actionHref(action: Action, topic: string | undefined): string | null {
  const about: Record<string, string> = topic ? { topic } : {};
  switch (action) {
    case "open_ranges":
      return to("ranges", {}, about);
    // the blocked ranges of every topic, in one list
    case "open_blocked_ranges":
      return to("ranges", {}, { tab: "blocked" });
    case "open_segments":
      return to("segments", {}, about);
    case "open_consumers":
      return to("consumers");
    case "open_topics":
      return to("topics");
    case "open_policies":
      return to("topics", {}, { tab: "policies" });
    case "open_cluster":
    case "check_nodes":
      return to("cluster");
    case "finish_upgrade":
      return to("cluster", {}, { tab: "compatibility" });
    // on the machine itself, where the console has no screen
    case "check_disk":
    case "read_logs":
      return null;
  }
}

function ActionLink({ action, topic }: { action: Action; topic: string | undefined }) {
  const { t } = useI18n();
  const href = actionHref(action, topic);
  if (href === null) return <span className="text-muted-foreground">{t(`action.${action}`)}</span>;
  return (
    <Link to={href} className="font-medium underline underline-offset-4">
      {t(`action.${action}`)}
    </Link>
  );
}
