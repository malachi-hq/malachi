import { useMemo } from "react";
import { ListPanel } from "../components/malachi/data-table";
import { EmptyState } from "../components/malachi/notices";
import { MetricStrip } from "../components/malachi/panel";
import { TopicScreen } from "../components/malachi/topic-screen";
import { formatInt, formatTotal } from "../lib/format";
import { useI18n } from "../lib/i18n";
import { useListing } from "../lib/queries";
import { lineage, rangeColumns, useColumns } from "./columns";

export function RangesScreen() {
  const { t } = useI18n();
  return <TopicScreen title={t("nav.ranges")}>{(topic) => <Lineage key={topic} topic={topic} />}</TopicScreen>;
}

function Lineage({ topic }: { topic: string }) {
  const { t } = useI18n();
  const columns = useColumns(rangeColumns);
  const listing = useListing("/api/v1/topics/{topic}/ranges", "ranges", {
    params: { topic },
    query: { page_size: 1000 },
    every: 10_000,
  });
  const { data } = listing;
  const tree = useMemo(() => data && { ...data, rows: lineage(data.rows) }, [data]);
  const active = data?.rows.filter(({ state }) => state === "active").length;
  const more = data?.hasMore ? "+" : "";
  return (
    <>
      <MetricStrip
        items={[
          { label: t("nav.ranges"), value: data ? formatTotal(data.total) : "…" },
          { label: t("metric.active_ranges"), value: active === undefined ? "…" : `${formatInt(active)}${more}` },
          {
            label: t("metric.generations"),
            value: tree ? `${1 + Math.max(0, ...tree.rows.map(({ depth }) => depth))}${more}` : "…",
          },
        ]}
      />
      <ListPanel
        title={t("range.lineage")}
        query={{ ...listing, data: tree }}
        columns={columns}
        rowId={({ range }) => String(range)}
        footer={<span className="font-sans">{t("range.lineage_note")}</span>}
        empty={<EmptyState title={t("ranges.empty")} />}
      />
    </>
  );
}
