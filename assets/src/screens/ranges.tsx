import { useMemo } from "react";
import { useSearchParams } from "react-router";
import { ListPanel } from "../components/malachi/data-table";
import { EmptyState } from "../components/malachi/notices";
import { Page } from "../components/malachi/page";
import { MetricStrip } from "../components/malachi/panel";
import { useTopicChoice } from "../components/malachi/topic-picker";
import { TopicChoice, topicCrumbs } from "../components/malachi/topic-screen";
import { UrlTabs } from "../components/malachi/url-tabs";
import { formatInt, formatTotal } from "../lib/format";
import { useI18n } from "../lib/i18n";
import { useListing } from "../lib/queries";
import { BlockedRanges } from "./blocked-ranges";
import { lineage, rangeColumns, useColumns } from "./columns";

/**
 * The ranges of a topic, and the blocked ranges of every topic. The Blocked tab is about no one topic, so only the
 * lineage names it in the breadcrumb.
 */
export function RangesScreen() {
  const { t } = useI18n();
  const title = t("nav.ranges");
  const choice = useTopicChoice();
  const [search] = useSearchParams();
  const blocked = search.get("tab") === "blocked";
  return (
    <Page title={title} crumbs={blocked ? [] : topicCrumbs(choice.topic)}>
      <UrlTabs
        label={title}
        tabs={[
          {
            id: "lineage",
            label: t("ranges.tab_lineage"),
            content: (
              <TopicChoice choice={choice} title={title}>
                {(topic) => <Lineage key={topic} topic={topic} />}
              </TopicChoice>
            ),
          },
          { id: "blocked", label: t("ranges.tab_blocked"), content: <BlockedRanges /> },
        ]}
      />
    </Page>
  );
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
