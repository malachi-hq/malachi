import { useSearchParams } from "react-router";
import { type Column, DataTable, ListPanel } from "../components/malachi/data-table";
import { DetailSheet, SheetPart } from "../components/malachi/detail-sheet";
import { EmptyState } from "../components/malachi/notices";
import { Facts, MetricStrip } from "../components/malachi/panel";
import { StateBadge } from "../components/malachi/state";
import { Time } from "../components/malachi/time";
import { TopicScreen } from "../components/malachi/topic-screen";
import type { Segment, SegmentCopy } from "../generated/api";
import { formatBytes, formatInt, formatTotal } from "../lib/format";
import { type Translator, useI18n } from "../lib/i18n";
import { useListing } from "../lib/queries";
import { to } from "../sections";
import { intact, known, measuredAtSeal, segmentColumns, segmentName, useColumns } from "./columns";

export function SegmentsScreen() {
  const { t } = useI18n();
  return <TopicScreen title={t("nav.segments")}>{(topic) => <Inventory key={topic} topic={topic} />}</TopicScreen>;
}

function Inventory({ topic }: { topic: string }) {
  const { t } = useI18n();
  const [search, setSearch] = useSearchParams();
  const open = search.get("segment");
  const columns = useColumns(segmentColumns);
  const query = useListing("/api/v1/topics/{topic}/segments", "segments", {
    params: { topic },
    query: { page_size: 1000 },
    every: 10_000,
  });
  const { data } = query;
  const count = (counted: (segment: Segment) => boolean) =>
    data ? `${formatInt(data.rows.filter(counted).length)}${data.hasMore ? "+" : ""}` : "…";
  const chosen = data?.rows.find((segment) => segmentName(segment) === open);
  // Whether a segment has all its copies is null when a node that holds one did not answer.
  const unmeasured = data?.rows.some(({ under_replicated }) => under_replicated === null);
  const close = () =>
    setSearch((current) => {
      const next = new URLSearchParams(current);
      next.delete("segment");
      return next;
    });
  return (
    <>
      <MetricStrip
        items={[
          { label: t("nav.segments"), value: data ? formatTotal(data.total) : "…" },
          { label: t("metric.active_segments"), value: count(({ state }) => state === "active") },
          {
            label: t("metric.under_replicated"),
            value: count(({ under_replicated }) => under_replicated === true),
            verdict: unmeasured ? t("segments.some_unmeasured") : undefined,
            verdictState: unmeasured ? "unknown" : undefined,
          },
          {
            label: t("metric.damaged"),
            value: count(({ copies }) =>
              copies.some(({ conditions }) => conditions.some((word) => word === "damaged" || word === "failed")),
            ),
          },
        ]}
      />
      <ListPanel
        title={t("nav.segments")}
        query={query}
        columns={columns}
        rowId={segmentName}
        rowHref={(segment) => {
          const next = new URLSearchParams(search);
          next.set("topic", topic);
          next.set("segment", segmentName(segment));
          return `${to("segments")}?${next}`;
        }}
        isSelected={(segment) => segmentName(segment) === open}
        empty={<EmptyState title={t("segments.empty")} />}
      />
      {open && data ? <SegmentSheet name={open} topic={topic} segment={chosen} onClose={close} /> : null}
    </>
  );
}

const copyColumns = ({ t }: Translator): Column<SegmentCopy & { primary: boolean }>[] => [
  { id: "node", header: t("node.label"), value: ({ node }) => node, mono: true },
  {
    id: "state",
    header: t("common.state"),
    value: ({ conditions }) => conditions.join("+"),
    cell: ({ conditions }) => <StateBadge words={conditions} />,
  },
  {
    id: "role",
    header: t("segment.copy_role"),
    value: ({ primary }) => (primary ? t("segment.primary") : t("segment.replica")),
  },
];

function SegmentSheet({
  name,
  topic,
  segment,
  onClose,
}: {
  name: string;
  topic: string;
  segment: Segment | undefined;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const columns = useColumns(copyColumns);
  if (!segment) {
    return (
      <DetailSheet title={name} description={topic} onClose={onClose}>
        <EmptyState title={t("segment.gone")} description={t("segment.gone_hint")} />
      </DetailSheet>
    );
  }
  const time = (value: string | null) => known(value, (at) => <Time value={at} />);
  const settled = (value: number | bigint | null, format: (value: number | bigint) => string) =>
    measuredAtSeal(segment.state, value, format, t("segment.still_open"));
  const lost = segment.lost.reduce((sum, { count }) => sum + BigInt(count), 0n);
  return (
    <DetailSheet title={name} description={`${t("segment.label")} · ${topic}`} onClose={onClose}>
      <Facts
        items={[
          { label: t("common.state"), value: <StateBadge words={segment.health.label.split("+")} /> },
          { label: t("range.label"), value: formatInt(segment.range) },
          { label: t("segment.format"), value: segment.format },
          { label: t("segment.records"), value: settled(segment.length, formatInt) },
          { label: t("segment.bytes"), value: settled(segment.byte_size, formatBytes) },
          { label: t("segment.opened"), value: time(segment.opened_at) },
          {
            label: t("segment.sealed"),
            value: segment.state === "active" ? t("segment.still_open") : time(segment.sealed_at),
          },
          { label: t("segment.lost"), value: formatInt(lost) },
        ]}
      />
      <SheetPart title={t("segment.copies")}>
        <DataTable
          label={t("segment.copies")}
          columns={columns}
          rows={segment.copies.map((copy) => ({ ...copy, primary: copy.node === segment.primary }))}
          rowId={({ node }) => node}
        />
        {segment.copies.every(({ conditions }) => intact(conditions)) ? null : (
          <p className="text-sm text-muted-foreground">{t("segment.copies_note")}</p>
        )}
      </SheetPart>
    </DetailSheet>
  );
}
