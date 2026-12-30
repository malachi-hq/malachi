import { LayersIcon, SearchIcon } from "lucide-react";
import { Link, useLocation, useNavigate, useParams } from "react-router";
import { Answer } from "../components/malachi/answer";
import { type Column, DataTable, ListPanel } from "../components/malachi/data-table";
import { DetailSheet } from "../components/malachi/detail-sheet";
import { MutationButton } from "../components/malachi/mutation-button";
import { EmptyState } from "../components/malachi/notices";
import { Page } from "../components/malachi/page";
import { Facts, MetricStrip } from "../components/malachi/panel";
import { StateBadge } from "../components/malachi/state";
import { UrlTabs } from "../components/malachi/url-tabs";
import { buttonVariants } from "../components/ui/button";
import type { Reads, TopicListing, TopicPolicy } from "../generated/api";
import { formatBytes, formatInt, formatTotal } from "../lib/format";
import { type Translator, useI18n } from "../lib/i18n";
import { useMe } from "../lib/me";
import { type ListingQuery, useListing, useRead, useRows } from "../lib/queries";
import { to } from "../sections";
import {
  groupColumns,
  lineage,
  policyColumns,
  policyText,
  rangeColumns,
  sealed,
  segmentColumns,
  segmentName,
  topicColumns,
  useColumns,
} from "./columns";
import { BindPolicy, DefinePolicy, DeletePolicy } from "./policy-forms";
import { SendRecord } from "./send-record";

const everyMs = 10_000;

export function TopicsScreen() {
  const { t } = useI18n();
  const { topic } = useParams();
  const query = useListing("/api/v1/topics", "topics", { every: everyMs, query: { page_size: 1000 } });
  return (
    <Page title={t("nav.topics")} crumbs={topic ? [{ label: topic, mono: true }] : []}>
      <UrlTabs
        label={t("nav.topics")}
        tabs={[
          { id: "topics", label: t("nav.topics"), content: <TopicList query={query} open={topic} /> },
          { id: "policies", label: t("policies.title"), content: <Policies /> },
        ]}
      />
      {topic ? <TopicSheet key={topic} name={topic} query={query} /> : null}
    </Page>
  );
}

function TopicList({ query, open }: { query: ListingQuery<TopicListing>; open: string | undefined }) {
  const { t } = useI18n();
  const { search } = useLocation();
  const columns = useColumns(topicColumns);
  const { data } = query;
  // What the pages not read yet hold is not in these sums, and the figure says so.
  const sum = (part: (topic: TopicListing) => number | bigint) =>
    data ? data.rows.reduce((total, topic) => total + BigInt(part(topic)), 0n) : null;
  const figure = (value: bigint | null, format = formatInt as (value: bigint) => string) =>
    value === null ? "…" : `${format(value)}${data?.hasMore ? "+" : ""}`;
  return (
    <>
      <MetricStrip
        items={[
          { label: t("nav.topics"), value: data ? formatTotal(data.total) : "…" },
          {
            label: t("metric.active_ranges"),
            value: figure(sum(({ ranges }) => ranges.active)),
            of: data ? figure(sum(({ ranges }) => ranges.total)) : undefined,
          },
          { label: t("metric.sealed_segments"), value: figure(sum(({ segments }) => sealed(segments))) },
          {
            label: t("common.sealed_bytes"),
            value: figure(
              sum(({ bytes }) => bytes),
              formatBytes,
            ),
          },
        ]}
      />
      <ListPanel
        title={t("nav.topics")}
        query={query}
        columns={columns}
        rowId={({ name }) => name}
        rowHref={({ name }) => to("topic", { topic: name }) + search}
        isSelected={({ name }) => name === open}
        empty={<EmptyState icon={LayersIcon} title={t("topics.empty")} description={t("topics.empty_hint")} />}
      />
    </>
  );
}

function Policies() {
  const { t } = useI18n();
  const read = useRead("/api/v1/policies", { every: 30_000 });
  const query = useRows(read, policiesOf);
  const columns = useColumns(policyColumnsWithActions);
  return (
    <ListPanel
      title={t("policies.title")}
      query={query}
      columns={columns}
      rowId={({ name }) => name}
      actions={read.data ? <DefinePolicy fields={read.data.fields} /> : null}
      empty={<EmptyState title={t("policies.empty")} description={t("policies.empty_hint")} />}
    />
  );
}

const policiesOf = ({ policies }: Reads["/api/v1/policies"]["answer"]) => policies;

const policyColumnsWithActions = (i18n: Translator) => [
  ...policyColumns(i18n),
  {
    id: "actions",
    header: i18n.t("common.actions"),
    value: () => null,
    cell: ({ name }: { name: string }) => <DeletePolicy policy={name} />,
  },
];

function TopicSheet({ name, query }: { name: string; query: ListingQuery<TopicListing> }) {
  const { t } = useI18n();
  const me = useMe();
  const navigate = useNavigate();
  const { search } = useLocation();
  const close = () => {
    const kept = new URLSearchParams(search);
    kept.delete("view");
    navigate({ pathname: to("topics"), search: kept.toString() });
  };
  const found = (rows: TopicListing[]) => rows.find((topic) => topic.name === name);
  return (
    <DetailSheet
      title={name}
      description={t("topic.label")}
      onClose={close}
      footer={
        <>
          <SendRecord topic={name} />
          {me.capabilities.includes("inspect_records") ? (
            <Link
              to={to("records", {}, { topic: name })}
              className={buttonVariants({ size: "sm", variant: "outline" })}
            >
              <SearchIcon aria-hidden="true" />
              {t("nav.records")}
            </Link>
          ) : null}
          <BindPolicy topic={name} current={found(query.data?.rows ?? [])?.policy ?? null} />
          <MutationButton
            needs="admin"
            variant="destructive"
            title={t("topic.delete_what", { topic: name })}
            change={{
              path: "/api/v1/topics/{topic}/delete",
              params: { topic: name },
              body: {},
              label: t("topic.delete_what", { topic: name }),
              invalidates: [
                ["listing", "/api/v1/topics"],
                ["listing", "/api/v1/groups"],
              ],
            }}
          >
            {t("topic.delete")}
          </MutationButton>
        </>
      }
    >
      <Answer query={query} what={name} coverage={({ coverage }) => coverage}>
        {({ rows, hasMore }) => {
          const topic = found(rows);
          if (!topic && !hasMore) return <EmptyState title={t("topic.gone")} description={t("topic.gone_hint")} />;
          return (
            <UrlTabs
              label={name}
              param="view"
              tabs={[
                ...(topic ? [{ id: "overview", label: t("nav.overview"), content: <TopicFacts topic={topic} /> }] : []),
                { id: "ranges", label: t("nav.ranges"), content: <TopicRanges name={name} /> },
                { id: "segments", label: t("nav.segments"), content: <TopicSegments name={name} /> },
                { id: "groups", label: t("nav.consumers"), content: <TopicGroups name={name} /> },
                { id: "policy", label: t("policy.label"), content: <PolicyInForce name={name} /> },
              ]}
            />
          );
        }}
      </Answer>
    </DetailSheet>
  );
}

function TopicFacts({ topic }: { topic: TopicListing }) {
  const { t } = useI18n();
  const formats = topic.segment_formats;
  const both = ({ active, sealed: closed }: (typeof formats)["batch"]) => formatInt(BigInt(active) + BigInt(closed));
  return (
    <Facts
      items={[
        { label: t("common.state"), value: <StateBadge words={[topic.state]} /> },
        { label: t("policy.label"), value: topic.policy ?? "global" },
        { label: t("topic.keyspace"), value: formatInt(topic.keyspace_size) },
        { label: t("topics.ranges"), value: `${formatInt(topic.ranges.active)}/${formatInt(topic.ranges.total)}` },
        { label: t("topics.segments"), value: `${sealed(topic.segments)}/${formatInt(topic.segments.total)}` },
        { label: t("topic.formats"), value: `batch ${both(formats.batch)}, record ${both(formats.record)}` },
        { label: t("common.sealed_bytes"), value: formatBytes(topic.bytes) },
        {
          label: t("topics.violations"),
          value: topic.domain_violations === null ? t("common.not_measured") : formatInt(topic.domain_violations),
        },
      ]}
    />
  );
}

/** A table of the sheet, and the way to the whole screen. */
function Part<Row extends object>({
  query,
  title,
  href,
  empty,
  ...table
}: {
  query: ListingQuery<Row>;
  title: string;
  href: string;
  empty: string;
  columns: Column<Row>[];
  rowId: (row: Row) => string;
  rowHref?: (row: Row) => string;
}) {
  const { t } = useI18n();
  return (
    <>
      <Answer
        query={query}
        what={title}
        coverage={({ coverage }) => coverage}
        isEmpty={({ rows }) => rows.length === 0}
        empty={<EmptyState title={empty} />}
      >
        {({ rows }) => <DataTable label={title} rows={rows} {...table} />}
      </Answer>
      <Link to={href} className="w-fit text-sm font-medium underline underline-offset-4">
        {t("topic.open_in", { screen: title })}
      </Link>
    </>
  );
}

function TopicRanges({ name }: { name: string }) {
  const { t } = useI18n();
  const listing = useListing("/api/v1/topics/{topic}/ranges", "ranges", { params: { topic: name }, every: everyMs });
  const query = { ...listing, data: listing.data && { ...listing.data, rows: lineage(listing.data.rows) } };
  return (
    <Part
      query={query}
      title={t("nav.ranges")}
      href={to("ranges", {}, { topic: name })}
      columns={useColumns(rangeColumns)}
      rowId={({ range }) => String(range)}
      empty={t("ranges.empty")}
    />
  );
}

function TopicSegments({ name }: { name: string }) {
  const { t } = useI18n();
  return (
    <Part
      query={useListing("/api/v1/topics/{topic}/segments", "segments", { params: { topic: name }, every: everyMs })}
      title={t("nav.segments")}
      href={to("segments", {}, { topic: name })}
      columns={useColumns(segmentColumns)}
      rowId={segmentName}
      rowHref={(segment) => to("segments", {}, { topic: name, segment: segmentName(segment) })}
      empty={t("segments.empty")}
    />
  );
}

function TopicGroups({ name }: { name: string }) {
  const { t } = useI18n();
  return (
    <Part
      query={useListing("/api/v1/groups", "groups", { query: { topic: name }, every: everyMs })}
      title={t("nav.consumers")}
      href={to("consumers", {}, { f: `topic:${name}` })}
      columns={useColumns(groupColumns)}
      rowId={({ group }) => group}
      rowHref={({ group }) => to("group", { group }, { topic: name })}
      empty={t("groups.empty")}
    />
  );
}

type Effective = TopicPolicy["effective"][number];
const effectiveColumns = ({ t }: Translator): Column<Effective>[] => [
  { id: "field", header: t("policy.field"), value: ({ field }) => field, mono: true },
  {
    id: "value",
    header: t("policy.value"),
    value: ({ field, value }) => policyText(field, value, t("policy.off")),
    mono: true,
  },
  { id: "origin", header: t("policy.origin"), value: ({ origin }) => origin, mono: true },
];

function PolicyInForce({ name }: { name: string }) {
  const { t } = useI18n();
  const columns = useColumns(effectiveColumns);
  const query = useRead("/api/v1/topics/{topic}/policy", { params: { topic: name }, every: 30_000 });
  return (
    <Answer query={query} what={t("policy.label")}>
      {({ policy, resolution, effective, unknown_groups }) => (
        <>
          <Facts
            items={[
              { label: t("policy.label"), value: policy ?? "global" },
              { label: t("policy.resolution"), value: resolution },
              ...(unknown_groups.length > 0
                ? [{ label: t("policy.unknown_groups"), value: unknown_groups.join(", ") }]
                : []),
            ]}
          />
          <DataTable label={t("policy.in_force")} columns={columns} rows={effective} rowId={({ field }) => field} />
        </>
      )}
    </Answer>
  );
}
