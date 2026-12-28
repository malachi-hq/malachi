import { useQuery } from "@tanstack/react-query";
import { UsersIcon } from "lucide-react";
import { type RefObject, useEffect, useRef, useState } from "react";
import { Link, useLocation, useNavigate, useParams, useSearchParams } from "react-router";
import { Answer } from "../components/malachi/answer";
import { CursorChip } from "../components/malachi/cursor-chip";
import { type Column, DataTable, ListPanel } from "../components/malachi/data-table";
import { DetailSheet, SheetPart } from "../components/malachi/detail-sheet";
import { EmptyState } from "../components/malachi/notices";
import { Page } from "../components/malachi/page";
import { Facts, MetricStrip } from "../components/malachi/panel";
import { StateBadge, toState, worstState } from "../components/malachi/state";
import type { Group, GroupDetail, GroupMember, GroupPosition } from "../generated/api";
import { read } from "../lib/api";
import { formatBytes, formatDuration, formatInt, formatTotal } from "../lib/format";
import { type Translator, useI18n } from "../lib/i18n";
import { limiter } from "../lib/limit";
import { useMe } from "../lib/me";
import { useListing, useRead } from "../lib/queries";
import { to } from "../sections";
import { groupColumns, known, useColumns } from "./columns";

// A row's standing costs a request of its own, against the 300 a session has per minute: only the rows in view ask,
// four at a time, and not again before half a minute.
const standingEveryMs = 30_000;
const fourAtOnce = limiter(4);

export function ConsumersScreen() {
  const { t } = useI18n();
  const { group } = useParams();
  const { search } = useLocation();
  const [params] = useSearchParams();
  const columns = useColumns(columnsWithStanding);
  const query = useListing("/api/v1/groups", "groups", { query: { page_size: 1000 }, every: 10_000 });
  const { data } = query;
  const count = (counted: (group: Group) => boolean) =>
    data ? `${formatInt(data.rows.filter(counted).length)}${data.hasMore ? "+" : ""}` : "…";
  const topic = params.get("topic") ?? data?.rows.find((row) => row.group === group)?.topic;
  const listHref = () => {
    const kept = new URLSearchParams(search);
    kept.delete("topic");
    return { pathname: to("consumers"), search: kept.toString() };
  };
  const navigate = useNavigate();
  return (
    <Page title={t("nav.consumers")} crumbs={group ? [{ label: group, mono: true }] : []}>
      <MetricStrip
        items={[
          { label: t("nav.consumers"), value: data ? formatTotal(data.total) : "…" },
          { label: t("metric.with_members"), value: count(({ members }) => Number(members) > 0) },
          { label: t("metric.no_members"), value: count(({ members }) => Number(members) === 0) },
        ]}
      />
      <ListPanel
        title={t("nav.consumers")}
        query={query}
        columns={columns}
        rowId={(row) => `${row.group}\n${row.topic}`}
        rowHref={(row) => {
          const next = new URLSearchParams(search);
          next.set("topic", row.topic);
          return `${to("group", { group: row.group })}?${next}`;
        }}
        isSelected={(row) => row.group === group && row.topic === topic}
        empty={<EmptyState icon={UsersIcon} title={t("groups.empty")} description={t("groups.empty_hint")} />}
      />
      {group ? <GroupSheet key={group} group={group} topic={topic} onClose={() => navigate(listHref())} /> : null}
    </Page>
  );
}

const columnsWithStanding = (i18n: Translator): Column<Group>[] => [
  ...groupColumns(i18n),
  {
    id: "standing",
    header: i18n.t("group.standing"),
    value: () => null,
    cell: ({ group, topic }) => <Standing group={group} topic={topic} />,
  },
];

/** Whether an element has been on the screen, and is now. */
function useInView(element: RefObject<HTMLElement | null>): boolean {
  const [inView, setInView] = useState(false);
  useEffect(() => {
    if (!element.current) return;
    const observer = new IntersectionObserver((entries) => setInView(entries.at(-1)?.isIntersecting ?? false));
    observer.observe(element.current);
    return () => observer.disconnect();
  }, [element]);
  return inView;
}

/** How far behind a group is, and whether what it has not read is safe, at its worst range. */
function Standing({ group, topic }: { group: string; topic: string }) {
  const { t } = useI18n();
  const cell = useRef<HTMLSpanElement>(null);
  const inView = useInView(cell);
  const { data, error } = useQuery({
    queryKey: ["standing", group, topic],
    queryFn: ({ signal }) =>
      fourAtOnce(() => read("/api/v1/groups/{group}", { params: { group }, query: { topic } }, signal), signal),
    enabled: inView,
    staleTime: standingEveryMs,
    refetchInterval: inView ? standingEveryMs : false,
  });
  return (
    <span ref={cell} className="inline-flex min-w-24 items-center gap-2">
      {data ? (
        <Behind positions={data.positions} />
      ) : (
        <span className="text-muted-foreground">{error ? t("common.not_measured") : "…"}</span>
      )}
    </span>
  );
}

function Behind({ positions }: { positions: GroupPosition[] }) {
  const { t } = useI18n();
  // nothing committed is not nothing behind
  if (positions.length === 0) return <span className="text-muted-foreground">{t("group.no_position")}</span>;
  const { behind, words } = standing(positions);
  return (
    <>
      {words.length > 0 ? <StateBadge words={words} /> : null}
      <span className="font-mono text-sm tabular-nums">
        {behind === null ? t("group.behind_unknown") : t("group.behind", { count: behind })}
      </span>
    </>
  );
}

/** The records behind over every range, `~` for an estimate, and the headroom of the worst one. */
export function standing(positions: GroupPosition[]): { behind: string | null; words: string[] } {
  const records = positions.map((position) => position.behind?.records ?? null);
  const headrooms = positions.flatMap(({ headroom }) => (headroom ? [headroom.state] : []));
  const worst = worstState(headrooms.map(toState));
  const measured = records.filter((part) => part !== null);
  const behind =
    measured.length < records.length
      ? null
      : `${measured.some(({ estimate }) => estimate) ? "~" : ""}${formatInt(
          measured.reduce((sum, { count }) => sum + BigInt(count), 0n),
        )}`;
  return { behind, words: headrooms.filter((word) => toState(word) === worst).slice(0, 1) };
}

const estimated = ({ count, estimate }: { count: number | bigint; estimate: boolean }, format = formatInt) =>
  `${estimate ? "~" : ""}${format(count)}`;

const memberColumns = ({ t }: Translator): Column<GroupMember>[] => [
  { id: "member", header: t("group.member"), value: ({ member }) => member, mono: true },
  { id: "ranges", header: t("nav.ranges"), value: ({ ranges }) => ranges.join(", "), mono: true },
  {
    id: "idle",
    header: t("group.idle"),
    value: ({ idle_ms }) => idle_ms,
    cell: ({ idle_ms }) => formatDuration(idle_ms),
    numeric: true,
  },
];

const positionColumns = ({ t }: Translator): Column<GroupPosition>[] => [
  { id: "range", header: t("range.label"), value: ({ range }) => range, numeric: true },
  {
    id: "cursor",
    header: t("cursor.label"),
    value: ({ cursor }) => cursor,
    cell: ({ cursor }) =>
      cursor === null ? (
        <span className="text-muted-foreground">{t("cursor.start")}</span>
      ) : (
        <CursorChip cursor={cursor} />
      ),
  },
  {
    id: "headroom",
    header: t("group.headroom"),
    value: ({ headroom }) => headroom?.state,
    cell: ({ headroom }) =>
      known(headroom, ({ state, reason }) => (
        <span className="inline-flex items-center gap-2">
          <StateBadge words={[state]} />
          {reason ? <span className="text-xs text-muted-foreground">{t(`headroom.${reason}`)}</span> : null}
        </span>
      )),
  },
  {
    id: "records",
    header: t("group.records_behind"),
    value: ({ behind }) => behind?.records?.count,
    cell: ({ behind }) => known(behind?.records, estimated),
    numeric: true,
  },
  {
    id: "bytes",
    header: t("group.bytes_behind"),
    value: ({ behind }) => behind?.sealed_bytes.count,
    cell: ({ behind }) => known(behind?.sealed_bytes, (bytes) => estimated(bytes, formatBytes)),
    numeric: true,
  },
  {
    id: "time",
    header: t("group.time_lag"),
    value: ({ time_lag_ms }) => time_lag_ms,
    cell: ({ time_lag_ms }) => known(time_lag_ms, formatDuration),
    numeric: true,
  },
];

function GroupSheet({ group, topic, onClose }: { group: string; topic: string | undefined; onClose: () => void }) {
  const { t } = useI18n();
  const query = useRead("/api/v1/groups/{group}", {
    params: { group },
    query: { topic: topic ?? "", time_lag: "true" },
    enabled: topic !== undefined,
    every: standingEveryMs,
  });
  return (
    <DetailSheet
      title={group}
      description={topic ? t("group.on_topic", { topic }) : t("group.label")}
      onClose={onClose}
    >
      {topic === undefined ? (
        <EmptyState title={t("group.which_topic")} description={t("group.which_topic_hint")} />
      ) : (
        <Answer query={query} what={group} coverage={(data) => data}>
          {(data) => <GroupFacts data={data} />}
        </Answer>
      )}
    </DetailSheet>
  );
}

function GroupFacts({ data }: { data: GroupDetail }) {
  const { t } = useI18n();
  const me = useMe();
  const members = useColumns(memberColumns);
  const positions = useColumns(positionColumns);
  return (
    <>
      <Facts
        items={[
          { label: t("group.coordinator"), value: known(data.coordinator, String) },
          { label: t("group.generation"), value: known(data.generation, formatInt) },
          {
            label: t("group.last_commit"),
            value: known(data.last_commit_age_ms, (age) => t("common.ago", { age: formatDuration(age) })),
          },
        ]}
      />
      <SheetPart title={t("group.positions")}>
        {data.positions.length === 0 ? (
          <EmptyState title={t("group.no_position")} description={t("group.no_position_hint")} />
        ) : (
          <>
            <DataTable
              label={t("group.positions")}
              columns={positions}
              rows={data.positions}
              rowId={({ range }) => String(range)}
            />
            <p className="text-sm text-muted-foreground">{t("group.positions_note")}</p>
            {me.capabilities.includes("inspect_records") ? (
              <ul className="flex flex-wrap gap-x-4 gap-y-1 text-sm">
                {data.positions.map(({ range, cursor }) =>
                  cursor === null ? null : (
                    <li key={String(range)}>
                      <Link
                        className="font-medium underline underline-offset-4"
                        to={to("records", {}, { topic: data.topic, seek: "at_cursor", cursor })}
                      >
                        {t("group.records_from", { range: formatInt(range) })}
                      </Link>
                    </li>
                  ),
                )}
              </ul>
            ) : null}
          </>
        )}
      </SheetPart>
      <SheetPart title={t("group.members")}>
        {data.members.length === 0 ? (
          <EmptyState title={t("group.no_members")} />
        ) : (
          <DataTable label={t("group.members")} columns={members} rows={data.members} rowId={({ member }) => member} />
        )}
      </SheetPart>
    </>
  );
}
