import { useQueryClient } from "@tanstack/react-query";
import { type ReactNode, useCallback, useMemo, useState } from "react";
import { Link, useSearchParams } from "react-router";
import { type Column, ListPanel, Unknown } from "../components/malachi/data-table";
import { DetailSheet, SheetPart } from "../components/malachi/detail-sheet";
import { InertButton } from "../components/malachi/inert-button";
import { MutationDialog, type Recover } from "../components/malachi/mutation/mutation-dialog";
import { MutationTrigger } from "../components/malachi/mutation-button";
import { EmptyState } from "../components/malachi/notices";
import { Facts, MetricStrip } from "../components/malachi/panel";
import { ReplicaEnds } from "../components/malachi/replica-ends";
import { StateBadge } from "../components/malachi/state";
import { buttonVariants } from "../components/ui/button";
import type { BlockedRange, Int, Loss, SealRangePlan, Total } from "../generated/api";
import { formatInt, formatTotal } from "../lib/format";
import { type Translator, useI18n } from "../lib/i18n";
import { useMutationAccess } from "../lib/mutation-access";
import type { Change } from "../lib/mutation-flow";
import { useListing } from "../lib/queries";
import { to } from "../sections";
import { useColumns } from "./columns";

const sealPath = "/api/v1/topics/{topic}/ranges/{range}/seal";

/** A blocked range's name, `topic/range`: what its sheet's address holds and what its seal asks to be typed. */
export const rangeName = ({ topic, range }: Pick<BlockedRange, "topic" | "range">) => `${topic}/${range}`;

/** The topic and range a name holds. The range is a number, so a topic may hold `/` itself. */
export function parseRangeName(name: string): { topic: string; range: string } | null {
  const at = name.lastIndexOf("/");
  return at > 0 && /^\d+$/.test(name.slice(at + 1)) ? { topic: name.slice(0, at), range: name.slice(at + 1) } : null;
}

const lossText = (loss: Loss | null, { t }: Translator) => (loss === null ? null : t(`blocked.loss.${loss}`));
const records = (total: Total | null) => (total === null ? <Unknown /> : formatTotal(total));
const offset = (value: Int | null) => (value === null ? <Unknown /> : formatInt(value));

export const blockedColumns = (i18n: Translator): Column<BlockedRange>[] => {
  const { t } = i18n;
  return [
    { id: "range", header: t("range.label"), value: rangeName, mono: true },
    {
      id: "segment",
      header: t("segment.label"),
      value: ({ segment }) => segment,
      cell: ({ segment }) => offset(segment),
      numeric: true,
    },
    {
      id: "state",
      header: t("common.state"),
      value: ({ state }) => state,
      cell: ({ state }) => <StateBadge words={[state]} />,
      facet: true,
    },
    { id: "reason", header: t("blocked.reason"), value: ({ reason }) => t(`blocked.reason.${reason}`), facet: true },
    {
      id: "answered",
      header: t("blocked.answered"),
      value: ({ answered }) => answered,
      cell: ({ answered, needed }) => (
        <>
          {formatInt(answered)}
          <span className="text-muted-foreground">/{formatInt(needed)}</span>
        </>
      ),
      numeric: true,
    },
    {
      id: "accept_offset",
      header: t("blocked.accept_offset"),
      value: ({ accept_offset }) => accept_offset,
      cell: ({ accept_offset }) => offset(accept_offset),
      numeric: true,
    },
    {
      id: "loss",
      header: t("blocked.loss"),
      value: ({ acknowledged_loss }) => lossText(acknowledged_loss, i18n),
      cell: ({ acknowledged_loss }) => lossText(acknowledged_loss, i18n) ?? <Unknown />,
      facet: true,
    },
    {
      id: "records",
      header: t("blocked.records"),
      value: ({ records }) => records?.count ?? null,
      cell: ({ records: total }) => records(total),
      numeric: true,
    },
    {
      id: "groups_ahead",
      header: t("blocked.groups_ahead"),
      value: ({ groups_ahead }) => groups_ahead.count,
      cell: ({ groups_ahead }) => formatInt(groups_ahead.count),
      numeric: true,
    },
  ];
};

/**
 * Why a range's seal cannot be offered, or null when it can: one the cluster seals on its own, one whose nodes count as
 * alive and did not answer (the node refuses its seal until they are stopped), and one with no copy to seal at.
 */
export function unsealable(range: BlockedRange, { t }: Translator): string | null {
  if (range.state === "recovering") return t("seal.inert.recovering");
  if (range.reason === "no_answer") return t("seal.inert.no_answer");
  if (range.accept_offset === null) return t("seal.inert.no_offset");
  return null;
}

/** The seal of `range`, or why it cannot be had, for whoever may order one. */
function SealButton({ range, onSeal }: { range: BlockedRange; onSeal: (range: BlockedRange) => void }) {
  const i18n = useI18n();
  const access = useMutationAccess("admin");
  const why = unsealable(range, i18n);
  const label = i18n.t("seal.what", { what: rangeName(range) });
  if (access.kind === "allowed" && why) {
    return (
      <InertButton size="sm" variant="outline" aria-label={label} reason={why}>
        {i18n.t("seal.action")}
      </InertButton>
    );
  }
  return (
    <MutationTrigger needs="admin" variant="destructive" onStart={() => onSeal(range)}>
      {i18n.t("seal.action")}
    </MutationTrigger>
  );
}

/** The blocked ranges of every topic, and the seal of one, for the Blocked tab of Ranges. */
export function BlockedRanges() {
  const i18n = useI18n();
  const { t } = i18n;
  const [search, setSearch] = useSearchParams();
  const open = search.get("range");
  const [dialog, seal] = useSealDialog();
  const base = useColumns(blockedColumns);
  const columns = useMemo<Column<BlockedRange>[]>(
    () => [
      ...base,
      {
        id: "action",
        header: t("common.actions"),
        value: () => null,
        cell: (range) => <SealButton range={range} onSeal={seal} />,
        buttons: true,
      },
    ],
    [base, t, seal],
  );
  const query = useListing("/api/v1/ranges/blocked", "ranges", { query: { page_size: 100 }, every: 15_000 });
  const { data } = query;
  const count = (state: BlockedRange["state"]) =>
    data ? `${formatInt(data.rows.filter((range) => range.state === state).length)}${data.hasMore ? "+" : ""}` : "…";
  const chosen = data?.rows.find((range) => rangeName(range) === open);
  const close = () =>
    setSearch((current) => {
      const next = new URLSearchParams(current);
      next.delete("range");
      return next;
    });
  return (
    <>
      <MetricStrip
        items={[
          { label: t("blocked.title"), value: data ? formatTotal(data.total) : "…" },
          { label: t("blocked.metric_fenced"), value: count("fenced") },
          { label: t("blocked.metric_recovering"), value: count("recovering") },
        ]}
      />
      <ListPanel
        title={t("blocked.title")}
        query={query}
        columns={columns}
        rowId={rangeName}
        rowHref={(range) => {
          const next = new URLSearchParams(search);
          next.set("tab", "blocked");
          next.set("range", rangeName(range));
          return `${to("ranges")}?${next}`;
        }}
        isSelected={(range) => rangeName(range) === open}
        empty={<EmptyState title={t("blocked.empty")} description={t("blocked.empty_hint")} />}
      />
      {open && data ? (
        <BlockedSheet name={open} range={chosen} more={data.hasMore} onClose={close} onSeal={seal} />
      ) : null}
      {dialog}
    </>
  );
}

function BlockedSheet({
  name,
  range,
  more,
  onClose,
  onSeal,
}: {
  name: string;
  range: BlockedRange | undefined;
  /** Whether the list has pages not loaded yet, where a range not found may still be. */
  more: boolean;
  onClose: () => void;
  onSeal: (range: BlockedRange) => void;
}) {
  const i18n = useI18n();
  const { t } = i18n;
  if (!range) {
    return (
      <DetailSheet title={name} description={t("blocked.title")} onClose={onClose}>
        {more ? (
          <EmptyState title={t("blocked.not_loaded")} description={t("blocked.not_loaded_hint")} />
        ) : (
          <EmptyState title={t("blocked.gone")} description={t("blocked.gone_hint")} />
        )}
      </DetailSheet>
    );
  }
  const groups = range.groups_ahead.groups;
  return (
    <DetailSheet
      title={name}
      description={`${t("range.label")} · ${t(`blocked.reason.${range.reason}`)}`}
      onClose={onClose}
      footer={<SealButton range={range} onSeal={onSeal} />}
    >
      <Facts
        items={[
          { label: t("common.state"), value: <StateBadge words={[range.state]} /> },
          { label: t("blocked.reason"), value: t(`blocked.reason.${range.reason}`) },
          { label: t("segment.label"), value: offset(range.segment) },
          { label: t("blocked.start_offset"), value: formatInt(range.start_offset) },
          { label: t("blocked.answered"), value: `${formatInt(range.answered)}/${formatInt(range.needed)}` },
          { label: t("blocked.accept_offset"), value: offset(range.accept_offset) },
          { label: t("blocked.next_offset"), value: offset(range.next_offset) },
          { label: t("blocked.loss"), value: lossText(range.acknowledged_loss, i18n) ?? <Unknown /> },
          { label: t("blocked.records"), value: records(range.records) },
        ]}
      />
      <SheetPart title={t("blocked.replicas")}>
        <ReplicaEnds replicas={range.replicas} label={t("blocked.replicas")} />
        <p className="text-sm text-muted-foreground">{t("blocked.evidence_note")}</p>
      </SheetPart>
      {groups.length ? (
        <SheetPart title={t("blocked.groups_ahead")}>
          <ul className="grid gap-1 font-mono text-sm">
            {groups.map(({ group, offset: at }) => (
              <li key={group}>
                {group} <span className="text-muted-foreground">@ {formatInt(at)}</span>
              </li>
            ))}
            {Number(range.groups_ahead.count) > groups.length ? <li>…</li> : null}
          </ul>
        </SheetPart>
      ) : null}
      <Link
        to={to("ranges", {}, { topic: range.topic })}
        className={buttonVariants({ variant: "link", size: "sm", className: "justify-self-start px-0" })}
      >
        {t("blocked.lineage")}
      </Link>
    </DetailSheet>
  );
}

/**
 * The seal's dialog, and what opens it. It is drawn beside the list and not in the row: a refresh may take the row out
 * of the list, and what was typed would go with it.
 */
export function useSealDialog(): [ReactNode, (range: BlockedRange) => void] {
  const [sealing, setSealing] = useState<BlockedRange | null>(null);
  const act = useCallback((range: BlockedRange) => setSealing(range), []);
  const from = sealing?.accept_offset ?? null;
  if (!sealing || from === null) return [null, act];
  return [<SealDialog key={rangeName(sealing)} range={sealing} from={from} onClose={() => setSealing(null)} />, act];
}

const sameOffset = (a: Int, b: Int) => BigInt(a) === BigInt(b);

function SealDialog({ range, from, onClose }: { range: BlockedRange; from: Int; onClose: () => void }) {
  const i18n = useI18n();
  const { t, tCount } = i18n;
  const client = useQueryClient();
  const what = rangeName(range);
  const title = t("seal.what", { what });
  // The offset starts where the listing said the furthest copy ends, and changes only when the node names another.
  const [at, setAt] = useState<Int>(from);
  const lookAgain = () => {
    void client.invalidateQueries({ queryKey: ["listing", "/api/v1/ranges/blocked"] });
    onClose();
  };
  const recover: Recover = (problem) => {
    switch (problem?.type) {
      case "errors.ranges.offset_not_accepted": {
        const named = problem.accept_offset as Int | null | undefined;
        if (named === null || named === undefined || sameOffset(named, at)) return "again";
        return { label: t("seal.preview_at", { offset: formatInt(named) }), onClick: () => setAt(named) };
      }
      case "errors.ranges.not_blocked":
        return { label: t("seal.look_again"), onClick: lookAgain };
      case "errors.ranges.not_found":
      case "errors.topics.not_found":
      case "errors.topics.legal_hold":
        return "none";
      default:
        return "again";
    }
  };
  const change: Change<typeof sealPath> = {
    path: sealPath,
    params: { topic: range.topic, range: String(range.range) },
    body: { offset: at },
    label: title,
    invalidates: [
      ["listing", "/api/v1/ranges/blocked"],
      ["listing", "/api/v1/topics/{topic}/ranges"],
      ["listing", "/api/v1/topics/{topic}/segments"],
    ],
    unknown: {
      title: t("seal.unknown_title", { what }),
      hint: t("seal.unknown_hint"),
      look: { label: t("seal.unknown_look"), path: to("ranges", {}, { tab: "blocked" }) },
    },
    done: ({ result }) => ({
      title: t("seal.done", { what, offset: formatInt(result.sealed_at_offset) }),
      description:
        result.records.relation === "gte"
          ? tCount("seal.discarded_at_least", result.records.count)
          : tCount("seal.discarded", result.records.count),
      actions: [],
    }),
  };
  return (
    <MutationDialog
      open
      onOpenChange={onClose}
      title={title}
      description={t("seal.description")}
      change={change}
      recover={recover}
      summary={(plan) => <SealSummary plan={plan} />}
    />
  );
}

function SealSummary({ plan }: { plan: SealRangePlan }) {
  const i18n = useI18n();
  const { t } = i18n;
  const { segment, accept_offset, next_offset, acknowledged_loss } = plan.expected;
  return (
    <div className="grid gap-3">
      <Facts
        items={[
          { label: t("segment.label"), value: formatInt(segment) },
          { label: t("blocked.accept_offset"), value: formatInt(accept_offset) },
          { label: t("blocked.next_offset"), value: formatInt(next_offset) },
          { label: t("blocked.loss"), value: lossText(acknowledged_loss, i18n) },
        ]}
      />
      <ReplicaEnds replicas={plan.replicas} label={t("blocked.replicas")} />
    </div>
  );
}
