import { type ReactNode, useMemo } from "react";
import { type Column, Unknown } from "../components/malachi/data-table";
import { StateBadge } from "../components/malachi/state";
import { Time } from "../components/malachi/time";
import { Badge } from "../components/ui/badge";
import type { Group, Policy, PolicyValue, Range, Segment, Topic, TopicListing } from "../generated/api";
import { formatBytes, formatDuration, formatInt } from "../lib/format";
import { type Translator, useI18n } from "../lib/i18n";

/** The columns `build` gives in the reader's language, the same object until the language changes. */
export function useColumns<Row>(build: (i18n: Translator) => Column<Row>[]): Column<Row>[] {
  const i18n = useI18n();
  return useMemo(() => build(i18n), [build, i18n]);
}

const counts = (active: number | bigint, total: number | bigint) => (
  <>
    {formatInt(active)}
    <span className="text-muted-foreground">/{formatInt(total)}</span>
  </>
);

export const topicColumns = ({ t }: Translator): Column<TopicListing>[] => [
  { id: "topic", header: t("topic.label"), value: ({ name }) => name, mono: true },
  {
    id: "state",
    header: t("common.state"),
    value: ({ state }) => state,
    cell: ({ state }) => <StateBadge words={[state]} />,
    facet: true,
  },
  {
    id: "policy",
    header: t("policy.label"),
    value: ({ policy }) => policy ?? "global",
    cell: ({ policy }) =>
      policy === null ? (
        <span className="text-muted-foreground">global</span>
      ) : (
        <Badge variant="outline" className="font-mono">
          {policy}
        </Badge>
      ),
    facet: true,
  },
  {
    id: "ranges",
    header: t("topics.ranges"),
    value: ({ ranges }) => ranges.active,
    cell: ({ ranges }) => counts(ranges.active, ranges.total),
    numeric: true,
  },
  {
    id: "segments",
    header: t("topics.segments"),
    value: ({ segments }) => sealed(segments),
    cell: ({ segments }) => counts(sealed(segments), segments.total),
    numeric: true,
  },
  {
    id: "bytes",
    header: t("common.sealed_bytes"),
    value: ({ bytes }) => bytes,
    cell: ({ bytes }) => formatBytes(bytes),
    numeric: true,
  },
  { id: "groups", header: t("nav.consumers"), value: ({ groups }) => groups.length, numeric: true },
  {
    id: "violations",
    header: t("topics.violations"),
    value: ({ domain_violations }) => domain_violations,
    cell: ({ domain_violations }) =>
      domain_violations === null ? (
        <span className="font-sans text-muted-foreground">{t("common.not_measured")}</span>
      ) : (
        formatInt(domain_violations)
      ),
    numeric: true,
  },
];

export const sealed = ({ total, active }: Topic["segments"]) => Number(total) - Number(active);

export const policyColumns = ({ t }: Translator): Column<Policy>[] => [
  { id: "policy", header: t("policy.label"), value: ({ name }) => name, mono: true },
  {
    id: "fields",
    header: t("policy.sets"),
    value: ({ fields }) =>
      Object.entries(fields)
        .map(([field, value]) => `${field} = ${policyText(field, value, t("policy.off"))}`)
        .join(", "),
    cell: ({ fields }) => (
      <span className="flex flex-wrap gap-1 py-1">
        {Object.entries(fields).map(([field, value]) => (
          <Badge key={field} variant="outline" className="font-mono">
            {field} = {policyText(field, value, t("policy.off"))}
          </Badge>
        ))}
      </span>
    ),
  },
];

/** A policy's value with its unit, which its name ends in. */
export function policyText(field: string, value: PolicyValue, off: string): string {
  if (value === null) return off;
  if (Array.isArray(value)) return value.join(", ") || "[]";
  if (typeof value === "string") return value;
  if (field.endsWith("_ms")) return formatDuration(value);
  return field.endsWith("bytes") ? formatBytes(value) : formatInt(value);
}

/** The slice of the keyspace a range owns, as its bounds and as where it lies. */
function KeySlice({ range }: { range: RangeRow }) {
  const [start, end, keyspace] = [Number(range.key_start), Number(range.key_end), Number(range.keyspace)];
  return (
    <span className="flex items-center gap-3">
      <svg aria-hidden="true" width="96" height="6" className="shrink-0 rounded-full bg-muted">
        <rect
          x={(start / keyspace) * 96}
          width={Math.max(((end - start) / keyspace) * 96, 1)}
          height="6"
          className={range.state === "active" ? "fill-state-active" : "fill-state-sealed"}
        />
      </svg>
      {keyText(range)}
    </span>
  );
}

const hex = (key: number | bigint, width: number) => `0x${BigInt(key).toString(16).padStart(width, "0")}`;

export function keyText({ key_start, key_end }: Range): string {
  const last = BigInt(key_end) - 1n;
  const width = last.toString(16).length;
  return `${hex(key_start, width)} – ${hex(last, width)}`;
}

/** A range with its place among the ranges it came from. */
export type RangeRow = Range & {
  depth: number;
  place: number;
  children: Range["range"][];
  keyspace: Range["key_end"];
};

/** The ranges as a tree, parents before children. A merged range sits under the first of its parents. */
export function lineage(ranges: Range[]): RangeRow[] {
  const known = new Set(ranges.map(({ range }) => range));
  // biome-ignore lint/complexity/useMathMinMax: a bound may be a bigint, which Math.max does not take
  const keyspace = ranges.reduce<Range["key_end"]>((end, { key_end }) => (key_end > end ? key_end : end), 1);
  const childrenOf = new Map<Range["range"], Range[]>();
  for (const range of ranges) {
    for (const parent of range.parents) childrenOf.set(parent, [...(childrenOf.get(parent) ?? []), range]);
  }
  const rows: RangeRow[] = [];
  const walk = (range: Range, depth: number) => {
    const children = childrenOf.get(range.range) ?? [];
    rows.push({ ...range, depth, place: rows.length, children: children.map((child) => child.range), keyspace });
    for (const child of children) {
      if (child.parents.find((parent) => known.has(parent)) === range.range) walk(child, depth + 1);
    }
  };
  for (const range of ranges) {
    if (!range.parents.some((parent) => known.has(parent))) walk(range, 0);
  }
  return rows;
}

const ids = (ranges: Range["range"][]) => ranges.map((id) => formatInt(id)).join(", ");

export const rangeColumns = ({ t }: Translator): Column<RangeRow>[] => [
  {
    id: "range",
    header: t("range.label"),
    value: ({ place }) => place,
    cell: ({ range, depth }) => (
      <span className="inline-flex items-center gap-1.5 font-mono text-sm">
        {Array.from({ length: Math.min(depth, 12) }, (_, level) => (
          // biome-ignore lint/suspicious/noArrayIndexKey: the levels are identical and never move
          <span key={level} aria-hidden="true" className="w-3 self-stretch border-l" />
        ))}
        {formatInt(range)}
      </span>
    ),
  },
  {
    id: "state",
    header: t("common.state"),
    value: ({ state }) => state,
    cell: ({ state }) => <StateBadge words={[state]} />,
    facet: true,
  },
  {
    id: "keys",
    header: t("range.keys"),
    value: keyText,
    cell: (range) => <KeySlice range={range} />,
    mono: true,
  },
  { id: "from", header: t("range.from"), value: ({ parents }) => ids(parents) || "-", mono: true },
  { id: "into", header: t("range.into"), value: ({ children }) => ids(children) || "-", mono: true },
];

export const segmentName = ({ range, segment }: Segment) =>
  `${formatInt(range)}:${segment === null ? "?" : formatInt(segment)}`;

export const segmentColumns = ({ t }: Translator): Column<Segment>[] => [
  { id: "segment", header: t("segment.label"), value: segmentName, mono: true },
  {
    id: "health",
    header: t("common.state"),
    value: ({ health }) => health.label,
    cell: ({ health }) => <StateBadge words={health.label.split("+")} />,
    facet: true,
  },
  {
    id: "records",
    header: t("segment.records"),
    value: ({ length }) => length,
    cell: ({ state, length }) => measuredAtSeal(state, length, formatInt, t("segment.still_open")),
    numeric: true,
  },
  {
    id: "bytes",
    header: t("segment.bytes"),
    value: ({ byte_size }) => byte_size,
    cell: ({ state, byte_size }) => measuredAtSeal(state, byte_size, formatBytes, t("segment.still_open")),
    numeric: true,
  },
  { id: "format", header: t("segment.format"), value: ({ format }) => format, mono: true, facet: true },
  {
    id: "copies",
    header: t("segment.copies"),
    value: ({ copies }) => copies.filter(({ conditions }) => intact(conditions)).length,
    cell: ({ copies }) => counts(copies.filter(({ conditions }) => intact(conditions)).length, copies.length),
    numeric: true,
  },
  { id: "primary", header: t("segment.primary"), value: ({ primary }) => primary, mono: true },
  {
    id: "opened",
    header: t("segment.opened"),
    value: ({ opened_at }) => opened_at,
    ...timeCell(({ opened_at }: Segment) => opened_at),
  },
];

export const intact = (conditions: Segment["copies"][number]["conditions"]) =>
  conditions.every((condition) => condition === "active" || condition === "sealed");

/** `draw`, or what stands for a value the cluster could not tell. */
export function known<Value>(value: Value | null | undefined, draw: (value: Value) => ReactNode): ReactNode {
  return value === null || value === undefined ? <Unknown /> : draw(value);
}

/** A segment's size, which is settled when it is sealed. */
export function measuredAtSeal(
  state: Segment["state"],
  value: number | bigint | null,
  format: (value: number | bigint) => string,
  open: string,
): ReactNode {
  if (value === null && state === "active") return <span className="font-sans text-muted-foreground">{open}</span>;
  return known(value, format);
}

export function timeCell<Row>(time: (row: Row) => string | null) {
  return { cell: (row: Row) => known(time(row), (value) => <Time value={value} />) };
}

export const groupColumns = ({ t }: Translator): Column<Group>[] => [
  { id: "group", header: t("group.label"), value: ({ group }) => group, mono: true },
  { id: "topic", header: t("topic.label"), value: ({ topic }) => topic, mono: true, facet: true },
  { id: "members", header: t("group.members"), value: ({ members }) => members, numeric: true },
  { id: "ranges", header: t("group.committed"), value: ({ committed_ranges }) => committed_ranges, numeric: true },
  { id: "generation", header: t("group.generation"), value: ({ generation }) => generation, numeric: true },
];
