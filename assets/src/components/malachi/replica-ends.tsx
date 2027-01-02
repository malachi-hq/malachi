import { useMemo } from "react";
import type { ReplicaEnd } from "../../generated/api";
import { formatInt } from "../../lib/format";
import { type Translator, useI18n } from "../../lib/i18n";
import { type Column, DataTable, Unknown } from "./data-table";
import { StateBadge } from "./state";

const columns = ({ t }: Translator): Column<ReplicaEnd>[] => [
  { id: "node", header: t("node.label"), value: ({ node }) => node, mono: true },
  {
    id: "state",
    header: t("common.state"),
    value: ({ state }) => state,
    cell: ({ state }) => <StateBadge words={[state]} />,
  },
  {
    id: "end",
    header: t("replica.end"),
    value: ({ end_offset }) => end_offset,
    cell: ({ end_offset }) => (end_offset === null ? <Unknown /> : formatInt(end_offset)),
    numeric: true,
  },
  {
    id: "fenced",
    header: t("replica.fenced"),
    value: ({ fenced }) => (fenced === null ? null : t(fenced ? "replica.fenced_yes" : "replica.fenced_no")),
    cell: ({ fenced }) =>
      fenced === null ? <Unknown /> : <span>{t(fenced ? "replica.fenced_yes" : "replica.fenced_no")}</span>,
  },
];

/**
 * Where each copy of a segment ends, as its node answered: the listing of blocked ranges and the seal's preview draw
 * the same table, so what the operator read there is what the seal shows.
 */
export function ReplicaEnds({ replicas, label }: { replicas: ReplicaEnd[]; label: string }) {
  const i18n = useI18n();
  const built = useMemo(() => columns(i18n), [i18n]);
  return <DataTable label={label} columns={built} rows={replicas} rowId={({ node }) => node} />;
}
