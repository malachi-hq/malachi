import { useSearchParams } from "react-router";
import { Answer } from "../components/malachi/answer";
import { type Column, ListPanel } from "../components/malachi/data-table";
import { DetailSheet } from "../components/malachi/detail-sheet";
import { MutationButton } from "../components/malachi/mutation-button";
import { EmptyState } from "../components/malachi/notices";
import { Page } from "../components/malachi/page";
import { Facts, MetricStrip, Panel } from "../components/malachi/panel";
import { StateBadge } from "../components/malachi/state";
import { Time } from "../components/malachi/time";
import { UrlTabs } from "../components/malachi/url-tabs";
import type {
  Cluster,
  ClusterNode,
  Flag,
  Flags,
  FormatMarker,
  MachineVersion,
  ProducerStream,
  Vnode,
} from "../generated/api";
import { formatBytes, formatDuration, formatInt, formatTotal } from "../lib/format";
import { type Translator, useI18n } from "../lib/i18n";
import { useListing, useRead, useRows } from "../lib/queries";
import { known, timeCell, useColumns } from "./columns";

const everyMs = 10_000;
const useCluster = () => useRead("/api/v1/cluster", { every: everyMs });

export function ClusterScreen() {
  const { t } = useI18n();
  return (
    <Page title={t("nav.cluster")}>
      <UrlTabs
        label={t("nav.cluster")}
        tabs={[
          { id: "nodes", label: t("cluster.nodes"), content: <Nodes /> },
          { id: "machines", label: t("cluster.machines"), content: <Machines /> },
          { id: "compatibility", label: t("cluster.compatibility"), content: <Compatibility /> },
          { id: "ring", label: t("cluster.ring"), content: <Ring /> },
          { id: "producers", label: t("cluster.producers"), content: <Producers /> },
        ]}
      />
    </Page>
  );
}

const nodesOf = ({ nodes }: Cluster) => nodes;

/** The marker a node's data directory carries, in one line. */
export function formatText({ state, format, written_by }: FormatMarker): string {
  if (state !== "present") return state;
  return [format === undefined ? null : `v${format}`, written_by].filter(Boolean).join(" · ");
}

const nodeColumns = ({ t }: Translator): Column<ClusterNode>[] => [
  { id: "node", header: t("node.label"), value: ({ name }) => name, mono: true },
  {
    id: "status",
    header: t("common.state"),
    value: ({ status }) => status,
    cell: ({ status, unanswered }) => (
      <span className="inline-flex items-center gap-2">
        <StateBadge words={[status]} />
        {unanswered ? <span className="text-xs text-muted-foreground">{t("node.unanswered")}</span> : null}
      </span>
    ),
    facet: true,
  },
  { id: "release", header: t("node.release"), value: ({ version }) => version, mono: true, facet: true },
  {
    id: "uptime",
    header: t("node.uptime"),
    value: ({ uptime_seconds }) => uptime_seconds,
    cell: ({ uptime_seconds }) => known(uptime_seconds, (seconds) => formatDuration(Number(seconds) * 1000)),
    numeric: true,
  },
  {
    id: "attributes",
    header: t("node.attributes"),
    value: ({ attributes }) =>
      Object.entries(attributes)
        .map(([name, value]) => `${name}=${value}`)
        .join(" "),
    mono: true,
  },
  { id: "address", header: t("node.address"), value: ({ advertised }) => advertised, mono: true },
  {
    id: "format",
    header: t("node.format"),
    value: ({ format }) => format && formatText(format),
    mono: true,
  },
];

function Nodes() {
  const { t } = useI18n();
  const query = useCluster();
  const columns = useColumns(nodeColumns);
  const nodes = query.data?.nodes;
  const releases = nodes && new Set(nodes.flatMap(({ version }) => version ?? [])).size;
  return (
    <>
      <MetricStrip
        items={[
          {
            label: t("overview.nodes_alive"),
            value: nodes ? formatInt(nodes.filter(({ status }) => status === "alive").length) : "…",
            of: nodes && formatInt(nodes.length),
          },
          {
            label: t("cluster.releases"),
            value: releases === undefined ? "…" : formatInt(releases),
            verdict: releases !== undefined && releases > 1 ? t("cluster.mixed_releases") : undefined,
            verdictState: "fenced",
          },
          {
            label: t("cluster.control_plane"),
            value: query.data ? t(`cluster.control_plane_${query.data.control_plane}`) : "…",
          },
        ]}
      />
      <ListPanel
        title={t("cluster.nodes")}
        query={useRows(query, nodesOf)}
        columns={columns}
        rowId={({ name }) => name}
        empty={<EmptyState title={t("cluster.no_nodes")} />}
      />
    </>
  );
}

export type MachineRow = MachineVersion & { copies: number; nodes: string[] };

/** The state machines at one version, together: an upgrade that stops shows as two rows where there was one. */
export function machinesOf({ nodes }: Cluster): MachineRow[] {
  const rows = new Map<string, MachineRow>();
  for (const { name, machine_versions } of nodes) {
    for (const version of machine_versions ?? []) {
      const id = [version.machine, version.effective, version.supported, version.stuck].join("\n");
      const row = rows.get(id) ?? { ...version, copies: 0, nodes: [] };
      rows.set(id, { ...row, copies: row.copies + 1, nodes: [...new Set([...row.nodes, name])] });
    }
  }
  return [...rows.values()];
}

const machineColumns = ({ t }: Translator): Column<MachineRow>[] => [
  { id: "machine", header: t("machine.label"), value: ({ machine }) => machine, mono: true, facet: true },
  { id: "effective", header: t("machine.effective"), value: ({ effective }) => effective, numeric: true },
  { id: "supported", header: t("machine.supported"), value: ({ supported }) => supported, numeric: true },
  {
    id: "state",
    header: t("common.state"),
    value: ({ stuck, effective, supported }) => machineState({ stuck, effective, supported }),
    cell: (row) => <StateBadge words={[machineState(row)]} />,
    facet: true,
  },
  { id: "copies", header: t("machine.copies"), value: ({ copies }) => copies, numeric: true },
  { id: "nodes", header: t("cluster.nodes"), value: ({ nodes }) => nodes.join(" "), mono: true },
];

function machineState({ stuck, effective, supported }: Pick<MachineVersion, "stuck" | "effective" | "supported">) {
  if (stuck) return "stuck";
  return effective < supported ? "behind" : "current";
}

function Machines() {
  const { t } = useI18n();
  return (
    <ListPanel
      title={t("cluster.machines")}
      query={useRows(useCluster(), machinesOf)}
      columns={useColumns(machineColumns)}
      rowId={(row) => [row.machine, row.effective, row.supported, row.stuck].join(" ")}
      empty={<EmptyState title={t("cluster.no_machines")} />}
    />
  );
}

const flagsOf = ({ flags }: Flags) => flags;
const flagsKey = ["read", "/api/v1/flags"];

const flagColumns = ({ t }: Translator): Column<Flag>[] => [
  { id: "flag", header: t("flag.label"), value: ({ name }) => name, mono: true },
  {
    id: "state",
    header: t("common.state"),
    value: ({ state }) => state,
    cell: ({ state }) => <StateBadge words={[state]} />,
    facet: true,
  },
  { id: "adopted", header: t("flag.adopted"), value: ({ adopted_nodes }) => adopted_nodes.length, numeric: true },
  {
    id: "unsupported",
    header: t("flag.unsupported"),
    value: ({ unsupported_nodes }) => unsupported_nodes && (unsupported_nodes.join(" ") || "-"),
    mono: true,
  },
  { id: "floor", header: t("flag.floor"), value: ({ accept_floor }) => accept_floor ?? "-", mono: true },
  {
    id: "actions",
    header: t("common.actions"),
    value: () => null,
    buttons: true,
    cell: ({ name, state, pausable, accept_floor }) =>
      state !== "on" ? (
        <MutationButton
          size="xs"
          needs="admin"
          title={t("flag.enable_what", { flag: name })}
          change={{
            path: "/api/v1/flags/{flag}/enable",
            params: { flag: name },
            // The floor it needs is accepted here, where the dialog says what it means, never left to a default.
            body: accept_floor ? { accept_floor } : {},
            label: t("flag.enable_what", { flag: name }),
            invalidates: [flagsKey],
          }}
        >
          {t("flag.enable")}
        </MutationButton>
      ) : pausable ? (
        <MutationButton
          size="xs"
          needs="admin"
          title={t("flag.pause_what", { flag: name })}
          change={{
            path: "/api/v1/flags/{flag}/pause",
            params: { flag: name },
            body: {},
            label: t("flag.pause_what", { flag: name }),
            invalidates: [flagsKey],
          }}
        >
          {t("flag.pause")}
        </MutationButton>
      ) : null,
  },
];

function Compatibility() {
  const { t } = useI18n();
  const query = useRead("/api/v1/flags", { every: everyMs });
  const { data } = query;
  const segments = (format: "record" | "batch") => {
    const counts = data?.segments?.[format];
    if (!data) return "…";
    return counts ? formatInt(BigInt(counts.active) + BigInt(counts.sealed)) : null;
  };
  return (
    <>
      <MetricStrip
        items={[
          { label: t("cluster.rollback_floor"), value: data ? data.rollback_floor : "…" },
          { label: t("cluster.batch_segments"), value: segments("batch") },
          { label: t("cluster.record_segments"), value: segments("record") },
        ]}
      />
      <ListPanel
        title={t("cluster.flags")}
        query={useRows(query, flagsOf)}
        columns={useColumns(flagColumns)}
        rowId={({ name }) => name}
        footer={<span className="font-sans">{t("cluster.floor_note")}</span>}
        empty={<EmptyState title={t("cluster.no_flags")} />}
      />
    </>
  );
}

const vnodeColumns = ({ t }: Translator): Column<Vnode>[] => [
  { id: "vnode", header: t("ring.vnode"), value: ({ vnode }) => vnode, mono: true },
  { id: "token", header: t("ring.token"), value: ({ token }) => token, numeric: true },
  { id: "nodes", header: t("ring.formed_on"), value: ({ seed_nodes }) => seed_nodes.join(" "), mono: true },
  {
    id: "state",
    header: t("common.state"),
    value: ({ formed }) => (formed ? "formed" : "unconfirmed"),
    cell: ({ formed }) => <StateBadge words={[formed ? "formed" : "unconfirmed"]} />,
    facet: true,
  },
];

function Ring() {
  const { t } = useI18n();
  const cluster = useCluster();
  const vnodes = useListing("/api/v1/ring/vnodes", "vnodes", { query: { page_size: 1000 }, every: 30_000 });
  const none = <span className="font-sans">{t("ring.unsharded")}</span>;
  return (
    <>
      <div className="grid items-start gap-4 lg:grid-cols-2">
        <Panel title={t("cluster.ring")}>
          <Answer query={cluster} what={t("cluster.ring")}>
            {({ ring }) =>
              ring === null ? (
                none
              ) : (
                <Facts
                  items={[
                    { label: t("ring.sample"), value: <StateBadge words={[ring.state]} /> },
                    { label: t("ring.version"), value: known(ring.version, formatInt) },
                    { label: t("ring.fence"), value: known(ring.fence, formatInt) },
                    { label: t("ring.vnodes"), value: known(ring.vnodes, formatInt) },
                    { label: t("ring.pending"), value: ring.pending ? ring.pending.vnode : t("ring.nothing_pending") },
                  ]}
                />
              )
            }
          </Answer>
        </Panel>
        <Panel title={t("cluster.lease")}>
          <Answer query={cluster} what={t("cluster.lease")}>
            {({ lease }) =>
              lease === null ? (
                none
              ) : (
                <Facts
                  items={[
                    { label: t("ring.sample"), value: <StateBadge words={[lease.state]} /> },
                    { label: t("lease.holder"), value: known(lease.holder, String) },
                    { label: t("ring.fence"), value: known(lease.fence, formatInt) },
                    { label: t("lease.renewal"), value: known(lease.renew_at, (at) => <Time value={at} />) },
                    { label: t("lease.duration"), value: known(lease.duration_ms, formatDuration) },
                  ]}
                />
              )
            }
          </Answer>
        </Panel>
      </div>
      <ListPanel
        title={t("ring.vnodes")}
        query={vnodes}
        columns={useColumns(vnodeColumns)}
        rowId={({ vnode }) => vnode}
        empty={<EmptyState title={t("ring.no_vnodes")} description={t("ring.unsharded")} />}
      />
    </>
  );
}

const streamName = ({ node, stream_id }: ProducerStream) => `${node}/${formatInt(stream_id)}`;

const producerColumns = ({ t }: Translator): Column<ProducerStream>[] => [
  { id: "stream", header: t("producer.stream"), value: streamName, mono: true },
  { id: "label", header: t("producer.name"), value: ({ label }) => label ?? "-", mono: true },
  { id: "topic", header: t("topic.label"), value: ({ topic }) => topic, mono: true, facet: true },
  { id: "range", header: t("range.label"), value: ({ range }) => range, numeric: true },
  { id: "client", header: t("producer.client"), value: ({ client_ip }) => client_ip, mono: true },
  {
    id: "in_flight",
    header: t("producer.in_flight"),
    value: ({ in_flight }) => in_flight.appends,
    cell: ({ in_flight, window }) => `${formatInt(in_flight.appends)}/${formatInt(window.appends)}`,
    numeric: true,
  },
  {
    id: "opened",
    header: t("producer.opened"),
    value: ({ opened_at }) => opened_at,
    ...timeCell(({ opened_at }: ProducerStream) => opened_at),
  },
];

function Producers() {
  const { t } = useI18n();
  const [search, setSearch] = useSearchParams();
  const open = search.get("stream");
  const query = useListing("/api/v1/producers", "streams", { query: { page_size: 1000 }, every: everyMs });
  const { data } = query;
  const chosen = data?.rows.find((stream) => streamName(stream) === open);
  const withStream = (stream: string | null) => {
    const next = new URLSearchParams(search);
    next.delete("stream");
    if (stream) next.set("stream", stream);
    return `?${next}`;
  };
  return (
    <>
      <MetricStrip
        items={[
          { label: t("producer.open_streams"), value: data ? formatTotal(data.total) : "…" },
          {
            label: t("producer.clients"),
            value: data ? formatInt(new Set(data.rows.map(({ client_ip }) => client_ip)).size) : "…",
          },
        ]}
      />
      <ListPanel
        title={t("cluster.producers")}
        query={query}
        columns={useColumns(producerColumns)}
        rowId={streamName}
        rowHref={(stream) => withStream(streamName(stream))}
        isSelected={(stream) => streamName(stream) === open}
        empty={<EmptyState title={t("producer.none")} description={t("producer.none_hint")} />}
      />
      {open && data ? (
        <DetailSheet title={open} description={t("producer.stream")} onClose={() => setSearch(withStream(null))}>
          {chosen ? (
            <StreamFacts stream={chosen} />
          ) : (
            <EmptyState title={t("producer.gone")} description={t("producer.gone_hint")} />
          )}
        </DetailSheet>
      ) : null}
    </>
  );
}

function StreamFacts({ stream }: { stream: ProducerStream }) {
  const { t } = useI18n();
  const budget = ({ appends, bytes }: ProducerStream["window"]) =>
    t("producer.budget", { appends: formatInt(appends), bytes: formatBytes(bytes) });
  return (
    <Facts
      items={[
        { label: t("producer.name"), value: stream.label ?? "-" },
        { label: t("topic.label"), value: stream.topic },
        { label: t("range.label"), value: formatInt(stream.range) },
        { label: t("node.label"), value: stream.node },
        { label: t("segment.primary"), value: known(stream.primary, String) },
        { label: t("producer.client"), value: stream.client_ip },
        { label: t("producer.window"), value: budget(stream.window) },
        { label: t("producer.in_flight"), value: budget(stream.in_flight) },
        { label: t("producer.next"), value: formatInt(stream.next_sequence) },
        {
          label: t("producer.acked"),
          value: stream.acked_sequence === null ? t("producer.none_acked") : formatInt(stream.acked_sequence),
        },
        { label: t("producer.opened"), value: <Time value={stream.opened_at} /> },
      ]}
    />
  );
}
