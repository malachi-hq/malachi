import type { Consequence } from "../../../lib/confirmation";
import { formatBytes, formatDuration, formatInt, formatTotal } from "../../../lib/format";
import { type Translator, useI18n } from "../../../lib/i18n";

const named = (names: string[], count: number | bigint) =>
  names.length < Number(count) ? `${names.slice(0, 5).join(", ")}, …` : names.slice(0, 5).join(", ");

/** One consequence in words. A floor is said as "at least", an unknown count as unknown, never as zero. */
export function consequenceText(item: Consequence, { t, tCount }: Translator): string {
  switch (item.kind) {
    case "records":
      return item.total.relation === "gte"
        ? t("confirm.records_at_least", { count: formatInt(item.total.count) })
        : tCount("confirm.records", item.total.count);
    case "records_kept":
      return t("confirm.records_kept", { count: formatTotal(item.total) });
    case "segments_expiring":
      return tCount("confirm.segments_expiring", item.count);
    case "estimate_unavailable":
      return t("confirm.estimate_unavailable");
    case "topics":
      return tCount("confirm.topics", item.count, { names: named(item.names, item.count) });
    case "bound_topics":
      return tCount("confirm.bound_topics", item.count);
    case "groups":
      return tCount("confirm.groups", item.count, { names: named(item.names, item.count) });
    case "ranges":
      return tCount("confirm.ranges", item.count);
    case "bytes":
      return t("confirm.bytes", {
        bytes: item.total.relation === "gte" ? `${formatBytes(item.total.count)}+` : formatBytes(item.total.count),
      });
    case "acls_kept":
      return tCount("confirm.acls_kept", item.count);
    case "views_refresh":
      return t("confirm.views_refresh", { duration: formatDuration(item.ms) });
    case "silent_replicas":
      return t("confirm.silent_replicas", { nodes: item.nodes.join(", ") });
    case "sessions":
      return tCount("confirm.sessions", item.count);
    case "connections":
      return tCount("confirm.connections", item.count);
    case "own_session":
      return t("confirm.own_session");
    case "unreached_nodes":
      return t("confirm.unreached_nodes", { nodes: item.nodes.join(", ") });
    case "lockouts":
      return tCount("confirm.lockouts", item.count);
    case "rollback_floor":
      return t("confirm.rollback_floor", { floor: item.floor });
    case "unknown_loss":
      return t("confirm.unknown_loss");
    case "offsets_declared_lost":
      return tCount("confirm.offsets_declared_lost", item.count);
    case "groups_beyond":
      return tCount("confirm.groups_beyond", item.count, { names: named(item.names, item.count) });
    case "groups_ahead":
      return tCount("confirm.groups_ahead", item.count, { names: named(item.names, item.count) });
    case "copies_fenced":
      return t("confirm.copies_fenced", { nodes: item.nodes.join(", ") });
    case "warning":
      return item.text;
  }
}

/** What the change does beyond the fields it sets, from the plan. */
export function ConsequenceList({ items }: { items: Consequence[] }) {
  const i18n = useI18n();
  if (!items.length) return null;
  return (
    <section aria-label={i18n.t("confirm.consequences")}>
      <ul className="grid list-disc gap-1 pl-5 text-sm">
        {items.map((item) => (
          <li key={consequenceText(item, i18n)}>{consequenceText(item, i18n)}</li>
        ))}
      </ul>
    </section>
  );
}
