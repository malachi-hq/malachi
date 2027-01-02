import type { Int, Total } from "../generated/api";
import type { MutationPath, MutationPlan } from "./mutations";

/**
 * How much a change asks before it is applied, by what it can break (section 10.4 of
 * `docs/design/operator-interfaces.md`):
 *
 * - `light`: a dialog, Apply, and a few seconds to undo before it is sent;
 * - `credential`: a dialog and Apply, sent at once, since a closed tab must never leave an attacker's session alive;
 * - `consequence`: a dialog listing what it does, and a few seconds to undo; it asks for the name to be typed when
 *   it discards records, or when what it discards could not be counted (an unknown impact is never read as none);
 * - `irreversible`: an alert dialog, the name typed, and no undo;
 * - `send`: a dialog and Send, at once and with no undo, since what is stored cannot be unsent.
 */
export type Tier = "light" | "credential" | "consequence" | "irreversible" | "send";

/** One thing the change does, as the plan says it, for the dialog to put in words. */
export type Consequence =
  | { kind: "records"; total: Total }
  | { kind: "records_kept"; total: Total }
  | { kind: "segments_expiring"; count: Int }
  | { kind: "estimate_unavailable" }
  | { kind: "topics"; count: Int; names: string[] }
  | { kind: "bound_topics"; count: Int }
  | { kind: "groups"; count: Int; names: string[] }
  | { kind: "ranges"; count: Int }
  | { kind: "bytes"; total: Total }
  | { kind: "acls_kept"; count: Int }
  | { kind: "views_refresh"; ms: Int }
  | { kind: "silent_replicas"; nodes: string[] }
  | { kind: "sessions"; count: Int }
  | { kind: "connections"; count: Int }
  | { kind: "own_session" }
  | { kind: "unreached_nodes"; nodes: string[] }
  | { kind: "lockouts"; count: Int }
  | { kind: "rollback_floor"; floor: string }
  | { kind: "unknown_loss" }
  | { kind: "offsets_declared_lost"; count: Int }
  | { kind: "groups_beyond"; count: Int; names: string[] }
  | { kind: "groups_ahead"; count: Int; names: string[] }
  | { kind: "copies_fenced"; nodes: string[] }
  | { kind: "warning"; text: string };

export type Confirmation = {
  tier: Tier;
  /** The name to type before Apply is enabled, compared exactly. */
  typeName?: string;
  /** Whether the commit waits a few seconds, with Undo, before it is sent. */
  undo: boolean;
  consequences: Consequence[];
  /**
   * What the apply declares on top of the preview's body, taken from the plan only: the losses the plan showed and
   * the typed name acknowledged. The server plans again at apply and refuses a loss beyond what this declares.
   */
  accept?: Record<string, unknown>;
};

const positive = (count: Int | null | undefined) => count !== null && count !== undefined && BigInt(count) > 0n;

// An unknown count, or a floor, may be anything: it asks as much as a count above zero does.
const discards = (total: Total | null) => total === null || total.relation === "gte" || positive(total.count);

/** The confirmation `plan` (the dry run of `path`) asks for. */
export function confirmationFor(path: MutationPath, plan: MutationPlan<MutationPath>): Confirmation {
  switch (plan.mutation) {
    case "flags.pause":
      return light(warning(plan.plan.warning));

    case "lockouts.clear":
      return light([{ kind: "lockouts", count: plan.plan.lockouts.count }]);

    case "flags.enable": {
      const floor = plan.plan.rollback_floor;
      const consequences: Consequence[] = [
        ...(floor ? [{ kind: "rollback_floor", floor } as const] : []),
        ...warning(plan.plan.warning),
      ];
      return floor
        ? { tier: "irreversible", typeName: plan.target.flag, undo: false, consequences }
        : light(consequences);
    }

    case "sessions.revoke":
      return credential([
        { kind: "connections", count: plan.plan.connections_closed },
        ...(plan.own_session ? [{ kind: "own_session" } as const] : []),
      ]);

    case "users.revoke_sessions":
      return credential([
        { kind: "sessions", count: plan.plan.sessions.count },
        { kind: "connections", count: plan.plan.connections_closed },
        ...(plan.own_session ? [{ kind: "own_session" } as const] : []),
        ...unreached(plan.expected.unreached_nodes),
      ]);

    case "policies.define":
    case "topics.policy.bind":
      return retention(plan.plan, plan.mutation === "policies.define" ? plan.target.policy : plan.target.topic);

    case "policies.delete": {
      const bound = plan.expected.bound_topics.count;
      const result = retention(plan.plan, plan.target.policy);
      if (!positive(bound)) return result;
      return {
        ...result,
        tier: "consequence",
        typeName: plan.target.policy,
        consequences: [{ kind: "bound_topics", count: bound }, ...result.consequences],
      };
    }

    case "topics.records.send":
      return { tier: "send", undo: false, consequences: [] };

    case "topics.delete": {
      const { records, ranges, bytes, groups, acls_kept, silent_replicas } = plan.plan;
      return {
        tier: "irreversible",
        typeName: plan.target.topic,
        undo: false,
        consequences: [
          records === null ? { kind: "estimate_unavailable" } : { kind: "records", total: records },
          { kind: "bytes", total: bytes },
          { kind: "ranges", count: ranges.total },
          ...(positive(groups.count) ? [{ kind: "groups", count: groups.count, names: groups.names } as const] : []),
          ...(acls_kept && positive(acls_kept.count) ? [{ kind: "acls_kept", count: acls_kept.count } as const] : []),
          ...(silent_replicas.length ? [{ kind: "silent_replicas", nodes: silent_replicas } as const] : []),
          { kind: "views_refresh", ms: plan.views_refresh_ms },
        ],
      };
    }

    case "ranges.seal": {
      const { records, acknowledged_loss, offsets_declared_lost, groups_beyond, groups_ahead } = plan.plan;
      const { copies_fenced, silent_replicas } = plan.plan;
      const beyond = groups_beyond.groups.map(({ group }) => group);
      const unknownLoss = acknowledged_loss === "unknown";
      return {
        tier: "irreversible",
        typeName: `${plan.target.topic}/${plan.target.range}`,
        undo: false,
        consequences: [
          records === null ? { kind: "estimate_unavailable" } : { kind: "records", total: records },
          ...(unknownLoss ? [{ kind: "unknown_loss" } as const] : []),
          ...(positive(offsets_declared_lost)
            ? [{ kind: "offsets_declared_lost", count: offsets_declared_lost } as const]
            : []),
          ...(positive(groups_beyond.count)
            ? [{ kind: "groups_beyond", count: groups_beyond.count, names: beyond } as const]
            : []),
          ...(positive(groups_ahead.count)
            ? [
                {
                  kind: "groups_ahead",
                  count: groups_ahead.count,
                  names: groups_ahead.groups.map(({ group }) => group),
                } as const,
              ]
            : []),
          ...(copies_fenced.length ? [{ kind: "copies_fenced", nodes: copies_fenced } as const] : []),
          ...(silent_replicas.length ? [{ kind: "silent_replicas", nodes: silent_replicas } as const] : []),
        ],
        ...(unknownLoss || beyond.length
          ? {
              accept: {
                ...(unknownLoss ? { accept_unknown_loss: true } : {}),
                ...(beyond.length ? { accept_groups_beyond: beyond } : {}),
              },
            }
          : {}),
      };
    }

    default:
      throw new Error(`no confirmation for ${path}`);
  }
}

const light = (consequences: Consequence[]): Confirmation => ({ tier: "light", undo: true, consequences });
const credential = (consequences: Consequence[]): Confirmation => ({ tier: "credential", undo: false, consequences });
const warning = (text: string | null): Consequence[] => (text ? [{ kind: "warning", text }] : []);
const unreached = (nodes: string[]): Consequence[] => (nodes.length ? [{ kind: "unreached_nodes", nodes }] : []);

type RetentionPlan = {
  topics: { count: Int; names: string[] } | null;
  records: Total | null;
  records_kept: Total | null;
  segments_expiring: Int | null;
  estimate?: "unavailable";
};

// A policy change: what it makes expire, from the plan only. Records it discards, or ones it cannot count, ask for
// the name.
function retention(plan: RetentionPlan, name: string): Confirmation {
  const unavailable = plan.estimate === "unavailable";
  const consequences: Consequence[] = [
    ...(plan.topics && positive(plan.topics.count)
      ? [{ kind: "topics", count: plan.topics.count, names: plan.topics.names } as const]
      : []),
    ...(unavailable
      ? [{ kind: "estimate_unavailable" } as const]
      : [
          ...(plan.records ? [{ kind: "records", total: plan.records } as const] : []),
          ...(plan.segments_expiring !== null
            ? [{ kind: "segments_expiring", count: plan.segments_expiring } as const]
            : []),
          ...(plan.records_kept ? [{ kind: "records_kept", total: plan.records_kept } as const] : []),
        ]),
  ];
  const escalates = unavailable || discards(plan.records) || positive(plan.segments_expiring);
  return { tier: "consequence", undo: true, consequences, ...(escalates ? { typeName: name } : {}) };
}
