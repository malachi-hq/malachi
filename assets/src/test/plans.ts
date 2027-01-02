import type { Total } from "../generated/api";
import type { MutationPath, MutationPlan } from "../lib/mutations";

// What every plan carries, whatever it changes: nothing sealed, fenced or moved.
const base = {
  state_machines: [],
  changes: [],
  segments_sealed: [],
  copies_fenced: [],
  cursors_moved: [],
  topics: null,
  records: null as Total | null,
};
const auditId = "AbCdEfGhIjKlMnOpQrStUv";
const eq = (count: number | bigint): Total => ({ count, relation: "eq" });

type Plans = { [P in MutationPath]: MutationPlan<P> };
type Overrides<P extends MutationPath> = Partial<Omit<MutationPlan<P>, "plan">> & {
  plan?: Partial<MutationPlan<P>["plan"]>;
};

const defaults: Plans = {
  "/api/v1/policies/{policy}/define": {
    mutation: "policies.define",
    target: { policy: "short" },
    expected: { definition: null },
    plan: {
      ...base,
      changes: [{ object: "policy short", field: "retention_ms", from: null, to: 3_600_000 }],
      topics: { count: 1, names: ["orders"] },
      records: eq(0),
      records_kept: eq(120),
      segments_expiring: 0,
    },
    audit_id: auditId,
    sampled_at: "2026-12-29T10:00:00Z",
  },
  "/api/v1/policies/{policy}/delete": {
    mutation: "policies.delete",
    target: { policy: "short" },
    expected: { definition: { retention_ms: 3_600_000 }, bound_topics: { count: 0, digest: "d0" } },
    plan: { ...base, records: eq(0), records_kept: eq(0), segments_expiring: 0 },
    audit_id: auditId,
    sampled_at: null,
  },
  "/api/v1/topics/{topic}/policy/bind": {
    mutation: "topics.policy.bind",
    target: { topic: "orders" },
    expected: { topic: { root: "r1", policy: null }, definition: null },
    plan: {
      ...base,
      changes: [{ object: "topic orders", field: "policy", from: null, to: "short" }],
      topics: { count: 1, names: ["orders"] },
      records: eq(0),
      records_kept: eq(10),
      segments_expiring: 0,
    },
    audit_id: auditId,
    sampled_at: null,
  },
  "/api/v1/topics/{topic}/records/send": {
    mutation: "topics.records.send",
    target: { topic: "orders" },
    expected: { topic: { root: 0 } },
    plan: {
      ...base,
      topics: { count: 1, names: ["orders"] },
      records: eq(0),
      record: { range: 3, key_bytes: 7, value_bytes: 42, headers: 1, headers_bytes: 13, ttl_ms: null },
    },
    audit_id: auditId,
  },
  "/api/v1/topics/{topic}/delete": {
    mutation: "topics.delete",
    target: { topic: "orders" },
    expected: {
      root: "r1",
      ranges: 2,
      segments: 4,
      sealed: { records: 8433, bytes: 1_000_000 },
      groups: { count: 1, digest: "g" },
    },
    plan: {
      ...base,
      changes: [{ object: "topic orders", field: "state", from: "active", to: "deleted" }],
      records: eq(8433),
      ranges: { active: 1, total: 2 },
      segments: { active: 1, total: 4 },
      bytes: eq(1_000_000),
      groups: { count: 1, names: ["billing"] },
      silent_replicas: [],
      acls_kept: { count: 2 },
    },
    audit_id: auditId,
    views_refresh_ms: 60_000,
  },
  "/api/v1/flags/{flag}/enable": {
    mutation: "flags.enable",
    target: { flag: "batch_segments" },
    expected: { state: "off" },
    plan: { ...base, rollback_floor: null, warning: null },
    audit_id: auditId,
  },
  "/api/v1/flags/{flag}/pause": {
    mutation: "flags.pause",
    target: { flag: "batch_segments" },
    expected: { state: "on" },
    plan: { ...base, rollback_floor: null, warning: "New segments are written in the old format." },
    audit_id: auditId,
  },
  "/api/v1/sessions/{session}/revoke": {
    mutation: "sessions.revoke",
    target: { session: "s1" },
    expected: { session: { username: "bob", node: "a@host", created_at: "2026-12-29T09:00:00Z" } },
    plan: { ...base, connections_closed: 1 },
    audit_id: auditId,
    own_session: false,
  },
  "/api/v1/users/{username}/sessions/revoke": {
    mutation: "users.revoke_sessions",
    target: { username: "bob" },
    expected: { has_sessions: true, unreached_nodes: [] },
    plan: {
      ...base,
      connections_closed: 2,
      sessions: { count: 2, items: [] },
    },
    audit_id: auditId,
    own_session: false,
  },
  "/api/v1/topics/{topic}/ranges/{range}/seal": {
    mutation: "ranges.seal",
    target: { topic: "orders", range: 0 },
    expected: {
      root: "r1",
      segment: 7,
      accept_offset: 1450,
      next_offset: 1_099_511_629_226,
      acknowledged_loss: "none",
      replicas: [
        { node: "a@host", state: "down", end_offset: null, fenced: null },
        { node: "b@host", state: "ok", end_offset: 1450, fenced: false },
        { node: "c@host", state: "down", end_offset: null, fenced: null },
      ],
    },
    plan: {
      ...base,
      segments_sealed: [{ topic: "orders", range: 0, segment: 7, offset: 1450 }],
      topics: { count: 1, names: ["orders"] },
      records: eq(0),
      acknowledged_loss: "none",
      offsets_declared_lost: 0,
      silent_replicas: [],
      groups_ahead: { count: 0, groups: [] },
      groups_beyond: { count: 0, groups: [] },
    },
    audit_id: auditId,
    replicas: [
      { node: "a@host", state: "down", end_offset: null, fenced: null },
      { node: "b@host", state: "ok", end_offset: 1450, fenced: false },
      { node: "c@host", state: "down", end_offset: null, fenced: null },
    ],
  },
  "/api/v1/lockouts/{username}/clear": {
    mutation: "lockouts.clear",
    target: { username: "bob", ip: "10.0.0.1" },
    expected: { count: 1, digest: "l", addresses: {} },
    plan: { ...base, lockouts: { count: 1, items: [] }, attempts_reset: 5 },
    audit_id: auditId,
  },
};

/** A dry run answer for `path`, with what `overrides` changes; its `plan` member is merged, not replaced. */
export function planOf<P extends MutationPath>(path: P, overrides: Overrides<P> = {}): MutationPlan<P> {
  const plan = structuredClone(defaults[path]) as MutationPlan<P>;
  const { plan: inner, ...rest } = overrides;
  return { ...plan, ...rest, plan: { ...plan.plan, ...inner } } as MutationPlan<P>;
}

export { auditId, eq };
