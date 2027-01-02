import { QueryClient } from "@tanstack/react-query";
import { parse as lossless } from "lossless-json";
import { HttpResponse, http } from "msw";
import { afterEach, describe, expect, test, vi } from "vitest";
import document from "../../../docs/api/openapi.json?raw";
import { consequenceText } from "../components/malachi/mutation/consequence-list";
import { pathLabel } from "../components/malachi/mutation/notices";
import type { ClusterNode, PolicyField } from "../generated/api";
import { draftFields, fieldValue, policyVersion } from "../screens/policy-forms";
import { account, answers, example, server } from "../test/api";
import { auditId, eq, planOf } from "../test/plans";
import { endSession, NotSentError, startSession } from "./api";
import { type Consequence, confirmationFor } from "./confirmation";
import { translator } from "./i18n";
import { parseJson } from "./json";
import { mutationAccess } from "./mutation-access";
import { type Change, commit } from "./mutation-flow";
import { apply, applyBody, dryRun, mutationUrl } from "./mutations";
import { defer, dropAll, pendingCount, undo } from "./pending";

const i18n = translator("en_US");
const json = (body: unknown, status = 200) =>
  new HttpResponse(typeof body === "string" ? body : JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });

afterEach(() => {
  dropAll("left");
  vi.useRealTimers();
});

describe("the confirmation a plan asks for", () => {
  test("a pause or a lift of a lockout is light, with an undo window", () => {
    const pause = confirmationFor("/api/v1/flags/{flag}/pause", planOf("/api/v1/flags/{flag}/pause"));
    expect(pause).toMatchObject({ tier: "light", undo: true });
    expect(pause.typeName).toBeUndefined();
    expect(pause.consequences).toEqual([{ kind: "warning", text: "New segments are written in the old format." }]);

    const clear = confirmationFor("/api/v1/lockouts/{username}/clear", planOf("/api/v1/lockouts/{username}/clear"));
    expect(clear).toMatchObject({ tier: "light", undo: true, consequences: [{ kind: "lockouts", count: 1 }] });
  });

  test("enabling a flag is light with no floor and irreversible with one, asking for its name", () => {
    const path = "/api/v1/flags/{flag}/enable";
    expect(confirmationFor(path, planOf(path))).toMatchObject({ tier: "light", undo: true, consequences: [] });
    const floored = confirmationFor(path, planOf(path, { plan: { rollback_floor: "0.30.0", warning: "Read it." } }));
    expect(floored).toEqual({
      tier: "irreversible",
      typeName: "batch_segments",
      undo: false,
      consequences: [
        { kind: "rollback_floor", floor: "0.30.0" },
        { kind: "warning", text: "Read it." },
      ],
    });
  });

  test("a session revoke is applied at once, and says when it is the reader's own", () => {
    const path = "/api/v1/sessions/{session}/revoke";
    expect(confirmationFor(path, planOf(path))).toEqual({
      tier: "credential",
      undo: false,
      consequences: [{ kind: "connections", count: 1 }],
    });
    expect(confirmationFor(path, planOf(path, { own_session: true })).consequences).toContainEqual({
      kind: "own_session",
    });
  });

  test("revoking every session of a user names the nodes that did not answer", () => {
    const path = "/api/v1/users/{username}/sessions/revoke";
    const plan = planOf(path, { own_session: true, expected: { has_sessions: true, unreached_nodes: ["b@host"] } });
    expect(confirmationFor(path, plan)).toEqual({
      tier: "credential",
      undo: false,
      consequences: [
        { kind: "sessions", count: 2 },
        { kind: "connections", count: 2 },
        { kind: "own_session" },
        { kind: "unreached_nodes", nodes: ["b@host"] },
      ],
    });
  });

  test("a policy change that discards nothing asks for no name", () => {
    const path = "/api/v1/policies/{policy}/define";
    const confirmation = confirmationFor(path, planOf(path));
    expect(confirmation).toMatchObject({ tier: "consequence", undo: true });
    expect(confirmation.typeName).toBeUndefined();
    expect(confirmation.consequences).toEqual([
      { kind: "topics", count: 1, names: ["orders"] },
      { kind: "records", total: eq(0) },
      { kind: "segments_expiring", count: 0 },
      { kind: "records_kept", total: eq(120) },
    ]);
  });

  const escalations = [
    ["records to discard", { records: eq(3) }],
    ["a floor of records", { records: { count: 0, relation: "gte" } }],
    ["records it could not count", { records: null }],
    ["segments expiring", { segments_expiring: 1 }],
    ["an estimate unavailable", { estimate: "unavailable", records: null, segments_expiring: null }],
  ] as const;
  for (const [what, plan] of escalations) {
    test(`a policy change with ${what} asks for the name`, () => {
      for (const path of ["/api/v1/policies/{policy}/define", "/api/v1/topics/{topic}/policy/bind"] as const) {
        const confirmation = confirmationFor(path, planOf(path, { plan }));
        expect(confirmation.typeName).toBe(path.includes("bind") ? "orders" : "short");
        expect(confirmation.undo).toBe(true);
      }
    });
  }

  test("an unavailable estimate is said as such, never as zero", () => {
    const path = "/api/v1/policies/{policy}/define";
    const plan = planOf(path, { plan: { estimate: "unavailable", records: null, segments_expiring: null } });
    const { consequences } = confirmationFor(path, plan);
    expect(consequences).toContainEqual({ kind: "estimate_unavailable" });
    expect(consequences.some(({ kind }) => kind === "records")).toBe(false);
  });

  test("a count above 2^53 reaches the ladder exact, and escalates it", () => {
    const path = "/api/v1/policies/{policy}/define";
    const big = 2n ** 60n;
    const confirmation = confirmationFor(path, planOf(path, { plan: { records: eq(big) } }));
    expect(confirmation.consequences).toContainEqual({ kind: "records", total: eq(big) });
    expect(confirmation.typeName).toBe("short");
  });

  test("deleting a policy topics are bound to asks for its name", () => {
    const path = "/api/v1/policies/{policy}/delete";
    expect(confirmationFor(path, planOf(path)).typeName).toBeUndefined();
    const bound = planOf(path, {
      expected: { definition: null, bound_topics: { count: 3, digest: "d" } },
    });
    const confirmation = confirmationFor(path, bound);
    expect(confirmation).toMatchObject({ tier: "consequence", typeName: "short", undo: true });
    expect(confirmation.consequences[0]).toEqual({ kind: "bound_topics", count: 3 });
  });

  test("deleting a topic is irreversible, and lists what goes with it", () => {
    const path = "/api/v1/topics/{topic}/delete";
    expect(confirmationFor(path, planOf(path))).toEqual({
      tier: "irreversible",
      typeName: "orders",
      undo: false,
      consequences: [
        { kind: "records", total: eq(8433) },
        { kind: "bytes", total: eq(1_000_000) },
        { kind: "ranges", count: 2 },
        { kind: "groups", count: 1, names: ["billing"] },
        { kind: "acls_kept", count: 2 },
        { kind: "views_refresh", ms: 60_000 },
      ],
    });
    const unknown = planOf(path, {
      plan: { records: null, groups: { count: 0, names: [] }, acls_kept: null, silent_replicas: ["b@host"] },
    });
    expect(confirmationFor(path, unknown).consequences).toEqual([
      { kind: "estimate_unavailable" },
      { kind: "bytes", total: eq(1_000_000) },
      { kind: "ranges", count: 2 },
      { kind: "silent_replicas", nodes: ["b@host"] },
      { kind: "views_refresh", ms: 60_000 },
    ]);
  });

  test("a mutation it has no rung for is refused rather than guessed", () => {
    const other = { mutation: "ranges.merge" } as never;
    expect(() => confirmationFor("/api/v1/topics/{topic}/ranges/{range}/merge" as never, other)).toThrow(
      /no confirmation for \/api\/v1\/topics\/\{topic\}\/ranges\/\{range\}\/merge/,
    );
  });

  describe("a seal", () => {
    const path = "/api/v1/topics/{topic}/ranges/{range}/seal";

    test("is irreversible, asks for topic/range, and declares nothing when it loses nothing", () => {
      expect(confirmationFor(path, planOf(path))).toEqual({
        tier: "irreversible",
        typeName: "orders/0",
        undo: false,
        consequences: [{ kind: "records", total: eq(0) }],
      });
    });

    test("an unknown loss is said, counted as a floor, and declared at apply", () => {
      const plan = planOf(path, { plan: { acknowledged_loss: "unknown", records: { count: 12, relation: "gte" } } });
      const confirmation = confirmationFor(path, plan);
      expect(confirmation.consequences).toEqual([
        { kind: "records", total: { count: 12, relation: "gte" } },
        { kind: "unknown_loss" },
      ]);
      expect(confirmation.accept).toEqual({ accept_unknown_loss: true });
      expect(consequenceText({ kind: "records", total: { count: 12, relation: "gte" } }, i18n)).toBe(
        "Discards at least 12 records",
      );
    });

    test("a count it could not take is never read as none", () => {
      const confirmation = confirmationFor(path, planOf(path, { plan: { records: null } }));
      expect(confirmation.consequences[0]).toEqual({ kind: "estimate_unavailable" });
    });

    test("every group past the seal is named, and accepted by name, the others only said", () => {
      const beyond = [
        { group: "audit", offset: 2n ** 60n },
        { group: "replay", offset: 2n ** 61n },
      ];
      const ahead = { count: 7, groups: [{ group: "billing", offset: 1462 }] };
      const plan = planOf(path, {
        plan: { groups_beyond: { count: 2, groups: beyond }, groups_ahead: ahead, copies_fenced: ["b@host"] },
      });
      const confirmation = confirmationFor(path, plan);
      expect(confirmation.consequences).toEqual([
        { kind: "records", total: eq(0) },
        { kind: "groups_beyond", count: 2, names: ["audit", "replay"] },
        { kind: "groups_ahead", count: 7, names: ["billing"] },
        { kind: "copies_fenced", nodes: ["b@host"] },
      ]);
      expect(confirmation.accept).toEqual({ accept_groups_beyond: ["audit", "replay"] });
    });

    test("offsets declared lost and silent replicas are said, in that order, past a number a double holds", () => {
      const lost = 2n ** 53n + 1n;
      const plan = planOf(path, {
        plan: { offsets_declared_lost: lost, silent_replicas: ["a@host", "c@host"], acknowledged_loss: "unknown" },
      });
      const confirmation = confirmationFor(path, plan);
      expect(confirmation.consequences).toEqual([
        { kind: "records", total: eq(0) },
        { kind: "unknown_loss" },
        { kind: "offsets_declared_lost", count: lost },
        { kind: "silent_replicas", nodes: ["a@host", "c@host"] },
      ]);
      expect(consequenceText({ kind: "offsets_declared_lost", count: lost }, i18n)).toBe(
        "Declares 9,007,199,254,740,993 offsets lost: they are never issued again",
      );
    });

    test("its consequences read in both languages, in the singular and the plural", () => {
      const pt = translator("pt_BR");
      const one: Consequence = { kind: "groups_beyond", count: 1, names: ["audit"] };
      const many: Consequence = { kind: "groups_ahead", count: 6, names: ["a", "b", "c", "d", "e"] };
      expect(consequenceText(one, i18n)).toBe(
        "1 consumer group is past every offset declared lost, and is accepted by name: audit",
      );
      expect(consequenceText(one, pt)).toBe(
        "1 grupo de consumo está além de todo offset declarado perdido, e é aceito pelo nome: audit",
      );
      expect(consequenceText(many, i18n)).toBe("6 consumer groups read past what survives: a, b, c, d, e, …");
      expect(consequenceText({ kind: "offsets_declared_lost", count: 1 }, pt)).toBe(
        "Declara 1 offset perdido: ele nunca é emitido de novo",
      );
      expect(consequenceText({ kind: "unknown_loss" }, pt)).toMatch(/réplicas ausentes/);
      expect(consequenceText({ kind: "copies_fenced", nodes: ["b@host"] }, i18n)).toBe(
        "Fences the copies on b@host: they never take a write again",
      );
    });
  });
});

describe("the bytes of a change", () => {
  test("an apply sends expected back with the digits it came with", () => {
    const text = '{"mutation":"x","expected":{"ratio":1.0,"offset":9007199254740993,"name":"a"}}';
    const { expected } = parseJsonLossless(text);
    const body = applyBody({ fields: { retention_ms: 5 } }, expected);
    expect(body).toBe('{"fields":{"retention_ms":5},"expected":{"ratio":1.0,"offset":9007199254740993,"name":"a"}}');
  });

  test("a dry run's plan is read with bigints, and its expected kept as it came", async () => {
    let sent = "";
    server.use(
      http.post("*/api/v1/policies/short/define/dry_run", async ({ request }) => {
        sent = await request.text();
        return json('{"plan":{"records":{"count":9007199254740993,"relation":"eq"}},"expected":{"v":1.0}}');
      }),
    );
    const dry = await dryRun(
      "/api/v1/policies/{policy}/define",
      { policy: "short" },
      {
        fields: { retention_ms: 2n ** 60n },
      },
      new AbortController().signal,
    );
    expect(sent).toBe('{"fields":{"retention_ms":1152921504606846976}}');
    expect((dry.plan as unknown as { plan: { records: { count: bigint } } }).plan.records.count).toBe(
      9007199254740993n,
    );
    expect(applyBody({}, dry.expected)).toBe('{"expected":{"v":1.0}}');
  });

  test("a parameter is escaped into its place in the address", () => {
    expect(mutationUrl("/api/v1/topics/{topic}/delete", { topic: "a/b c" })).toBe("/api/v1/topics/a%2Fb%20c/delete");
    // A parameter left out is an empty segment, which the node refuses: never the word undefined.
    expect(mutationUrl("/api/v1/topics/{topic}/delete", {} as { topic: string })).toBe("/api/v1/topics//delete");
  });

  test("an apply after the session ended is never sent", async () => {
    const sent = vi.fn();
    server.use(http.post("*/api/v1/flags/f/pause", sent));
    endSession();
    await expect(apply("/api/v1/flags/{flag}/pause", { flag: "f" }, {}, { state: "on" })).rejects.toBeInstanceOf(
      NotSentError,
    );
    expect(sent).not.toHaveBeenCalled();
    startSession();
  });

  test("an apply on its way is not stopped by the session's end", async () => {
    let release: (() => void) | undefined;
    server.use(
      http.post("*/api/v1/flags/f/pause", async () => {
        await new Promise<void>((resolve) => {
          release = resolve;
        });
        return json({ mutation: "flags.pause", result: {}, audit_id: auditId });
      }),
    );
    const sending = apply("/api/v1/flags/{flag}/pause", { flag: "f" }, {}, { state: "on" });
    // The request has reached the server when its handler holds it.
    await vi.waitFor(() => expect(release).toBeDefined());
    endSession();
    release?.();
    await expect(sending).resolves.toMatchObject({ audit_id: auditId });
    startSession();
  });
});

// The same decoding the dry run does for `expected`.
const parseJsonLossless = (text: string) => lossless(text) as { expected: unknown };
describe("every field of expected has words for when it moved", () => {
  type Schema = { $ref?: string; anyOf?: Schema[]; type?: string | string[]; properties?: Record<string, Schema> };
  const { components } = parseJson(document) as { components: { schemas: Record<string, Schema> } };
  const schemas = components.schemas;
  const leaves = (schema: Schema, path: string[]): string[][] => {
    if (schema.$ref) {
      const name = schema.$ref.split("/").at(-1) ?? "";
      // A policy's fields are one value to the reader: the definition as a whole.
      if (name === "PolicyFields") return [path];
      return leaves(schemas[name] as Schema, path);
    }
    if (schema.anyOf) {
      const parts = schema.anyOf.filter(({ type }) => type !== "null").flatMap((part) => leaves(part, path));
      return parts.length ? parts : [path];
    }
    if (schema.properties)
      return Object.entries(schema.properties).flatMap(([key, part]) => leaves(part, [...path, key]));
    return [path];
  };
  const expectedSchemas = Object.keys(schemas).filter(
    // The seal's are the seal dialog's to word.
    (name) => name.endsWith("Expected") && name !== "SealRangeExpected",
  );

  test("there are expected schemas to check", () => {
    expect(expectedSchemas.length).toBeGreaterThanOrEqual(9);
  });

  for (const name of expectedSchemas) {
    test(name, () => {
      const plan = schemas[name.replace(/Expected$/, "Plan")] as Schema;
      const mutation = (plan.properties as Record<string, { enum: string[] }>).mutation?.enum[0] as string;
      for (const path of leaves(schemas[name] as Schema, [])) {
        expect(pathLabel(mutation, path, i18n), `${mutation} ${path.join(".")}`).not.toContain("›");
        expect(i18n.tServer(`mutation.changed.${mutation}.${path.join(".")}`)).not.toMatch(/^mutation\.changed\./);
      }
    });
  }

  test("a path with no words of its own is shown as the path", () => {
    expect(pathLabel("flags.enable", ["state", "detail"], i18n)).toBe("state › detail");
    expect(pathLabel("flags.enable", [], i18n)).toBe("What it was computed against");
  });
});

describe("who is offered a change", () => {
  const me = account();
  test("an API token is offered none, whatever its owner's role", () => {
    expect(mutationAccess({ ...me, read_only: true }, "viewer")).toEqual({ kind: "hidden" });
  });
  test("a role below the one it takes is told which one", () => {
    expect(mutationAccess({ ...me, role: "editor" }, "admin")).toEqual({ kind: "denied", needs: "admin" });
    expect(mutationAccess({ ...me, role: null }, "viewer")).toEqual({ kind: "denied", needs: "viewer" });
  });
  test("the role it takes, or one above, may", () => {
    expect(mutationAccess({ ...me, role: "editor" }, "editor")).toEqual({ kind: "allowed" });
    expect(mutationAccess({ ...me, role: "admin" }, "editor")).toEqual({ kind: "allowed" });
  });
});

describe("a change waiting out its undo window", () => {
  const waiting = () => ({ label: "Pause f", send: vi.fn(async () => {}), dropped: vi.fn() });

  test("is sent when the window ends", () => {
    vi.useFakeTimers();
    const commit = waiting();
    defer(commit, 5_000);
    expect(pendingCount()).toBe(1);
    vi.advanceTimersByTime(4_999);
    expect(commit.send).not.toHaveBeenCalled();
    vi.advanceTimersByTime(1);
    expect(commit.send).toHaveBeenCalledOnce();
    expect(pendingCount()).toBe(0);
  });

  test("is never sent once undone, and undoing twice does nothing more", () => {
    vi.useFakeTimers();
    const commit = waiting();
    const id = defer(commit, 5_000);
    expect(undo(id)).toBe(true);
    expect(undo(id)).toBe(false);
    vi.advanceTimersByTime(10_000);
    expect(commit.send).not.toHaveBeenCalled();
    expect(commit.dropped).toHaveBeenCalledExactlyOnceWith("undone");
  });

  test("is dropped, unsent, when the session ends", () => {
    vi.useFakeTimers();
    const commit = waiting();
    defer(commit, 5_000);
    endSession();
    vi.advanceTimersByTime(10_000);
    expect(commit.send).not.toHaveBeenCalled();
    expect(commit.dropped).toHaveBeenCalledWith("session_ended");
    startSession();
  });

  test("makes leaving the page ask first, and leaving anyway sends nothing", () => {
    vi.useFakeTimers();
    const commit = waiting();
    const before = new Event("beforeunload", { cancelable: true });
    window.dispatchEvent(before);
    expect(before.defaultPrevented).toBe(false);
    defer(commit, 5_000);
    const asked = new Event("beforeunload", { cancelable: true });
    window.dispatchEvent(asked);
    expect(asked.defaultPrevented).toBe(true);
    window.dispatchEvent(new Event("pagehide"));
    vi.advanceTimersByTime(10_000);
    expect(commit.send).not.toHaveBeenCalled();
    expect(commit.dropped).toHaveBeenCalledWith("left");
  });
});

describe("how a commit ends", () => {
  const change: Change<"/api/v1/flags/{flag}/pause"> = {
    path: "/api/v1/flags/{flag}/pause",
    params: { flag: "f" },
    body: {},
    label: "Pause f",
    invalidates: [["read", "/api/v1/flags"]],
  };
  const run = (username?: string | null) => {
    const client = new QueryClient();
    const invalidated = vi.spyOn(client, "invalidateQueries");
    return {
      invalidated,
      outcome: commit(
        change,
        { state: "on" },
        { client, i18n, notice: "n", ...(username !== undefined ? { username } : {}) },
      ),
    };
  };

  test("applied, the reads it changed are refreshed", async () => {
    server.use(http.post("*/api/v1/flags/f/pause", () => json({ result: {}, audit_id: auditId })));
    const { outcome, invalidated } = run();
    expect(await outcome).toMatchObject({ kind: "done" });
    expect(invalidated).toHaveBeenCalledExactlyOnceWith({ queryKey: ["read", "/api/v1/flags"] });
  });

  test("a 409 is stale, a 503 with outcome_unknown may have applied, any other refusal did not", async () => {
    const answer = (status: number, members: object) =>
      server.use(http.post("*/api/v1/flags/f/pause", () => json({ status, ...members }, status)));
    answer(409, { type: "errors.mutations.state_changed", changes: [] });
    expect(await run().outcome).toMatchObject({ kind: "stale" });
    answer(503, { type: "errors.cluster.control_plane_unavailable", reason: "outcome_unknown", audit_id: auditId });
    expect(await run().outcome).toMatchObject({ kind: "unknown" });
    answer(503, { type: "errors.mutations.audit_unavailable" });
    expect(await run().outcome).toMatchObject({ kind: "refused" });
    answer(428, { type: "errors.mutations.expected_required" });
    expect(await run().outcome).toMatchObject({ kind: "refused" });
  });

  test("an answer that never came may have applied, and what it changed is read again", async () => {
    server.use(http.post("*/api/v1/flags/f/pause", () => HttpResponse.error()));
    const { outcome, invalidated } = run();
    expect(await outcome).toMatchObject({ kind: "unknown" });
    expect(invalidated).toHaveBeenCalledWith({ queryKey: ["read", "/api/v1/flags"] });
  });

  test("a seal that stopped after it fenced a copy may have applied, whatever its status", async () => {
    const seal: Change<"/api/v1/topics/{topic}/ranges/{range}/seal"> = {
      path: "/api/v1/topics/{topic}/ranges/{range}/seal",
      params: { topic: "orders", range: "0" },
      body: { offset: 1450 },
      label: "Seal orders/0",
      invalidates: [["listing", "/api/v1/ranges/blocked"]],
    };
    server.use(
      http.post("*/api/v1/topics/orders/ranges/0/seal", () =>
        json({ type: "errors.ranges.seal_interrupted", status: 409, cause: "fence_failed", audit_id: auditId }, 409),
      ),
    );
    const client = new QueryClient();
    const invalidated = vi.spyOn(client, "invalidateQueries");
    expect(await commit(seal, {}, { client, i18n, notice: "n" })).toMatchObject({ kind: "unknown" });
    expect(invalidated).toHaveBeenCalledWith({ queryKey: ["listing", "/api/v1/ranges/blocked"] });
  });

  test("deferred, it goes only while the same account is signed in", async () => {
    const sent = vi.fn(() => json({ result: {}, audit_id: auditId }));
    server.use(http.post("*/api/v1/flags/f/pause", sent), answers("/api/v1/me", account({ username: "ana" })));
    expect(await run("bob").outcome).toEqual({ kind: "not_sent", why: "account_changed" });
    expect(sent).not.toHaveBeenCalled();
    expect(await run("ana").outcome).toMatchObject({ kind: "done" });
    expect(sent).toHaveBeenCalledOnce();
  });

  test("deferred, it is not sent when who is signed in cannot be read", async () => {
    const sent = vi.fn();
    server.use(
      http.post("*/api/v1/flags/f/pause", sent),
      http.get("*/api/v1/me", () => json({ type: "errors.http.unavailable", status: 503 }, 503)),
    );
    expect(await run("ana").outcome).toEqual({ kind: "not_sent", why: "me_unavailable" });
    expect(sent).not.toHaveBeenCalled();
  });

  test("deferred past the session's end, it is not sent", async () => {
    const sent = vi.fn();
    server.use(http.post("*/api/v1/flags/f/pause", sent));
    endSession();
    expect(await run("ana").outcome).toEqual({ kind: "not_sent", why: "session_ended" });
    expect(sent).not.toHaveBeenCalled();
    startSession();
  });
});

describe("a consequence in words", () => {
  const pt = translator("pt_BR");
  const items: [Consequence, string][] = [
    [{ kind: "records", total: eq(1) }, "Discards 1 record"],
    [{ kind: "records", total: { count: 10_000, relation: "gte" } }, "Discards at least 10,000 records"],
    [{ kind: "records_kept", total: { count: 5, relation: "gte" } }, "Keeps 5+ records"],
    [{ kind: "segments_expiring", count: 2 }, "2 sealed segments expire"],
    [{ kind: "estimate_unavailable" }, "How much it discards could not be counted: it may discard records."],
    [{ kind: "topics", count: 7, names: ["a", "b", "c", "d", "e", "f"] }, "Applies to 7 topics: a, b, c, d, e, …"],
    [{ kind: "bound_topics", count: 1 }, "1 topic is still bound to it and falls back to the global values"],
    [{ kind: "groups", count: 1, names: ["billing"] }, "Deletes 1 consumer group: billing"],
    [{ kind: "ranges", count: 3 }, "Deletes 3 ranges"],
    [{ kind: "bytes", total: eq(1_000_000) }, "Deletes 1 MB of sealed data"],
    [{ kind: "bytes", total: { count: 1_000_000, relation: "gte" } }, "Deletes 1 MB+ of sealed data"],
    [{ kind: "acls_kept", count: 2 }, "2 grants on its name are kept, and would apply to a new topic of that name"],
    [{ kind: "views_refresh", ms: 60_000 }, "Screens catch up within 1 min"],
    [
      { kind: "silent_replicas", nodes: ["b@h", "c@h"] },
      "Replicas on b@h, c@h did not answer: what they hold was not counted.",
    ],
    [{ kind: "sessions", count: 2 }, "Ends 2 sessions"],
    [{ kind: "connections", count: 1 }, "Closes 1 connection"],
    [{ kind: "own_session" }, "Includes your own session: you will be signed out."],
    [{ kind: "unreached_nodes", nodes: ["b@h"] }, "b@h did not answer: sessions there are not ended."],
    [{ kind: "lockouts", count: 1 }, "Clears 1 lockout"],
    [
      { kind: "rollback_floor", floor: "0.30.0" },
      "Raises the rollback floor to 0.30.0: no release below it can run this cluster again.",
    ],
    [{ kind: "warning", text: "Mind it." }, "Mind it."],
  ];
  for (const [item, text] of items) {
    test(item.kind, () => expect(consequenceText(item, i18n)).toBe(text));
  }

  test("zero is singular in Portuguese", () => {
    expect(consequenceText({ kind: "records", total: eq(0) }, pt)).toBe("Descarta 0 registro");
  });
});

describe("the fields of a policy form", () => {
  const bound: PolicyField = {
    name: "retention_ms",
    type: "bound",
    since: 1,
    min: 0,
    policy_only: false,
    requires: [],
  };
  const names: PolicyField = { ...bound, name: "consumer_groups", type: "names", min: null };
  const attribute: PolicyField = { ...bound, name: "spread_by", type: "attribute", min: null };

  test("a bound is a whole number at or over its minimum, a bigint past what a number holds", () => {
    expect(fieldValue(bound, " 42 ")).toBe(42);
    expect(fieldValue(bound, "18446744073709551615")).toBeUndefined();
    expect(fieldValue(bound, "9223372036854775807")).toBe(9223372036854775807n);
    expect(fieldValue(bound, "-1")).toBeUndefined();
    expect(fieldValue(bound, "1.5")).toBeUndefined();
    expect(fieldValue({ ...bound, min: 10 }, "9")).toBeUndefined();
  });

  test("names are one to 64, split on spaces; an attribute is any text but none", () => {
    expect(fieldValue(names, "a  b")).toEqual(["a", "b"]);
    expect(fieldValue(names, " ")).toBeUndefined();
    expect(fieldValue(names, Array.from({ length: 65 }, (_, i) => `g${i}`).join(" "))).toBeUndefined();
    expect(fieldValue(attribute, " rack ")).toBe("rack");
    expect(fieldValue(attribute, "  ")).toBeUndefined();
  });

  test("a draft leaves out what is inherited, sets null for off, and is nothing while a value is not valid", () => {
    const fields = [bound, names, attribute];
    expect(draftFields(fields, {})).toEqual({});
    expect(
      draftFields(fields, {
        retention_ms: { mode: "set", text: "5" },
        consumer_groups: { mode: "off", text: "" },
        spread_by: { mode: "inherit", text: "rack" },
      }),
    ).toEqual({ retention_ms: 5, consumer_groups: null });
    expect(draftFields(fields, { retention_ms: { mode: "set", text: "x" } })).toBeUndefined();
  });

  test("the policy machine version is the lowest any node reports, unknown when none does", () => {
    const cluster = example("/api/v1/cluster");
    expect(policyVersion(undefined)).toBeNull();
    expect(policyVersion(cluster)).toBeNull();
    const member = (effective: number) => ({ machine: "policy", member: "m", effective, supported: 9, stuck: false });
    const [first, second] = cluster.nodes as [ClusterNode, ClusterNode];
    const versioned = {
      ...cluster,
      nodes: [
        { ...first, machine_versions: [member(4)] },
        { ...second, machine_versions: [member(3)] },
      ],
    };
    expect(policyVersion(versioned)).toBe(3);
  });
});
