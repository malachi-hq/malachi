import { afterEach, beforeEach, expect, test, vi } from "vitest";
import type { Topic } from "../generated/api";
import { streamOf, streams } from "../test/api";
import { applyEvent, followLive, type Live, live, setLivePaused, standing } from "./live";

const topic = (name: string, bytes = 0) => ({ name, bytes }) as Topic;
const snapshot = { system: { run_queue: 1 }, topics: [topic("b"), topic("a")], available: true, serving: null };
const names = () => live.get().topics.map(({ name }) => name);

let stop: () => void = () => {};
let hidden = false;
beforeEach(() => {
  hidden = false;
  vi.spyOn(document, "hidden", "get").mockImplementation(() => hidden);
});
afterEach(() => {
  stop();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

/** Serves each connection the next of `scripts`, and records the event id each one resumed from. */
function serve(...scripts: { events: string; close?: boolean }[]) {
  const resumed: (string | null)[] = [];
  const closed = vi.fn();
  streams("/api/v1/stream", (request) => {
    resumed.push(request.headers.get("last-event-id"));
    const { events, close } = scripts.shift() ?? { events: "" };
    request.signal.addEventListener("abort", closed);
    return streamOf(`retry: 100\n\n${events}`, request, close);
  });
  return { resumed, closed };
}
const event = (id: string, name: string, data: unknown) =>
  `id: ${id}\nevent: ${name}\ndata: ${JSON.stringify(data)}\n\n`;

test("a snapshot, then what changed", () => {
  const first = applyEvent(live.get(), { event: "snapshot", id: "e.1", data: snapshot }, 1);
  expect(first).toMatchObject({ loaded: true, updatedAt: 1, topics: [{ name: "a" }, { name: "b" }] });
  const overview = {
    system: { process_count: 9 },
    topics: { changed: [topic("b", 5), topic("c")], removed: ["a"] },
  };
  const next = applyEvent(first, { event: "overview", id: "e.2", data: overview }, 2);
  expect(next.topics).toEqual([topic("b", 5), topic("c")]);
  expect(next.system).toEqual({ run_queue: 1, process_count: 9 });
  expect(applyEvent(next, { event: "error", id: "e.3", data: {} }, 3).available).toBe(false);
  expect(applyEvent(next, { event: "of the future", id: "e.4", data: {} }, 4)).toBe(next);
});

test("live is an open stream of a node that takes reads and writes, and down one that does not take both", () => {
  const serving = (...failing: string[]) => ({ reads: true, writes: failing.length === 0, failing });
  const nothing = { system: {}, topics: { changed: [], removed: [] } };
  let state: Live = { ...live.get(), status: "live" };
  const told = (event: string, data: unknown) => {
    state = applyEvent(state, { event, id: "e.1", data }, 1);
    return standing(state);
  };
  expect(told("snapshot", snapshot)).toBe("connecting");
  expect(told("snapshot", { ...snapshot, serving: undefined })).toBe("connecting");
  expect(told("overview", { ...nothing, serving: serving() })).toBe("live");
  expect(told("error", {})).toBe("live");
  expect(told("error", { serving: serving("broker") })).toBe("down");
  // what it does not say again still stands
  expect(told("overview", nothing)).toBe("down");
  expect(told("snapshot", { ...snapshot, serving: serving() })).toBe("live");
  for (const status of ["connecting", "reconnecting", "paused", "disconnected"] as const) {
    expect(standing({ ...state, status })).toBe(status);
    expect(standing({ ...state, status, serving: serving("broker") as Live["serving"] })).toBe(status);
  }
});

test("a node that could not read its topics has not said there are none", () => {
  const unread = { system: {}, topics: [], available: false };
  const none = applyEvent(live.get(), { event: "snapshot", id: "e.1", data: unread }, 1);
  expect(none).toMatchObject({ loaded: false, available: false });
  // what it last knew still stands, and what it says once it can read is all there is
  const last = { ...unread, topics: [topic("a")] };
  expect(applyEvent(live.get(), { event: "snapshot", id: "e.1", data: last }, 1).loaded).toBe(true);
  const found = { system: {}, topics: { changed: [], removed: [] } };
  expect(applyEvent(none, { event: "overview", id: "e.2", data: found }, 2)).toMatchObject({
    loaded: true,
    available: true,
    topics: [],
  });
});

test("a stream that ends is taken up again from the last event, and a gap is kept in sight", async () => {
  const gap = { type: "gap", from: "e.7", to: "f.1", dropped: null, reason: "unknown" };
  const { resumed } = serve(
    { events: event("e.7", "snapshot", snapshot), close: true },
    { events: event("f.1", "gap", gap) + event("f.1", "snapshot", { ...snapshot, topics: [topic("z")] }) },
  );
  stop = followLive();
  expect(live.get().status).toBe("connecting");
  await vi.waitFor(() => expect(names()).toEqual(["a", "b"]), { interval: 5 });
  await vi.waitFor(() => expect(names()).toEqual(["z"]));
  expect(live.get()).toMatchObject({ status: "live", gap: { reason: "unknown" } });
  expect(resumed).toEqual([null, "e.7"]);
});

test("a stream lost between a gap and its snapshot asks again from before the gap", async () => {
  const gap = { type: "gap", from: "e.7", to: "f.1", dropped: null, reason: "unknown" };
  const { resumed } = serve(
    { events: event("e.7", "snapshot", snapshot), close: true },
    { events: event("f.1", "gap", gap), close: true },
    { events: event("f.1", "gap", gap) + event("f.1", "snapshot", { ...snapshot, topics: [topic("z")] }) },
  );
  stop = followLive();
  await vi.waitFor(() => expect(names()).toEqual(["z"]));
  expect(resumed).toEqual([null, "e.7", "e.7"]);
});

test("a hidden page holds no connection, and takes the view up again when seen", async () => {
  const { resumed, closed } = serve({ events: event("e.1", "snapshot", snapshot) }, { events: "" });
  stop = followLive();
  await vi.waitFor(() => expect(names()).toHaveLength(2));
  hidden = true;
  document.dispatchEvent(new Event("visibilitychange"));
  await vi.waitFor(() => expect(closed).toHaveBeenCalled());
  expect(resumed).toHaveLength(1);
  hidden = false;
  document.dispatchEvent(new Event("visibilitychange"));
  await vi.waitFor(() => expect(resumed).toEqual([null, "e.1"]));
  await vi.waitFor(() => expect(live.get().status).toBe("live"));
});

test("a pause holds what is shown until it is lifted", async () => {
  const { resumed, closed } = serve({ events: event("e.1", "snapshot", snapshot) }, { events: "" });
  stop = followLive();
  await vi.waitFor(() => expect(names()).toHaveLength(2));
  setLivePaused(true);
  await vi.waitFor(() => expect(closed).toHaveBeenCalled());
  document.dispatchEvent(new Event("visibilitychange"));
  expect(live.get()).toMatchObject({ status: "paused", loaded: true });
  expect(resumed).toHaveLength(1);
  setLivePaused(false);
  await vi.waitFor(() => expect(live.get().status).toBe("live"));
  expect(resumed).toEqual([null, "e.1"]);
});

test("a refused role is final, and a full node is asked again later", async () => {
  streams("/api/v1/stream", () => Response.json({ type: "errors.auth.missing_role", status: 403 }, { status: 403 }));
  stop = followLive();
  await vi.waitFor(() => expect(live.get().status).toBe("disconnected"));
  stop();

  let asked = 0;
  streams("/api/v1/stream", () => {
    asked += 1;
    return Response.json({ type: "errors.streams.limit_reached", status: 429 }, { status: 429 });
  });
  vi.useFakeTimers({ shouldAdvanceTime: true, toFake: ["setTimeout", "clearTimeout"] });
  stop = followLive();
  await vi.waitFor(() => expect(live.get().status).toBe("disconnected"));
  await vi.advanceTimersByTimeAsync(29_000);
  expect(asked).toBe(1);
  await vi.advanceTimersByTimeAsync(2_000);
  await vi.waitFor(() => expect(asked).toBe(2));
});

test("a connection silent for three heartbeats is dropped and opened again", async () => {
  const { resumed } = serve({ events: event("e.1", "snapshot", snapshot) }, { events: "" });
  vi.useFakeTimers({ shouldAdvanceTime: true, toFake: ["setTimeout", "clearTimeout"] });
  stop = followLive();
  await vi.waitFor(() => expect(names()).toHaveLength(2));
  await vi.advanceTimersByTimeAsync(46_000);
  await vi.waitFor(() => expect(resumed).toEqual([null, "e.1"]));
});
