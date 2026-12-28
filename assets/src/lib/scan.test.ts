import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import type { Bytes, Record as StoredRecord } from "../generated/api";
import { eventText, streamOf, streams } from "../test/api";
import { startSession } from "./api";
import { hexDump, indentJson, preview, toBytes } from "./payload";
import { createScan, type ScanQuery } from "./scan";

const utf8 = (data: string): Bytes => ({ encoding: "utf8", data });

describe("payload", () => {
  test("JSON is laid out without touching a digit or a name", () => {
    expect(indentJson('{"id":9007199254740993,"rate":1.10,"id":[1,{}],"e":[ ],"t":"a\\"{,:}"}')).toBe(
      [
        "{",
        '  "id": 9007199254740993,',
        '  "rate": 1.10,',
        '  "id": [',
        "    1,",
        "    {}",
        "  ],",
        '  "e": [],',
        '  "t": "a\\"{,:}"',
        "}",
      ].join("\n"),
    );
    expect(indentJson("7")).toBe("7");
    expect(indentJson("[]")).toBe("[]");
    expect(indentJson("plain")).toBeNull();
    expect(indentJson("")).toBeNull();
  });

  test("a text nested to do harm is left as it is", () => {
    expect(indentJson("[".repeat(30_000) + "]".repeat(30_000))).toBeNull();
  });

  test("bytes that are no text show as bytes", () => {
    const bytes = toBytes({ encoding: "base64", data: btoa("\x00\xffAB".repeat(5)) });
    expect(hexDump(bytes)).toBe(
      [
        "00000000  00 ff 41 42 00 ff 41 42 00 ff 41 42 00 ff 41 42  ..AB..AB..AB..AB",
        "00000010  00 ff 41 42                                      ..AB",
      ].join("\n"),
    );
    expect(preview({ encoding: "base64", data: "/wE=" })).toBe("0xff01");
    expect(preview({ encoding: "base64", data: btoa("\xff".repeat(100)) })).toBe(`0x${"ff".repeat(32)}…`);
    expect(preview(utf8("é"))).toBe("é");
    expect(preview(utf8("x".repeat(200)))).toBe(`${"x".repeat(160)}…`);
    expect(toBytes(utf8("é"))).toHaveLength(2);
  });
});

const record = (cursor: string): StoredRecord => ({
  range: 0,
  cursor,
  timestamp: "2026-12-28T12:00:00.000Z",
  timestamp_ms: 1,
  key: utf8(cursor),
  headers: [],
  size: 1,
  value: utf8("v"),
  too_large: false,
});
const data = (id: string, ...cursors: string[]) => ({ event: "data", id, data: { records: cursors.map(record) } });
const figures = { matching: 1, scanned: 10, consumed_bytes: 100, elapsed_ms: 5 };
const progress = (id: string) => ({ event: "progress", id, data: { ...figures, next: id } });
const done = (reason: string, next = "n") => ({
  event: "done",
  id: "end",
  data: { ...figures, next, reason, approximate: false },
});

describe("a search", () => {
  const query: ScanQuery = { topic: "orders", seek: "earliest", key: "k", limit: 3 };
  let requests: { url: URL; lastEventId: string | null }[];
  // Each request takes the next answer; `null` keeps the connection open, anything else closes after its events.
  const answer = (...answers: { events: Parameters<typeof eventText>[0]; open?: boolean; status?: number }[]) =>
    streams("/api/v1/records", (request) => {
      requests.push({ url: new URL(request.url), lastEventId: request.headers.get("last-event-id") });
      const next = answers.shift();
      if (!next) throw new TypeError("no more answers");
      if (next.status) return new Response(null, { status: next.status });
      return streamOf(eventText(next.events), request, !next.open);
    });
  const cursors = (scan: ReturnType<typeof createScan>) => scan.store.get().rows.map(({ id }) => id);
  const status = (scan: ReturnType<typeof createScan>, wanted: string) =>
    vi.waitFor(() => expect(scan.store.get().status).toBe(wanted));

  beforeEach(() => {
    startSession();
    requests = [];
    vi.useFakeTimers({ shouldAdvanceTime: true });
  });
  afterEach(() => vi.useRealTimers());

  test("a page that is full gives way to the next one", async () => {
    answer(
      { events: [data("a.0", "1", "2", "3"), done("limit", "n1")] },
      { events: [data("b.2", "4"), done("exhausted")] },
    );
    const scan = createScan();
    scan.proceed();
    expect(requests).toHaveLength(0);
    scan.start(query);
    await status(scan, "done");
    expect(cursors(scan)).toEqual(["1", "2", "3"]);
    scan.proceed();
    await vi.waitFor(() => expect(scan.store.get().reason).toBe("exhausted"));
    expect(cursors(scan)).toEqual(["4"]);
    expect(scan.store.get()).toMatchObject({ matching: 1, scanned: 10 });
    expect(Object.fromEntries(requests[1]?.url.searchParams ?? [])).toEqual({
      topic: "orders",
      key: "k",
      limit: "3",
      next: "n1",
    });
  });

  test("one that ended early goes on in the same page, up to what the limit still owes", async () => {
    answer(
      { events: [data("a.2", "1"), done("scan_budget", "n1")] },
      { events: [data("b.0", "2", "3"), done("limit")] },
    );
    const scan = createScan();
    scan.start(query);
    await status(scan, "done");
    scan.proceed();
    await vi.waitFor(() => expect(scan.store.get().reason).toBe("limit"));
    expect(cursors(scan)).toEqual(["1", "2", "3"]);
    expect(requests[1]?.url.searchParams.get("limit")).toBe("2");
    expect(scan.store.get()).toMatchObject({ matching: 3, scanned: 20, consumed: 200, elapsed: 10 });
  });

  test("stopped, it keeps what it found and goes on from there", async () => {
    answer(
      { events: [progress("a.3"), data("b.2", "1")], open: true },
      { events: [data("c.1", "2"), done("exhausted")] },
    );
    const scan = createScan();
    scan.start(query);
    await vi.waitFor(() => expect(cursors(scan)).toEqual(["1"]));
    scan.stop();
    expect(scan.store.get().status).toBe("stopped");
    scan.stop();
    scan.proceed();
    await status(scan, "done");
    expect(requests[1]?.lastEventId).toBe("b.2");
    expect(requests[1]?.url.searchParams.get("limit")).toBe("3");
    expect(cursors(scan)).toEqual(["1", "2"]);
  });

  test("a connection that breaks is taken up again, and not for ever", async () => {
    answer({ events: [data("a.2", "1")] }, { events: [data("b.1", "2")] }, { events: [progress("b.1")] });
    const scan = createScan();
    scan.start(query);
    await vi.advanceTimersByTimeAsync(5000);
    await status(scan, "failed");
    expect(requests.map(({ lastEventId }) => lastEventId)).toEqual([null, "a.2", "b.1"]);
    expect(cursors(scan)).toEqual(["1", "2"]);
    expect(scan.store.get().error).toBeInstanceOf(Error);
  });

  test("a full page whose ending was lost is done, and the next one starts where it stopped", async () => {
    answer(
      { events: [data("a.0", "1", "2", "3")] },
      { events: [], status: 204 },
      { events: [data("b.2", "4"), done("exhausted")] },
    );
    const scan = createScan();
    scan.start(query);
    await status(scan, "done");
    expect(scan.store.get()).toMatchObject({ reason: "limit", matching: 3, error: null });
    expect(requests.map(({ lastEventId }) => lastEventId)).toEqual([null, "a.0"]);
    scan.proceed();
    await vi.waitFor(() => expect(scan.store.get().reason).toBe("exhausted"));
    expect(cursors(scan)).toEqual(["4"]);
    expect(requests[2]?.url.searchParams.get("next")).toBe("a");
    expect(requests[2]?.lastEventId).toBeNull();
  });

  test("stopped while it waits to connect again, it does not", async () => {
    answer({ events: [data("a.2", "1")] }, { events: [done("exhausted")] });
    const scan = createScan();
    scan.start(query);
    await vi.waitFor(() => expect(cursors(scan)).toEqual(["1"]));
    scan.stop();
    await vi.advanceTimersByTimeAsync(5000);
    expect(requests).toHaveLength(1);
    expect(scan.store.get().status).toBe("stopped");
  });

  test("the node's own error ends it with where to go on from", async () => {
    answer(
      {
        events: [
          data("a.2", "1"),
          { event: "error", id: "end", data: { type: "errors.records.read_failed", next: "n1" } },
        ],
      },
      { events: [{ event: "later", data: {} }, done("exhausted")] },
    );
    const scan = createScan();
    scan.start(query);
    await status(scan, "failed");
    expect(scan.store.get().error).toBe("errors.records.read_failed");
    scan.proceed();
    await status(scan, "done");
    expect(requests[1]?.url.searchParams.get("next")).toBe("n1");
    expect(requests[1]?.lastEventId).toBeNull();
  });
});
