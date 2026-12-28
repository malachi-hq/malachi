import type {
  Reads,
  ScanData,
  ScanDone,
  ScanError,
  ScanGap,
  ScanPhase,
  ScanProgress,
  ScanSeam,
  Record as StoredRecord,
} from "../generated/api";
import { readUrl, UnreachableError } from "./api";
import { readEvents, retryAfter, type ServerEvent } from "./events";
import { shouldRetry } from "./queries";
import { createStore } from "./store";

export type ScanQuery = Reads["/api/v1/records"]["query"];

export type ScanRow =
  | { kind: "record"; id: string; record: StoredRecord }
  | { kind: "gap"; id: string; gap: ScanGap }
  | { kind: "seam"; id: string; seam: ScanSeam };

type Totals = { scanned: number; consumed: number; elapsed: number };

export type Scan = Totals & {
  status: "idle" | "running" | "stopped" | "done" | "failed";
  /** What was found, with the gaps and the splits where the search met them. */
  rows: ScanRow[];
  matching: number;
  phase: ScanPhase | null;
  /** Why the node ended it, once it has. */
  reason: ScanDone["reason"] | null;
  approximate: boolean;
  /** A refusal, no answer, or the key of what went wrong part of the way. */
  error: unknown;
};

const none: Totals = { scanned: 0, consumed: 0, elapsed: 0 };
const blank: Scan = {
  ...none,
  status: "idle",
  rows: [],
  matching: 0,
  phase: null,
  reason: null,
  approximate: false,
  error: null,
};

/** The search after one event. `before` is what the requests ahead of this one had read. */
export function applyScan(scan: Scan, { event, data }: ServerEvent, before: Totals = none): Scan {
  switch (event) {
    case "data": {
      const { records } = data as ScanData;
      const rows = records.map((record): ScanRow => ({ kind: "record", id: record.cursor, record }));
      return { ...scan, rows: [...scan.rows, ...rows], matching: scan.matching + rows.length };
    }
    case "gap": {
      const gap = data as ScanGap;
      return { ...scan, rows: [...scan.rows, { kind: "gap", id: `gap ${gap.from}`, gap }] };
    }
    case "seam": {
      const seam = data as ScanSeam;
      return { ...scan, rows: [...scan.rows, { kind: "seam", id: `seam ${seam.range}`, seam }] };
    }
    case "phase":
      return { ...scan, phase: data as ScanPhase };
    case "progress":
      return { ...scan, ...add(before, data as ScanProgress) };
    case "done": {
      const done = data as ScanDone;
      const { reason, approximate } = done;
      return { ...scan, ...add(before, done), status: "done", reason, approximate };
    }
    case "error":
      return { ...scan, status: "failed", error: (data as ScanError).type };
    default:
      return scan;
  }
}

const add = (before: Totals, { scanned, consumed_bytes, elapsed_ms }: ScanProgress): Totals => ({
  scanned: before.scanned + Number(scanned),
  consumed: before.consumed + Number(consumed_bytes),
  elapsed: before.elapsed + Number(elapsed_ms),
});

/** How often what arrived is shown: a fast search would otherwise draw the list for every batch. */
const drawEveryMs = 100;

/**
 * One search of a topic's records, which can be stopped and taken up again where it was. The rows of one page are
 * all it holds, and a page is never longer than the limit asked for.
 */
export function createScan() {
  const store = createStore<Scan>(blank);
  let query: ScanQuery | null = null;
  // Where to go on from: an event's id also carries what the limit still owes, and `next` is all an ending gives.
  let resume: { lastEventId?: string; next?: string } = {};
  let connection: AbortController | null = null;
  let before = none;
  let waiting: ServerEvent[] = [];
  let timer: ReturnType<typeof setTimeout> | undefined;

  const put = (change: Partial<Scan>) => store.set({ ...store.get(), ...change });

  const draw = () => {
    clearTimeout(timer);
    timer = undefined;
    const events = waiting;
    waiting = [];
    store.set(events.reduce((scan, event) => applyScan(scan, event, before), store.get()));
  };

  const receive = (event: ServerEvent) => {
    if (event.event === "done" || event.event === "error") resume = { next: (event.data as ScanDone).next };
    else if (event.id) resume = { lastEventId: event.id };
    waiting.push(event);
    timer ??= setTimeout(draw, drawEveryMs);
  };

  const address = (asked: ScanQuery) => {
    if (!resume.next) return readUrl("/api/v1/records", { query: asked });
    const { seek: _seek, at: _at, cursor: _cursor, limit, ...rest } = asked;
    const owed = Math.max(1, Number(limit ?? 100) - store.get().matching);
    return readUrl("/api/v1/records", { query: { ...rest, limit: owed, next: resume.next } });
  };

  async function run(asked: ScanQuery) {
    const current = new AbortController();
    connection = current;
    put({ status: "running", reason: null, error: null });
    for (let attempt = 0; ; attempt += 1) {
      const { scanned, consumed, elapsed } = store.get();
      before = { scanned, consumed, elapsed };
      let failure: unknown;
      let more = true;
      try {
        more = await readEvents(address(asked), {
          signal: current.signal,
          lastEventId: resume.lastEventId,
          onEvent: (event) => {
            // what was already on its way when the reader stopped is asked for again, not shown
            if (!current.signal.aborted) receive(event);
          },
        });
      } catch (error) {
        failure = error;
      }
      if (current.signal.aborted) return;
      draw();
      if (store.get().status !== "running") return;
      if (!more) {
        // The last event had left the limit nothing to owe: only the ending was lost. The next page starts there.
        resume = { next: resume.lastEventId?.split(".")[0] ?? "" };
        put({ status: "done", reason: "limit" });
        return;
      }
      // The connection ended and the search did not say it had.
      if (!shouldRetry(attempt, failure)) {
        put({ status: "failed", error: failure ?? new UnreachableError("the stream closed") });
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, retryAfter(failure, 1000 * 2 ** attempt)));
      if (current.signal.aborted) return;
    }
  }

  const stop = () => {
    connection?.abort();
    connection = null;
    if (store.get().status !== "running") return;
    draw();
    // an ending may have been among what was waiting to be drawn
    if (store.get().status === "running") put({ status: "stopped" });
  };

  return {
    store,
    /** Searches from the start. */
    start(asked: ScanQuery) {
      stop();
      query = asked;
      resume = {};
      store.set(blank);
      void run(asked);
    },
    stop,
    /** Goes on from where it ended: on a new page when this one is full, else adding to it. */
    proceed() {
      if (!query || store.get().status === "running") return;
      if (store.get().reason === "limit") store.set(blank);
      void run(query);
    },
  };
}
