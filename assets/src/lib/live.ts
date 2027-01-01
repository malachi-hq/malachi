import type {
  Serving,
  StreamError,
  StreamGap,
  StreamOverview,
  StreamSnapshot,
  SystemSeries,
  Topic,
} from "../generated/api";
import { ApiError } from "./api";
import { readEvents, retryAfter, type ServerEvent } from "./events";
import { createStore } from "./store";

export type LiveStatus = "connecting" | "live" | "reconnecting" | "paused" | "disconnected";

export type Live = {
  status: LiveStatus;
  /** What the connected node measures about itself. */
  system: SystemSeries;
  topics: Topic[];
  /** Whether the node has told what topics there are, so an empty cluster is told from an unread one. */
  loaded: boolean;
  /** False while the node cannot read its own overview: what is shown is the last it could. */
  available: boolean;
  /** Whether the node takes reads and writes, once it has told. */
  serving: Serving | null;
  /** The last stretch of events missed, until the next clean connection. */
  gap: StreamGap | null;
  updatedAt: number | null;
};

const initial: Live = {
  status: "connecting",
  system: {},
  topics: [],
  loaded: false,
  available: true,
  serving: null,
  gap: null,
  updatedAt: null,
};

export const live = createStore<Live>(initial);

/**
 * What the indicator says. Only an open stream tells how the node is: `live` when it takes reads and writes, `down`
 * when it does not take both. Without one it is how the stream is, and until the node has told, it is connecting.
 */
export function standing({ status, serving }: Live): LiveStatus | "down" {
  if (status !== "live") return status;
  if (serving === null) return "connecting";
  return serving.failing.length === 0 ? "live" : "down";
}

/** The overview after one event of the stream. */
export function applyEvent(state: Live, { event, data }: ServerEvent, now: number): Live {
  switch (event) {
    case "snapshot": {
      const { system, topics, available, serving } = data as StreamSnapshot;
      // a node that cannot read its overview and names no topic has not said there are none
      const loaded = available || topics.length > 0;
      // a node of a release before this one says nothing of it, as while a cluster is upgraded
      return { ...state, system, topics: sorted(topics), available, loaded, serving: serving ?? null, updatedAt: now };
    }
    case "overview": {
      const { system, topics, serving } = data as StreamOverview;
      const gone = new Set([...topics.removed, ...topics.changed.map((topic) => topic.name)]);
      const kept = state.topics.filter((topic) => !gone.has(topic.name));
      return {
        ...state,
        system: { ...state.system, ...system },
        topics: sorted([...kept, ...topics.changed]),
        available: true,
        loaded: true,
        serving: serving ?? state.serving,
        updatedAt: now,
      };
    }
    case "gap":
      return { ...state, gap: data as StreamGap };
    case "error":
      return { ...state, available: false, serving: (data as StreamError).serving ?? state.serving };
    default:
      return state;
  }
}

const sorted = (topics: Topic[]) => [...topics].sort((a, b) => (a.name < b.name ? -1 : 1));

const heartbeatMs = 15_000;
const limitedWaitMs = 30_000;

/**
 * Follows `/api/v1/stream` until told to stop: it reconnects from the last event it saw, and closes while the page
 * is hidden, since a browser opens only six connections to one node.
 */
export function followLive(): () => void {
  let connection: AbortController | null = null;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let lastEventId: string | undefined;
  let retryMs = 5000;

  const set = (change: Partial<Live>) => live.set({ ...live.get(), ...change });
  const wanted = () => !document.hidden && live.get().status !== "paused";

  const later = (ms: number) => {
    timer = setTimeout(connect, ms);
  };

  async function connect() {
    const current = new AbortController();
    connection = current;
    let watchdog: ReturnType<typeof setTimeout> | undefined;
    // Three heartbeats with nothing at all: the connection is dead whatever the browser thinks.
    const alive = () => {
      clearTimeout(watchdog);
      watchdog = setTimeout(() => current.abort(), 3 * heartbeatMs);
    };
    let failure: unknown;
    try {
      alive();
      await readEvents("/api/v1/stream", {
        signal: current.signal,
        lastEventId,
        onOpen: () => set({ status: "live", gap: null }),
        onBytes: alive,
        onRetry: (ms) => {
          retryMs = ms;
        },
        onEvent: (event) => {
          // A gap has the id of the snapshot that repairs it: until that arrives, nothing has been caught up with.
          if (event.id && event.event !== "gap") lastEventId = event.id;
          live.set(applyEvent(live.get(), event, Date.now()));
        },
      });
    } catch (error) {
      failure = error;
    } finally {
      clearTimeout(watchdog);
    }
    if (connection !== current) return;
    connection = null;

    const status = failure instanceof ApiError ? failure.status : 0;
    if (status === 401 || status === 403) return set({ status: "disconnected" });
    if (status === 429) {
      set({ status: "disconnected" });
      return later(retryAfter(failure, limitedWaitMs));
    }
    set({ status: "reconnecting" });
    later(retryMs);
  }

  const close = () => {
    clearTimeout(timer);
    const open = connection;
    connection = null;
    open?.abort();
  };

  const follow = () => {
    close();
    if (wanted()) {
      set({ status: live.get().loaded ? "reconnecting" : "connecting" });
      connect();
    }
  };

  let wasPaused = false;
  const stopWatching = live.subscribe(() => {
    const paused = live.get().status === "paused";
    if (paused === wasPaused) return;
    wasPaused = paused;
    if (paused) close();
    else follow();
  });
  document.addEventListener("visibilitychange", follow);
  live.set(initial);
  follow();

  return () => {
    document.removeEventListener("visibilitychange", follow);
    stopWatching();
    close();
  };
}

/** Stops the live view on what it shows, or takes it up again from the last event. */
export function setLivePaused(paused: boolean) {
  live.set({ ...live.get(), status: paused ? "paused" : "reconnecting" });
}
