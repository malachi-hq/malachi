import { whenSessionEnds } from "./api";
import { createStore } from "./store";

/** How long a change with an undo window waits before it is sent. */
export const UNDO_MS = 5_000;

/** A change confirmed and not sent yet: it goes when its window ends, unless it is undone or cancelled first. */
export type PendingCommit = {
  id: string;
  /** What it is, for the notice that offers Undo. */
  label: string;
  send: () => Promise<void>;
  /** Says that it was not sent, and why: undone, or cancelled by a logout or another account. */
  dropped: (why: DropReason) => void;
};

export type DropReason = "undone" | "session_ended" | "account_changed" | "left";

type Scheduled = PendingCommit & { timer: ReturnType<typeof setTimeout> };

// The pending changes live beside the notices, not in a screen, so moving to another screen sends them all the same.
const scheduled = createStore<Scheduled[]>([]);
let next = 0;

/** Sends `commit` once `ms` have passed; answers its id, for `undo`. */
export function defer(commit: Omit<PendingCommit, "id">, ms = UNDO_MS): string {
  next += 1;
  const id = `pending-${next}`;
  const timer = setTimeout(() => {
    const taken = take(id);
    if (taken) void taken.send();
  }, ms);
  scheduled.set([...scheduled.get(), { ...commit, id, timer }]);
  return id;
}

function take(id: string): Scheduled | undefined {
  const found = scheduled.get().find((commit) => commit.id === id);
  if (found) {
    clearTimeout(found.timer);
    scheduled.set(scheduled.get().filter((commit) => commit.id !== id));
  }
  return found;
}

/** Undoes the change `id` before it is sent. False when it was sent already, or dropped. */
export function undo(id: string): boolean {
  const taken = take(id);
  taken?.dropped("undone");
  return taken !== undefined;
}

/** Drops every pending change, saying why: none of them is sent. */
export function dropAll(why: DropReason) {
  const all = scheduled.get();
  for (const { timer } of all) clearTimeout(timer);
  scheduled.set([]);
  for (const commit of all) commit.dropped(why);
}

/** How many changes wait to be sent. */
export const pendingCount = () => scheduled.get().length;

// A logout or a 401 drops them before anything else happens: nothing is sent on a credential that has ended.
whenSessionEnds(() => dropAll("session_ended"));

// Leaving the page while one waits asks first; one that is left anyway was never sent.
window.addEventListener("beforeunload", (event) => {
  if (pendingCount() > 0) event.preventDefault();
});
window.addEventListener("pagehide", () => {
  if (pendingCount() > 0) dropAll("left");
});
