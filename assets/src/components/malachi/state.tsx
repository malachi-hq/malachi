import { cn } from "../../lib/cn";
import { useI18n } from "../../lib/i18n";

// The worst comes last: a composite takes the colour of its worst member. Every state has a shape of its own as
// well as a colour and a word, so none of them is told by colour alone.
const states = {
  active: { color: "bg-state-active", tint: "bg-state-active/14 border-state-active/30", shape: "rounded-full" },
  sealed: { color: "bg-state-sealed", tint: "bg-state-sealed/14 border-state-sealed/30", shape: "rounded-[1.5px]" },
  unknown: {
    color: "border-[1.5px] border-state-unknown",
    tint: "bg-state-unknown/14 border-state-unknown/30",
    shape: "rounded-full",
  },
  behind: {
    color: "bg-state-behind",
    tint: "bg-state-behind/14 border-state-behind/30",
    shape: "[clip-path:polygon(0_0,100%_0,50%_100%)]",
  },
  fenced: {
    color: "bg-state-fenced",
    tint: "bg-state-fenced/14 border-state-fenced/30",
    shape: "[clip-path:polygon(50%_0,100%_50%,50%_100%,0_50%)]",
  },
  ahead: {
    color: "bg-state-ahead",
    tint: "bg-state-ahead/14 border-state-ahead/30",
    shape: "[clip-path:polygon(50%_0,100%_100%,0_100%)]",
  },
  blocked: {
    color: "bg-state-blocked",
    tint: "bg-state-blocked/14 border-state-blocked/30",
    shape: "h-[3px]! rounded-[1px]",
  },
  damaged: {
    color: "bg-state-damaged",
    tint: "bg-state-damaged/14 border-state-damaged/30",
    shape:
      "[clip-path:polygon(20%_0,50%_30%,80%_0,100%_20%,70%_50%,100%_80%,80%_100%,50%_70%,20%_100%,0_80%,30%_50%,0_20%)]",
  },
} as const;

export type State = keyof typeof states;
// The other vocabularies, each word drawn as the state it means for whoever is on call.
const synonyms: Record<string, State> = {
  failed: "damaged",
  // a node
  alive: "active",
  suspect: "behind",
  dead: "damaged",
  // the unread data of a group
  reserved: "active",
  extended: "behind",
  unreserved: "fenced",
  lost: "damaged",
  // a flag, a sample, a signal
  on: "active",
  paused: "fenced",
  fresh: "active",
  stale: "behind",
  ok: "active",
  // a state machine, a vnode
  current: "active",
  stuck: "damaged",
  formed: "active",
  unconfirmed: "unknown",
  info: "sealed",
  warning: "fenced",
  error: "damaged",
  // a blocked range, and where each copy of its segment ends
  recovering: "behind",
  down: "damaged",
  missing: "damaged",
  empty: "behind",
  unanswered: "unknown",
  unsupported: "unknown",
  unmeasured: "unknown",
  unavailable: "unknown",
};
const ranked = Object.keys(states) as State[];

/** The state a word of the server's maps to; a word this release does not know is drawn as unknown. */
export function toState(word: string): State {
  return synonyms[word] ?? (word in states ? (word as State) : "unknown");
}

export function worstState(all: State[]): State {
  return all.reduce((worst, state) => (ranked.indexOf(state) > ranked.indexOf(worst) ? state : worst), "active");
}

export function StateShape({ state, className }: { state: State; className?: string }) {
  return (
    <span
      aria-hidden="true"
      className={cn("inline-block size-2 shrink-0", states[state].color, states[state].shape, className)}
    />
  );
}

/** One state or several, `sealed+behind`, always with its word. */
export function StateBadge({ words, label }: { words: string[]; label?: string }) {
  const { tServer } = useI18n();
  const state = words.length > 0 ? worstState(words.map(toState)) : "unknown";
  const named = words.map((word) => {
    const key = `state.${word}`;
    const text = tServer(key);
    return text === key ? word : text;
  });
  return (
    <span
      className={cn(
        "inline-flex h-5 items-center gap-1.5 align-middle rounded-sm border px-1.5 font-mono text-xs whitespace-nowrap text-foreground",
        states[state].tint,
      )}
    >
      <StateShape state={state} className="size-1.5" />
      {label ?? (named.join("+") || tServer("state.unknown"))}
    </span>
  );
}
