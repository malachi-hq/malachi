import { type QueryClient, type QueryKey, useQueryClient } from "@tanstack/react-query";
import { useCallback, useEffect, useRef, useState } from "react";
import { followNotice, type NoticeAction, notify } from "../components/malachi/toaster";
import type { Problem } from "../generated/api";
import { ApiError, NotSentError, read } from "./api";
import { type Confirmation, confirmationFor } from "./confirmation";
import type { Translator } from "./i18n";
import {
  apply,
  type DryRun,
  dryRun,
  type MutationBody,
  type MutationParams,
  type MutationPath,
  type MutationResult,
} from "./mutations";
import { type DropReason, defer, undo } from "./pending";

// The notice of a deferred change is followed by its id until the change is answered: a count, unique in this tab,
// since nothing outside the tab ever reads it.
let deferredNotices = 0;

/**
 * Where a change stands, from the dialog's point of view. A dry run is only ever asked for by Preview; an apply,
 * once sent, is never stopped, and its outcome is said by a notice even after the dialog is gone.
 */
export type FlowState<P extends MutationPath> =
  | { step: "idle" }
  | { step: "previewing" }
  | { step: "preview"; dry: DryRun<P>; confirmation: Confirmation }
  | { step: "applying"; dry: DryRun<P>; confirmation: Confirmation }
  | { step: "stale"; problem: Problem }
  | { step: "refused"; error: unknown }
  | { step: "unknown"; problem?: Problem }
  | { step: "done"; result: MutationResult<P> }
  | { step: "deferred" };

/** How a commit ended. */
export type Outcome<P extends MutationPath> =
  | { kind: "done"; result: MutationResult<P> }
  | { kind: "stale"; problem: Problem }
  | { kind: "refused"; error: unknown }
  | { kind: "unknown"; problem?: Problem }
  | { kind: "not_sent"; why: DropReason | "me_unavailable" };

export type Change<P extends MutationPath> = {
  path: P;
  params: MutationParams<P>;
  body: MutationBody<P>;
  /** What the change is, in the reader's words: the notices name it. */
  label: string;
  /** The reads it changes, refreshed once it is applied. */
  invalidates: QueryKey[];
  /** What the notice of its success says, for a change whose result is what the reader came for. */
  done?: (result: MutationResult<P>) => { title: string; description: string; actions: NoticeAction[] };
  /** What to say, and where to look, when nobody knows whether it happened. */
  unknown?: { title: string; hint: string; look: { label: string; path: string } };
};

const auditPath = (auditId: string) => `/access?tab=audit&audit_id=${encodeURIComponent(auditId)}`;

/** The notice's buttons for an answer that carries an audit id: copy it, and open it in Access > Audit. */
export function auditActions(auditId: string | undefined, { t }: Translator) {
  if (!auditId) return [];
  return [
    { label: t("mutation.copy_audit"), onClick: () => void navigator.clipboard?.writeText(auditId) },
    { label: t("mutation.open_audit"), onClick: () => followNotice(auditPath(auditId)), closes: true },
  ];
}

// `outcome_unknown` on a problem says the change may have been applied: never "nothing was applied" then. A seal that
// failed after it fenced a copy has applied part of itself, which cannot be undone either.
const mayHaveApplied = (problem: Problem) =>
  problem.reason === "outcome_unknown" || problem.type === "errors.ranges.seal_interrupted";

/** How old what the node answers from may be: the broker's copy of the metadata, and the console's sample of it. */
export const samplesTurnMs = 2_100;

// The read right after a change is answered from before it, and the next one of a list may be 10 seconds away.
function refresh(client: QueryClient, keys: QueryKey[]) {
  const read = () => {
    for (const key of keys) void client.invalidateQueries({ queryKey: key });
  };
  read();
  if (keys.length > 0) setTimeout(read, samplesTurnMs);
}

/**
 * Sends `change` with the `expected` its dry run answered, and says how it ended in a notice whose id is `notice`.
 * A deferred commit first checks that the same account is still signed in: another tab may have signed in as
 * someone else meanwhile, and the change would go out on that account's cookie.
 */
export async function commit<P extends MutationPath>(
  change: Change<P>,
  expected: unknown,
  {
    client,
    i18n,
    notice,
    username,
    inline = () => false,
  }: {
    client: QueryClient;
    i18n: Translator;
    notice: string;
    username?: string | null;
    /** Whether a dialog still open says a refusal itself, in place of a notice. */
    inline?: () => boolean;
  },
): Promise<Outcome<P>> {
  const { t, tServer } = i18n;
  const what = change.label;
  const outcome = await send(change, expected, username);
  if ((outcome.kind === "stale" || outcome.kind === "refused") && inline()) return outcome;

  switch (outcome.kind) {
    case "done": {
      refresh(client, change.invalidates);
      const auditId = (outcome.result as { audit_id?: string }).audit_id;
      const said = change.done?.(outcome.result);
      notify({
        id: notice,
        title: said?.title ?? t("mutation.done", { what }),
        ...(said || auditId
          ? { description: said?.description ?? t("mutation.audit_id", { audit_id: auditId ?? "" }) }
          : {}),
        actions: [...(said?.actions ?? []), ...auditActions(auditId, i18n)],
        timeout: 10_000,
      });
      break;
    }
    case "stale":
      notify({
        id: notice,
        title: t("mutation.stale_title", { what }),
        description: t("mutation.stale_hint"),
        actions: auditActions(outcome.problem.audit_id as string | undefined, i18n),
        timeout: 0,
        urgent: true,
      });
      break;
    case "refused": {
      const problem = outcome.error instanceof ApiError ? outcome.error.problem : undefined;
      notify({
        id: notice,
        title: t("mutation.refused_title", { what }),
        description: problem ? tServer(problem.type, problem) : t("error.unexpected"),
        actions: auditActions(problem?.audit_id as string | undefined, i18n),
        timeout: 0,
        urgent: true,
      });
      break;
    }
    case "unknown": {
      const { unknown } = change;
      // what it changed, if it did, is read again: the way to find out is to look
      refresh(client, change.invalidates);
      notify({
        id: notice,
        title: t("mutation.unknown_title", { what }),
        description: unknown?.hint ?? t("mutation.unknown_hint"),
        actions: [
          ...(unknown
            ? [{ label: unknown.look.label, onClick: () => followNotice(unknown.look.path), closes: true }]
            : []),
          ...auditActions(outcome.problem?.audit_id as string | undefined, i18n),
        ],
        timeout: 0,
        urgent: true,
      });
      break;
    }
    case "not_sent":
      notify({ id: notice, title: t(`mutation.not_sent.${outcome.why}`, { what }), timeout: 0 });
      break;
  }
  return outcome;
}

async function send<P extends MutationPath>(
  change: Change<P>,
  expected: unknown,
  username: string | null | undefined,
): Promise<Outcome<P>> {
  if (username !== undefined) {
    try {
      const me = await read("/api/v1/me");
      if (me.username !== username) return { kind: "not_sent", why: "account_changed" };
    } catch (error) {
      const ended = error instanceof DOMException && error.name === "AbortError";
      return { kind: "not_sent", why: ended ? "session_ended" : "me_unavailable" };
    }
  }
  try {
    return { kind: "done", result: await apply(change.path, change.params, change.body, expected) };
  } catch (error) {
    if (error instanceof NotSentError) return { kind: "not_sent", why: "session_ended" };
    if (!(error instanceof ApiError)) return { kind: "unknown" };
    const { problem } = error;
    if (problem.type === "errors.mutations.state_changed") return { kind: "stale", problem };
    // a proxy that gave up on the node cannot say whether the change was made
    if (mayHaveApplied(problem) || (!error.explained && problem.status >= 500)) return { kind: "unknown", problem };
    return { kind: "refused", error };
  }
}

/** The dialog side of a change: preview, confirm, apply. */
export function useMutationFlow<P extends MutationPath>(i18n: Translator, username: string | null) {
  const client = useQueryClient();
  const [state, setState] = useState<FlowState<P>>({ step: "idle" });
  const previewing = useRef<AbortController | null>(null);
  const sending = useRef(false);
  const mounted = useRef(true);

  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
      previewing.current?.abort();
    };
  }, []);

  const update = useCallback((next: FlowState<P>) => {
    if (mounted.current) setState(next);
  }, []);

  /** Asks for the dry run of `change`, stopping one still on its way. */
  const preview = useCallback(
    async (change: Change<P>) => {
      previewing.current?.abort();
      const controller = new AbortController();
      previewing.current = controller;
      update({ step: "previewing" });
      try {
        const dry = await dryRun(change.path, change.params, change.body, controller.signal);
        if (controller.signal.aborted) return;
        update({ step: "preview", dry, confirmation: confirmationFor(change.path, dry.plan) });
      } catch (error) {
        if (controller.signal.aborted) return;
        update(
          error instanceof ApiError && error.problem.type === "errors.mutations.state_changed"
            ? { step: "stale", problem: error.problem }
            : { step: "refused", error },
        );
      } finally {
        if (previewing.current === controller) previewing.current = null;
      }
    },
    [update],
  );

  /** Applies what the preview showed: at once, or after the undo window, as its confirmation says. */
  const confirm = useCallback(
    async (change: Change<P>) => {
      if (state.step !== "preview" || sending.current) return;
      const { dry, confirmation } = state;
      // What the typed name acknowledged goes with the apply, never with the preview that showed it.
      const sent = confirmation.accept ? { ...change, body: { ...change.body, ...confirmation.accept } } : change;

      if (confirmation.undo) {
        const notice = `mutation-deferred-${++deferredNotices}`;
        const id = defer({
          label: change.label,
          send: async () => {
            // The window is over: the notice stops offering an undo that can no longer stop it.
            notify({ id: notice, title: i18n.t("mutation.sending", { what: change.label }), timeout: 0 });
            await commit(sent, dry.expected, { client, i18n, notice, username });
          },
          dropped: (why) => notify({ id: notice, title: i18n.t(`mutation.not_sent.${why}`, { what: change.label }) }),
        });
        notify({
          id: notice,
          title: i18n.t("mutation.pending", { what: change.label }),
          actions: [{ label: i18n.t("mutation.undo"), onClick: () => undo(id) }],
          timeout: 0,
        });
        update({ step: "deferred" });
        return;
      }

      sending.current = true;
      update({ step: "applying", dry, confirmation });
      const notice = `mutation-${dry.plan.audit_id}`;
      const outcome = await commit(sent, dry.expected, { client, i18n, notice, inline: () => mounted.current });
      sending.current = false;
      update(settled(outcome));
    },
    [state, client, i18n, username, update],
  );

  const reset = useCallback(() => {
    previewing.current?.abort();
    update({ step: "idle" });
  }, [update]);

  return { state, preview, confirm, reset };
}

function settled<P extends MutationPath>(outcome: Outcome<P>): FlowState<P> {
  switch (outcome.kind) {
    case "done":
      return { step: "done", result: outcome.result };
    case "stale":
      return { step: "stale", problem: outcome.problem };
    case "refused":
      return { step: "refused", error: outcome.error };
    case "unknown":
      return outcome.problem ? { step: "unknown", problem: outcome.problem } : { step: "unknown" };
    case "not_sent":
      return { step: "idle" };
  }
}
