import { useQueryClient } from "@tanstack/react-query";
import { stringify } from "lossless-json";
import { LoaderCircleIcon } from "lucide-react";
import { type ReactNode, useEffect, useRef, useState } from "react";
import { Link } from "react-router";
import type { Problem } from "../../../generated/api";
import { ApiError } from "../../../lib/api";
import { useI18n } from "../../../lib/i18n";
import { useMe } from "../../../lib/me";
import { type Change, useMutationFlow } from "../../../lib/mutation-flow";
import type { MutationPath, MutationPlan } from "../../../lib/mutations";
import { UNDO_MS } from "../../../lib/pending";
import {
  AlertDialog,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "../../ui/alert-dialog";
import { Button, buttonVariants } from "../../ui/button";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "../../ui/dialog";
import { ConfirmGate } from "./confirm-gate";
import { ConsequenceList } from "./consequence-list";
import { RefusalNotice, StaleNotice } from "./notices";
import { PlanDiff } from "./plan-diff";

// The changes that cannot be undone, or may not be: an alert dialog, which a click outside does not close.
const alerting: MutationPath[] = [
  "/api/v1/topics/{topic}/delete",
  "/api/v1/flags/{flag}/enable",
  "/api/v1/topics/{topic}/ranges/{range}/seal",
];

/**
 * What a refusal offers: a preview of the same change (`again`, what a change that says nothing gets), nothing
 * (`none`, for one no preview can change), or an action of its own, such as a preview of another change. `problem`
 * is undefined for a refusal that carries none, as a request that never reached the node.
 */
export type Recover = (problem: Problem | undefined) => "again" | "none" | { label: string; onClick: () => void };

/**
 * One change, from preview to apply. Nothing is asked of the node until Preview; Apply sends what the preview
 * showed, with the `expected` it answered, so a state that moved since is refused rather than overwritten.
 */
export function MutationDialog<P extends MutationPath>({
  open,
  onOpenChange,
  change,
  title,
  description,
  form,
  ready = true,
  summary,
  recover,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  change: Change<P>;
  title: string;
  description?: string;
  /** What the change takes before it can be previewed, such as a policy's fields. */
  form?: ReactNode;
  /** Whether the form holds a change to preview. */
  ready?: boolean;
  /** What the preview shows in place of the fields the change sets, for one that sets none. */
  summary?: (plan: MutationPlan<P>) => ReactNode;
  /** What each refusal offers; without it, or for a refusal it does not name, a preview of the same change. */
  recover?: Recover;
}) {
  const i18n = useI18n();
  const { t } = i18n;
  const me = useMe();
  const client = useQueryClient();
  const { state, preview, confirm, reset } = useMutationFlow<P>(i18n, me.username);
  const [typed, setTyped] = useState("");

  // A preview shows one change: editing the form after it asks for a new one, never applies the old.
  const shape = stringify({ params: change.params, body: change.body });
  const shown = useRef(shape);
  useEffect(() => {
    if (shown.current === shape) return;
    shown.current = shape;
    setTyped("");
    if (state.step !== "applying") reset();
  }, [shape, state.step, reset]);

  // A change applied, or waiting out its undo window, has nothing more to show here.
  useEffect(() => {
    if (state.step === "done" || state.step === "deferred") {
      onOpenChange(false);
      reset();
    }
  }, [state.step, onOpenChange, reset]);

  const close = (next: boolean) => {
    if (next) return onOpenChange(true);
    // An apply on its way is not stopped by closing: its notice says how it ends.
    onOpenChange(false);
    if (state.step !== "applying") reset();
    setTyped("");
  };

  const again = () => {
    setTyped("");
    void preview(change);
  };

  const planned = state.step === "preview" || state.step === "applying" ? state : null;
  const gate = planned?.confirmation.typeName;
  const canApply = state.step === "preview" && (!gate || typed === gate);
  const irreversible = planned?.confirmation.tier === "irreversible";
  const sends = planned?.confirmation.tier === "send";
  const look = state.step === "unknown" ? change.unknown?.look : undefined;
  const recovery =
    state.step === "refused"
      ? (recover?.(state.error instanceof ApiError ? state.error.problem : undefined) ?? "again")
      : "again";

  const body = (
    <div className="grid gap-4">
      {/* An outcome nobody knows is looked at, never sent again from the same form. */}
      {state.step === "unknown" ? null : form}
      {state.step === "previewing" ? (
        <p role="status" className="flex items-center gap-2 text-sm text-muted-foreground">
          <LoaderCircleIcon aria-hidden="true" className="size-4 animate-spin" />
          {t("mutation.previewing")}
        </p>
      ) : null}
      {planned ? (
        <>
          {summary ? (
            summary(planned.dry.plan)
          ) : (
            <PlanDiff
              changes={planned.dry.plan.plan.changes}
              target={planned.dry.plan.target}
              sampledAt={(planned.dry.plan as { sampled_at?: string | null }).sampled_at ?? null}
            />
          )}
          <ConsequenceList items={planned.confirmation.consequences} />
          {gate ? <ConfirmGate name={gate} value={typed} onChange={setTyped} /> : null}
          <p className="text-xs text-muted-foreground">
            {planned.confirmation.undo
              ? t("confirm.undo_window", { seconds: UNDO_MS / 1000 })
              : irreversible
                ? t("confirm.no_undo")
                : t(sends ? "confirm.sent_at_once" : "confirm.at_once")}
          </p>
        </>
      ) : null}
      {state.step === "stale" ? (
        <StaleNotice mutation={mutationName(change.path)} problem={state.problem} onPreview={again} />
      ) : null}
      {state.step === "refused" ? (
        <RefusalNotice
          error={state.error}
          {...(recovery === "again" ? { onPreview: again } : {})}
          {...(typeof recovery === "object" ? { action: recovery } : {})}
        />
      ) : null}
      {state.step === "unknown" ? (
        <RefusalNotice
          unknown
          error={state.problem ? new ApiError(state.problem) : undefined}
          heading={change.unknown?.title}
          hint={change.unknown?.hint}
          {...(look
            ? {}
            : {
                onRefresh: () => {
                  for (const key of change.invalidates) void client.invalidateQueries({ queryKey: key });
                },
              })}
        />
      ) : null}
    </div>
  );

  const actions = (
    <>
      <Button variant="outline" onClick={() => close(false)}>
        {state.step === "unknown" ? t("common.close") : t("mutation.cancel")}
      </Button>
      {state.step === "idle" || state.step === "previewing" ? (
        <Button disabled={!ready || state.step === "previewing"} onClick={() => void preview(change)}>
          {t("mutation.preview")}
        </Button>
      ) : null}
      {planned ? (
        <Button
          variant={irreversible ? "destructive" : "default"}
          disabled={!canApply}
          onClick={() => void confirm(change)}
        >
          {state.step === "applying" ? <LoaderCircleIcon aria-hidden="true" className="size-4 animate-spin" /> : null}
          {sends
            ? t(state.step === "applying" ? "send.sending" : "send.send")
            : t(state.step === "applying" ? "mutation.applying" : "mutation.apply")}
        </Button>
      ) : null}
      {look ? (
        <Link to={look.path} className={buttonVariants()} onClick={() => close(false)}>
          {look.label}
        </Link>
      ) : null}
    </>
  );

  if (alerting.includes(change.path)) {
    return (
      <AlertDialog open={open} onOpenChange={close}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{title}</AlertDialogTitle>
            {description ? <AlertDialogDescription>{description}</AlertDialogDescription> : null}
          </AlertDialogHeader>
          {body}
          <AlertDialogFooter>{actions}</AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    );
  }
  return (
    <Dialog open={open} onOpenChange={close}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
          {description ? <DialogDescription>{description}</DialogDescription> : null}
        </DialogHeader>
        {body}
        <DialogFooter>{actions}</DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

const names: Record<MutationPath, string> = {
  "/api/v1/policies/{policy}/define": "policies.define",
  "/api/v1/policies/{policy}/delete": "policies.delete",
  "/api/v1/topics/{topic}/policy/bind": "topics.policy.bind",
  "/api/v1/topics/{topic}/records/send": "topics.records.send",
  "/api/v1/topics/{topic}/ranges/{range}/seal": "ranges.seal",
  "/api/v1/topics/{topic}/delete": "topics.delete",
  "/api/v1/flags/{flag}/enable": "flags.enable",
  "/api/v1/flags/{flag}/pause": "flags.pause",
  "/api/v1/sessions/{session}/revoke": "sessions.revoke",
  "/api/v1/users/{username}/sessions/revoke": "users.revoke_sessions",
  "/api/v1/lockouts/{username}/clear": "lockouts.clear",
};

/** The name a mutation's answers and audit entries carry. */
export const mutationName = (path: MutationPath) => names[path];
