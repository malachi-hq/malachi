import { CircleAlertIcon, RotateCwIcon, TriangleAlertIcon } from "lucide-react";
import type { Problem } from "../../../generated/api";
import { type Translator, useI18n } from "../../../lib/i18n";
import { printJson } from "../../../lib/json";
import { Button } from "../../ui/button";
import { describeError } from "../notices";

type Changed = { path: string[]; expected: unknown; actual: unknown };

/** The name of a path of `expected`: its own text when there is one, else the path itself. */
export function pathLabel(mutation: string, path: string[], { t, tServer }: Translator): string {
  if (path.length === 0) return t("mutation.changed.everything");
  const key = `mutation.changed.${mutation}.${path.join(".")}`;
  const text = tServer(key);
  return text === key ? path.join(" › ") : text;
}

const shown = (value: unknown) => (value === null || value === undefined ? "∅" : printJson(value).replace(/\s+/g, " "));

/**
 * A 409: the state moved since the preview, so nothing was applied. It names what moved, or says it moved and came
 * back, and offers to preview again.
 */
export function StaleNotice({
  mutation,
  problem,
  onPreview,
}: {
  mutation: string;
  problem: Problem;
  onPreview: () => void;
}) {
  const i18n = useI18n();
  const { t } = i18n;
  const changes = (problem.changes as Changed[] | undefined) ?? [];
  return (
    <div role="alert" className="grid gap-2 rounded-md border border-state-fenced/35 bg-state-fenced/8 p-3">
      <div className="flex items-start gap-2">
        <TriangleAlertIcon aria-hidden="true" className="mt-0.5 size-4 shrink-0 text-state-fenced" />
        <div className="min-w-0 flex-1">
          <div className="text-base font-medium">{t("mutation.stale_heading")}</div>
          <div className="mt-0.5 text-sm">
            {problem.reason === "changed_and_restored" ? t("mutation.changed_and_restored") : t("mutation.stale_hint")}
          </div>
        </div>
      </div>
      {changes.length ? (
        <ul className="grid gap-1 font-mono text-xs">
          {changes.map(({ path, expected, actual }) => (
            <li key={path.join("\n")}>
              <span className="font-sans font-medium">{pathLabel(mutation, path, i18n)}</span>:{" "}
              {t("mutation.was_now", { was: shown(expected), now: shown(actual) })}
            </li>
          ))}
        </ul>
      ) : null}
      <div>
        <Button size="sm" variant="outline" onClick={onPreview}>
          <RotateCwIcon aria-hidden="true" />
          {t("mutation.preview_again")}
        </Button>
      </div>
    </div>
  );
}

/**
 * Any other refusal, in the reader's words. When the answer says the change may have been applied, it says to look
 * again and offers a refresh, never a retry: a second apply could do it twice.
 */
export function RefusalNotice({
  error,
  unknown = false,
  heading,
  hint,
  onPreview,
  onRefresh,
  action,
}: {
  error?: unknown;
  unknown?: boolean;
  /** What an unknown outcome is called, and what to do about it, when the change has its own words. */
  heading?: string | undefined;
  hint?: string | undefined;
  onPreview?: () => void;
  onRefresh?: () => void;
  /** What the change offers for this refusal in place of a preview of the same. */
  action?: { label: string; onClick: () => void } | undefined;
}) {
  const i18n = useI18n();
  const { t } = i18n;
  const described = error ? describeError(error, i18n) : undefined;
  return (
    <div
      role="alert"
      className="flex items-start gap-2.5 rounded-md border border-state-damaged/35 bg-state-damaged/8 p-3"
    >
      <CircleAlertIcon aria-hidden="true" className="mt-0.5 size-4 shrink-0 text-state-damaged" />
      <div className="min-w-0 flex-1">
        <div className="text-base font-medium">
          {unknown ? (heading ?? t("mutation.unknown_heading")) : t("mutation.refused_heading")}
        </div>
        {/* The words of a refusal say to try again, which is what must not be done when nobody knows. */}
        {described && !unknown ? <div className="mt-0.5 text-sm break-words">{described.message}</div> : null}
        {unknown ? <div className="mt-0.5 text-sm">{hint ?? t("mutation.unknown_hint")}</div> : null}
        {described?.detail ? (
          <div className="mt-0.5 font-mono text-xs break-words text-muted-foreground">{described.detail}</div>
        ) : null}
      </div>
      {unknown && onRefresh ? (
        <Button size="sm" variant="outline" onClick={onRefresh}>
          <RotateCwIcon aria-hidden="true" />
          {t("common.reload")}
        </Button>
      ) : null}
      {!unknown && action ? (
        <Button size="sm" variant="outline" onClick={action.onClick}>
          <RotateCwIcon aria-hidden="true" />
          {action.label}
        </Button>
      ) : null}
      {!unknown && !action && onPreview ? (
        <Button size="sm" variant="outline" onClick={onPreview}>
          <RotateCwIcon aria-hidden="true" />
          {t("mutation.preview_again")}
        </Button>
      ) : null}
    </div>
  );
}
