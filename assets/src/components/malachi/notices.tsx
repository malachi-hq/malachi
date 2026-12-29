import { CircleAlertIcon, LockIcon, type LucideIcon, RotateCwIcon, SearchIcon, TriangleAlertIcon } from "lucide-react";
import type { ReactNode } from "react";
import { ApiError, UnreachableError } from "../../lib/api";
import { type Translator, useI18n } from "../../lib/i18n";
import type { Coverage } from "../../lib/queries";
import { Button } from "../ui/button";
import { Time } from "./time";

/** What went wrong, in the reader's language. */
export function describeError(error: unknown, { t, tServer }: Translator): { message: string; detail?: string } {
  if (error instanceof ApiError) {
    const { type, status, retry_after_ms, audit_id } = error.problem;
    const members = { ...error.problem, seconds: Math.ceil(Number(retry_after_ms ?? 0) / 1000) };
    const detail = [`HTTP ${status}`, audit_id ? `audit ${audit_id}` : ""].filter(Boolean).join(" · ");
    return { message: tServer(type, members), detail };
  }
  if (error instanceof UnreachableError) return { message: t("error.unreachable") };
  return { message: t("error.unexpected"), detail: String(error) };
}

/** A part of the screen that could not be loaded, said in place: the rest stays usable. */
export function InlineError({ title, error, onRetry }: { title: string; error: unknown; onRetry?: () => void }) {
  const i18n = useI18n();
  const { message, detail } = describeError(error, i18n);
  return (
    <div
      role="alert"
      className="flex items-start gap-2.5 rounded-md border border-state-damaged/35 bg-state-damaged/8 p-3"
    >
      <CircleAlertIcon aria-hidden="true" className="mt-0.5 size-4 shrink-0 text-state-damaged" />
      <div className="min-w-0 flex-1">
        <div className="text-base font-medium">{title}</div>
        <div className="mt-0.5 text-sm break-words">{message}</div>
        {detail ? <div className="mt-0.5 font-mono text-xs break-words text-muted-foreground">{detail}</div> : null}
      </div>
      {onRetry ? (
        <Button size="sm" variant="outline" onClick={onRetry}>
          <RotateCwIcon aria-hidden="true" />
          {i18n.t("common.retry")}
        </Button>
      ) : null}
    </div>
  );
}

/** Nothing to show, and what to do about it. */
export function EmptyState({
  icon: Icon = SearchIcon,
  title,
  description,
  action,
}: {
  icon?: LucideIcon;
  title: string;
  description?: ReactNode;
  action?: ReactNode;
}) {
  return (
    <div className="flex flex-col items-center gap-1.5 px-4 py-10 text-center">
      <Icon aria-hidden="true" className="size-5 text-muted-foreground" />
      <div className="mt-1 text-base font-medium">{title}</div>
      {description ? <div className="max-w-md text-sm text-pretty text-muted-foreground">{description}</div> : null}
      {action ? <div className="mt-2">{action}</div> : null}
    </div>
  );
}

/** A screen the reader's role does not reach, naming the role that does. */
export function Denied({ requiredRole, role }: { requiredRole: string; role: string | null }) {
  const { t } = useI18n();
  return (
    <EmptyState
      icon={LockIcon}
      title={t("denied.title", { required_role: requiredRole })}
      description={role ? t("denied.role", { role }) : t("denied.no_role")}
    />
  );
}

function Notice({ children, action }: { children: ReactNode; action?: ReactNode }) {
  return (
    <div className="flex items-start gap-2 text-sm">
      <TriangleAlertIcon aria-hidden="true" className="mt-0.5 size-4 shrink-0 text-state-fenced" />
      <span className="min-w-0 flex-1">{children}</span>
      {action}
    </div>
  );
}

/** Whether some node's part is missing from an answer, so a figure over all of them is of fewer. */
export const lacksNodes = ({ unanswered_nodes, unsupported_nodes, membership }: Coverage) =>
  Boolean(unanswered_nodes?.length || unsupported_nodes?.length || membership?.state === "unavailable");

/** What an answer leaves out, when it leaves something out: silent nodes, an old sample, a walk with holes. */
export function CoverageNotice({
  coverage,
  error,
  onReload,
}: {
  coverage: Coverage;
  /** The refresh that failed after this answer. */
  error?: unknown;
  onReload: () => void;
}) {
  const i18n = useI18n();
  const { t, tCount } = i18n;
  const silent = coverage.unanswered_nodes ?? [];
  const old = coverage.unsupported_nodes ?? [];
  const coordinators = Number(coverage.unanswered_coordinators ?? 0);
  const list = (nodes: string[]) => nodes.join(", ");
  const reload = (
    <Button size="sm" variant="outline" onClick={onReload}>
      {t("common.reload")}
    </Button>
  );
  const notices = [
    error ? (
      <Notice key="error" action={reload}>
        {t("coverage.refresh_failed", { reason: describeError(error, i18n).message })}
      </Notice>
    ) : null,
    silent.length > 0 ? (
      <Notice key="silent">{tCount("coverage.unanswered", silent.length, { nodes: list(silent) })}</Notice>
    ) : null,
    old.length > 0 ? (
      <Notice key="old">{tCount("coverage.unsupported", old.length, { nodes: list(old) })}</Notice>
    ) : null,
    coordinators > 0 ? <Notice key="coordinators">{tCount("coverage.coordinators", coordinators)}</Notice> : null,
    coverage.membership?.state === "unavailable" ? <Notice key="membership">{t("coverage.membership")}</Notice> : null,
    coverage.stale ? (
      <Notice key="stale">
        {t("coverage.stale")} {coverage.sampled_at ? <Time value={coverage.sampled_at} /> : null}
      </Notice>
    ) : null,
    coverage.complete === false && silent.length === 0 && old.length === 0 ? (
      <Notice key="incomplete" action={reload}>
        {t("coverage.incomplete")}
      </Notice>
    ) : null,
  ].filter(Boolean);
  if (notices.length === 0) return null;
  return (
    <div role="status" className="grid gap-2 rounded-md border border-state-fenced/35 bg-state-fenced/8 p-3">
      {notices}
    </div>
  );
}
