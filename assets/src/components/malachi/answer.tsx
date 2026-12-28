import type { ReactNode } from "react";
import type { Role } from "../../generated/api";
import { ApiError } from "../../lib/api";
import { useI18n } from "../../lib/i18n";
import type { Coverage } from "../../lib/queries";
import { Skeleton } from "../ui/skeleton";
import { CoverageNotice, Denied, InlineError } from "./notices";

type AnswerQuery<T> = { data: T | undefined; error: unknown; refetch: () => unknown };

/**
 * The one place that decides which state a part of a screen is in: loading, failed, denied, empty or showing data.
 * Data already read stays on the screen when a refresh fails, marked as what it is.
 */
export function Answer<T>({
  query,
  what,
  coverage,
  loading = <LinesSkeleton />,
  isEmpty,
  empty,
  children,
}: {
  query: AnswerQuery<T>;
  /** What is being shown, for the error that takes its place. */
  what: string;
  coverage?: (data: T) => Coverage;
  loading?: ReactNode;
  isEmpty?: (data: T) => boolean;
  empty?: ReactNode;
  children: (data: T) => ReactNode;
}) {
  const { t } = useI18n();
  const { data, error } = query;
  const reload = () => void query.refetch();
  const refused = error instanceof ApiError && error.problem.type === "errors.auth.missing_role" ? error.problem : null;

  if (refused) return <Denied requiredRole={refused.required_role as Role} role={refused.role ?? null} />;
  if (data === undefined) {
    if (!error) {
      return (
        <div role="status" aria-label={t("common.loading", { what })}>
          {loading}
        </div>
      );
    }
    return (
      <div className="p-4">
        <InlineError title={t("error.load", { what })} error={error} onRetry={reload} />
      </div>
    );
  }
  const covered = coverage?.(data) ?? {};
  const notice = <CoverageNotice coverage={covered} error={error} onReload={reload} />;
  return (
    <div className="grid grid-cols-1 gap-3">
      <div className="px-3 pt-3 empty:hidden">{notice}</div>
      {isEmpty?.(data) ? empty : children(data)}
    </div>
  );
}

export function LinesSkeleton({ lines = 6 }: { lines?: number }) {
  return (
    <div className="grid gap-3 p-4">
      {Array.from({ length: lines }, (_, line) => (
        // biome-ignore lint/suspicious/noArrayIndexKey: the lines are identical and never move
        <Skeleton key={line} className="h-4" />
      ))}
    </div>
  );
}
