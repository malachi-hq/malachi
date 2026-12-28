import type { ReactNode } from "react";
import { cn } from "../../lib/cn";
import { useI18n } from "../../lib/i18n";
import { type State, StateShape } from "./state";

/** The surface every part of a screen sits on. */
export function Panel({
  title,
  meta,
  actions,
  flush = false,
  className,
  children,
}: {
  title: string;
  meta?: ReactNode;
  actions?: ReactNode;
  /** Leaves the padding out, for a table that reaches the edges. */
  flush?: boolean;
  className?: string;
  children: ReactNode;
}) {
  return (
    <section
      aria-label={title}
      className={cn("flex min-w-0 flex-col rounded-lg border bg-card text-card-foreground", className)}
    >
      <header className="flex min-h-11 flex-wrap items-center gap-x-3 gap-y-2 border-b py-1.5 pr-3 pl-4">
        <h2 className="text-sm font-semibold tracking-(--tracking-section) text-muted-foreground uppercase">{title}</h2>
        {meta ? <span className="font-mono text-xs text-muted-foreground tabular-nums">{meta}</span> : null}
        {actions ? <div className="ml-auto flex flex-wrap items-center gap-2">{actions}</div> : null}
      </header>
      <div className={cn("min-w-0 flex-1", !flush && "p-4")}>{children}</div>
    </section>
  );
}

export type MetricProps = {
  label: string;
  /** Null is a measurement nobody took, which is not a zero. */
  value: string | null;
  of?: string | undefined;
  unit?: string | undefined;
  verdict?: string | undefined;
  verdictState?: State | undefined;
};

export function Metric({ label, value, of, unit, verdict, verdictState }: MetricProps) {
  const { t } = useI18n();
  return (
    <div className="min-w-0 rounded-lg border bg-card px-4 py-3.5">
      <dt className="truncate text-xs tracking-(--tracking-label) text-muted-foreground uppercase">{label}</dt>
      <dd className="mt-1 flex items-baseline gap-1 whitespace-nowrap tabular-nums">
        {value === null ? (
          <span className="text-base text-muted-foreground">{t("common.not_measured")}</span>
        ) : (
          <>
            <span className="text-2xl leading-none font-bold tracking-(--tracking-figure)">{value}</span>
            {of === undefined ? null : <span className="text-sm font-medium text-muted-foreground">/ {of}</span>}
            {unit ? <span className="text-sm font-medium text-muted-foreground">{unit}</span> : null}
          </>
        )}
      </dd>
      {verdict ? (
        <dd className="mt-1.5 flex items-center gap-1.5 text-xs text-muted-foreground">
          {verdictState ? <StateShape state={verdictState} /> : null}
          {verdict}
        </dd>
      ) : null}
    </div>
  );
}

/** The first layer of a list screen: figures, then panels, then the table. */
export function MetricStrip({ items }: { items: MetricProps[] }) {
  return (
    <dl className="grid grid-cols-[repeat(auto-fit,minmax(150px,1fr))] gap-3">
      {items.map((item) => (
        <Metric key={item.label} {...item} />
      ))}
    </dl>
  );
}

/** Names and values, for the details of one thing. */
export function Facts({ items }: { items: { label: string; value: ReactNode }[] }) {
  return (
    <dl className="grid grid-cols-[minmax(120px,auto)_minmax(0,1fr)] gap-x-6 gap-y-2 text-base">
      {items.map(({ label, value }) => (
        <div key={label} className="contents">
          <dt className="text-muted-foreground">{label}</dt>
          <dd className="font-mono text-sm break-words">{value}</dd>
        </div>
      ))}
    </dl>
  );
}
