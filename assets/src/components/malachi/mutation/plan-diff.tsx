import type { Change } from "../../../generated/api";
import { useI18n } from "../../../lib/i18n";
import { printJson } from "../../../lib/json";
import { Time } from "../time";

const shown = (value: unknown) => (value === null || value === undefined ? "∅" : printJson(value).replace(/\s+/g, " "));

/**
 * What the change sets, as from and to, and what the plan was computed against: its target, and when the state it
 * read was sampled. Values are printed as the server sent them; an integer a number cannot hold stays exact.
 */
export function PlanDiff({
  changes,
  target,
  sampledAt,
}: {
  changes: Change[];
  target: Record<string, unknown>;
  sampledAt?: string | null;
}) {
  const { t } = useI18n();
  return (
    <section aria-label={t("mutation.diff")} className="grid gap-2">
      {changes.length ? (
        <ul className="grid gap-1 rounded-md border bg-muted/40 p-2 font-mono text-xs">
          {changes.map(({ object, field, from, to }) => (
            <li key={`${object}\n${field}`} className="grid gap-0.5">
              <span className="text-muted-foreground">
                {object} · {field}
              </span>
              <span className="break-all">
                <del className="text-muted-foreground">{shown(from)}</del>
                <span aria-hidden="true"> → </span>
                <span className="sr-only">{t("mutation.becomes")}</span>
                <ins className="font-medium text-foreground no-underline">{shown(to)}</ins>
              </span>
            </li>
          ))}
        </ul>
      ) : (
        <p className="text-sm text-muted-foreground">{t("mutation.no_changes")}</p>
      )}
      <p className="text-xs text-muted-foreground">
        {t("mutation.computed_against", {
          target: Object.entries(target)
            .filter(([, value]) => value !== null && value !== undefined)
            .map(([name, value]) => `${name} ${String(value)}`)
            .join(", "),
        })}
        {sampledAt ? (
          <>
            {" · "}
            {t("mutation.sampled")} <Time value={sampledAt} />
          </>
        ) : null}
      </p>
    </section>
  );
}
