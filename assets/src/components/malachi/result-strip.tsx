import { ArrowRightIcon, SquareIcon } from "lucide-react";
import { formatBytes, formatDuration, formatInt } from "../../lib/format";
import { type TextKey, useI18n } from "../../lib/i18n";
import type { Scan } from "../../lib/scan";
import { Button } from "../ui/button";
import { type State, StateShape } from "./state";

/** How a search stands, in words. Only one of the endings is the end of the data. */
export function ending({ status, reason }: Pick<Scan, "status" | "reason">): { text: TextKey; state: State } {
  if (status === "running") return { text: "scan.running", state: "active" };
  if (status === "done" && reason === "exhausted") return { text: "scan.exhausted", state: "sealed" };
  if (status === "done" && reason) return { text: `scan.${reason}`, state: "fenced" };
  if (status === "failed") return { text: "scan.failed", state: "damaged" };
  return { text: "scan.stopped", state: "unknown" };
}

/** The four figures of a search, never a percentage: nobody knows how much there is to read. */
export function ResultStrip({ scan, onStop, onProceed }: { scan: Scan; onStop: () => void; onProceed: () => void }) {
  const { t } = useI18n();
  const { text, state } = ending(scan);
  const running = scan.status === "running";
  const waitsOn = running && scan.phase ? scan.phase.ranges.map((range) => formatInt(range)).join(", ") : "";
  const over = scan.reason === "exhausted" || scan.reason === "revoked";
  const figures = [
    { label: t("scan.matching"), value: formatInt(scan.matching) },
    { label: t("scan.scanned"), value: formatInt(scan.scanned) },
    { label: t("scan.consumed"), value: formatBytes(scan.consumed) },
    { label: t("scan.elapsed"), value: formatDuration(scan.elapsed) },
  ];
  return (
    <div className="flex min-h-10 flex-wrap items-center gap-x-5 gap-y-2 rounded-md bg-muted px-3 py-1">
      <span className="flex items-center gap-1.5 text-sm font-medium">
        <StateShape state={state} />
        <span role="status">{t(text)}</span>
        {waitsOn ? (
          <span className="font-normal text-muted-foreground">
            {t(scan.phase?.seeking ? "scan.seeking" : "scan.reading", { ranges: waitsOn })}
          </span>
        ) : null}
      </span>
      <dl className="flex flex-wrap items-baseline gap-x-5 gap-y-1">
        {figures.map(({ label, value }) => (
          <div key={label} className="flex items-baseline gap-1.5 whitespace-nowrap">
            <dt className="text-xs text-muted-foreground">{label}</dt>
            <dd className="font-mono text-sm font-semibold tabular-nums">{value}</dd>
          </div>
        ))}
      </dl>
      <div className="ml-auto">
        {running ? (
          <Button size="sm" variant="outline" onClick={onStop}>
            <SquareIcon aria-hidden="true" />
            {t("scan.stop")}
          </Button>
        ) : over ? null : (
          <Button size="sm" variant="outline" onClick={onProceed}>
            {t(scan.reason === "limit" ? "scan.next" : "scan.continue")}
            <ArrowRightIcon aria-hidden="true" />
          </Button>
        )}
      </div>
    </div>
  );
}
