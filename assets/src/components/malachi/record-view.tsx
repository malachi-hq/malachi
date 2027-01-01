import { DownloadIcon } from "lucide-react";
import type { Record as StoredRecord } from "../../generated/api";
import { readUrl } from "../../lib/api";
import { formatBytes, formatInt } from "../../lib/format";
import { useI18n } from "../../lib/i18n";
import { onOneLine, preview } from "../../lib/payload";
import { buttonVariants } from "../ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../ui/table";
import { CopyButton, CursorChip } from "./cursor-chip";
import { SheetPart } from "./detail-sheet";
import { Facts } from "./panel";
import { Payload } from "./payload";
import { Time } from "./time";

/** When the producer says it wrote the record: a date, or the bare number when no date holds it. */
export function RecordTime({ record: { timestamp, timestamp_ms } }: { record: StoredRecord }) {
  return timestamp === null ? (
    <span className="font-mono text-xs">{formatInt(timestamp_ms)} ms</span>
  ) : (
    <Time value={timestamp} />
  );
}

/** The whole value as a file, which is the only way out for one too large to show. */
export function DownloadValue({ topic, cursor }: { topic: string; cursor: string }) {
  const { t } = useI18n();
  return (
    <a
      // built here and not taken from the record, so what a node says never chooses where a link goes
      href={readUrl("/api/v1/topics/{topic}/records/{cursor}/value", { params: { topic, cursor } })}
      download
      className={buttonVariants({ size: "sm", variant: "outline" })}
    >
      <DownloadIcon aria-hidden="true" />
      {t("record.download")}
    </a>
  );
}

/** One record in full, on its own page or beside the list. */
export function RecordView({ record }: { record: StoredRecord }) {
  const { t } = useI18n();
  return (
    <>
      <Facts
        items={[
          { label: t("record.written"), value: <RecordTime record={record} /> },
          { label: t("range.label"), value: formatInt(record.range) },
          { label: t("record.size"), value: formatBytes(record.size) },
          { label: t("cursor.label"), value: <CursorChip cursor={record.cursor} /> },
        ]}
      />
      <SheetPart title={t("record.key")}>
        {record.key === null ? (
          <p className="text-sm text-muted-foreground">{t("record.no_key")}</p>
        ) : (
          <Payload payload={record.key} label={t("record.key")} copy={t("record.copy_key")} />
        )}
      </SheetPart>
      <SheetPart title={t("record.value")}>
        {record.value === null ? (
          <p className="text-sm text-muted-foreground">{t("record.too_large", { size: formatBytes(record.size) })}</p>
        ) : (
          <Payload payload={record.value} label={t("record.value")} copy={t("record.copy_value")} />
        )}
      </SheetPart>
      {record.headers.length > 0 ? (
        <SheetPart title={t("record.headers")}>
          <Table aria-label={t("record.headers")}>
            <TableHeader>
              <TableRow>
                <TableHead>{t("record.header_name")}</TableHead>
                <TableHead>{t("record.value")}</TableHead>
                <TableHead>
                  <span className="sr-only">{t("common.actions")}</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {record.headers.map(({ name, value }, index) => (
                // biome-ignore lint/suspicious/noArrayIndexKey: a name may come twice, and the list never changes
                <TableRow key={index}>
                  <TableCell className="font-mono text-sm">{preview(name)}</TableCell>
                  <TableCell className="font-mono text-sm break-all whitespace-normal">{preview(value)}</TableCell>
                  <TableCell className="text-right">
                    <CopyButton
                      text={() => onOneLine(value)}
                      label={t("record.copy_header", { name: preview(name) })}
                    />
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </SheetPart>
      ) : null}
    </>
  );
}
