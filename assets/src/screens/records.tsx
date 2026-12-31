import { SearchIcon } from "lucide-react";
import { type FormEvent, memo, type ReactNode, useEffect, useId, useState } from "react";
import { Link, useSearchParams } from "react-router";
import { LinesSkeleton } from "../components/malachi/answer";
import { CopyButton, CursorChip } from "../components/malachi/cursor-chip";
import { DetailSheet } from "../components/malachi/detail-sheet";
import { EmptyState, InlineError } from "../components/malachi/notices";
import { Panel } from "../components/malachi/panel";
import { DownloadValue, RecordTime, RecordView } from "../components/malachi/record-view";
import { ResultStrip } from "../components/malachi/result-strip";
import { Segmented } from "../components/malachi/segmented";
import { TopicScreen } from "../components/malachi/topic-screen";
import { Button, buttonVariants } from "../components/ui/button";
import { Input } from "../components/ui/input";
import { NativeSelect, NativeSelectOption } from "../components/ui/native-select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import type { Record as StoredRecord } from "../generated/api";
import { formatBytes, formatInt, formatTime } from "../lib/format";
import { useI18n } from "../lib/i18n";
import { preview } from "../lib/payload";
import { usePreferences } from "../lib/preferences";
import { useRead } from "../lib/queries";
import { isRowClick } from "../lib/row-click";
import { createScan, type Scan, type ScanQuery, type ScanRow } from "../lib/scan";
import { useStore } from "../lib/store";
import { to } from "../sections";

export function RecordsScreen() {
  const { t } = useI18n();
  return <TopicScreen title={t("nav.records")}>{(topic) => <Search key={topic} topic={topic} />}</TopicScreen>;
}

function Search({ topic }: { topic: string }) {
  const [, setSearch] = useSearchParams();
  const [scan] = useState(createScan);
  const state = useStore(scan.store);
  // a search nobody looks at any more would go on reading, and hold its place on every node it reads
  useEffect(() => scan.stop, [scan]);
  const start = (query: ScanQuery) => {
    setSearch(Object.fromEntries(Object.entries(query).map(([name, value]) => [name, String(value)])), {
      replace: true,
    });
    scan.start(query);
  };
  return (
    <>
      <FindPanel topic={topic} onSearch={start} />
      <Results topic={topic} scan={state} onStop={scan.stop} onProceed={scan.proceed} />
    </>
  );
}

const seeks = ["latest", "earliest", "timestamp", "at_cursor", "after_cursor"] as const;
type Seek = (typeof seeks)[number];
const limits = ["50", "100", "500"];

/** The value a date field takes for a moment, in the timezone the reader chose; empty for what is no moment. */
export function fieldTime(at: string | null, timezone: "utc" | "browser"): string {
  return at && !Number.isNaN(Date.parse(at)) ? formatTime(at, timezone).slice(0, 19) : "";
}

/** Nothing is read until the button is pressed, not even from a link: each search reads data and is audited. */
function FindPanel({ topic, onSearch }: { topic: string; onSearch: (query: ScanQuery) => void }) {
  const { t } = useI18n();
  const { timezone } = usePreferences();
  const [asked] = useSearchParams();
  const ranges = useRead("/api/v1/topics/{topic}/ranges", { params: { topic }, query: { page_size: 1000 } });
  const [seek, setSeek] = useState<Seek>(seeks.find((name) => name === asked.get("seek")) ?? "latest");
  const [at, setAt] = useState(() => fieldTime(asked.get("at"), timezone));
  const [cursor, setCursor] = useState(asked.get("cursor") ?? "");
  const [match, setMatch] = useState<"key" | "key_prefix">(asked.has("key_prefix") ? "key_prefix" : "key");
  const [key, setKey] = useState(asked.get("key") ?? asked.get("key_prefix") ?? "");
  const [encoding, setEncoding] = useState<"utf8" | "base64">(
    asked.get("key_encoding") === "base64" ? "base64" : "utf8",
  );
  const [range, setRange] = useState(asked.get("range") ?? "");
  const [limit, setLimit] = useState(limits.find((count) => count === asked.get("limit")) ?? "100");
  const known = (ranges.data?.ranges ?? []).map((one) => String(one.range));
  const byCursor = seek === "at_cursor" || seek === "after_cursor";

  const submit = (event: FormEvent) => {
    event.preventDefault();
    onSearch({
      topic,
      seek,
      ...(seek === "timestamp" ? { at: new Date(timezone === "utc" ? `${at}Z` : at).toISOString() } : {}),
      ...(byCursor ? { cursor: cursor.trim() } : {}),
      ...(key ? { [match]: key, ...(encoding === "base64" ? { key_encoding: encoding } : {}) } : {}),
      ...(range ? { range: Number(range) } : {}),
      limit: Number(limit),
    });
  };

  return (
    <Panel title={t("records.find")}>
      <form onSubmit={submit} className="grid gap-3">
        <div className="flex flex-wrap items-end gap-3">
          <Field label={t("records.seek")} group>
            <Segmented
              label={t("records.seek")}
              value={seek}
              options={seeks.map((value) => ({ value, label: t(`records.seek_${value}`) }))}
              onChange={setSeek}
            />
          </Field>
          {seek === "timestamp" ? (
            <Field label={t(timezone === "utc" ? "records.at_utc" : "records.at_browser")}>
              {(id) => (
                <Input
                  id={id}
                  type="datetime-local"
                  step={1}
                  required
                  className="w-56 font-mono"
                  value={at}
                  onChange={(event) => setAt(event.target.value)}
                />
              )}
            </Field>
          ) : null}
          {byCursor ? (
            <Field label={t("cursor.label")}>
              {(id) => (
                <Input
                  id={id}
                  required
                  autoComplete="off"
                  spellCheck={false}
                  className="w-72 font-mono"
                  value={cursor}
                  onChange={(event) => setCursor(event.target.value)}
                />
              )}
            </Field>
          ) : null}
        </div>
        <div className="flex flex-wrap items-end gap-3">
          <Field label={t("records.match")}>
            {(id) => (
              <NativeSelect id={id} value={match} onChange={(event) => setMatch(event.target.value as typeof match)}>
                <NativeSelectOption value="key">{t("records.key_exact")}</NativeSelectOption>
                <NativeSelectOption value="key_prefix">{t("records.key_prefix")}</NativeSelectOption>
              </NativeSelect>
            )}
          </Field>
          <Field label={t("record.key")}>
            {(id) => (
              <Input
                id={id}
                autoComplete="off"
                spellCheck={false}
                placeholder={t("records.any_key")}
                className="w-64 font-mono"
                value={key}
                onChange={(event) => setKey(event.target.value)}
              />
            )}
          </Field>
          <Field label={t("records.key_encoding")}>
            {(id) => (
              <NativeSelect
                id={id}
                value={encoding}
                onChange={(event) => setEncoding(event.target.value as typeof encoding)}
              >
                <NativeSelectOption value="utf8">{t("payload.text")}</NativeSelectOption>
                <NativeSelectOption value="base64">Base64</NativeSelectOption>
              </NativeSelect>
            )}
          </Field>
          <Field label={t("range.label")}>
            {(id) => (
              <NativeSelect id={id} value={range} onChange={(event) => setRange(event.target.value)}>
                <NativeSelectOption value="">{t("records.every_range")}</NativeSelectOption>
                {(range === "" || known.includes(range) ? known : [range, ...known]).map((one) => (
                  <NativeSelectOption key={one} value={one}>
                    {one}
                  </NativeSelectOption>
                ))}
              </NativeSelect>
            )}
          </Field>
          <Field label={t("records.limit")}>
            {(id) => (
              <NativeSelect id={id} value={limit} onChange={(event) => setLimit(event.target.value)}>
                {limits.map((count) => (
                  <NativeSelectOption key={count} value={count}>
                    {count}
                  </NativeSelectOption>
                ))}
              </NativeSelect>
            )}
          </Field>
          <Button type="submit">
            <SearchIcon aria-hidden="true" />
            {t("records.search")}
          </Button>
        </div>
      </form>
    </Panel>
  );
}

function Field(
  props: { label: string } & (
    | { group: true; children: ReactNode }
    | { group?: false; children: (id: string) => ReactNode }
  ),
) {
  const id = useId();
  const caption = "text-xs text-muted-foreground";
  return (
    <div className="grid gap-1">
      {props.group ? (
        <>
          <span aria-hidden="true" className={caption}>
            {props.label}
          </span>
          {props.children}
        </>
      ) : (
        <>
          <label htmlFor={id} className={caption}>
            {props.label}
          </label>
          {props.children(id)}
        </>
      )}
    </div>
  );
}

function Results({
  topic,
  scan,
  onStop,
  onProceed,
}: {
  topic: string;
  scan: Scan;
  onStop: () => void;
  onProceed: () => void;
}) {
  const { t, tServer } = useI18n();
  const [open, setOpen] = useState<StoredRecord | null>(null);
  if (scan.status === "idle") {
    return (
      <Panel title={t("records.results")} flush>
        <EmptyState title={t("records.idle")} description={t("records.idle_hint")} />
      </Panel>
    );
  }
  const { rows, error } = scan;
  const several = new Set(rows.flatMap((row) => (row.kind === "record" ? [String(row.record.range)] : []))).size > 1;
  return (
    <Panel title={t("records.results")} meta={topic} flush>
      <div className="grid grid-cols-1 gap-3 p-3">
        <ResultStrip scan={scan} onStop={onStop} onProceed={onProceed} />
        {typeof error === "string" ? (
          <p role="alert" className="text-sm">
            {tServer(error)}
          </p>
        ) : error ? (
          <InlineError title={t("records.failed")} error={error} />
        ) : null}
      </div>
      {rows.length > 0 ? (
        <RecordTable rows={rows} open={open?.cursor ?? null} onOpen={setOpen} />
      ) : scan.status === "running" ? (
        <LinesSkeleton />
      ) : scan.status === "done" && scan.reason === "exhausted" ? (
        <EmptyState title={t("records.none")} description={t("records.none_hint")} />
      ) : scan.status === "failed" ? null : (
        <EmptyState title={t("records.none_yet")} description={t("records.none_yet_hint")} />
      )}
      {scan.approximate || several ? (
        <div className="grid gap-1 border-t px-3 py-2 text-xs text-muted-foreground">
          {scan.approximate ? <p>{t("records.approximate")}</p> : null}
          {several ? <p>{t("records.several_ranges")}</p> : null}
        </div>
      ) : null}
      {open ? <RecordSheet topic={topic} record={open} onClose={() => setOpen(null)} /> : null}
    </Panel>
  );
}

const width = 6;

function RecordTable({
  rows,
  open,
  onOpen,
}: {
  rows: ScanRow[];
  open: string | null;
  onOpen: (record: StoredRecord) => void;
}) {
  const { t } = useI18n();
  return (
    <Table aria-label={t("nav.records")}>
      <TableHeader>
        <TableRow>
          <TableHead className="px-3">{t("record.key")}</TableHead>
          <TableHead className="px-3">{t("record.written")}</TableHead>
          <TableHead className="px-3 text-right">{t("range.label")}</TableHead>
          <TableHead className="px-3 text-right">{t("record.size")}</TableHead>
          <TableHead className="px-3">{t("record.value")}</TableHead>
          <TableHead className="px-3">{t("cursor.label")}</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {rows.map((row) =>
          row.kind === "record" ? (
            <RecordRow key={row.id} record={row.record} selected={row.id === open} onOpen={onOpen} />
          ) : (
            <TableRow key={row.id}>
              <TableCell colSpan={width} className="border-y border-dashed bg-muted/50 px-3 py-1.5 text-xs">
                <Seam row={row} />
              </TableCell>
            </TableRow>
          ),
        )}
      </TableBody>
    </Table>
  );
}

const RecordRow = memo(function RecordRow({
  record,
  selected,
  onOpen,
}: {
  record: StoredRecord;
  selected: boolean;
  onOpen: (record: StoredRecord) => void;
}) {
  const { t } = useI18n();
  return (
    <TableRow
      data-state={selected ? "selected" : undefined}
      className="cursor-pointer"
      onClick={(event) => {
        if (isRowClick(event)) onOpen(record);
      }}
    >
      <TableCell className="max-w-56 px-3">
        <button
          type="button"
          onClick={() => onOpen(record)}
          className="block max-w-full truncate rounded-sm font-mono text-sm underline-offset-4 outline-none hover:underline focus-visible:ring-3 focus-visible:ring-ring/50"
        >
          {record.key === null || record.key.data === "" ? (
            // the typeface tells it from a key with these very words
            <span className="font-sans text-muted-foreground">
              {t(record.key === null ? "record.no_key" : "payload.empty")}
            </span>
          ) : (
            preview(record.key)
          )}
        </button>
      </TableCell>
      <TableCell className="px-3">
        <RecordTime record={record} />
      </TableCell>
      <TableCell className="px-3 text-right font-mono text-sm tabular-nums">{formatInt(record.range)}</TableCell>
      <TableCell className="px-3 text-right font-mono text-sm whitespace-nowrap tabular-nums">
        {formatBytes(record.size)}
      </TableCell>
      <TableCell className="max-w-90 truncate px-3 font-mono text-sm text-muted-foreground">
        {record.value === null ? (
          <span className="font-sans">{t("record.not_shown")}</span>
        ) : (
          preview(record.value) || <span className="font-sans">{t("payload.empty")}</span>
        )}
      </TableCell>
      <TableCell className="px-3">
        <CursorChip cursor={record.cursor} />
      </TableCell>
    </TableRow>
  );
});

/** Where records are missing, or where a range ended and others go on. */
function Seam({ row }: { row: Exclude<ScanRow, { kind: "record" }> }) {
  const { t } = useI18n();
  if (row.kind === "seam") {
    const { range, opened } = row.seam;
    return t("records.seam", { range: formatInt(range), opened: opened.map((one) => formatInt(one)).join(", ") });
  }
  const { range, dropped, exact, reason } = row.gap;
  const cause = {
    expired: t("records.gap_expired"),
    purged: t("records.gap_purged"),
    lost: t("records.gap_lost"),
    ttl: t("records.gap_ttl"),
  }[reason];
  return (
    <span className="flex flex-wrap items-center gap-x-3">
      <span className="font-semibold">{t("records.gap", { range: formatInt(range) })}</span>
      <span>{cause ?? reason}</span>
      <span className="font-mono">
        {dropped === null
          ? t("records.gap_unknown")
          : t(exact ? "records.gap_count" : "records.gap_at_most", { count: formatInt(dropped) })}
      </span>
    </span>
  );
}

function RecordSheet({ topic, record, onClose }: { topic: string; record: StoredRecord; onClose: () => void }) {
  const { t } = useI18n();
  const page = to("record", { topic, cursor: record.cursor });
  return (
    <DetailSheet
      title={record.key ? preview(record.key) || t("payload.empty") : t("record.no_key")}
      description={`${t("record.label")} · ${topic}`}
      onClose={onClose}
      footer={
        <>
          <Link to={page} className={buttonVariants({ size: "sm", variant: "outline" })}>
            {t("record.open_page")}
          </Link>
          <DownloadValue topic={topic} cursor={record.cursor} />
          <CopyButton text={new URL(page, window.location.origin).href} label={t("record.copy_link")}>
            {t("record.link")}
          </CopyButton>
        </>
      }
    >
      <RecordView record={record} />
    </DetailSheet>
  );
}
