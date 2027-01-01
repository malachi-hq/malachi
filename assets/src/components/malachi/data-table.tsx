import {
  type ColumnDef,
  createSortedRowModel,
  rowSortingFeature,
  type SortingState,
  tableFeatures,
  useTable,
} from "@tanstack/react-table";
import { useVirtualizer } from "@tanstack/react-virtual";
import { ArrowDownIcon, ArrowUpIcon, ListFilterIcon, XIcon } from "lucide-react";
import { type ReactNode, useEffect, useMemo, useRef, useState } from "react";
import { Link, useNavigate, useSearchParams } from "react-router";
import type { Int } from "../../generated/api";
import { cn } from "../../lib/cn";
import { formatInt, formatTotal } from "../../lib/format";
import { useI18n } from "../../lib/i18n";
import { usePreferences } from "../../lib/preferences";
import type { ListingQuery } from "../../lib/queries";
import { isRowClick } from "../../lib/row-click";
import { Button } from "../ui/button";
import { DropdownMenu, DropdownMenuCheckboxItem, DropdownMenuContent, DropdownMenuTrigger } from "../ui/dropdown-menu";
import { Input } from "../ui/input";
import { TableBody, TableCell, TableHead, TableHeader, TableRow } from "../ui/table";
import { Answer } from "./answer";
import { EmptyState } from "./notices";
import { setPageCount } from "./page";
import { Panel } from "./panel";
import { Time } from "./time";

export type CellValue = Int | string | boolean | null | undefined;

export type Column<Row> = {
  id: string;
  header: string;
  /** What the column sorts and filters by. */
  value: (row: Row) => CellValue;
  /** How the value is drawn, when its text is not enough. */
  cell?: (row: Row) => ReactNode;
  /** A quantity, aligned to the right as its header is. */
  numeric?: boolean;
  /** A name of the system's. */
  mono?: boolean;
  /** A sentence, shown whole over as many lines as it takes. */
  wrap?: boolean;
  /** Its few values are offered as filters. */
  facet?: boolean;
  /** Buttons: nothing to sort by, and a row tall enough to press them in. */
  buttons?: boolean;
};

/** Orders two cells: numbers by size, words by letter, and what is not known always last. */
export function compareCells(a: CellValue, b: CellValue): number {
  const empty = (value: CellValue) => value === null || value === undefined;
  if (empty(a) || empty(b)) return Number(empty(a)) - Number(empty(b));
  if (typeof a === "string" && typeof b === "string") return a.localeCompare(b, "en", { numeric: true });
  return (a as Int) < (b as Int) ? -1 : (a as Int) > (b as Int) ? 1 : 0;
}

const features = tableFeatures({ rowSortingFeature, sortedRowModel: createSortedRowModel() });
type Features = typeof features;

const rowHeights = { comfortable: 40, default: 32, compact: 24 };
/** Above this many rows only the ones in view are drawn. */
const virtualFrom = 200;

/** Rows with sortable columns. A row that leads somewhere has its first cell as the link. */
export function DataTable<Row extends object>({
  label,
  columns,
  rows,
  rowId,
  rowHref,
  isSelected,
  defaultSort,
}: {
  label: string;
  columns: Column<Row>[];
  rows: Row[];
  rowId: (row: Row) => string;
  rowHref?: (row: Row) => string;
  isSelected?: (row: Row) => boolean;
  defaultSort?: { id: string; desc: boolean };
}) {
  const navigate = useNavigate();
  const { density } = usePreferences();
  const pressed = columns.some(({ buttons }) => buttons);
  const [sorting, setSorting] = useState<SortingState>(defaultSort ? [defaultSort] : []);
  const definitions = useMemo<ColumnDef<Features, Row>[]>(
    () =>
      columns.map((column) => ({
        id: column.id,
        accessorFn: column.value,
        // The unknown stays last whichever way the column goes, so its place is taken back from the reversal.
        sortFn: (a, b, id) => {
          const [left, right] = [a.getValue(id) as CellValue, b.getValue(id) as CellValue];
          const order = compareCells(left, right);
          const unknown = (left ?? null) === null || (right ?? null) === null;
          return unknown && sorting[0]?.desc ? -order : order;
        },
      })),
    [columns, sorting],
  );
  const table = useTable({
    features,
    columns: definitions,
    data: rows,
    getRowId: rowId,
    state: { sorting },
    onSortingChange: setSorting,
  });
  const sorted = table.getRowModel().rows;

  const scroller = useRef<HTMLDivElement>(null);
  const virtual = sorted.length > virtualFrom;
  const virtualizer = useVirtualizer({
    count: sorted.length,
    enabled: virtual,
    getScrollElement: () => scroller.current,
    estimateSize: () => (pressed ? rowHeights.comfortable : rowHeights[density]),
    overscan: 10,
  });
  const items = virtualizer.getVirtualItems();
  const shown = virtual ? items.map((item) => ({ index: item.index, row: sorted[item.index] })) : [];
  const before = items[0]?.start ?? 0;
  const after = virtual ? virtualizer.getTotalSize() - (items.at(-1)?.end ?? 0) : 0;
  const drawn = virtual ? shown : sorted.map((row, index) => ({ index, row }));

  const toggleSort = (id: string) =>
    setSorting(([current]) => [{ id, desc: current?.id === id ? !current.desc : false }]);

  return (
    <div ref={scroller} className={cn("w-full overflow-auto", virtual && "max-h-[70vh]")}>
      <table aria-label={label} aria-rowcount={sorted.length + 1} className="w-full text-base">
        <TableHeader>
          <TableRow aria-rowindex={1} className="hover:bg-transparent">
            {columns.map((column) => {
              const direction = sorting[0]?.id === column.id ? (sorting[0].desc ? "descending" : "ascending") : "none";
              const Arrow = direction === "descending" ? ArrowDownIcon : ArrowUpIcon;
              return (
                <TableHead
                  key={column.id}
                  {...(column.buttons ? {} : { "aria-sort": direction })}
                  className={cn("sticky top-0 z-10 h-9 bg-card px-3 text-xs", column.numeric && "text-right")}
                >
                  {column.buttons ? (
                    <span className="font-medium text-muted-foreground">{column.header}</span>
                  ) : (
                    <button
                      type="button"
                      onClick={() => toggleSort(column.id)}
                      className={cn(
                        "inline-flex min-h-6 items-center gap-1 rounded-sm font-medium text-muted-foreground outline-none hover:text-foreground focus-visible:ring-3 focus-visible:ring-ring/50",
                        column.numeric && "flex-row-reverse",
                        direction !== "none" && "text-foreground",
                      )}
                    >
                      {column.header}
                      <Arrow aria-hidden="true" className={cn("size-3", direction === "none" && "invisible")} />
                    </button>
                  )}
                </TableHead>
              );
            })}
          </TableRow>
        </TableHeader>
        <TableBody>
          <Spacer height={before} columns={columns.length} />
          {drawn.map(({ index, row }) => {
            if (!row) return null;
            const href = rowHref?.(row.original);
            const selected = isSelected?.(row.original) ?? false;
            return (
              <TableRow
                key={row.id}
                aria-rowindex={index + 2}
                aria-selected={selected || undefined}
                data-state={selected ? "selected" : undefined}
                className={cn(pressed ? "h-10" : "h-(--row-height)", href && "cursor-pointer")}
                onClick={(event) => {
                  if (href && isRowClick(event)) navigate(href);
                }}
              >
                {columns.map((column, position) => {
                  const content = column.cell ? column.cell(row.original) : cellText(column.value(row.original));
                  return (
                    <TableCell
                      key={column.id}
                      className={cn(
                        "px-3 py-0",
                        column.wrap ? "max-w-md py-1 whitespace-normal" : "max-w-80 truncate",
                        (column.numeric || column.mono) && "font-mono text-sm tabular-nums",
                        column.numeric && "text-right",
                      )}
                    >
                      {position === 0 && href ? (
                        <Link
                          to={href}
                          className="rounded-sm underline-offset-4 outline-none hover:underline focus-visible:ring-3 focus-visible:ring-ring/50"
                        >
                          {content}
                        </Link>
                      ) : (
                        content
                      )}
                    </TableCell>
                  );
                })}
              </TableRow>
            );
          })}
          <Spacer height={after} columns={columns.length} />
        </TableBody>
      </table>
    </div>
  );
}

function Spacer({ height, columns }: { height: number; columns: number }) {
  if (height <= 0) return null;
  return (
    <tr>
      <td colSpan={columns} style={{ height }} />
    </tr>
  );
}

function cellText(value: CellValue) {
  if (value === null || value === undefined) return <Unknown />;
  return typeof value === "string" ? value : typeof value === "boolean" ? String(value) : formatInt(value);
}

/** A value the cluster could not tell, which is neither zero nor empty. */
export function Unknown() {
  const { t } = useI18n();
  return <span className="font-sans text-muted-foreground">{t("common.unknown")}</span>;
}

/** The rows a text and a set of `column:value` chips leave. Chips of one column widen it, of several narrow. */
export function filterRows<Row>(rows: Row[], columns: Column<Row>[], text: string, chips: string[]): Row[] {
  const wanted = new Map<string, string[]>();
  for (const chip of chips) {
    const [id = "", ...value] = chip.split(":");
    wanted.set(id, [...(wanted.get(id) ?? []), value.join(":")]);
  }
  const needle = text.trim().toLowerCase();
  return rows.filter((row) => {
    const matches = [...wanted].every(([id, values]) => {
      const column = columns.find((candidate) => candidate.id === id);
      return !column || values.includes(String(column.value(row)));
    });
    return (
      matches &&
      (needle === "" ||
        columns.some((column) =>
          String(column.value(row) ?? "")
            .toLowerCase()
            .includes(needle),
        ))
    );
  });
}

/** A whole listing: its filters, its table in every state, what it covers and the rest of its pages. */
export function ListPanel<Row extends object>({
  title,
  query,
  columns,
  empty,
  footer,
  actions,
  counted = true,
  ...table
}: {
  title: string;
  query: ListingQuery<Row>;
  columns: Column<Row>[];
  empty: ReactNode;
  footer?: ReactNode;
  actions?: ReactNode;
  /** Whether the breadcrumb counts these rows. */
  counted?: boolean;
} & Pick<Parameters<typeof DataTable<Row>>[0], "rowId" | "rowHref" | "isSelected" | "defaultSort">) {
  const { t } = useI18n();
  const [search, setSearch] = useSearchParams();
  const text = search.get("q") ?? "";
  const chips = search.getAll("f");
  const { data } = query;
  const rows = useMemo(
    () => (data ? filterRows(data.rows, columns, search.get("q") ?? "", search.getAll("f")) : []),
    [data, columns, search],
  );
  const total = data?.total;
  const totalText = total ? formatTotal(total) : undefined;
  useEffect(() => {
    if (!counted || totalText === undefined) return;
    setPageCount({ shown: formatInt(rows.length), total: totalText });
    return () => setPageCount(null);
  }, [counted, rows.length, totalText]);

  const change = (nextText: string, nextChips: string[]) =>
    setSearch(
      (current) => {
        const next = new URLSearchParams(current);
        next.delete("q");
        next.delete("f");
        if (nextText) next.set("q", nextText);
        for (const chip of nextChips) next.append("f", chip);
        return next;
      },
      { replace: true },
    );
  const clear = (
    <Button size="sm" variant="outline" onClick={() => change("", [])}>
      {t("table.clear_filters")}
    </Button>
  );

  return (
    <Panel
      title={title}
      flush
      actions={
        <>
          {actions}
          <Facets columns={columns} rows={data?.rows ?? []} chips={chips} onChange={(next) => change(text, next)} />
          <FilterInput text={text} chips={chips} onChange={change} />
        </>
      }
    >
      <Answer
        query={query}
        what={title}
        coverage={(listing) => listing.coverage}
        isEmpty={(listing) => listing.rows.length === 0}
        empty={empty}
      >
        {(listing) => (
          <div>
            {rows.length === 0 ? (
              <EmptyState title={t("table.no_match")} action={clear} />
            ) : (
              <DataTable label={title} columns={columns} rows={rows} {...table} />
            )}
            <footer className="flex flex-wrap items-center gap-x-4 gap-y-1 border-t px-3 py-1.5 font-mono text-xs text-muted-foreground">
              <span>{t("table.showing", { shown: formatInt(rows.length), total: formatTotal(listing.total) })}</span>
              {listing.hasMore ? (
                <Button
                  size="xs"
                  variant="outline"
                  disabled={query.isFetchingNextPage}
                  onClick={() => void query.fetchNextPage()}
                >
                  {t("table.load_more")}
                </Button>
              ) : null}
              {listing.hasMore && (text || chips.length > 0) ? <span>{t("table.filter_loaded_only")}</span> : null}
              {listing.coverage.sampled_at && !listing.coverage.stale ? (
                <span>
                  {t("coverage.sampled")} <Time value={listing.coverage.sampled_at} />
                </span>
              ) : null}
              {footer}
            </footer>
          </div>
        )}
      </Answer>
    </Panel>
  );
}

function Facets<Row>({
  columns,
  rows,
  chips,
  onChange,
}: {
  columns: Column<Row>[];
  rows: Row[];
  chips: string[];
  onChange: (chips: string[]) => void;
}) {
  const { t } = useI18n();
  return columns
    .filter((column) => column.facet)
    .map((column) => {
      const values = [...new Set(rows.map((row) => String(column.value(row))))].sort();
      if (values.length < 2) return null;
      return (
        <DropdownMenu key={column.id}>
          <DropdownMenuTrigger
            render={<Button size="sm" variant="outline" aria-label={t("table.filter_by", { column: column.header })} />}
          >
            <ListFilterIcon aria-hidden="true" />
            {column.header}
          </DropdownMenuTrigger>
          <DropdownMenuContent className="min-w-48">
            {values.map((value) => {
              const chip = `${column.id}:${value}`;
              const on = chips.includes(chip);
              return (
                <DropdownMenuCheckboxItem
                  key={value}
                  checked={on}
                  onCheckedChange={() => onChange(on ? chips.filter((other) => other !== chip) : [...chips, chip])}
                >
                  {value}
                </DropdownMenuCheckboxItem>
              );
            })}
          </DropdownMenuContent>
        </DropdownMenu>
      );
    });
}

function FilterInput({
  text,
  chips,
  onChange,
}: {
  text: string;
  chips: string[];
  onChange: (text: string, chips: string[]) => void;
}) {
  const { t } = useI18n();
  return (
    <div className="flex min-h-8 flex-wrap items-center gap-1 rounded-md border border-input px-1 shadow-xs focus-within:border-ring focus-within:ring-3 focus-within:ring-ring/50">
      {chips.map((chip) => (
        <span
          key={chip}
          className="inline-flex h-6 items-center gap-1 rounded-sm bg-secondary pl-1.5 font-mono text-xs"
        >
          {chip}
          <button
            type="button"
            aria-label={t("table.remove_filter", { filter: chip })}
            onClick={() =>
              onChange(
                text,
                chips.filter((other) => other !== chip),
              )
            }
            className="inline-flex size-6 items-center justify-center rounded-sm outline-none focus-visible:ring-3 focus-visible:ring-ring/50"
          >
            <XIcon aria-hidden="true" className="size-3" />
          </button>
        </span>
      ))}
      <Input
        type="search"
        data-filter=""
        aria-label={t("table.filter")}
        placeholder={t("table.filter")}
        value={text}
        onChange={(event) => onChange(event.target.value, chips)}
        className="h-7 w-44 border-0 bg-transparent px-1.5 shadow-none focus-visible:ring-0 dark:bg-transparent"
      />
    </div>
  );
}
