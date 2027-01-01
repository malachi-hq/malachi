import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ReactElement } from "react";
import { createMemoryRouter, RouterProvider } from "react-router";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { ApiError, UnreachableError } from "../../lib/api";
import { setPreference } from "../../lib/preferences";
import type { ListingQuery } from "../../lib/queries";
import { TooltipProvider } from "../ui/tooltip";
import { Answer, LinesSkeleton } from "./answer";
import { CopyButton, CursorChip } from "./cursor-chip";
import { type Column, compareCells, DataTable, filterRows, ListPanel } from "./data-table";
import { InertButton } from "./inert-button";
import { LineChart } from "./line-chart";
import { CoverageNotice, EmptyState } from "./notices";
import { Page, setPageCount, usePage } from "./page";
import { Facts, MetricStrip, Panel } from "./panel";
import { StateBadge, toState, worstState } from "./state";
import { Time } from "./time";
import { Toaster } from "./toaster";

/** Draws `element` at `address`, where a link and the address itself work. */
function show(element: ReactElement, address = "/") {
  const wrapped = (
    <TooltipProvider>
      {element}
      <Toaster />
    </TooltipProvider>
  );
  const router = createMemoryRouter(
    [
      { path: "/", element: wrapped },
      { path: "*", element: <p>elsewhere</p> },
    ],
    { initialEntries: [address] },
  );
  return { router, ...render(<RouterProvider router={router} />) };
}
const refusal = (type: string, status: number, members = {}) =>
  new ApiError({ type, status, ...members } as ConstructorParameters<typeof ApiError>[0]);

function Trail() {
  return (
    <p>
      {usePage()
        .crumbs.map(({ label }) => label)
        .join(" > ")}
    </p>
  );
}
function Count() {
  const { count } = usePage();
  return <p>count {count ? `${count.shown}/${count.total}` : "none"}</p>;
}

afterEach(() => vi.restoreAllMocks());

describe("the state of a screen's part", () => {
  const refetch = vi.fn();
  const answer = (query: { data?: { rows: number[]; stale?: boolean }; error?: unknown }) => (
    <Answer
      query={{ data: undefined, error: null, refetch, ...query }}
      what="Topics"
      coverage={({ stale = false }) => ({ stale })}
      isEmpty={({ rows }) => rows.length === 0}
      empty={<p>nothing here</p>}
    >
      {({ rows }) => <p>{rows.length} rows</p>}
    </Answer>
  );
  beforeEach(() => refetch.mockClear());

  test("loading, empty and data", () => {
    show(answer({}));
    expect(screen.getByRole("status", { name: "Loading Topics" })).toBeInTheDocument();
    show(answer({ data: { rows: [] } }));
    expect(screen.getByText("nothing here")).toBeInTheDocument();
    show(answer({ data: { rows: [1, 2] } }));
    expect(screen.getByText("2 rows")).toBeInTheDocument();
  });

  test("a failure is said in place, with a way to try again", async () => {
    show(answer({ error: refusal("errors.http.unavailable", 503, { audit_id: "a1" }) }));
    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent("Could not load: Topics");
    expect(alert).toHaveTextContent("HTTP 503 · audit a1");
    await userEvent.click(within(alert).getByRole("button", { name: "Retry" }));
    expect(refetch).toHaveBeenCalledOnce();
  });

  test("an unreachable node and an unforeseen error are told apart", () => {
    show(answer({ error: new UnreachableError("x") }));
    expect(screen.getByRole("alert")).toHaveTextContent("did not answer");
    show(answer({ error: new TypeError("broken") }));
    expect(screen.getByText("TypeError: broken")).toBeInTheDocument();
  });

  test("what was read stays when the refresh fails, marked", async () => {
    show(answer({ data: { rows: [1] }, error: new UnreachableError("x") }));
    expect(screen.getByText("1 rows")).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("did not answer");
    await userEvent.click(screen.getByRole("button", { name: "Reload" }));
    expect(refetch).toHaveBeenCalledOnce();
  });

  test("a refused role names the one that is needed, and hides what was read under another", () => {
    const denied = (role?: string) => refusal("errors.auth.missing_role", 403, { required_role: "admin", role });
    show(answer({ data: { rows: [1] }, error: denied("viewer") }));
    expect(screen.getByText(/admin/)).toBeInTheDocument();
    expect(screen.getByText(/viewer/)).toBeInTheDocument();
    expect(screen.queryByText("1 rows")).not.toBeInTheDocument();
    show(answer({ error: denied() }));
    expect(screen.getAllByText(/admin/).length).toBeGreaterThan(1);
  });

  test("everything an answer leaves out is said", () => {
    const { container } = show(<CoverageNotice coverage={{ complete: true }} onReload={refetch} />);
    expect(container.querySelector("[role=status]")).toBeNull();
    show(
      <CoverageNotice
        coverage={{
          complete: false,
          stale: true,
          sampled_at: "2026-12-28T10:00:00Z",
          unanswered_nodes: ["malachi@a", "malachi@b"],
          unsupported_nodes: ["malachi@c"],
          unanswered_coordinators: 1,
          membership: { state: "unavailable" },
        }}
        onReload={refetch}
      />,
    );
    const notice = screen.getByRole("status");
    expect(notice).toHaveTextContent("malachi@a, malachi@b");
    expect(notice).toHaveTextContent("malachi@c");
    expect(notice).toHaveTextContent("1 group coordinator did not answer");
    expect(notice).toHaveTextContent("2026-12-28T10:00:00Z");
    expect(notice.children).toHaveLength(5);
    show(<CoverageNotice coverage={{ complete: false, stale: true }} onReload={refetch} />);
    expect(screen.getAllByRole("button", { name: "Reload" })).toHaveLength(1);
  });

  test("the lines of a loading panel", () => {
    const { container } = show(<LinesSkeleton lines={3} />);
    expect(container.querySelectorAll("[data-slot=skeleton]")).toHaveLength(3);
  });
});

type Row = { name: string; size: number | bigint | null; up?: boolean };
const columns: Column<Row>[] = [
  { id: "name", header: "Name", value: ({ name }) => name, mono: true },
  { id: "size", header: "Size", value: ({ size }) => size, numeric: true },
  { id: "up", header: "Up", value: ({ up }) => up, facet: true },
];
const rows: Row[] = [
  { name: "b10", size: 5, up: true },
  { name: "b2", size: null, up: false },
  { name: "a", size: 9007199254740993n, up: true },
];
const names = () =>
  screen
    .getAllByRole("row")
    .slice(1)
    .map((row) => within(row).getAllByRole("cell")[0]?.textContent);

describe("a table", () => {
  const table = (props = {}) => (
    <DataTable<Row> label="Things" columns={columns} rows={rows} rowId={({ name }) => name} {...props} />
  );

  test("sorts by what a cell means, with the unknown last both ways", async () => {
    show(table({ defaultSort: { id: "name", desc: false } }));
    expect(names()).toEqual(["a", "b2", "b10"]);
    await userEvent.click(screen.getByRole("button", { name: "Size" }));
    expect(names()).toEqual(["b10", "a", "b2"]);
    expect(screen.getByRole("columnheader", { name: "Size" })).toHaveAttribute("aria-sort", "ascending");
    await userEvent.click(screen.getByRole("button", { name: "Size" }));
    expect(names()).toEqual(["a", "b10", "b2"]);
    expect(screen.getByRole("columnheader", { name: "Size" })).toHaveAttribute("aria-sort", "descending");
  });

  test("a big integer keeps every digit, and the unknown is said", () => {
    show(table());
    expect(screen.getByText("9,007,199,254,740,993")).toBeInTheDocument();
    expect(screen.getByText("unknown")).toBeInTheDocument();
  });

  test("a row leads where its first cell does, and what is inside it acts for itself", async () => {
    const press = vi.fn();
    const withButton: Column<Row>[] = [
      ...columns,
      {
        id: "act",
        header: "Act",
        value: () => null,
        cell: () => (
          <button type="button" onClick={press}>
            act
          </button>
        ),
      },
    ];
    const { router } = show(
      table({
        columns: withButton,
        rowHref: ({ name }: Row) => `/x/${name}`,
        isSelected: ({ name }: Row) => name === "a",
      }),
    );
    expect(screen.getByRole("link", { name: "a" })).toHaveAttribute("href", "/x/a");
    expect(screen.getAllByRole("row", { selected: true })).toHaveLength(1);
    await userEvent.click(screen.getAllByRole("button", { name: "act" })[0] as HTMLElement);
    expect(press).toHaveBeenCalledOnce();
    expect(router.state.location.pathname).toBe("/");
    await userEvent.click(screen.getByText("5"));
    expect(router.state.location.pathname).toBe("/x/b10");
  });

  test("neither a dialog that a cell opened nor a selection of text opens the row", async () => {
    const user = userEvent.setup();
    vi.spyOn(navigator.clipboard, "writeText").mockRejectedValue(new Error("denied"));
    const copies: Column<Row> = {
      id: "copy",
      header: "Copy",
      value: () => null,
      cell: ({ name }) => <CopyButton text={name} label={`Copy ${name}`} />,
    };
    const { router } = show(table({ columns: [...columns, copies], rowHref: ({ name }: Row) => `/x/${name}` }));
    await user.click(screen.getByRole("button", { name: "Copy a" }));
    const dialog = await screen.findByRole("dialog", { name: "Copy a" });
    await user.click(within(dialog).getByRole("heading"));
    expect(router.state.location.pathname).toBe("/");
    await user.click(within(dialog).getAllByRole("button", { name: "Close" })[0] as HTMLElement);

    const selection = vi.spyOn(window, "getSelection").mockReturnValue({ toString: () => "5" } as Selection);
    fireEvent.click(screen.getByText("5"));
    expect(router.state.location.pathname).toBe("/");
    selection.mockRestore();
    fireEvent.click(screen.getByText("5"));
    expect(router.state.location.pathname).toBe("/x/b10");
  });

  test("a long list draws only what is in view, and says how long it is", async () => {
    vi.spyOn(HTMLElement.prototype, "clientHeight", "get").mockReturnValue(320);
    vi.spyOn(HTMLElement.prototype, "clientWidth", "get").mockReturnValue(320);
    const many = Array.from({ length: 5000 }, (_, index) => ({ name: `n${index}`, size: index }));
    show(table({ rows: many }));
    await waitFor(() => expect(names().length).toBeGreaterThan(5));
    expect(names().length).toBeLessThan(60);
    expect(screen.getByRole("table")).toHaveAttribute("aria-rowcount", "5001");
    vi.restoreAllMocks();
  });

  test("cells compare", () => {
    expect(compareCells(1, 2n)).toBe(-1);
    expect(compareCells(3n, 2)).toBe(1);
    expect(compareCells(2, 2n)).toBe(0);
    expect(compareCells(null, undefined)).toBe(0);
    expect(compareCells("x", null)).toBe(-1);
  });
});

describe("a listing", () => {
  const fetchNextPage = vi.fn();
  const listing = (changes = {}): ListingQuery<Row> => ({
    data: { rows, total: { count: 3, relation: "eq" }, coverage: {}, hasMore: false, ...changes },
    error: null,
    isFetching: false,
    isFetchingNextPage: false,
    fetchNextPage,
    refetch: vi.fn(),
    dataUpdatedAt: 0,
  });
  const panel = (query = listing(), props = {}) => (
    <ListPanel
      title="Things"
      query={query}
      columns={columns}
      empty={<EmptyState title="none" />}
      rowId={({ name }) => name}
      {...props}
    />
  );

  test("the filters live in the address, by text and by value", async () => {
    const { router } = show(panel(), "/?keep=1&f=up:true");
    expect(names()).toEqual(["b10", "a"]);
    await userEvent.type(screen.getByRole("searchbox"), "B1");
    expect(names()).toEqual(["b10"]);
    expect(router.state.location.search).toBe("?keep=1&q=B1&f=up%3Atrue");
    await userEvent.click(screen.getByRole("button", { name: /Remove.*up:true/ }));
    await userEvent.clear(screen.getByRole("searchbox"));
    expect(router.state.location.search).toBe("?keep=1");
    await userEvent.click(screen.getByRole("button", { name: "Filter by Up" }));
    await userEvent.click(await screen.findByRole("menuitemcheckbox", { name: "false" }));
    await waitFor(() => expect(names()).toEqual(["b2"]));
    await userEvent.click(screen.getByRole("menuitemcheckbox", { name: "false" }));
    await waitFor(() => expect(names()).toHaveLength(3));
  });

  test("filters that leave nothing are cleared from there", async () => {
    show(panel(), "/?q=zzz");
    await userEvent.click(screen.getByRole("button", { name: "Clear the filters" }));
    expect(names()).toHaveLength(3);
  });

  test("more pages are asked for, and a filter says what it did not see", async () => {
    const more = listing({ hasMore: true, total: { count: 50, relation: "gte" }, coverage: { sampled_at: 0 } });
    show(panel(more, { footer: "the end", actions: <b>extra</b> }), "/?q=b10");
    expect(screen.getByText("Showing 1 of 50+")).toBeInTheDocument();
    expect(screen.getByText(/loaded/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Load more" }));
    expect(fetchNextPage).toHaveBeenCalledOnce();
    expect(screen.getByText("the end")).toBeInTheDocument();
  });

  test("its count shows beside the breadcrumb while it is there", () => {
    const { unmount } = show(
      <>
        <Count />
        {panel()}
      </>,
    );
    expect(screen.getByText("count 3/3")).toBeInTheDocument();
    unmount();
    show(
      <>
        <Count />
        {panel(listing(), { counted: false })}
      </>,
    );
    expect(screen.getByText("count none")).toBeInTheDocument();
  });

  test("an empty one, and one still loading", () => {
    show(panel(listing({ rows: [], total: { count: 0, relation: "eq" } })));
    expect(screen.getByText("none")).toBeInTheDocument();
    show(panel({ ...listing(), data: undefined }));
    expect(screen.getByRole("status", { name: "Loading Things" })).toBeInTheDocument();
  });

  test("chips of one column widen it, of several narrow, and an unknown column is ignored", () => {
    const left = (chips: string[]) => filterRows(rows, columns, "", chips).map(({ name }) => name);
    expect(left(["name:a", "name:b2"])).toEqual(["b2", "a"]);
    expect(left(["name:a", "up:false"])).toEqual([]);
    expect(left(["gone:1"])).toHaveLength(3);
    expect(left(["name:a:b"])).toEqual([]);
  });
});

describe("parts", () => {
  test("a figure nobody measured is not a zero", () => {
    show(
      <MetricStrip
        items={[
          { label: "Ranges", value: "0", of: "9", unit: "MB", verdict: "fine", verdictState: "active" },
          { label: "Flush", value: null, verdict: "no state" },
        ]}
      />,
    );
    expect(screen.getByText("0")).toBeInTheDocument();
    expect(screen.getByText("/ 9")).toBeInTheDocument();
    expect(screen.getByText("not measured")).toBeInTheDocument();
  });

  test("a panel and its facts", () => {
    show(
      <Panel title="Copy" meta="3" actions={<button type="button">do</button>} flush>
        <Facts items={[{ label: "Node", value: "n1" }]} />
      </Panel>,
    );
    expect(screen.getByRole("region", { name: "Copy" })).toHaveTextContent("Node");
  });

  test("a state is a word, and a composite takes its worst", () => {
    show(<StateBadge words={["sealed", "behind"]} />);
    expect(screen.getByText("sealed+behind")).toBeInTheDocument();
    show(<StateBadge words={["invented"]} />);
    expect(screen.getByText("invented")).toBeInTheDocument();
    show(<StateBadge words={[]} />);
    expect(screen.getByText("unknown")).toBeInTheDocument();
    show(<StateBadge words={["active"]} label="on" />);
    expect(screen.getByText("on")).toBeInTheDocument();
    expect(worstState(["fenced", "damaged", "active"])).toBe("damaged");
    expect(toState("failed")).toBe("damaged");
  });

  test("a time follows the chosen timezone", () => {
    show(<Time value="2026-12-28T10:00:00Z" />);
    expect(screen.getByText("2026-12-28T10:00:00Z")).toBeInTheDocument();
    const offset = vi.spyOn(Date.prototype, "getTimezoneOffset").mockReturnValue(180);
    act(() => setPreference("timezone", "browser"));
    const time = screen.getByText("2026-12-28T07:00:00-03:00");
    offset.mockRestore();
    // what a machine reads stays in UTC
    expect(time).toHaveAttribute("datetime", "2026-12-28T10:00:00Z");
  });

  test("a control out of reach can be reached by keyboard, and says why", async () => {
    show(<InertButton reason="Needs the admin role">Delete</InertButton>);
    await userEvent.tab();
    const button = screen.getByRole("button", { name: "Delete" });
    expect(button).toHaveFocus();
    expect(button).toHaveAttribute("aria-disabled", "true");
    expect(button).toHaveAccessibleDescription("Needs the admin role");
  });

  test("a cursor is copied whole, and says it was", async () => {
    const user = userEvent.setup();
    show(<CursorChip cursor="abcdefghijklmnop" />);
    expect(screen.getByText("abcdefghijklmnop")).toBeInTheDocument();
    await user.click(screen.getByRole("button"));
    expect(await navigator.clipboard.readText()).toBe("abcdefghijklmnop");
    expect(screen.getByRole("button", { name: "Copied" })).toBeInTheDocument();
    await waitFor(() => expect(screen.queryByRole("button", { name: "Copied" })).not.toBeInTheDocument(), {
      timeout: 3000,
    });
    show(<CursorChip cursor="short" />);
    expect(screen.getByText("short")).toBeInTheDocument();
  });

  test("where there is no clipboard the text is shown to copy by hand", async () => {
    const user = userEvent.setup();
    vi.spyOn(navigator.clipboard, "writeText").mockRejectedValue(new Error("denied"));
    show(<CopyButton text="the text" label="Copy it" />);
    const button = screen.getByRole("button", { name: "Copy it" });
    await user.click(button);
    const dialog = await screen.findByRole("dialog", { name: "Copy it" });
    expect(dialog).toHaveAccessibleDescription(/did not let the console copy/);
    const field = within(dialog).getByRole<HTMLTextAreaElement>("textbox", { name: "The text to copy" });
    await waitFor(() => expect(field).toHaveFocus());
    expect(field.value.slice(field.selectionStart, field.selectionEnd)).toBe("the text");
    expect(screen.queryByRole("button", { name: "Copied" })).not.toBeInTheDocument();

    await user.click(within(dialog).getByRole("button", { name: "Try again" }));
    expect(dialog).toBeInTheDocument();
    await user.click(within(dialog).getAllByRole("button", { name: "Close" })[0] as HTMLElement);
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
    expect(button).toHaveFocus();
  });

  test("a copy refused once and then allowed closes what was shown, and says it copied", async () => {
    const user = userEvent.setup();
    vi.spyOn(navigator.clipboard, "writeText").mockRejectedValueOnce(new Error("denied"));
    show(<CopyButton text={() => "written late"} label="Copy it" />);
    await user.click(screen.getByRole("button", { name: "Copy it" }));
    await user.click(await screen.findByRole("button", { name: "Try again" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
    expect(await navigator.clipboard.readText()).toBe("written late");
    expect(screen.getByRole("button", { name: "Copied" })).toBeInTheDocument();
  });

  test("a page names itself for the tab, the breadcrumb and a screen reader", () => {
    act(() => setPageCount(null));
    show(
      <Page title="Topics" crumbs={[{ label: "orders" }]}>
        <Trail />
      </Page>,
    );
    expect(screen.getByText("Topics > orders")).toBeInTheDocument();
    expect(screen.getByRole("heading", { level: 1 })).toHaveTextContent("orders · Topics");
    expect(document.title).toContain("orders · Topics");
  });
});

describe("lines over time", () => {
  test("the moment under the pointer says every series, and what nobody measured", async () => {
    // jsdom lays nothing out, and a chart of no size is not drawn
    const box = { x: 0, y: 0, left: 0, top: 0, right: 600, bottom: 200, width: 600, height: 200, toJSON: () => ({}) };
    vi.spyOn(Element.prototype, "getBoundingClientRect").mockReturnValue(box);
    const size = { inlineSize: 600, blockSize: 200 };
    vi.stubGlobal(
      "ResizeObserver",
      class {
        constructor(private readonly told: ResizeObserverCallback) {}
        observe(target: Element) {
          const entry = { target, contentRect: box, contentBoxSize: [size], borderBoxSize: [size] };
          this.told([entry as unknown as ResizeObserverEntry], this as unknown as ResizeObserver);
        }
        unobserve() {}
        disconnect() {}
      },
    );
    for (const name of ["clientWidth", "offsetWidth"] as const) {
      vi.spyOn(HTMLElement.prototype, name, "get").mockReturnValue(600);
    }
    for (const name of ["clientHeight", "offsetHeight"] as const) {
      vi.spyOn(HTMLElement.prototype, name, "get").mockReturnValue(200);
    }
    const at = Date.UTC(2026, 11, 28, 12);
    show(
      <LineChart
        label="Throughput"
        unit="records/s"
        series={[
          { id: "a", label: "Produced", color: "red" },
          { id: "b", label: "Consumed", color: "blue", dash: "4 2" },
        ]}
        points={[
          { at, a: 1200, b: 10 },
          { at: at + 1000, a: 1300.4, b: null },
        ]}
      />,
    );
    const figure = screen.getByRole("figure", { name: "Throughput" });
    expect(figure).toHaveTextContent("Produced1,300 records/sConsumed10 records/s");
    const chart = await waitFor(() => {
      const drawn = figure.querySelector(".recharts-wrapper");
      if (!drawn) throw new Error("the chart is not drawn");
      return drawn;
    });
    fireEvent.mouseMove(chart, { clientX: 580, clientY: 100 });
    await waitFor(() => expect(figure).toHaveTextContent("12:00:01Produced: 1,300 records/sConsumed: not measured"));
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });
});
