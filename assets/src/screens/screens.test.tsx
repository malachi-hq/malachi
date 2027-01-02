import { act, fireEvent, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, test, vi } from "vitest";
import type { BlockedRange, GroupPosition, MetricsHistory, Range, Topic } from "../generated/api";
import { limiter } from "../lib/limit";
import { live } from "../lib/live";
import { lastRate, lastValue, rates } from "../lib/rates";
import { account, answers, eventText, example, open, refuses, server, streams } from "../test/api";
import { parseRangeName, rangeName, unsealable } from "./blocked-ranges";
import { formatText, machinesOf } from "./cluster";
import { keyText, lineage, policyText } from "./columns";
import { standing } from "./consumers";
import { joinRates } from "./overview";
import { byUrgency, where } from "./signals";

const topics = example("/api/v1/topics").topics;
const snapshot = (names = topics) => ({
  event: "snapshot",
  id: "e.1",
  data: { system: {}, topics: names, available: true },
});
const table = (name: string) => screen.findByRole("table", { name });
const rowOf = (name: string | RegExp) => screen.getByRole("row", { name });
const viewer = account({ role: "viewer", capabilities: ["read_cluster"] });

beforeEach(() => streams("/api/v1/stream", [snapshot()]));

// Tells the rows' observers what is on the screen, which jsdom has no idea of.
class Observer {
  static all = new Set<Observer>();
  callback: IntersectionObserverCallback;
  constructor(callback: IntersectionObserverCallback) {
    this.callback = callback;
    Observer.all.add(this);
  }
  observe() {}
  disconnect() {
    Observer.all.delete(this);
  }
  static show(inView: boolean) {
    act(() => {
      for (const { callback } of Observer.all) {
        callback([{ isIntersecting: inView } as IntersectionObserverEntry], {} as IntersectionObserver);
      }
    });
  }
}
beforeEach(() => {
  Observer.all.clear();
  vi.stubGlobal("IntersectionObserver", Observer);
});

test("a topic created meanwhile does not take the place of the one on the screen", async () => {
  const named = (name: string) => ({ ...(topics[0] as (typeof topics)[number]), name });
  let send = (_text: string) => {};
  streams("/api/v1/stream", () => {
    const body = new ReadableStream({
      start(controller) {
        send = (text) => controller.enqueue(new TextEncoder().encode(text));
      },
    });
    return new Response(body, { headers: { "content-type": "text/event-stream" } });
  });
  open("/records");
  await waitFor(() => expect(live.get().status).toBe("live"));
  act(() => send(eventText([snapshot([named("orders"), named("payments")])])));
  const picker = await screen.findByRole("combobox", { name: "Topic" });
  await waitFor(() => expect(picker).toHaveValue("orders"));

  const later = (changed: Topic[], removed: string[]) =>
    act(() => send(eventText([{ event: "overview", data: { system: {}, topics: { changed, removed } } }])));
  await later([named("audit")], []);
  expect(await screen.findByRole("option", { name: "audit" })).toBeInTheDocument();
  expect(screen.getByRole("combobox", { name: "Topic" })).toHaveValue("orders");

  // one that is gone cannot be kept
  await later([], ["orders"]);
  await waitFor(() => expect(screen.getByRole("combobox", { name: "Topic" })).toHaveValue("audit"));
});

// The example's signals with the blocked range at the end and the only error that fires: the console puts it first.
const mildestFirst = () => {
  const all = example("/api/v1/signals");
  const worst = all.signals.filter(({ key }) => key === "range_blocked");
  const milder = all.signals
    .filter(({ key }) => key !== "range_blocked")
    .map((signal) => (signal.state === "firing" ? { ...signal, severity: "warning" as const } : signal));
  return { ...all, signals: [...milder, ...worst] };
};

describe("Overview", () => {
  const history = (seconds = 30): MetricsHistory => {
    const timestamps = Array.from({ length: seconds }, (_, index) => 1_798_459_200 + index);
    const node = (name: string, rate: number) => ({
      node: name,
      timestamps,
      series: {
        "operations.records_produced": timestamps.map((_, index) => index * rate),
        "operations.records_consumed": timestamps.map((_, index) => index * 2 * rate),
        process_count: timestamps.map(() => 512),
        run_queue: timestamps.map(() => null),
        "memory.total_mb": timestamps.map(() => 100),
        "storage_flush.count": timestamps.map(() => (rate > 10 ? 7 : 0)),
        "storage_flush.p50_us": timestamps.map(() => 1500),
      },
    });
    return { ...example("/api/v1/metrics/history"), nodes: [node("malachi@node-1", 100), node("malachi@node-2", 10)] };
  };

  test("the figures, the rates of the whole cluster and what each node says", async () => {
    server.use(answers("/api/v1/metrics/history", history()));
    open("/");
    expect(await screen.findByText("110")).toBeInTheDocument();
    expect(screen.getByText("220")).toBeInTheDocument();
    expect(await screen.findByRole("figure", { name: "Throughput" })).toHaveTextContent("110 records/s");
    const nodes = await table("Nodes now");
    const first = within(nodes).getByRole("row", { name: /node-1/ });
    expect(first).toHaveTextContent("1.5 ms");
    // no flush, so no latency either
    expect(within(nodes).getByRole("row", { name: /node-2/ })).not.toHaveTextContent("ms");
    expect(first).toHaveTextContent("unknown");
    expect(screen.getByText("a node is not alive")).toBeInTheDocument();
  });

  test("the largest topics lead to themselves, and the signals that fire come worst first", async () => {
    server.use(answers("/api/v1/signals", mildestFirst()));
    open("/");
    const disk = await screen.findByRole("region", { name: "Sealed bytes by topic" });
    await waitFor(() =>
      expect(
        within(disk)
          .getAllByRole("listitem")
          .map((item) => item.textContent?.match(/^[a-z]+/)?.[0]),
      ).toEqual(["orders", "payments", "audit"]),
    );
    expect(within(disk).getByRole("link", { name: /orders/ })).toHaveAttribute("href", "/topics/orders");
    const signals = screen.getByRole("region", { name: "Signals" });
    await within(signals).findByText("A range does not accept records");
    const shown = within(signals).getAllByRole("listitem");
    expect(shown[0]).toHaveTextContent("A range does not accept records");
    expect(shown.length).toBeGreaterThan(1);
    expect(within(signals).getByText(/Not measured/)).toBeInTheDocument();
  });

  test("a rate that lacks a node says so", async () => {
    const all = history();
    server.use(answers("/api/v1/metrics/history", { ...all, unanswered_nodes: ["malachi@node-3"] }));
    open("/");
    const produced = (await screen.findByText("110")).closest("div") as HTMLElement;
    const consumed = screen.getByText("220").closest("div") as HTMLElement;
    for (const figure of [produced, consumed]) expect(figure).toHaveTextContent("some nodes left out");
  });

  test("a node that cannot read its topics is not a cluster with none", async () => {
    streams("/api/v1/stream", [{ event: "snapshot", id: "e.1", data: { system: {}, topics: [], available: false } }]);
    open("/");
    const disk = await screen.findByRole("region", { name: "Sealed bytes by topic" });
    expect(await within(disk).findByText("The node cannot read its own overview right now.")).toBeInTheDocument();
    expect(screen.queryByText("No topics yet")).not.toBeInTheDocument();
  });

  test("a cluster with nothing yet says so", async () => {
    streams("/api/v1/stream", [snapshot([])]);
    const quiet = example("/api/v1/signals");
    server.use(
      answers("/api/v1/metrics/history", history(4)),
      answers("/api/v1/signals", {
        ...quiet,
        signals: quiet.signals.map((signal) => ({ ...signal, state: "ok" as const, count: 0 })),
      }),
    );
    open("/");
    expect(await screen.findByText("Not enough history yet")).toBeInTheDocument();
    expect(await screen.findByText("No topics yet")).toBeInTheDocument();
    expect(await screen.findByText("Nothing is firing.")).toBeInTheDocument();
  });

  test("a node's counter that went back, or that nobody read, is no rate", () => {
    const at = (values: (number | null)[]) => ({
      node: "n",
      timestamps: values.map((_, index) => index),
      series: { "operations.records_produced": values },
    });
    const of = (...nodes: MetricsHistory["nodes"]) =>
      rates({ ...example("/api/v1/metrics/history"), nodes }, "operations.records_produced", 2);
    expect(of(at([0, 10, 20, 30]))).toEqual([
      { at: 0, value: 10 },
      { at: 2000, value: 10 },
    ]);
    // the restart itself is skipped, and what came after it counts
    expect(of(at([100, 110, 0, 30]))).toEqual([
      { at: 0, value: 10 },
      { at: 2000, value: 30 },
    ]);
    const partial = of(at([0, 10, 20, 30]), at([0, 10, null, null]));
    expect(partial).toEqual([
      { at: 0, value: 20 },
      { at: 2000, value: null },
    ]);
    expect(lastRate(partial)).toBe(20);
    expect(lastRate([])).toBeNull();
    expect(lastValue(at([5, null]), "operations.records_produced")).toBe(5);
    expect(lastValue(at([]), "run_queue")).toBeNull();
  });

  test("two rates share an axis, without the step still being filled", () => {
    expect(
      joinRates(
        [
          { at: 0, value: 1 },
          { at: 5, value: 2 },
          { at: 10, value: 1 },
        ],
        [
          { at: 5, value: 7 },
          { at: 10, value: 1 },
        ],
      ),
    ).toEqual([
      { at: 0, produced: 1, consumed: null },
      { at: 5, produced: 2, consumed: 7 },
    ]);
  });
});

describe("Topics", () => {
  test("the list, and what one topic is", async () => {
    const { router } = open("/topics?q=o");
    await table("Topics");
    expect(rowOf(/orders/)).toHaveTextContent("9.66 GB");
    await userEvent.click(screen.getByRole("link", { name: "orders" }));
    const sheet = await screen.findByRole("dialog", { name: "orders" });
    expect(router.state.location.search).toBe("?q=o");
    expect(sheet).toHaveTextContent("batch 27, record 0");

    await userEvent.click(within(sheet).getByRole("tab", { name: "Ranges" }));
    expect(await within(sheet).findByRole("table", { name: "Ranges" })).toBeInTheDocument();
    expect(within(sheet).getByRole("link", { name: "Open in Ranges" })).toHaveAttribute("href", "/ranges?topic=orders");
    await userEvent.click(within(sheet).getByRole("tab", { name: "Segments" }));
    expect(await within(sheet).findByRole("link", { name: "1:2" })).toHaveAttribute(
      "href",
      "/segments?topic=orders&segment=1%3A2",
    );
    await userEvent.click(within(sheet).getByRole("tab", { name: "Consumers" }));
    expect(await within(sheet).findByRole("link", { name: "billing" })).toHaveAttribute(
      "href",
      "/consumers/billing?topic=orders",
    );
    await userEvent.click(within(sheet).getByRole("tab", { name: "Policy" }));
    const inForce = await within(sheet).findByRole("table", { name: "Policy in force" });
    expect(within(inForce).getByRole("row", { name: /retention_ms/ })).toHaveTextContent("7 d");
    expect(within(inForce).getByRole("row", { name: /retention_bytes/ })).toHaveTextContent("off");
    await userEvent.click(within(sheet).getByRole("tab", { name: "Overview" }));

    await userEvent.click(within(sheet).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/topics"));
    expect(router.state.location.search).toBe("?q=o");
  });

  test("each row does what the topic's sheet does, and pressing it never opens the row", async () => {
    let policiesRead = 0;
    server.events.on("request:start", ({ request }) => {
      if (new URL(request.url).pathname === "/api/v1/policies") policiesRead += 1;
    });
    const { router } = open("/topics");
    const list = await table("Topics");
    const row = within(within(list).getByRole("row", { name: /orders/ }));
    expect(row.getByRole("link", { name: "See the records of orders" })).toHaveAttribute(
      "href",
      "/records?topic=orders",
    );
    expect(within(list).queryByRole("button", { name: "Actions" })).not.toBeInTheDocument();
    expect(within(list).getByRole("columnheader", { name: "Actions" })).not.toHaveAttribute("aria-sort");
    expect(policiesRead).toBe(0);
    for (const name of ["Send a record to orders", "Bind orders to a policy", "Delete the topic orders"]) {
      await userEvent.click(row.getByRole("button", { name }));
      const dialog = await screen.findByRole(/Delete/.test(name) ? "alertdialog" : "dialog", { name });
      // a click inside the dialog reaches the row through the tree of components, and is none of the row's
      await userEvent.click(within(dialog).getByRole("heading", { name }));
      await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
      await waitFor(() => expect(dialog).not.toBeInTheDocument());
      expect(router.state.location.pathname).toBe("/topics");
    }
    expect(policiesRead).toBe(1);
    server.events.removeAllListeners();
  });

  test("what is typed for a topic stays when a refresh takes its row away", async () => {
    open("/topics");
    const row = within(within(await table("Topics")).getByRole("row", { name: /orders/ }));
    await userEvent.click(row.getByRole("button", { name: "Send a record to orders" }));
    const dialog = await screen.findByRole("dialog", { name: "Send a record to orders" });
    await userEvent.type(within(dialog).getByRole("textbox", { name: "Value" }), "typed");

    server.use(
      answers("/api/v1/topics", {
        ...example("/api/v1/topics"),
        topics: topics.filter(({ name }) => name !== "orders"),
      }),
    );
    fireEvent.click(screen.getByRole("button", { name: "Refresh", hidden: true }));
    await waitFor(() => expect(screen.queryByRole("row", { name: /orders/, hidden: true })).not.toBeInTheDocument());
    expect(within(dialog).getByRole("textbox", { name: "Value" })).toHaveValue("typed");
  });

  test("a row's actions stay in place for who may not use them, saying what is missing", async () => {
    server.use(answers("/api/v1/me", viewer));
    open("/topics");
    const row = within(within(await table("Topics")).getByRole("row", { name: /orders/ }));
    for (const [name, role] of [
      ["Send a record to orders", "editor"],
      ["See the records of orders", "editor"],
      ["Bind orders to a policy", "editor"],
      ["Delete the topic orders", "admin"],
    ] as const)
      expect(row.getByRole("button", { name })).toHaveAccessibleDescription(`Requires the ${role} role`);
  });

  test("an API token that reads records is offered them alone", async () => {
    server.use(answers("/api/v1/me", account({ read_only: true })));
    open("/topics");
    const row = within(within(await table("Topics")).getByRole("row", { name: /orders/ }));
    expect(row.getByRole("link", { name: "See the records of orders" })).toBeInTheDocument();
    expect(row.queryByRole("button")).not.toBeInTheDocument();
  });

  test("a change the console does not make yet says whose it is", async () => {
    server.use(answers("/api/v1/me", viewer));
    open("/topics/orders");
    const sheet = await screen.findByRole("dialog", { name: "orders" });
    expect(within(sheet).getByRole("button", { name: "Bind a policy" })).toHaveAccessibleDescription(
      "Requires the editor role",
    );
    expect(within(sheet).getByRole("button", { name: "Delete the topic" })).toHaveAccessibleDescription(
      "Requires the admin role",
    );
    expect(within(sheet).queryByRole("link", { name: "Records" })).not.toBeInTheDocument();
  });

  test("whoever has the role can start the change, and a role below it is told the one it takes", async () => {
    open("/topics/orders");
    const sheet = await screen.findByRole("dialog", { name: "orders" });
    expect(within(sheet).getByRole("button", { name: "Delete the topic" })).not.toHaveAttribute("aria-disabled");
    expect(within(sheet).getByRole("link", { name: "Records" })).toHaveAttribute("href", "/records?topic=orders");
  });

  test("an editor binds a policy but is told deleting the topic takes an admin", async () => {
    server.use(answers("/api/v1/me", account({ role: "editor" })));
    open("/topics/orders");
    const sheet = await screen.findByRole("dialog", { name: "orders" });
    expect(within(sheet).getByRole("button", { name: "Delete the topic" })).toHaveAccessibleDescription(
      /Requires the admin role/,
    );
    expect(within(sheet).getByRole("button", { name: "Bind a policy" })).not.toHaveAttribute("aria-disabled");
  });

  test("an API token is offered no change at all", async () => {
    server.use(answers("/api/v1/me", account({ read_only: true })));
    open("/topics/orders");
    const sheet = await screen.findByRole("dialog", { name: "orders" });
    expect(within(sheet).queryByRole("button", { name: "Delete the topic" })).not.toBeInTheDocument();
    expect(within(sheet).queryByRole("button", { name: "Bind a policy" })).not.toBeInTheDocument();
    expect(screen.getByText("Read-only credential")).toBeInTheDocument();
  });

  test("a topic that is not there is said to be gone, once every page is read", async () => {
    open("/topics/nothing");
    expect(await screen.findByText("There is no such topic")).toBeInTheDocument();
  });

  test("a topic past the pages read still opens on what is its own", async () => {
    server.use(answers("/api/v1/topics", { ...example("/api/v1/topics"), next_page_token: "more" }));
    open("/topics/far-away");
    const sheet = await screen.findByRole("dialog", { name: "far-away" });
    expect(await within(sheet).findByRole("table", { name: "Ranges" })).toBeInTheDocument();
    expect(within(sheet).queryByRole("tab", { name: "Overview" })).not.toBeInTheDocument();
  });

  test("the policies, each with what it sets", async () => {
    open("/topics?tab=policies");
    const policies = await table("Policies");
    expect(within(policies).getByRole("row", { name: /standard/ })).toHaveTextContent("retention_ms = 7 d");
    expect(policyText("retention.max_bytes", 1_000_000, "off")).toBe("1 MB");
    expect(policyText("consumer_groups", ["a", "b"], "off")).toBe("a, b");
    expect(policyText("consumer_groups", [], "off")).toBe("[]");
    expect(policyText("spread_by", "rack", "off")).toBe("rack");
    expect(policyText("retention.max_records", 5000, "off")).toBe("5,000");
  });

  test("the pages the server has are read on demand, and the figures say what they leave out", async () => {
    const [first, ...others] = topics;
    const page = example("/api/v1/topics");
    server.use(
      answers("/api/v1/topics", (url) =>
        url.searchParams.get("page_token") === "next"
          ? { ...page, topics: others }
          : { ...page, topics: first ? [first] : [], next_page_token: "next" },
      ),
    );
    open("/topics");
    await table("Topics");
    expect(screen.getAllByText("1+").length).toBeGreaterThan(0);
    await userEvent.click(screen.getByRole("button", { name: "Load more" }));
    await waitFor(() => expect(rowOf(/payments/)).toBeInTheDocument());
    expect(screen.queryByText("1+")).not.toBeInTheDocument();
  });
});

describe("a screen about one topic", () => {
  test("the lineage of its ranges, and another topic's", async () => {
    const { router } = open("/ranges");
    const lines = await table("Range lineage");
    expect(within(lines).getAllByRole("row")).toHaveLength(4);
    expect(screen.getByRole("combobox", { name: "Topic" })).toHaveValue("audit");
    await userEvent.selectOptions(screen.getByRole("combobox"), "payments");
    expect(router.state.location.search).toBe("?topic=payments");
  });

  test("with no topic at all there is nothing to choose", async () => {
    streams("/api/v1/stream", [snapshot([])]);
    open("/ranges");
    expect(await screen.findByText("No topics yet")).toBeInTheDocument();
  });

  test("while the live view is silent the listing gives the topics, or says it cannot", async () => {
    streams("/api/v1/stream", []);
    const { unmount } = open("/ranges?topic=gone");
    await table("Range lineage");
    await waitFor(() => expect(screen.getAllByRole("option").map((option) => option.textContent)).toContain("orders"));
    expect(screen.getByRole("combobox")).toHaveValue("gone");
    unmount();
    server.use(refuses("/api/v1/topics", "errors.policies.timeout", 400));
    open("/ranges");
    const alert = await screen.findByRole("alert");
    server.use(answers("/api/v1/topics", example("/api/v1/topics")));
    await userEvent.click(within(alert).getByRole("button", { name: "Retry" }));
    expect(await table("Range lineage")).toBeInTheDocument();
  });

  test("ranges go under the one they came from, once each", () => {
    const range = (id: number, parents: number[], start = 0, end = 256): Range => ({
      range: id,
      key_start: start,
      key_end: end,
      state: "active",
      parents,
      logical_start: 0,
    });
    const rows = lineage([
      range(0, []),
      range(1, [0], 0, 128),
      range(2, [0], 128, 256),
      range(3, [1, 2]),
      range(9, [7]),
    ]);
    expect(rows.map(({ range: id, depth }) => [id, depth])).toEqual([
      [0, 0],
      [1, 1],
      [3, 2],
      [2, 1],
      [9, 0],
    ]);
    expect(rows[3]?.children).toEqual([3]);
    expect(keyText(range(2, [], 128, 256))).toBe("0x80 – 0xff");
    expect(keyText({ ...range(2, []), key_end: 2n ** 64n })).toBe("0x0000000000000000 – 0xffffffffffffffff");
  });

  test("the segments, and the copies of one", async () => {
    const { router } = open("/segments?topic=orders&f=health:damaged");
    const segments = await table("Segments");
    expect(within(segments).getAllByRole("row")).toHaveLength(2);
    expect(screen.getByText("9,007,199,254,740,993")).toBeInTheDocument();
    await userEvent.click(within(segments).getByRole("link", { name: "1:2" }));
    const sheet = await screen.findByRole("dialog", { name: "1:2" });
    const copies = within(sheet).getByRole("table", { name: "Copies" });
    expect(within(copies).getByRole("row", { name: /node-1/ })).toHaveTextContent("Primary");
    expect(within(copies).getByRole("row", { name: /node-2/ })).toHaveTextContent("sealed+damaged");
    expect(within(sheet).getByText(/did not answer/)).toBeInTheDocument();
    await userEvent.click(within(sheet).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(router.state.location.search).toBe("?topic=orders&f=health%3Adamaged"));
  });

  test("a screen that reads what a listing pages does not leave it in the listing's place", async () => {
    // the live view is silent, so the picker reads the topics by itself
    streams("/api/v1/stream", []);
    const { router } = open("/ranges?topic=orders");
    await table("Range lineage");
    await waitFor(() => expect(screen.getAllByRole("option").map((option) => option.textContent)).toContain("audit"));
    await act(() => router.navigate("/topics"));
    expect(await table("Topics")).toBeInTheDocument();
    await act(() => router.navigate("/records?topic=orders"));
    expect(await screen.findByRole("combobox", { name: "Range" })).toBeInTheDocument();
    await act(() => router.navigate("/ranges?topic=orders"));
    expect(await table("Range lineage")).toBeInTheDocument();
  });

  test("opening a segment keeps every filter", async () => {
    open("/segments?topic=orders&f=health:damaged&f=health:sealed&q=1");
    const link = within(await table("Segments")).getByRole("link", { name: "1:2" });
    const search = new URL(link.getAttribute("href") ?? "", "http://console.invalid").searchParams;
    expect(search.getAll("f")).toEqual(["health:damaged", "health:sealed"]);
    expect(search.get("q")).toBe("1");
    expect(search.get("segment")).toBe("1:2");
  });

  test("a segment being written has no size yet, and one that left says so", async () => {
    const { unmount } = open("/segments?topic=orders&segment=1:3");
    const sheet = await screen.findByRole("dialog", { name: "1:3" });
    expect(within(sheet).getAllByText("still open").length).toBeGreaterThan(1);
    unmount();
    open("/segments?topic=orders&segment=8:8");
    expect(await screen.findByText("This segment is gone")).toBeInTheDocument();
  });
});

describe("Ranges > Blocked", () => {
  const listing = example("/api/v1/ranges/blocked");
  const first = listing.ranges[0] as BlockedRange;
  const blocked = (ranges: BlockedRange[], members: Partial<typeof listing> = {}) =>
    answers("/api/v1/ranges/blocked", { ...listing, ranges, ...members });
  const admin = account({ role: "admin" });

  test("the lineage stays the first tab, with the topic in the breadcrumb", async () => {
    open("/ranges?topic=orders");
    await table("Range lineage");
    expect(screen.getByRole("tab", { name: "Lineage" })).toHaveAttribute("aria-selected", "true");
    expect(screen.getByRole("navigation", { name: /breadcrumb/i })).toHaveTextContent("orders");
  });

  test("a blocked range shows where each of its copies ends, for every topic, with no lineage read", async () => {
    let lineageReads = 0;
    server.events.on("request:start", ({ request }) => {
      if (/\/api\/v1\/topics\/[^/]+\/ranges$/.test(new URL(request.url).pathname)) lineageReads += 1;
    });
    const { router } = open("/ranges?topic=orders&tab=blocked");
    const list = await table("Blocked ranges");
    const row = within(list).getByRole("row", { name: /orders\/1/ });
    expect(row).toHaveTextContent("below quorum");
    expect(row).toHaveTextContent("1/2");
    expect(row).toHaveTextContent("unknown");
    expect(row).toHaveTextContent("120+");
    expect(screen.queryByRole("combobox", { name: "Topic" })).not.toBeInTheDocument();
    expect(screen.getByRole("navigation", { name: /breadcrumb/i })).not.toHaveTextContent("orders");
    await userEvent.click(within(list).getByRole("link", { name: "orders/1" }));
    const sheet = await screen.findByRole("dialog", { name: "orders/1" });
    const copies = within(sheet).getByRole("table", { name: "Replicas" });
    expect(within(copies).getByRole("row", { name: /node-1/ })).toHaveTextContent("120");
    expect(within(copies).getByRole("row", { name: /node-3/ })).toHaveTextContent("did not answer");
    expect(within(sheet).getByText(/up to 15 seconds old/)).toBeInTheDocument();
    expect(within(sheet).getByRole("link", { name: "See its lineage" })).toHaveAttribute(
      "href",
      "/ranges?topic=orders",
    );
    await userEvent.click(within(sheet).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(router.state.location.search).toBe("?topic=orders&tab=blocked"));
    expect(lineageReads).toBe(0);
    server.events.removeAllListeners();
  });

  test("the counts say when there are more than the page", async () => {
    const fenced = { ...first, range: 2, state: "fenced" as const };
    const recovering = { ...first, range: 3, state: "recovering" as const };
    server.use(
      blocked([first, fenced, recovering], { total: { count: 250, relation: "gte" }, next_page_token: "next" }),
    );
    open("/ranges?tab=blocked");
    await table("Blocked ranges");
    expect(screen.getByText("250+")).toBeInTheDocument();
    expect(screen.getAllByText("1+")).toHaveLength(2);
  });

  test("an exact count has no plus", async () => {
    server.use(blocked([first], { total: { count: 1, relation: "eq" }, next_page_token: "" }));
    open("/ranges?tab=blocked");
    const list = await table("Blocked ranges");
    expect(within(list).getAllByRole("row")).toHaveLength(2);
    expect(screen.queryByText("1+")).not.toBeInTheDocument();
  });

  test("no blocked range says so", async () => {
    server.use(blocked([], { total: { count: 0, relation: "eq" }, complete: true, unanswered_nodes: [] }));
    open("/ranges?tab=blocked");
    expect(await screen.findByText("No blocked ranges")).toBeInTheDocument();
  });

  test("a node that did not answer is named", async () => {
    open("/ranges?tab=blocked");
    await table("Blocked ranges");
    expect(screen.getByText(/malachi@node-3/)).toBeInTheDocument();
  });

  test("a viewer sees the seal it cannot order, and a read-only token sees none", async () => {
    server.use(answers("/api/v1/me", viewer));
    const { unmount } = open("/ranges?tab=blocked");
    const list = await table("Blocked ranges");
    expect(within(list).getByRole("button", { name: "Seal" })).toHaveAttribute("aria-disabled", "true");
    unmount();
    server.use(answers("/api/v1/me", account({ role: "admin", read_only: true })));
    open("/ranges?tab=blocked");
    const again = await table("Blocked ranges");
    expect(within(again).queryByRole("button", { name: "Seal" })).not.toBeInTheDocument();
  });

  test("a seal no one can order is inert, with the reason", async () => {
    server.use(
      answers("/api/v1/me", admin),
      blocked([
        { ...first, range: 2, state: "recovering" },
        { ...first, range: 3, reason: "no_answer" },
        { ...first, range: 4, accept_offset: null },
      ]),
    );
    open("/ranges?tab=blocked");
    const list = await table("Blocked ranges");
    for (const [range, reason] of [
      [2, "The cluster seals it on its own"],
      [3, "Stop the silent node, then look again"],
      [4, "No copy answered"],
    ] as const) {
      const seal = within(within(list).getByRole("row", { name: new RegExp(`orders/${range}\\b`) })).getByRole(
        "button",
        { name: `Seal orders/${range}` },
      );
      expect(seal).toHaveAttribute("aria-disabled", "true");
      expect(seal).toHaveAccessibleDescription(reason);
    }
  });

  test("the sheet names the groups ahead, and where each copy ends sorts by every column", async () => {
    const ahead = {
      ...first,
      replicas: [
        { node: "malachi@node-1", state: "ok", end_offset: 120, fenced: false },
        { node: "malachi@node-2", state: "ok", end_offset: 118, fenced: true },
        { node: "malachi@node-3", state: "unanswered", end_offset: null, fenced: null },
      ],
      groups_ahead: { count: 6, groups: [{ group: "billing", offset: 119 }] },
    } satisfies BlockedRange;
    server.use(blocked([ahead]));
    open("/ranges?tab=blocked&range=orders/1");
    const sheet = await screen.findByRole("dialog", { name: "orders/1" });
    expect(within(sheet).getByText("billing")).toBeInTheDocument();
    expect(within(sheet).getByText("…")).toBeInTheDocument();
    const copies = within(sheet).getByRole("table", { name: "Replicas" });
    expect(within(copies).getByRole("row", { name: /node-2/ })).toHaveTextContent("yes");
    expect(within(copies).getByRole("row", { name: /node-1/ })).toHaveTextContent("no");
    for (const header of within(copies).getAllByRole("columnheader")) {
      const sort = within(header).queryByRole("button");
      if (!sort) continue;
      await userEvent.click(sort);
      expect(header).toHaveAttribute("aria-sort", expect.stringMatching(/ascending|descending/));
      expect(within(copies).getAllByRole("row")).toHaveLength(4);
    }
  });

  test("what no copy could say is unknown, never zero", async () => {
    const silent = {
      ...first,
      accept_offset: null,
      next_offset: null,
      acknowledged_loss: null,
      records: null,
      groups_ahead: { count: 1, groups: [{ group: "billing", offset: 3 }] },
    } satisfies BlockedRange;
    server.use(blocked([silent]));
    open("/ranges?tab=blocked");
    const list = await table("Blocked ranges");
    const row = within(list).getByRole("row", { name: /orders\/1/ });
    expect(within(row).getAllByText("unknown").length).toBeGreaterThanOrEqual(3);
    await userEvent.click(within(list).getByRole("button", { name: /Records lost/ }));
    expect(within(list).getAllByRole("row")).toHaveLength(2);
    await userEvent.click(within(list).getByRole("link", { name: "orders/1" }));
    const sheet = await screen.findByRole("dialog", { name: "orders/1" });
    expect(within(sheet).getAllByText("unknown").length).toBeGreaterThanOrEqual(4);
    expect(within(sheet).queryByText("…")).not.toBeInTheDocument();
  });

  test("a sheet with no group ahead shows none", async () => {
    open("/ranges?tab=blocked&range=orders/1");
    const sheet = await screen.findByRole("dialog", { name: "orders/1" });
    expect(within(sheet).queryByText("Groups ahead")).not.toBeInTheDocument();
  });

  test("the sheet of a range that left the list says so", async () => {
    open("/ranges?tab=blocked&range=orders/9");
    expect(await screen.findByText("No longer blocked")).toBeInTheDocument();
  });

  test("the sheet of a range past the pages loaded never says it left", async () => {
    server.use(blocked([first], { total: { count: 250, relation: "gte" }, next_page_token: "next" }));
    open("/ranges?tab=blocked&range=orders/9");
    expect(await screen.findByText("Not in the ranges loaded")).toBeInTheDocument();
    expect(screen.queryByText("No longer blocked")).not.toBeInTheDocument();
  });

  test("a topic whose name holds a slash opens the right range", async () => {
    const slashed = { ...first, topic: "team/orders", range: 4 };
    server.use(blocked([first, slashed]));
    open(`/ranges?tab=blocked&range=${encodeURIComponent("team/orders/4")}`);
    expect(await screen.findByRole("dialog", { name: "team/orders/4" })).toBeInTheDocument();
    expect(parseRangeName("team/orders/4")).toEqual({ topic: "team/orders", range: "4" });
    expect(parseRangeName("orders")).toBeNull();
    expect(parseRangeName("/4")).toBeNull();
    expect(parseRangeName("orders/x")).toBeNull();
    expect(rangeName(slashed)).toBe("team/orders/4");
  });

  test("what a seal cannot be had for", () => {
    const i18n = { t: (key: string) => key } as Parameters<typeof unsealable>[1];
    expect(unsealable(first, i18n)).toBeNull();
    expect(unsealable({ ...first, state: "fenced" }, i18n)).toBeNull();
    expect(unsealable({ ...first, state: "recovering" }, i18n)).toBe("seal.inert.recovering");
    expect(unsealable({ ...first, reason: "no_answer" }, i18n)).toBe("seal.inert.no_answer");
    expect(unsealable({ ...first, accept_offset: null }, i18n)).toBe("seal.inert.no_offset");
  });
});

describe("Consumers", () => {
  test("only a row in view asks how far behind it is", async () => {
    let asked = 0;
    server.use(
      http.get("*/api/v1/groups/:group", () => {
        asked += 1;
        return HttpResponse.json({ ...example("/api/v1/groups/{group}"), positions: [] });
      }),
    );
    open("/consumers");
    await table("Consumers");
    expect(asked).toBe(0);
    Observer.show(true);
    await waitFor(() => expect(screen.getAllByText("no position yet")).toHaveLength(2));
    expect(asked).toBe(2);
    Observer.show(false);
  });

  test("opening a group keeps every filter", async () => {
    const [first, second] = example("/api/v1/groups").groups;
    if (!first || !second) throw new Error("the example has two groups");
    open(`/consumers?f=topic:${first.topic}&f=topic:${second.topic}`);
    const link = within(await table("Consumers")).getByRole("link", { name: first.group });
    const search = new URL(link.getAttribute("href") ?? "", "http://console.invalid").searchParams;
    expect(search.getAll("f")).toEqual([`topic:${first.topic}`, `topic:${second.topic}`]);
    expect(search.get("topic")).toBe(first.topic);
  });

  test("a group whose standing cannot be read is not measured", async () => {
    server.use(refuses("/api/v1/groups/{group}", "errors.groups.not_found", 404));
    open("/consumers");
    await table("Consumers");
    Observer.show(true);
    await waitFor(() => expect(screen.getAllByText("not measured")).toHaveLength(2));
  });

  test("the worst range speaks for the group", () => {
    const at = (count: number | null, state: "reserved" | "extended" | "unreserved" | "lost", estimate = false) =>
      ({
        behind: { records: count === null ? null : { count, estimate }, sealed_bytes: { count: 0, estimate } },
        headroom: { state, reason: null },
      }) as GroupPosition;
    expect(standing([at(3, "reserved"), at(4, "lost"), at(1, "extended")])).toEqual({ behind: "8", words: ["lost"] });
    expect(standing([at(3, "reserved", true)])).toEqual({ behind: "~3", words: ["reserved"] });
    expect(standing([at(null, "reserved")]).behind).toBeNull();
    expect(standing([{ behind: null, headroom: null } as GroupPosition])).toEqual({ behind: null, words: [] });
  });

  test("where a group is, with its cursors and its time lag", async () => {
    let asked = "";
    server.use(
      answers("/api/v1/groups/{group}", (url) => {
        asked = url.search;
        return example("/api/v1/groups/{group}");
      }),
    );
    const { router } = open("/consumers");
    await table("Consumers");
    Observer.show(true);
    await waitFor(() => expect(screen.getAllByText("behind unknown")).toHaveLength(2));
    await userEvent.click(screen.getByRole("link", { name: "billing" }));
    const sheet = await screen.findByRole("dialog", { name: "billing" });
    const positions = await within(sheet).findByRole("table", { name: "Positions" });
    expect(asked).toContain("time_lag=true");
    expect(within(positions).getByRole("button", { name: /Copy cursor AAAAAAAAAAAgAAAAAAAAAQ/ })).toBeInTheDocument();
    expect(positions).toHaveTextContent("start");
    expect(positions).toHaveTextContent("kept for the group");
    // the raw offset stays out of the interface
    expect(sheet).not.toHaveTextContent("9,007,199,254,740,993");
    expect(within(sheet).getByRole("link", { name: /range 0 from here/ })).toHaveAttribute(
      "href",
      "/records?topic=orders&seek=at_cursor&cursor=AAAAAAAAAAAgAAAAAAAAAQ",
    );
    expect(within(sheet).getByRole("table", { name: "Members" })).toHaveTextContent("billing-2");
    await userEvent.click(within(sheet).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/consumers"));
  });

  test("a group with nobody in it and nothing committed", async () => {
    server.use(
      answers("/api/v1/me", viewer),
      answers("/api/v1/groups/{group}", { ...example("/api/v1/groups/{group}"), members: [], positions: [] }),
    );
    // the topic comes from the list when the address leaves it out
    open("/consumers/search");
    const sheet = await screen.findByRole("dialog", { name: "search" });
    expect(await within(sheet).findByText("Nobody is in this group now")).toBeInTheDocument();
    expect(within(sheet).getByText("no position yet")).toBeInTheDocument();
  });

  test("a group of no known topic asks for one", async () => {
    open("/consumers/ghost");
    expect(await screen.findByText("On which topic?")).toBeInTheDocument();
  });

  test("no more than so many at once, and one that leaves gives its place", async () => {
    const run = limiter(2);
    const finish: (() => void)[] = [];
    let running = 0;
    const task = () => {
      running += 1;
      return new Promise<void>((resolve) => finish.push(resolve)).finally(() => {
        running -= 1;
      });
    };
    const stop = new AbortController();
    const all = [run(task), run(task), run(task, stop.signal), run(task)];
    await Promise.resolve();
    expect(running).toBe(2);
    stop.abort(new Error("left"));
    await expect(all[2]).rejects.toThrow("left");
    finish[0]?.();
    await all[0];
    await waitFor(() => expect(finish).toHaveLength(3));
    expect(running).toBe(2);
    finish[1]?.();
    finish[2]?.();
    await all[3];
    expect(running).toBe(0);
    stop.abort();
  });
});

describe("Cluster", () => {
  test("the nodes, silent ones included", async () => {
    open("/cluster");
    const nodes = await table("Nodes");
    expect(within(nodes).getByRole("row", { name: /node-1/ })).toHaveTextContent("v2 · 0.30.0");
    expect(within(nodes).getByRole("row", { name: /node-1/ })).toHaveTextContent("zone=a");
    expect(within(nodes).getByRole("row", { name: /node-3/ })).toHaveTextContent("did not answer");
    expect(formatText({ state: "absent" })).toBe("absent");
    expect(formatText({ state: "present" })).toBe("");
  });

  test("an upgrade under way is said", async () => {
    const cluster = example("/api/v1/cluster");
    const nodes = cluster.nodes.map((node, index) => (index === 0 ? { ...node, version: "0.31.0" } : node));
    server.use(answers("/api/v1/cluster", { ...cluster, nodes }));
    open("/cluster");
    expect(await screen.findByText("an upgrade is under way")).toBeInTheDocument();
  });

  test("the state machines go together by version", async () => {
    const machine = (member: string, effective: number, stuck = false) => ({
      machine: "metadata",
      member,
      effective,
      supported: 20,
      stuck,
    });
    const cluster = example("/api/v1/cluster");
    const [one, two, three] = cluster.nodes;
    if (!one || !two || !three) throw new Error("the example has three nodes");
    const nodes = [
      { ...one, machine_versions: [machine("vnode_1", 20), machine("vnode_2", 19)] },
      { ...two, machine_versions: [machine("vnode_1", 20), machine("vnode_2", 19, true)] },
      { ...three, machine_versions: null },
    ];
    expect(machinesOf({ ...cluster, nodes }).map(({ effective, copies }) => [effective, copies])).toEqual([
      [20, 2],
      [19, 1],
      [19, 1],
    ]);
    server.use(answers("/api/v1/cluster", { ...cluster, nodes }));
    open("/cluster?tab=machines");
    const machines = await table("State machines");
    for (const word of ["current", "behind", "stuck"]) expect(machines).toHaveTextContent(word);
  });

  test("the flags, with what can be done to each", async () => {
    const flags = example("/api/v1/flags");
    const [flag] = flags.flags;
    if (!flag) throw new Error("the example has a flag");
    const unmeasured = {
      ...flag,
      name: "next",
      state: "off" as const,
      unsupported_nodes: null,
      accept_floor: "0.30.0",
    };
    server.use(
      answers("/api/v1/flags", {
        ...flags,
        segments: null,
        flags: [flag, unmeasured, { ...flag, name: "fixed", pausable: false }],
      }),
    );
    open("/cluster?tab=compatibility");
    const list = await table("Feature flags");
    expect(within(list).getByRole("button", { name: "Pause" })).not.toHaveAttribute("aria-disabled");
    expect(within(within(list).getByRole("row", { name: /next/ })).getByRole("button")).toHaveTextContent("Enable");
    expect(within(within(list).getByRole("row", { name: /fixed/ })).queryByRole("button")).not.toBeInTheDocument();
    expect(screen.getAllByText("not measured")).toHaveLength(2);
    expect(screen.getByText("0.29.0")).toBeInTheDocument();
  });

  test("the ring and the lease", async () => {
    const cluster = example("/api/v1/cluster");
    if (!cluster.ring) throw new Error("the example has a ring");
    const pending = { vnode: "vnode_9", token: 5, nodes: [] };
    const ring = example("/api/v1/ring/vnodes");
    server.use(
      answers("/api/v1/cluster", { ...cluster, ring: { ...cluster.ring, pending } }),
      answers("/api/v1/ring/vnodes", {
        ...ring,
        vnodes: ring.vnodes.map((vnode, index) => ({ ...vnode, formed: index === 0 })),
      }),
    );
    open("/cluster?tab=ring");
    expect(await screen.findByText("vnode_9")).toBeInTheDocument();
    const vnodes = await table("Vnodes");
    expect(vnodes).toHaveTextContent("2,147,483,648");
    expect(within(vnodes).getByRole("columnheader", { name: /Formed on/ })).toBeInTheDocument();
    expect(vnodes).toHaveTextContent("not confirmed");
    expect(screen.getByRole("region", { name: "Lease" })).toHaveTextContent("malachi@node");
  });

  test("a cluster without a ring says so", async () => {
    server.use(
      answers("/api/v1/cluster", { ...example("/api/v1/cluster"), ring: null, lease: null }),
      answers("/api/v1/ring/vnodes", { ...example("/api/v1/ring/vnodes"), vnodes: [], ring: null }),
    );
    open("/cluster?tab=ring");
    expect(await screen.findByText("No vnodes")).toBeInTheDocument();
    expect(await screen.findAllByText(/without a ring/)).toHaveLength(3);
  });

  test("the open producer streams, and one of them", async () => {
    const { router } = open("/cluster?tab=producers");
    const producers = await table("Producers");
    await userEvent.click(within(producers).getByRole("link", { name: "malachi@node-1/7" }));
    const sheet = await screen.findByRole("dialog", { name: "malachi@node-1/7" });
    expect(sheet).toHaveTextContent("64 appends, 8.39 MB");
    await userEvent.click(within(sheet).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(router.state.location.search).toBe("?tab=producers"));
  });

  test("a stream that closed meanwhile, and one with nothing acknowledged", async () => {
    const { unmount } = open("/cluster?tab=producers&stream=x/1");
    expect(await screen.findByText("This stream is closed")).toBeInTheDocument();
    unmount();
    const page = example("/api/v1/producers");
    const streamsOf = page.streams.map((stream) => ({ ...stream, acked_sequence: null, label: null }));
    server.use(answers("/api/v1/producers", { ...page, streams: streamsOf }));
    open("/cluster?tab=producers&stream=malachi@node-1/7");
    expect(await screen.findByText("none yet")).toBeInTheDocument();
  });
});

describe("Signals", () => {
  test("what fires comes first, with what to do about it", async () => {
    server.use(answers("/api/v1/signals", mildestFirst()));
    open("/signals");
    const signals = await table("Signals");
    const rows = within(signals).getAllByRole("row");
    expect(rows[1]).toHaveTextContent("A range does not accept records");
    expect(rows[1]).toHaveTextContent("orders:1:3");
    // the blocked ranges of every topic, so the topic the signal names is not carried
    expect(within(rows[1] as HTMLElement).getByRole("link", { name: "Open the ranges" })).toHaveAttribute(
      "href",
      "/ranges?tab=blocked",
    );
    expect(screen.getByText(/Counters are judged over/)).toBeInTheDocument();
  });

  test("every action leads somewhere, or says what to do outside", async () => {
    const all = example("/api/v1/signals");
    const [signal] = all.signals;
    if (!signal) throw new Error("the example has signals");
    const actions = [
      "check_disk",
      "check_nodes",
      "finish_upgrade",
      "open_cluster",
      "open_consumers",
      "open_policies",
      "open_ranges",
      "open_blocked_ranges",
      "open_segments",
      "open_topics",
      "read_logs",
    ] as const;
    server.use(answers("/api/v1/signals", { ...all, signals: [{ ...signal, resources: [], actions: [...actions] }] }));
    open("/signals");
    const signals = await table("Signals");
    expect(
      within(signals)
        .getAllByRole("link")
        .map((link) => link.getAttribute("href")),
    ).toEqual([
      "/cluster",
      "/cluster?tab=compatibility",
      "/cluster",
      "/consumers",
      "/topics?tab=policies",
      "/ranges",
      "/ranges?tab=blocked",
      "/segments",
      "/topics",
    ]);
    expect(within(signals).getByText("Check the disk")).toBeInTheDocument();
  });

  test("the order, and the names", () => {
    const signal = (state: "firing" | "ok" | "not_measured", severity: "error" | "warning" | "info") =>
      ({ state, severity }) as Parameters<typeof byUrgency>[0];
    expect(byUrgency(signal("firing", "info"), signal("ok", "error"))).toBeLessThan(0);
    expect(byUrgency(signal("firing", "warning"), signal("firing", "error"))).toBeGreaterThan(0);
    expect(where({ node: "n1", release: "0.29.0", rollback_floor: "0.30.0" })).toBe("n1 0.29.0 < 0.30.0");
    expect(where({ machine: "metadata", member: "vnode_1", release: "0.30.0" })).toBe("metadata vnode_1 0.30.0");
  });
});

describe("Access", () => {
  test("the users and what each may do", async () => {
    open("/access");
    const users = await table("Users");
    expect(within(users).getByRole("row", { name: /billing/ })).toHaveTextContent("consume");
    await userEvent.click(screen.getByRole("tab", { name: "Grants" }));
    expect(within(await table("Grants")).getByRole("row", { name: /billing/ })).toHaveTextContent("orders");
    await userEvent.click(screen.getByRole("tab", { name: "Sessions" }));
    const sessions = await table("Sessions");
    expect(sessions).toHaveTextContent("192.0.2.10");
    expect(within(sessions).getByRole("columnheader", { name: /Opened by/ })).toBeInTheDocument();
    expect(within(sessions).getByRole("cell", { name: "terminal" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("tab", { name: "Lockouts" }));
    expect(await table("Lockouts")).toHaveTextContent("15 min");
  });

  test("a revocation or a lift is there to see, with what it takes", async () => {
    open("/access?tab=sessions");
    const sessions = await table("Sessions");
    for (const button of within(sessions).getAllByRole("button", { name: /Revoke/ })) {
      expect(button).not.toHaveAttribute("aria-disabled");
    }
  });

  test("a role that does not reach it is refused before anything is asked", async () => {
    const asked = vi.fn();
    server.use(answers("/api/v1/me", viewer), http.get("*/api/v1/users", asked));
    open("/access");
    expect(await screen.findByText(/Requires the admin role/)).toBeInTheDocument();
    expect(asked).not.toHaveBeenCalled();
  });

  test("an account with no role is told how to get one", async () => {
    server.use(answers("/api/v1/me", account({ role: null, capabilities: [] })));
    open("/topics");
    expect(await screen.findByText("This account cannot read the cluster")).toBeInTheDocument();
  });
});

describe("the lists", () => {
  const lists = [
    ["/topics", "Topics"],
    ["/topics?tab=policies", "Policies"],
    ["/ranges?topic=orders", "Range lineage"],
    ["/ranges?tab=blocked", "Blocked ranges"],
    ["/segments?topic=orders", "Segments"],
    ["/consumers", "Consumers"],
    ["/cluster", "Nodes"],
    ["/cluster?tab=machines", "State machines"],
    ["/cluster?tab=compatibility", "Feature flags"],
    ["/cluster?tab=ring", "Vnodes"],
    ["/cluster?tab=producers", "Producers"],
    ["/signals", "Signals"],
    ["/access", "Users"],
    ["/access?tab=grants", "Grants"],
    ["/access?tab=sessions", "Sessions"],
    ["/access?tab=lockouts", "Lockouts"],
  ] as const;

  test.each(lists)("%s sorts by every column that has values, and filters by text", async (address, name) => {
    open(address);
    const list = await table(name);
    const rows = within(list).getAllByRole("row").length;
    for (const header of within(list).queryAllByRole("columnheader")) {
      const sort = within(header).queryByRole("button");
      if (!sort) continue;
      await userEvent.click(sort);
      expect(header).toHaveAttribute("aria-sort", expect.stringMatching(/ascending|descending/));
      expect(within(list).getAllByRole("row")).toHaveLength(rows);
    }
    const filter = screen.queryByRole("searchbox") ?? screen.getByPlaceholderText("Filter");
    await userEvent.type(filter, "no row says this");
    expect(await screen.findByRole("button", { name: /Clear/ })).toBeInTheDocument();
    expect(screen.queryByRole("table", { name })).not.toBeInTheDocument();
  });
});
