import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { ending } from "../components/malachi/result-strip";
import type { Record as StoredRecord } from "../generated/api";
import { setPreference } from "../lib/preferences";
import { account, answers, eventText, example, open, refuses, server, streamOf, streams } from "../test/api";
import { fieldTime } from "./records";

const topics = example("/api/v1/topics").topics;
const detail = example("/api/v1/topics/{topic}/records/{cursor}");
const { topic: _topic, ...stored } = detail;
const record = (cursor: string, changes: Partial<StoredRecord> = {}): StoredRecord => ({
  ...stored,
  cursor,
  ...changes,
});
const figures = { matching: 2, scanned: 8433, consumed_bytes: 1_100_000, elapsed_ms: 2300, next: "n" };
const done = (reason: string, approximate = false) => ({
  event: "done",
  id: "end",
  data: { ...figures, reason, approximate },
});
const data = (...records: StoredRecord[]) => ({ event: "data", id: "a.1", data: { records } });

let asked: URL[];
const finds = (events: Parameters<typeof eventText>[0], stays = false) =>
  streams("/api/v1/records", (request) => {
    asked.push(new URL(request.url));
    return streamOf(eventText(events), request, !stays);
  });
const search = async () => userEvent.click(await screen.findByRole("button", { name: "Search" }));
const field = (name: string) => screen.findByRole("textbox", { name });

beforeEach(() => {
  asked = [];
  streams("/api/v1/stream", [{ event: "snapshot", id: "e.1", data: { system: {}, topics, available: true } }]);
});

afterEach(() => vi.restoreAllMocks());

describe("Records", () => {
  test("nothing is read until it is asked for, even from a link", async () => {
    finds([done("exhausted")]);
    open("/records?topic=orders&seek=at_cursor&cursor=AAAA&range=7&limit=50");
    expect(await screen.findByText("Search to see records")).toBeInTheDocument();
    expect(await field("Cursor")).toHaveValue("AAAA");
    expect(asked).toHaveLength(0);
    await search();
    await waitFor(() => expect(asked).toHaveLength(1));
    expect(asked[0]?.search).toBe("?topic=orders&seek=at_cursor&cursor=AAAA&range=7&limit=50");
  });

  test("what is asked goes to the node and to the address", async () => {
    finds([done("exhausted")]);
    const { router } = open("/records?topic=orders");
    await userEvent.click(await screen.findByRole("button", { name: "Earliest" }));
    await userEvent.selectOptions(screen.getByRole("combobox", { name: "Match" }), "Key prefix");
    await userEvent.type(await field("Key"), "b3Jk");
    await userEvent.selectOptions(screen.getByRole("combobox", { name: "Key written as" }), "Base64");
    await waitFor(() => expect(screen.getByRole("option", { name: "1" })).toBeInTheDocument());
    await userEvent.selectOptions(screen.getByRole("combobox", { name: "Range" }), "1");
    await userEvent.selectOptions(screen.getByRole("combobox", { name: "Limit" }), "500");
    await search();
    const query = "?topic=orders&seek=earliest&key_prefix=b3Jk&key_encoding=base64&range=1&limit=500";
    await waitFor(() => expect(asked[0]?.search).toBe(query));
    expect(router.state.location.search).toBe(query);
    expect(await screen.findByText("No record matches")).toBeInTheDocument();
  });

  test("the address fills the form again", async () => {
    open("/records?topic=orders&key_prefix=b3Jk&key_encoding=base64");
    expect(await field("Key")).toHaveValue("b3Jk");
    expect(screen.getByRole("combobox", { name: "Match" })).toHaveValue("key_prefix");
    expect(screen.getByRole("combobox", { name: "Key written as" })).toHaveValue("base64");
  });

  test("a time is taken in the reader's timezone and sent in UTC", async () => {
    finds([data(record("c1")), done("exhausted", true)]);
    open("/records?topic=orders&seek=timestamp&at=2026-12-28T12:00:05Z");
    expect(await screen.findByLabelText("From, in UTC")).toHaveValue("2026-12-28T12:00:05");
    await search();
    await waitFor(() => expect(asked[0]?.searchParams.get("at")).toBe("2026-12-28T12:00:05.000Z"));
    expect(await screen.findByText(/A search by time/)).toBeInTheDocument();
    act(() => setPreference("timezone", "browser"));
    expect(screen.getByLabelText("From, in local time")).toBeInTheDocument();
    act(() => setPreference("timezone", "utc"));
    expect(fieldTime("never", "utc")).toBe("");
    expect(fieldTime(null, "utc")).toBe("");
  });

  test("the rows, with a gap and a split where they are", async () => {
    const gap = { range: 0, from: "g1", to: "g2", dropped: 40, exact: true, reason: "expired" };
    finds([
      { event: "phase", id: "p.1", data: { ranges: [0], seeking: false } },
      data(record("c1"), record("c2", { key: null, value: null, too_large: true, timestamp: null })),
      { event: "gap", id: "a.2", data: gap },
      { event: "gap", id: "a.3", data: { ...gap, from: "g3", dropped: null, reason: "purged" } },
      { event: "gap", id: "a.4", data: { ...gap, from: "g4", exact: false, reason: "lost" } },
      { event: "gap", id: "a.5", data: { ...gap, from: "g5", reason: "ttl" } },
      { event: "gap", id: "a.6", data: { ...gap, from: "g6", reason: "other" } },
      { event: "seam", id: "a.7", data: { range: 0, opened: [1, 2] } },
      data(
        record("c3", {
          range: 2,
          key: { encoding: "utf8", data: "" },
          value: { encoding: "utf8", data: "" },
        }),
      ),
      done("exhausted"),
    ]);
    open("/records?topic=orders");
    await search();
    const rows = within(await screen.findByRole("table", { name: "Records" })).getAllByRole("row");
    expect(rows.map((row) => row.textContent)).toEqual([
      expect.stringContaining("Key"),
      expect.stringContaining("order-42"),
      expect.stringMatching(/no key.*ms.*too large to show/),
      expect.stringMatching(/range 0.*removed by retention.*40 records/),
      expect.stringMatching(/removed by a purge.*unknown/),
      expect.stringMatching(/declared lost.*at most 40/),
      expect.stringMatching(/past their time to live.*40 records/),
      expect.stringContaining("other"),
      "Range 0 ends here and goes on in 1, 2",
      expect.stringMatching(/empty.*empty/),
    ]);
    expect(screen.getByText("Reached the end")).toBeInTheDocument();
    expect(screen.getByText("8,433")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Continue" })).not.toBeInTheDocument();
    expect(screen.getByText(/more than one range/)).toBeInTheDocument();
  });

  test("stopping early is said, and is not the end", async () => {
    finds([{ event: "phase", id: "p.1", data: { ranges: [3], seeking: true } }], true);
    open("/records?topic=orders");
    await search();
    expect(await screen.findByText("finding the time in range 3")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Stop" }));
    expect(screen.getByText("Stopped by you")).toBeInTheDocument();
    expect(screen.getByText("Nothing found so far")).toBeInTheDocument();
    finds([done("limit")]);
    await userEvent.click(screen.getByRole("button", { name: "Continue" }));
    expect(await screen.findByRole("button", { name: "Next records" })).toBeInTheDocument();
    expect(ending({ status: "done", reason: "exhausted" }).text).toBe("scan.exhausted");
    for (const reason of ["scan_budget", "time_limit", "revoked", "node_unavailable", "lineage_changed"] as const) {
      expect(ending({ status: "done", reason })).toEqual({ text: `scan.${reason}`, state: "fenced" });
    }
  });

  test("leaving the topic or the screen ends the search", async () => {
    const stopped = vi.fn();
    streams("/api/v1/records", (request) => {
      request.signal.addEventListener("abort", stopped);
      return streamOf("", request);
    });
    open("/records?topic=orders");
    await search();
    await screen.findByText("Searching");
    await userEvent.selectOptions(screen.getByRole("combobox", { name: "Topic" }), "payments");
    expect(stopped).toHaveBeenCalledOnce();
    expect(await screen.findByText("Search to see records")).toBeInTheDocument();
  });

  test("a refusal, and an error part of the way", async () => {
    const refusal = { type: "errors.records.forbidden", status: 403 };
    streams("/api/v1/records", () => new Response(JSON.stringify(refusal), { status: 403 }));
    open("/records?topic=orders");
    await search();
    expect(await screen.findByText(/consume permission on this topic/)).toBeInTheDocument();
    finds([{ event: "error", id: "end", data: { type: "errors.records.read_failed", next: "n" } }]);
    await search();
    expect(await screen.findByText("The read from storage failed.")).toBeInTheDocument();
  });

  test("a value is shown as text whatever it says, in the form the reader picks", async () => {
    const html = '<img src=x onerror="alert(1)">';
    finds([data(record("c1", { value: { encoding: "utf8", data: html } }), record("c2")), done("exhausted")]);
    open("/records?topic=orders");
    await search();
    const [first, second] = await screen.findAllByRole("button", { name: "order-42" });
    if (!first || !second) throw new Error("two records were found");
    await userEvent.click(first);
    let sheet = await screen.findByRole("dialog", { name: "order-42" });
    expect(within(sheet).getByRole("region", { name: "Value content" })).toHaveTextContent(html);
    expect(document.querySelector("img[src=x]")).toBeNull();
    expect(within(sheet).getByRole("link", { name: "Open its page" })).toHaveAttribute("href", "/records/orders/c1");
    expect(within(sheet).getByRole("link", { name: "Download the value" })).toHaveAttribute(
      "href",
      "/api/v1/topics/orders/records/c1/value",
    );
    await userEvent.click(within(sheet).getByRole("button", { name: "Close" }));
    await userEvent.click(second);
    sheet = await screen.findByRole("dialog", { name: "order-42" });
    const value = within(sheet).getByRole("region", { name: "Value content" });
    expect(value).toHaveTextContent('"id": 9007199254740993');
    const forms = within(sheet).getByRole("group", { name: "Show Value as" });
    await userEvent.click(within(forms).getByRole("button", { name: "Text" }));
    expect(value).toHaveTextContent('{"id":9007199254740993,"ok":true}');
    await userEvent.click(within(forms).getByRole("button", { name: "Hex" }));
    expect(value).toHaveTextContent("00000000 7b 22 69 64");
    expect(within(sheet).getByRole("table", { name: "Headers" })).toHaveTextContent("0xff");
  });

  test("the sheet of a record with no key, and of one with an empty key", async () => {
    finds([
      data(record("c1", { key: null, headers: [] }), record("c2", { key: { encoding: "utf8", data: "" } })),
      done("exhausted"),
    ]);
    open("/records?topic=orders");
    await search();
    await userEvent.click(await screen.findByRole("button", { name: "no key" }));
    const sheet = await screen.findByRole("dialog", { name: "no key" });
    expect(within(sheet).queryByRole("table", { name: "Headers" })).not.toBeInTheDocument();
    await userEvent.click(within(sheet).getByRole("button", { name: "Close" }));
    await userEvent.click(await screen.findByRole("button", { name: "empty" }));
    expect(await screen.findByRole("dialog", { name: "empty" })).toBeInTheDocument();
  });

  test("a record opens from anywhere on its row, but not from the button that copies its cursor", async () => {
    const user = userEvent.setup();
    finds([data(record("c1")), done("exhausted")]);
    open("/records?topic=orders");
    await search();
    const [, row] = within(await screen.findByRole("table", { name: "Records" })).getAllByRole("row");
    if (!row) throw new Error("a record was found");
    await user.click(within(row).getByRole("button", { name: "Copy cursor c1" }));
    expect(await navigator.clipboard.readText()).toBe("c1");
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();

    vi.spyOn(navigator.clipboard, "writeText").mockRejectedValue(new Error("denied"));
    await user.click(await within(row).findByRole("button", { name: /Copy cursor c1|Copied/ }));
    const refused = await screen.findByRole("dialog", { name: "Copy cursor c1" });
    await user.click(within(refused).getByRole("heading"));
    expect(screen.queryByRole("dialog", { name: "order-42" })).not.toBeInTheDocument();
    await user.click(within(refused).getAllByRole("button", { name: "Close" })[0] as HTMLElement);

    await user.click(within(row).getByText(/9007199254740993/));
    expect(await screen.findByRole("dialog", { name: "order-42" })).toBeInTheDocument();
  });

  test("a role that reads no records is refused before anything is asked", async () => {
    server.use(answers("/api/v1/me", account({ role: "viewer", capabilities: ["read_cluster"] })));
    open("/records/orders/c1");
    expect(await screen.findByText(/Requires the editor role/)).toBeInTheDocument();
  });
});

describe("the page of one record", () => {
  test("a value too large to show is there to download", async () => {
    server.use(
      answers("/api/v1/topics/{topic}/records/{cursor}", { ...detail, value: null, too_large: true, size: 120_000 }),
    );
    open("/records/orders/AAAA");
    expect(await screen.findByText(/At 120 KB the value is too large/)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Download the value" })).toHaveAttribute(
      "href",
      "/api/v1/topics/orders/records/AAAA/value",
    );
  });

  test("bytes too many to list are cut, and it is said", async () => {
    server.use(
      answers("/api/v1/topics/{topic}/records/{cursor}", {
        ...detail,
        value: { encoding: "base64", data: btoa("\xff".repeat(5000)) },
      }),
    );
    open("/records/orders/AAAA");
    expect(await screen.findByText(/The first 4.1 KB of 5 KB/)).toBeInTheDocument();
  });

  test("the key, the value and a header are copied whole, in the form shown", async () => {
    const user = userEvent.setup();
    const bytes = Uint8Array.from({ length: 5000 }, (_, index) => index % 256);
    const long = "h".repeat(400);
    server.use(
      answers("/api/v1/topics/{topic}/records/{cursor}", {
        ...detail,
        key: { encoding: "utf8", data: '{"id":9007199254740993,"rate":1.10}' },
        value: { encoding: "base64", data: btoa(String.fromCharCode(...bytes)) },
        headers: [
          { name: { encoding: "utf8", data: "long" }, value: { encoding: "utf8", data: long } },
          { name: { encoding: "utf8", data: "bytes" }, value: { encoding: "base64", data: btoa("\xff\x00") } },
          {
            name: { encoding: "utf8", data: "many" },
            value: { encoding: "base64", data: btoa("\xfe".repeat(60)) },
          },
        ],
      }),
    );
    open("/records/orders/AAAA");
    const copied = async (name: string) => {
      await user.click(await screen.findByRole("button", { name }));
      return navigator.clipboard.readText();
    };
    expect(await copied("Copy the key")).toBe('{\n  "id": 9007199254740993,\n  "rate": 1.10\n}');
    const forms = within(screen.getByRole("group", { name: "Show Key as" }));
    await user.click(forms.getByRole("button", { name: "Text" }));
    await screen.findByRole("button", { name: "Copy the key" });
    expect(await copied("Copy the key")).toBe('{"id":9007199254740993,"rate":1.10}');

    const dump = (await copied("Copy the value")).split("\n");
    expect(dump).toHaveLength(Math.ceil(5000 / 16));
    expect(dump.at(-1)).toMatch(/^00001380 {2}80 81 82 83 84 85 86 87 /);
    expect(await copied("Copy the header long")).toBe(long);
    expect(await copied("Copy the header bytes")).toBe("0xff00");
    expect(await copied("Copy the header many")).toBe(`0x${"fe".repeat(60)}`);
  });

  test("what is not there has no button to copy it", async () => {
    server.use(
      answers("/api/v1/topics/{topic}/records/{cursor}", {
        ...detail,
        key: { encoding: "utf8", data: "" },
        value: null,
        too_large: true,
        headers: [],
      }),
    );
    open("/records/orders/AAAA");
    await screen.findByRole("link", { name: "Download the value" });
    expect(screen.queryByRole("button", { name: /^Copy the (key|value|header)/ })).not.toBeInTheDocument();
  });

  test("a record that is gone says why", async () => {
    server.use(refuses("/api/v1/topics/{topic}/records/{cursor}", "errors.records.gone", 410, { reason: "expired" }));
    open("/records/orders/AAAA");
    expect(await screen.findByText("That record can no longer be read (expired).")).toBeInTheDocument();
    expect(screen.queryByRole("link", { name: "Download the value" })).not.toBeInTheDocument();
  });
});
