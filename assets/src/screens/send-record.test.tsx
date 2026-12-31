import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { typedBytes } from "../lib/payload";
import { dropAll } from "../lib/pending";
import { account, answers, open, server, streams } from "../test/api";
import { auditId, planOf } from "../test/plans";
import { draftRecord, lookFor } from "./send-record";

const path = "/api/v1/topics/{topic}/records/send";
const url = "*/api/v1/topics/orders/records/send";
const json = (body: unknown, status = 200) =>
  new HttpResponse(JSON.stringify(body), {
    status,
    headers: { "content-type": status === 200 ? "application/json" : "application/problem+json" },
  });
const sent = {
  mutation: "topics.records.send",
  target: { topic: "orders" },
  result: { topic: "orders", range: 3, offset: 7, cursor: "c02~x", timestamp_ms: 1 },
  audit_id: auditId,
};

beforeEach(() => streams("/api/v1/stream", []));
afterEach(() => dropAll("left"));

function node(applied: () => Response = () => json(sent), dry: () => Response = () => json(planOf(path))) {
  const dryRuns: unknown[] = [];
  const applies: unknown[] = [];
  server.use(
    http.post(`${url}/dry_run`, async ({ request }) => {
      dryRuns.push(await request.json());
      return dry();
    }),
    http.post(url, async ({ request }) => {
      applies.push(await request.json());
      return applied();
    }),
  );
  return { dryRuns, applies };
}

async function openForm() {
  const user = userEvent.setup();
  const { router } = open("/topics/orders");
  const sheet = await screen.findByRole("dialog", { name: "orders" });
  await user.click(within(sheet).getByRole("button", { name: "Send a record" }));
  const dialog = await screen.findByRole("dialog", { name: "Send a record to orders" });
  return { user, router, dialog, form: within(dialog) };
}

const utf8 = (data: string) => ({ encoding: "utf8", data });

describe("sending a record", () => {
  test("shows where it goes, stores it at once, and leads to it", async () => {
    const { dryRuns, applies } = node();
    const { user, router, form } = await openForm();
    await user.type(form.getByRole("textbox", { name: "Key" }), "order-1");
    await user.type(form.getByRole("textbox", { name: "Value" }), "one{enter}two");
    await user.click(form.getByRole("button", { name: "Add a header" }));
    expect(form.getByRole("button", { name: "Preview" })).toBeDisabled();
    await user.type(form.getByRole("textbox", { name: "Name of header 1" }), "trace");
    await user.type(form.getByRole("textbox", { name: "Value of header 1" }), "t1");
    await user.click(form.getByRole("button", { name: "Preview" }));

    const facts = await form.findByRole("region", { name: "What will be stored" });
    expect(facts).toHaveTextContent("Goes torange 3");
    expect(facts).toHaveTextContent("Key7 B");
    expect(facts).toHaveTextContent("Headers1, 13 B");
    expect(facts).toHaveTextContent("Expiresno time to live");
    expect(form.getByText("Stored as soon as you send. It cannot be undone.")).toBeInTheDocument();
    expect(form.queryByText(/Nothing changes/)).not.toBeInTheDocument();
    expect(applies).toHaveLength(0);

    await user.click(form.getByRole("button", { name: "Send" }));
    expect(await screen.findByText("Record sent to orders")).toBeInTheDocument();
    expect(screen.getByText("Range 3, cursor c02~x")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Undo" })).not.toBeInTheDocument();
    const record = {
      key: utf8("order-1"),
      value: utf8("one\ntwo"),
      headers: [{ name: utf8("trace"), value: utf8("t1") }],
    };
    expect(dryRuns).toEqual([record]);
    expect(applies).toEqual([{ ...record, expected: { topic: { root: 0 } } }]);

    await user.click(screen.getByRole("button", { name: "Open the record" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/records/orders/c02~x"));
  });

  test("a preview is of one record: what is typed after it asks for another", async () => {
    const { applies } = node();
    const { user, form } = await openForm();
    await user.click(form.getByRole("button", { name: "Preview" }));
    await form.findByRole("button", { name: "Send" });
    await user.type(form.getByRole("textbox", { name: "Value" }), "x");
    expect(form.queryByRole("button", { name: "Send" })).not.toBeInTheDocument();
    expect(form.getByRole("button", { name: "Preview" })).toBeEnabled();
    expect(applies).toHaveLength(0);
  });

  test("no key is a choice, and an empty one is said to be a key", async () => {
    const { dryRuns } = node();
    const { user, form } = await openForm();
    expect(form.getByText(/An empty key is still a key/)).toBeInTheDocument();
    await user.click(form.getByRole("checkbox", { name: "No key" }));
    expect(form.getByRole("textbox", { name: "Key" })).toBeDisabled();
    expect(form.queryByText(/An empty key/)).not.toBeInTheDocument();
    await user.click(form.getByRole("button", { name: "Preview" }));
    await form.findByRole("button", { name: "Send" });
    expect(dryRuns).toEqual([{ key: null, value: utf8(""), headers: [] }]);
  });

  test("what is not text goes as Base64, and what is not Base64 does not go", async () => {
    const { dryRuns } = node();
    const { user, form } = await openForm();
    const as = (part: string) => within(form.getByRole("group", { name: `${part}, written as` }));
    await user.click(as("Key").getByRole("button", { name: "Base64" }));
    await user.click(as("Value").getByRole("button", { name: "Base64" }));
    await user.type(form.getByRole("textbox", { name: "Key" }), "/w=");
    await user.type(form.getByRole("textbox", { name: "Value" }), "AAE");
    expect(form.getAllByText("This is not Base64.")).toHaveLength(2);
    expect(form.getByRole("button", { name: "Preview" })).toBeDisabled();
    await user.type(form.getByRole("textbox", { name: "Key" }), "=");
    await user.type(form.getByRole("textbox", { name: "Value" }), "=");
    await user.click(form.getByRole("button", { name: "Add a header" }));
    await user.click(form.getByRole("button", { name: "Add a header" }));
    await user.click(as("Headers").getByRole("button", { name: "Base64" }));
    await user.type(form.getByRole("textbox", { name: "Name of header 2" }), "h");
    await user.type(form.getByRole("textbox", { name: "Value of header 2" }), "A");
    expect(form.getByText("This is not Base64.")).toBeInTheDocument();
    await user.type(form.getByRole("textbox", { name: "Value of header 2" }), "A==");
    await user.click(form.getByRole("button", { name: "Remove header 1" }));
    await user.click(form.getByRole("button", { name: "Preview" }));
    await form.findByRole("button", { name: "Send" });
    const base64 = (data: string) => ({ encoding: "base64", data });
    expect(dryRuns).toEqual([
      { key: base64("/w=="), value: base64("AAE="), headers: [{ name: utf8("h"), value: base64("AA==") }] },
    ]);
  });

  test("an outcome nobody knows leads to Records, and nothing there sends again", async () => {
    const problem = { type: "errors.records.send_unknown", status: 503, reason: "outcome_unknown", cause: "timeout" };
    const { applies } = node(() => json(problem, 503));
    const { user, router, form } = await openForm();
    await user.type(form.getByRole("textbox", { name: "Key" }), "k 1");
    await user.click(form.getByRole("button", { name: "Preview" }));
    await user.click(await form.findByRole("button", { name: "Send" }));
    expect(await form.findByText("The record may have been stored")).toBeInTheDocument();
    expect(form.getByText(/a second send could store it twice/)).toBeInTheDocument();
    for (const name of ["Send", "Preview", "Preview again", "Reload"])
      expect(form.queryByRole("button", { name })).not.toBeInTheDocument();
    expect(form.queryByRole("textbox")).not.toBeInTheDocument();
    await user.click(form.getByRole("link", { name: "Look in Records" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/records"));
    expect(router.state.location.search).toBe("?topic=orders&key=k+1");
    expect(applies).toHaveLength(1);
  });

  test("a proxy that gave up on the node leaves the outcome unknown, and one that refused does not", async () => {
    node(() => new HttpResponse("<h1>Gateway timeout</h1>", { status: 504 }));
    const { user, form } = await openForm();
    await user.click(form.getByRole("button", { name: "Preview" }));
    await user.click(await form.findByRole("button", { name: "Send" }));
    expect(await form.findByText("The record may have been stored")).toBeInTheDocument();
    await user.click(form.getAllByRole("button", { name: "Close" })[0] as HTMLElement);

    node(() => new HttpResponse("too large", { status: 413 }));
    await user.click(screen.getByRole("button", { name: "Send a record" }));
    const again = within(await screen.findByRole("dialog", { name: "Send a record to orders" }));
    await user.click(again.getByRole("button", { name: "Preview" }));
    await user.click(await again.findByRole("button", { name: "Send" }));
    expect(await again.findByText("Refused: nothing was applied")).toBeInTheDocument();
  });

  test("the notice of an unknown outcome leads there too, once the dialog is gone", async () => {
    let answer = () => {};
    const held = new Promise<void>((resolve) => {
      answer = resolve;
    });
    node();
    server.use(
      http.post(url, async () => {
        await held;
        return HttpResponse.error();
      }),
    );
    const { user, router, form } = await openForm();
    await user.click(form.getByRole("button", { name: "Preview" }));
    await user.click(await form.findByRole("button", { name: "Send" }));
    expect(await form.findByRole("button", { name: "Sending" })).toBeDisabled();
    await user.click(form.getByRole("button", { name: "Cancel" }));
    answer();
    expect((await screen.findAllByText("Send a record to orders: outcome unknown")).length).toBeGreaterThan(0);
    // an urgent notice is read out by a copy of it, so its buttons are hidden until the reader goes to the notices
    await user.click(screen.getByRole("button", { name: "Look in Records", hidden: true }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/records"));
  });

  test("a refusal says why, in place", async () => {
    node(undefined, () => json({ type: "errors.records.produce_forbidden", status: 403 }, 403));
    const { user, form } = await openForm();
    await user.click(form.getByRole("button", { name: "Preview" }));
    expect(await form.findByRole("alert")).toHaveTextContent(/produce/);
    expect(form.queryByRole("button", { name: "Send" })).not.toBeInTheDocument();
  });

  test("a viewer is told the role it takes, and an API token is offered nothing", async () => {
    server.use(answers("/api/v1/me", account({ role: "viewer" })));
    const first = open("/topics/orders");
    const button = await screen.findByRole("button", { name: "Send a record" });
    expect(button).toHaveAccessibleDescription("Requires the editor role");
    first.unmount();
    server.use(answers("/api/v1/me", account({ read_only: true })));
    open("/topics/orders");
    await screen.findByRole("dialog", { name: "orders" });
    expect(screen.queryByRole("button", { name: "Send a record" })).not.toBeInTheDocument();
  });

  test("a time to live is said as how long is left", async () => {
    const plan = planOf(path);
    node(undefined, () =>
      json({ ...plan, plan: { ...plan.plan, record: { ...plan.plan.record, key_bytes: null, ttl_ms: 604_800_000 } } }),
    );
    const { user, form } = await openForm();
    await user.click(form.getByRole("button", { name: "Preview" }));
    const facts = await form.findByRole("region", { name: "What will be stored" });
    expect(facts).toHaveTextContent("Expiresin 7 d");
    expect(facts).toHaveTextContent("Keyno key");
  });
});

describe("the parts of a sent record", () => {
  test("Base64 is taken over several lines, and refused when it is none", () => {
    expect(typedBytes("base64", "AA\nE= ")).toEqual({ encoding: "base64", data: "AAE=" });
    for (const text of ["A", "AA=", "====", "A-_=", "AAE=AAE="]) expect(typedBytes("base64", text)).toBeUndefined();
  });

  test("a header with no name is not a header yet", () => {
    const typed = { text: "", encoding: "utf8" as const };
    const draft = { key: typed, noKey: false, value: typed, headersAs: "utf8" as const };
    expect(draftRecord({ ...draft, headers: [{ id: 1, name: "", value: "x" }] })).toBeUndefined();
    expect(draftRecord({ ...draft, headers: [{ id: 1, name: "n", value: "" }] })?.headers).toHaveLength(1);
  });

  test("it is looked for by its key, when it has one an address can hold", () => {
    expect(lookFor("o", { encoding: "base64", data: "/w==" })).toBe(
      "/records?topic=o&key=%2Fw%3D%3D&key_encoding=base64",
    );
    for (const key of [
      null,
      undefined,
      { encoding: "utf8" as const, data: "" },
      { encoding: "utf8" as const, data: "k".repeat(1025) },
    ])
      expect(lookFor("o", key)).toBe("/records?topic=o");
  });
});
