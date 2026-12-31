import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { samplesTurnMs } from "../../../lib/mutation-flow";
import { dropAll } from "../../../lib/pending";
import { actorName } from "../../../screens/audit-tab";
import { answers, example, open, server, streams } from "../../../test/api";
import { auditId, planOf } from "../../../test/plans";

const json = (body: unknown, status = 200) =>
  new HttpResponse(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

beforeEach(() => streams("/api/v1/stream", []));
afterEach(() => {
  dropAll("left");
  vi.useRealTimers();
});

const pauseDry = planOf("/api/v1/flags/{flag}/pause");
const session = example("/api/v1/sessions").sessions[0]?.session ?? "";

/** Answers the dry run and the apply of `path`, recording what each was sent. */
function mutation(path: string, dry: unknown, applied: () => Response = () => json({ result: {}, audit_id: auditId })) {
  const dryRuns: string[] = [];
  const applies: string[] = [];
  server.use(
    http.post(`*${path}/dry_run`, async ({ request }) => {
      dryRuns.push(await request.text());
      return json(dry);
    }),
    http.post(`*${path}`, async ({ request }) => {
      applies.push(await request.text());
      return applied();
    }),
  );
  return { dryRuns, applies };
}

async function openPause(user = userEvent.setup()) {
  open("/cluster?tab=compatibility");
  const list = await screen.findByRole("table", { name: "Feature flags" });
  await user.click(within(list).getByRole("button", { name: "Pause" }));
  return { user, dialog: await screen.findByRole("dialog", { name: "Pause batch_segments" }) };
}

describe("a change, from preview to apply", () => {
  test("nothing is asked of the node before Preview", async () => {
    const { dryRuns } = mutation("/api/v1/flags/batch_segments/pause", pauseDry);
    const { dialog } = await openPause();
    expect(within(dialog).getByRole("button", { name: "Preview" })).toBeEnabled();
    expect(within(dialog).queryByRole("button", { name: "Apply" })).not.toBeInTheDocument();
    expect(dryRuns).toHaveLength(0);
  });

  test("the preview shows the plan, and Undo inside the window sends nothing", async () => {
    const { dryRuns, applies } = mutation("/api/v1/flags/batch_segments/pause", pauseDry);
    const { user, dialog } = await openPause();
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    expect(await within(dialog).findByText("New segments are written in the old format.")).toBeInTheDocument();
    expect(within(dialog).getByText(/Applied 5 seconds after you confirm/)).toBeInTheDocument();
    expect(dryRuns).toEqual(["{}"]);

    await user.click(within(dialog).getByRole("button", { name: "Apply" }));
    expect(await screen.findByText("Pause batch_segments: applying in a few seconds")).toBeInTheDocument();
    expect(screen.queryByRole("dialog", { name: "Pause batch_segments" })).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(await screen.findByText("Pause batch_segments: undone, nothing was applied")).toBeInTheDocument();
    expect(applies).toHaveLength(0);
  });

  test("once the window ends it is sent with the preview's expected, and its audit id is offered", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const { applies } = mutation("/api/v1/flags/batch_segments/pause", pauseDry);
    const { user, dialog } = await openPause(userEvent.setup({ advanceTimers: vi.advanceTimersByTime }));
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await user.click(await within(dialog).findByRole("button", { name: "Apply" }));
    await screen.findByText("Pause batch_segments: applying in a few seconds");
    vi.advanceTimersByTime(5_000);
    expect(await screen.findByText("Pause batch_segments: applied")).toBeInTheDocument();
    expect(applies).toEqual(['{"expected":{"state":"on"}}']);
    expect(screen.getByText(`Audit id ${auditId}`)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Copy audit id" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Open in Audit" })).toBeInTheDocument();
  });

  test("what it changed is read again once the node's samples of before it are gone", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    mutation("/api/v1/flags/batch_segments/pause", pauseDry);
    const { user, dialog } = await openPause(userEvent.setup({ advanceTimers: vi.advanceTimersByTime }));
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await user.click(await within(dialog).findByRole("button", { name: "Apply" }));
    await screen.findByText("Pause batch_segments: applying in a few seconds");
    let reads = 0;
    server.events.on("request:start", ({ request }) => {
      if (new URL(request.url).pathname === "/api/v1/flags") reads += 1;
    });
    vi.advanceTimersByTime(5_000);
    await screen.findByText("Pause batch_segments: applied");
    await waitFor(() => expect(reads).toBe(1));
    vi.advanceTimersByTime(samplesTurnMs);
    await waitFor(() => expect(reads).toBe(2));
    server.events.removeAllListeners();
  });

  test("once the window ends the notice no longer offers an undo while the change is sent", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const { applies } = mutation("/api/v1/flags/batch_segments/pause", pauseDry);
    const { user, dialog } = await openPause(userEvent.setup({ advanceTimers: vi.advanceTimersByTime }));
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await user.click(await within(dialog).findByRole("button", { name: "Apply" }));
    await screen.findByText("Pause batch_segments: applying in a few seconds");
    let answer: (() => void) | undefined;
    server.use(
      http.get("*/api/v1/me", async () => {
        await new Promise<void>((resolve) => {
          answer = resolve;
        });
        return json(example("/api/v1/me"));
      }),
    );
    vi.advanceTimersByTime(5_000);
    expect(await screen.findByText("Pause batch_segments: sending")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Undo" })).not.toBeInTheDocument();
    await waitFor(() => expect(answer).toBeDefined());
    answer?.();
    expect(await screen.findByText("Pause batch_segments: applied")).toBeInTheDocument();
    expect(applies).toHaveLength(1);
  });

  test("a deferred change is not sent once another account has signed in", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const { applies } = mutation("/api/v1/flags/batch_segments/pause", pauseDry);
    const { user, dialog } = await openPause(userEvent.setup({ advanceTimers: vi.advanceTimersByTime }));
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await user.click(await within(dialog).findByRole("button", { name: "Apply" }));
    await screen.findByText("Pause batch_segments: applying in a few seconds");
    server.use(answers("/api/v1/me", { ...example("/api/v1/me"), username: "someone-else" }));
    vi.advanceTimersByTime(5_000);
    expect(await screen.findByText("Pause batch_segments: not applied, another account signed in")).toBeInTheDocument();
    expect(applies).toHaveLength(0);
  });

  test("a revoke is applied at once, with no window", async () => {
    const { applies } = mutation(`/api/v1/sessions/${session}/revoke`, planOf("/api/v1/sessions/{session}/revoke"));
    const user = userEvent.setup();
    open("/access?tab=sessions");
    const list = await screen.findByRole("table", { name: "Sessions" });
    await user.click(within(list).getAllByRole("button", { name: "Revoke" })[0] as HTMLElement);
    const dialog = await screen.findByRole("dialog", { name: "Revoke the session of ana" });
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    expect(await within(dialog).findByText("Closes 1 connection")).toBeInTheDocument();
    expect(within(dialog).getByText("Applied as soon as you confirm.")).toBeInTheDocument();
    await user.click(within(dialog).getByRole("button", { name: "Apply" }));
    expect(await screen.findByText("Revoke the session of ana: applied")).toBeInTheDocument();
    expect(applies).toHaveLength(1);
  });

  test("a topic is deleted only once its name is typed exactly, in a dialog a click outside does not close", async () => {
    const { applies } = mutation("/api/v1/topics/orders/delete", planOf("/api/v1/topics/{topic}/delete"));
    const user = userEvent.setup();
    open("/topics/orders");
    const sheet = await screen.findByRole("dialog", { name: "orders" });
    await user.click(within(sheet).getByRole("button", { name: "Delete the topic" }));
    const dialog = await screen.findByRole("alertdialog", { name: "Delete the topic orders" });
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    expect(await within(dialog).findByText("Discards 8,433 records")).toBeInTheDocument();
    expect(within(dialog).getByText("This cannot be undone.")).toBeInTheDocument();
    const apply = within(dialog).getByRole("button", { name: "Apply" });
    expect(apply).toBeDisabled();
    const name = within(dialog).getByLabelText("Type orders to confirm");
    await user.type(name, "Orders");
    expect(apply).toBeDisabled();
    await user.clear(name);
    await user.type(name, "orders");
    expect(apply).toBeEnabled();
    await user.click(apply);
    expect(await screen.findByText("Delete the topic orders: applied")).toBeInTheDocument();
    expect(applies).toHaveLength(1);
  });

  test("a state that moved is named, nothing is applied, and Preview again asks anew", async () => {
    const { dryRuns } = mutation(
      `/api/v1/sessions/${session}/revoke`,
      planOf("/api/v1/sessions/{session}/revoke"),
      () =>
        json(
          {
            type: "errors.mutations.state_changed",
            status: 409,
            audit_id: auditId,
            changes: [{ path: ["session", "node"], expected: "a@host", actual: "b@host" }],
          },
          409,
        ),
    );
    const user = userEvent.setup();
    open("/access?tab=sessions");
    const list = await screen.findByRole("table", { name: "Sessions" });
    await user.click(within(list).getAllByRole("button", { name: "Revoke" })[0] as HTMLElement);
    const dialog = await screen.findByRole("dialog", { name: "Revoke the session of ana" });
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await user.click(await within(dialog).findByRole("button", { name: "Apply" }));
    expect(
      await within(dialog).findByText("The state changed since the preview: nothing was applied"),
    ).toBeInTheDocument();
    expect(within(dialog).getByText("The session's node")).toBeInTheDocument();
    expect(within(dialog).getByText(/was "a@host", now "b@host"/)).toBeInTheDocument();
    await user.click(within(dialog).getByRole("button", { name: "Preview again" }));
    await waitFor(() => expect(dryRuns).toHaveLength(2));
  });

  test("a change that came back is said to have moved and come back", async () => {
    mutation("/api/v1/flags/batch_segments/pause", pauseDry);
    server.use(
      http.post("*/api/v1/flags/batch_segments/pause/dry_run", () =>
        json({ type: "errors.mutations.state_changed", status: 409, reason: "changed_and_restored" }, 409),
      ),
    );
    const { user, dialog } = await openPause();
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    expect(await within(dialog).findByText(/changed and changed back since the preview/)).toBeInTheDocument();
  });

  test("an apply that may have gone through says to look again, and offers no retry", async () => {
    const user = userEvent.setup();
    mutation(`/api/v1/sessions/${session}/revoke`, planOf("/api/v1/sessions/{session}/revoke"), () =>
      json(
        {
          type: "errors.cluster.control_plane_unavailable",
          status: 503,
          reason: "outcome_unknown",
          audit_id: auditId,
        },
        503,
      ),
    );
    open("/access?tab=sessions");
    const list = await screen.findByRole("table", { name: "Sessions" });
    await user.click(within(list).getAllByRole("button", { name: "Revoke" })[0] as HTMLElement);
    const dialog = await screen.findByRole("dialog", { name: "Revoke the session of ana" });
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await user.click(await within(dialog).findByRole("button", { name: "Apply" }));
    expect(await within(dialog).findByText("The change may have been applied")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Reload" })).toBeInTheDocument();
    expect(within(dialog).queryByRole("button", { name: "Preview again" })).not.toBeInTheDocument();
    expect(within(dialog).queryByRole("button", { name: "Apply" })).not.toBeInTheDocument();
    expect((await screen.findAllByText("Revoke the session of ana: outcome unknown")).length).toBeGreaterThan(0);
  });

  test("an apply whose answer never came may have gone through, and says nothing more than that", async () => {
    mutation(`/api/v1/sessions/${session}/revoke`, planOf("/api/v1/sessions/{session}/revoke"), () =>
      HttpResponse.error(),
    );
    const user = userEvent.setup();
    open("/access?tab=sessions");
    const list = await screen.findByRole("table", { name: "Sessions" });
    await user.click(within(list).getAllByRole("button", { name: "Revoke" })[0] as HTMLElement);
    const dialog = await screen.findByRole("dialog", { name: "Revoke the session of ana" });
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await user.click(await within(dialog).findByRole("button", { name: "Apply" }));
    expect(await within(dialog).findByText("The change may have been applied")).toBeInTheDocument();
    await user.click(within(dialog).getByRole("button", { name: "Reload" }));
    await user.click(within(dialog).getAllByRole("button", { name: "Close" }).at(-1) as HTMLElement);
    await waitFor(() =>
      expect(screen.queryByRole("dialog", { name: "Revoke the session of ana" })).not.toBeInTheDocument(),
    );
  });

  test("a refused preview says why, with no audit id to offer when there is none", async () => {
    server.use(
      http.post("*/api/v1/flags/batch_segments/pause/dry_run", () =>
        json({ type: "errors.flags.not_pausable", status: 409 }, 409),
      ),
    );
    const { user, dialog } = await openPause();
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    expect(await within(dialog).findByText("Refused: nothing was applied")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Preview again" })).toBeInTheDocument();
  });

  test("editing the form after a preview asks for a new one", async () => {
    const { dryRuns } = mutation("/api/v1/policies/short/define", planOf("/api/v1/policies/{policy}/define"));
    const user = userEvent.setup();
    open("/topics?tab=policies");
    await screen.findByRole("table", { name: "Policies" });
    await user.click(screen.getByRole("button", { name: "Define a policy" }));
    const dialog = await screen.findByRole("dialog", { name: "Define a policy" });
    const preview = within(dialog).getByRole("button", { name: "Preview" });
    expect(preview).toBeDisabled();
    await user.type(within(dialog).getByLabelText("Policy name"), "short");
    const mode = within(dialog).getByRole("combobox", { name: "retention.max_age_ms" });
    await user.selectOptions(mode, "set");
    await user.type(within(dialog).getByRole("textbox", { name: "retention.max_age_ms" }), "3600000");
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    expect(await within(dialog).findByRole("button", { name: "Apply" })).toBeInTheDocument();
    expect(dryRuns).toEqual(['{"fields":{"retention.max_age_ms":3600000}}']);
    await user.type(within(dialog).getByRole("textbox", { name: "retention.max_age_ms" }), "0");
    expect(within(dialog).queryByRole("button", { name: "Apply" })).not.toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Preview" })).toBeEnabled();
  });

  test("a value a field does not accept keeps Preview off", async () => {
    const user = userEvent.setup();
    open("/topics?tab=policies");
    await screen.findByRole("table", { name: "Policies" });
    await user.click(screen.getByRole("button", { name: "Define a policy" }));
    const dialog = await screen.findByRole("dialog", { name: "Define a policy" });
    await user.type(within(dialog).getByLabelText("Policy name"), "short");
    await user.selectOptions(within(dialog).getByRole("combobox", { name: "retention.max_age_ms" }), "set");
    await user.type(within(dialog).getByRole("textbox", { name: "retention.max_age_ms" }), "-5");
    expect(within(dialog).getByRole("button", { name: "Preview" })).toBeDisabled();
    await user.selectOptions(within(dialog).getByRole("combobox", { name: "retention.max_age_ms" }), "off");
    expect(within(dialog).getByRole("button", { name: "Preview" })).toBeEnabled();
  });
});

describe("Access > Audit", () => {
  test("lists every preview and apply, and opens one with its outcomes", async () => {
    const user = userEvent.setup();
    open("/access?tab=audit");
    const list = await screen.findByRole("table", { name: "Audit" });
    const row = within(list).getByRole("row", { name: /policies\.define/ });
    expect(row).toHaveTextContent("Failed");
    await user.click(within(row).getByText("policies.define"));
    const sheet = await screen.findByRole("dialog", { name: "Xr3v0q2Lm9TgB7cYwP1aZk" });
    expect(await within(sheet).findByText("Answer the client got")).toBeInTheDocument();
  });

  test("the filters go to the node through the address", async () => {
    const asked: URLSearchParams[] = [];
    server.use(
      answers("/api/v1/audit", (url) => {
        asked.push(url.searchParams);
        return example("/api/v1/audit");
      }),
    );
    const user = userEvent.setup();
    open("/access?tab=audit&mutation=bogus&kind=apply");
    await screen.findByRole("table", { name: "Audit" });
    expect(asked[0]?.get("kind")).toBe("apply");
    expect(asked[0]?.has("mutation")).toBe(false);
    await user.selectOptions(screen.getByLabelText("Outcome"), "failure");
    await waitFor(() => expect(asked.at(-1)?.get("outcome")).toBe("failure"));
    await user.type(screen.getByLabelText("Who"), "ana{Enter}");
    await waitFor(() => expect(asked.at(-1)?.get("actor")).toBe("ana"));
  });

  test("an empty page with more to read is continued only when asked", async () => {
    const pages: string[] = [];
    server.use(
      answers("/api/v1/audit", (url) => {
        const token = url.searchParams.get("page_token") ?? "";
        pages.push(token);
        return token ? example("/api/v1/audit") : { ...example("/api/v1/audit"), entries: [], next_page_token: "more" };
      }),
    );
    const user = userEvent.setup();
    open("/access?tab=audit");
    expect(await screen.findByText(/Nothing matched in the entries read so far/)).toBeInTheDocument();
    expect(pages).toEqual([""]);
    await user.click(screen.getByRole("button", { name: "Continue" }));
    expect(await screen.findByRole("table", { name: "Audit" })).toBeInTheDocument();
    expect(pages).toContain("more");
  });

  test("an entry no node holds is said to be gone", async () => {
    server.use(http.get("*/api/v1/audit/:id", () => json({ type: "errors.http.not_found", status: 404 }, 404)));
    open("/access?tab=audit&audit_id=AAAAAAAAAAAAAAAAAAAAAA");
    expect(await screen.findByText("No node holds this entry")).toBeInTheDocument();
  });

  test("is not offered below admin", async () => {
    server.use(answers("/api/v1/me", { ...example("/api/v1/me"), role: "editor" }));
    open("/access");
    await screen.findByRole("tab", { name: "Users" });
    expect(screen.queryByRole("tab", { name: "Audit" })).not.toBeInTheDocument();
  });
});

describe("every change of the screens", () => {
  test("Cancel closes the dialog, and opening it again starts before the preview", async () => {
    mutation("/api/v1/flags/batch_segments/pause", pauseDry);
    const { user, dialog } = await openPause();
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await within(dialog).findByRole("button", { name: "Apply" });
    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Pause batch_segments" })).not.toBeInTheDocument());
    await user.click(screen.getByRole("button", { name: "Pause" }));
    const again = await screen.findByRole("dialog", { name: "Pause batch_segments" });
    expect(within(again).getByRole("button", { name: "Preview" })).toBeInTheDocument();
  });

  test("a flag with a floor is enabled with the floor accepted, in an alert dialog", async () => {
    const flags = example("/api/v1/flags");
    const [flag] = flags.flags;
    if (!flag) throw new Error("the example has a flag");
    server.use(answers("/api/v1/flags", { ...flags, flags: [{ ...flag, state: "off", accept_floor: "0.30.0" }] }));
    const { dryRuns } = mutation(
      "/api/v1/flags/batch_segments/enable",
      planOf("/api/v1/flags/{flag}/enable", { plan: { rollback_floor: "0.30.0" } }),
    );
    const user = userEvent.setup();
    open("/cluster?tab=compatibility");
    const list = await screen.findByRole("table", { name: "Feature flags" });
    await user.click(within(list).getByRole("button", { name: "Enable" }));
    const dialog = await screen.findByRole("alertdialog", { name: "Enable batch_segments" });
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    expect(await within(dialog).findByText(/Raises the rollback floor to 0.30.0/)).toBeInTheDocument();
    expect(dryRuns).toEqual(['{"accept_floor":"0.30.0"}']);
    expect(within(dialog).getByLabelText("Type batch_segments to confirm")).toBeInTheDocument();
  });

  test("a policy deleted by force says so in its body", async () => {
    const { dryRuns } = mutation("/api/v1/policies/standard/delete", planOf("/api/v1/policies/{policy}/delete"));
    const user = userEvent.setup();
    open("/topics?tab=policies");
    const list = await screen.findByRole("table", { name: "Policies" });
    await user.click(within(list).getByRole("button", { name: "Delete" }));
    const dialog = await screen.findByRole("dialog", { name: "Delete the policy standard" });
    await user.click(within(dialog).getByLabelText("Delete it although topics are bound to it"));
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await within(dialog).findByRole("button", { name: "Apply" });
    expect(dryRuns).toEqual(['{"force":true}']);
  });

  test("a topic is bound from its sheet, and binding it to what it has is not offered", async () => {
    const { dryRuns } = mutation("/api/v1/topics/orders/policy/bind", planOf("/api/v1/topics/{topic}/policy/bind"));
    const user = userEvent.setup();
    open("/topics/orders");
    const sheet = await screen.findByRole("dialog", { name: "orders" });
    await user.click(within(sheet).getByRole("button", { name: "Bind a policy" }));
    const dialog = await screen.findByRole("dialog", { name: "Bind orders to a policy" });
    const select = within(dialog).getByRole("combobox", { name: "Policy" });
    await waitFor(() => expect(select).toHaveValue("standard"));
    expect(within(dialog).getByRole("button", { name: "Preview" })).toBeDisabled();
    await user.selectOptions(select, "");
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await within(dialog).findByRole("button", { name: "Apply" });
    expect(dryRuns).toEqual(['{"policy":null}']);
  });

  test("a lockout is cleared for its own address only", async () => {
    const { dryRuns } = mutation("/api/v1/lockouts/billing/clear", planOf("/api/v1/lockouts/{username}/clear"));
    const user = userEvent.setup();
    open("/access?tab=lockouts");
    const list = await screen.findByRole("table", { name: "Lockouts" });
    await user.click(within(list).getByRole("button", { name: "Clear" }));
    const dialog = await screen.findByRole("dialog", { name: "Clear the lockout of billing" });
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await within(dialog).findByText("Clears 1 lockout");
    expect(dryRuns).toEqual(['{"ip":"192.0.2.99"}']);
  });

  test("every session of a user is revoked from the users list", async () => {
    const { applies } = mutation(
      "/api/v1/users/billing/sessions/revoke",
      planOf("/api/v1/users/{username}/sessions/revoke"),
    );
    const user = userEvent.setup();
    open("/access");
    const list = await screen.findByRole("table", { name: "Users" });
    await user.click(within(within(list).getByRole("row", { name: /billing/ })).getByRole("button"));
    const dialog = await screen.findByRole("dialog", { name: "Revoke every session of billing" });
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    expect(await within(dialog).findByText("Ends 2 sessions")).toBeInTheDocument();
    await user.click(within(dialog).getByRole("button", { name: "Apply" }));
    await screen.findByText("Revoke every session of billing: applied");
    expect(applies).toHaveLength(1);
  });

  test("the notice's audit id is copied, and opens the entry in Access > Audit", async () => {
    mutation(`/api/v1/sessions/${session}/revoke`, planOf("/api/v1/sessions/{session}/revoke"), () =>
      json({ result: {}, audit_id: "Xr3v0q2Lm9TgB7cYwP1aZk" }),
    );
    const user = userEvent.setup();
    open("/access?tab=sessions");
    const list = await screen.findByRole("table", { name: "Sessions" });
    await user.click(within(list).getAllByRole("button", { name: "Revoke" })[0] as HTMLElement);
    const dialog = await screen.findByRole("dialog", { name: "Revoke the session of ana" });
    await user.click(within(dialog).getByRole("button", { name: "Preview" }));
    await user.click(await within(dialog).findByRole("button", { name: "Apply" }));
    await user.click(await screen.findByRole("button", { name: "Copy audit id" }));
    // user-event stands in for the clipboard.
    expect(await navigator.clipboard.readText()).toBe("Xr3v0q2Lm9TgB7cYwP1aZk");
    await user.click(screen.getByRole("button", { name: "Open in Audit" }));
    expect(await screen.findByRole("dialog", { name: "Xr3v0q2Lm9TgB7cYwP1aZk" })).toBeInTheDocument();
  });
});

describe("an audit entry", () => {
  const listing = example("/api/v1/audit");
  const detail = example("/api/v1/audit/{audit_id}");
  const [entry] = listing.entries;
  if (!entry) throw new Error("the example has an entry");

  test("an apply that may have gone through says so, and one whose outcomes are elsewhere says where to look", async () => {
    server.use(
      answers("/api/v1/audit", {
        ...listing,
        entries: [
          { ...entry, outcome_unknown: true, reason: "errors.cluster.control_plane_unavailable" },
          {
            ...entry,
            audit_id: "B".repeat(22),
            outcome: "success",
            reason: null,
            outcomes_elsewhere: true,
            kind: "dry_run",
            mutation: null,
          },
        ],
      }),
    );
    open("/access?tab=audit");
    const list = await screen.findByRole("table", { name: "Audit" });
    expect(within(list).getByText("Failed, may have been applied")).toBeInTheDocument();
    expect(within(list).getByText("Succeeded")).toBeInTheDocument();
    expect(within(list).getByText(/Writes outcomes on other nodes/)).toBeInTheDocument();
    expect(within(list).getByText("define_policy")).toBeInTheDocument();
  });

  test("the sheet reads the entry again every 15 seconds, so an outcome written late is shown", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let reads = 0;
    server.use(
      answers("/api/v1/audit/{audit_id}", () => {
        reads += 1;
        return reads === 1 ? { ...detail, outcomes: [] } : detail;
      }),
    );
    open(`/access?tab=audit&audit_id=${entry.audit_id}`);
    const sheet = await screen.findByRole("dialog", { name: entry.audit_id });
    expect(await within(sheet).findByText("No outcome recorded")).toBeInTheDocument();
    vi.advanceTimersByTime(15_000);
    await waitFor(() => expect(within(sheet).queryByText("No outcome recorded")).not.toBeInTheDocument());
    expect(reads).toBe(2);
  });

  test("the sheet shows the request, its details, and says when outcomes were cut short or none were written", async () => {
    server.use(
      answers("/api/v1/audit/{audit_id}", {
        ...detail,
        request: {
          ...detail.request,
          ip: null,
          reason: null,
          kind: "dry_run",
          mutation: null,
          details: { n: 2n ** 60n },
        },
        outcomes: [],
        truncated: true,
      }),
    );
    open(`/access?tab=audit&audit_id=${entry.audit_id}`);
    const sheet = await screen.findByRole("dialog", { name: entry.audit_id });
    expect(await within(sheet).findByText("No outcome recorded")).toBeInTheDocument();
    expect(within(sheet).getByText(/only its first 100 are shown/)).toBeInTheDocument();
    expect(within(sheet).getByText(/1152921504606846976/)).toBeInTheDocument();
    expect(within(sheet).getByText("Preview")).toBeInTheDocument();
    await userEvent.setup().click(within(sheet).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: entry.audit_id })).not.toBeInTheDocument());
  });

  test("a name the node would refuse is said beside the field and never sent, from the field or the address", async () => {
    const asked: URLSearchParams[] = [];
    server.use(
      answers("/api/v1/audit", (url) => {
        asked.push(url.searchParams);
        return listing;
      }),
    );
    const user = userEvent.setup();
    open("/access?tab=audit&actor=%E2%80%AEana");
    await screen.findByRole("table", { name: "Audit" });
    expect(asked[0]?.has("actor")).toBe(false);
    const who = screen.getByLabelText("Who");
    await user.type(who, "a".repeat(256));
    await user.tab();
    expect(
      screen.getByText("Not a user name: at most 255 bytes, no control or format characters, no line breaks."),
    ).toBeInTheDocument();
    expect(who).toHaveAttribute("aria-invalid", "true");
    expect(asked.every((query) => !query.has("actor"))).toBe(true);
    await user.clear(who);
    await user.type(who, "é".repeat(127));
    await user.tab();
    await waitFor(() => expect(asked.at(-1)?.get("actor")).toBe("é".repeat(127)));
  });

  test("the actor filter is applied when the field is left", async () => {
    const asked: URLSearchParams[] = [];
    server.use(
      answers("/api/v1/audit", (url) => {
        asked.push(url.searchParams);
        return listing;
      }),
    );
    const user = userEvent.setup();
    open("/access?tab=audit");
    await screen.findByRole("table", { name: "Audit" });
    await user.type(screen.getByLabelText("Who"), " bob ");
    await user.tab();
    await waitFor(() => expect(asked.at(-1)?.get("actor")).toBe("bob"));
    await user.selectOptions(screen.getByLabelText("Change"), "topics.delete");
    await waitFor(() => expect(asked.at(-1)?.get("mutation")).toBe("topics.delete"));
    await user.selectOptions(screen.getByLabelText("Kind"), "dry_run");
    await waitFor(() => expect(asked.at(-1)?.get("kind")).toBe("dry_run"));
  });
});

describe("a user name the audit filter takes", () => {
  test("is counted in UTF-8 bytes, 255 at most, and needs at least one", () => {
    expect(actorName("é".repeat(127) + "a")).toBe(true); // 255 bytes, 128 characters
    expect(actorName("é".repeat(128))).toBe(false); // 256 bytes, 128 characters
    expect(actorName("a".repeat(255))).toBe(true);
    expect(actorName("")).toBe(false);
  });

  test("takes spaces, and no control or format character or line break", () => {
    expect(actorName("ana maria")).toBe(true);
    for (const bad of ["ana\u0007", "\u202Eana", "ana\u2028", "ana\u2029"]) expect(actorName(bad)).toBe(false);
  });
});

describe("what a change is named after", () => {
  test("a session with no user, as with authentication off, is still named", async () => {
    const sessions = example("/api/v1/sessions");
    const [first] = sessions.sessions;
    if (!first) throw new Error("the example has a session");
    server.use(answers("/api/v1/sessions", { ...sessions, sessions: [{ ...first, username: null }] }));
    const user = userEvent.setup();
    open("/access?tab=sessions");
    const list = await screen.findByRole("table", { name: "Sessions" });
    await user.click(within(list).getByRole("button", { name: "Revoke" }));
    expect(await screen.findByRole("dialog", { name: "Revoke the session of -" })).toBeInTheDocument();
  });

  test("a topic bound to no policy starts its bind dialog at the global values", async () => {
    const user = userEvent.setup();
    open("/topics/audit");
    const sheet = await screen.findByRole("dialog", { name: "audit" });
    await user.click(await within(sheet).findByRole("button", { name: "Bind a policy" }));
    const dialog = await screen.findByRole("dialog", { name: "Bind audit to a policy" });
    expect(within(dialog).getByRole("combobox", { name: "Policy" })).toHaveValue("");
    expect(within(dialog).getByRole("button", { name: "Preview" })).toBeDisabled();
  });
});
