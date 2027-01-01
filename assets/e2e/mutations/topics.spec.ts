import { execFileSync } from "node:child_process";
import type { Page } from "@playwright/test";
import { look, notice, preview } from "../dialogs";
import { expect, session, test } from "../fixtures";

// Topics worked on from their list: a record sent and found again, a policy bound, a topic deleted; and what the header
// says of a node whose broker stopped.

// One pattern: Playwright reads a two element array given to an option as [value, options].
test.use({ allowed: [/^console: Failed to load resource: the server responded with a status of (403|429|503)/] });

const value = '{\n\t"id": 9007199254740993,\n\t"note": "<b>canary-of-the-suite</b>"\n}';
const row = (page: Page, topic: string) => page.getByRole("row").filter({ hasText: topic });

test.describe("as an editor", () => {
  test.use({ storageState: session("editor") });

  test("a record is sent from the list of topics, opened, and found by its key", async ({ page }) => {
    await page.goto("/topics");
    await row(page, "e2e-sent").getByRole("button", { name: "Send a record to e2e-sent" }).click();
    const dialog = page.getByRole("dialog", { name: "Send a record to e2e-sent" });
    await dialog.getByLabel("Key", { exact: true }).fill("from-the-web");
    await dialog.getByLabel("Value", { exact: true }).fill(value);
    await dialog.getByRole("button", { name: "Add a header" }).click();
    await dialog.getByLabel("Name of header 1").fill("sent-by");
    await dialog.getByLabel("Value of header 1").fill("the suite");
    await preview(dialog, "Send");
    await expect(dialog.getByRole("region", { name: "What will be stored" })).toContainText("1, 16 B");
    // a preview stores nothing
    const records = async () => {
      const path = "/api/v1/records?topic=e2e-sent&seek=earliest&key=from-the-web";
      return (await (await page.request.get(path)).text()).match(/from-the-web/g)?.length ?? 0;
    };
    expect(await records()).toBe(0);
    await dialog.getByRole("button", { name: "Send", exact: true }).click();
    await expect(notice(page, "Record sent to e2e-sent")).toBeVisible();
    await page.getByRole("button", { name: "Open the record" }).click();
    await expect(page.getByRole("region", { name: "Value content" })).toContainText("9007199254740993");

    await page.goto("/topics");
    await row(page, "e2e-sent").getByRole("link", { name: "See the records of e2e-sent" }).click();
    await page.getByLabel("Key", { exact: true }).fill("from-the-web");
    await page.getByRole("button", { name: "Earliest" }).click();
    await page.getByRole("button", { name: "Search", exact: true }).click();
    await expect(page.getByRole("button", { name: "from-the-web", exact: true })).toHaveCount(1);
  });

  test("a topic the account may not produce to is refused before anything is stored", async ({ page }) => {
    await page.goto("/topics");
    await row(page, "audit-trail").getByRole("button", { name: "Send a record to audit-trail" }).click();
    const dialog = page.getByRole("dialog", { name: "Send a record to audit-trail" });
    await dialog.getByLabel("Value", { exact: true }).fill("refused");
    await dialog.getByRole("button", { name: "Preview" }).click();
    await expect(dialog.getByRole("alert")).toBeVisible();
    await expect(dialog.getByRole("button", { name: "Send", exact: true })).toHaveCount(0);
    // deleting takes another role, and the button says which
    await page.keyboard.press("Escape");
    const remove = row(page, "audit-trail").getByRole("button", { name: "Delete the topic audit-trail" });
    await expect(remove).toHaveAccessibleDescription("Requires the admin role");
  });
});

test.describe("as an administrator", () => {
  test.use({ storageState: session("admin") });

  for (const theme of ["light", "dark"] as const) {
    test.describe(theme, () => {
      test.use({ colorScheme: theme });

      test("the form to send a record, and its preview", async ({ page }) => {
        await page.goto("/topics");
        await row(page, "orders").getByRole("button", { name: "Send a record to orders" }).click();
        const dialog = page.getByRole("dialog", { name: "Send a record to orders" });
        await dialog.getByLabel("Key", { exact: true }).fill("order-10");
        await dialog.getByLabel("Value", { exact: true }).fill(value);
        await dialog.getByRole("button", { name: "Add a header" }).click();
        await dialog.getByLabel("Name of header 1").fill("trace-id");
        await look(page, dialog, "dialog-record-send", theme);
        await preview(dialog, "Send");
        await look(page, dialog, "dialog-record-send-preview", theme);
      });
    });
  }

  test("the label of a row's button does not cover the row above", async ({ page }) => {
    await page.goto("/topics");
    for (const action of ["Send a record to", "See the records of", "Delete the topic"]) {
      const [above, below] = ["mixed", "orders"].map((name) => page.getByLabel(`${action} ${name}`, { exact: true }));
      await below?.hover();
      await expect(page.locator("[data-slot=tooltip-content]")).toHaveText(`${action} orders`);
      // as a hand moves: over the label, and not from one button straight to the other
      const box = await above?.boundingBox();
      if (!box) throw new Error("the row above is not in view");
      await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2, { steps: 12 });
      await above?.click({ trial: true, timeout: 3000 });
    }
  });

  test("the audit holds how much was sent and nothing of what", async ({ page }) => {
    const listed = await (await page.request.get("/api/v1/audit?mutation=topics.records.send&actor=e2e-editor")).json();
    const sent = listed.entries.find(({ kind }: { kind: string }) => kind === "apply");
    // outcomes are written after the answer
    const read = async () => (await page.request.get(`/api/v1/audit/${sent.audit_id}`)).text();
    await expect.poll(read).toContain("record_sent");
    const audit = await read();
    expect(audit).toContain("value_bytes");
    for (const content of ["canary-of-the-suite", "from-the-web", "sent-by"]) expect(audit).not.toContain(content);
  });

  test("a topic is bound to a policy and deleted from its row", async ({ page }) => {
    await page.goto("/topics");
    await row(page, "e2e-listed").getByRole("button", { name: "Bind e2e-listed to a policy" }).click();
    const bind = page.getByRole("dialog", { name: "Bind e2e-listed to a policy" });
    await bind.getByRole("combobox").selectOption("short-lived");
    await preview(bind);
    await bind.getByRole("button", { name: "Apply" }).click();
    await expect(notice(page, "Bind e2e-listed to a policy: applied")).toBeVisible({ timeout: 15_000 });
    // sooner than the list is read by itself
    await expect(row(page, "e2e-listed")).toContainText("short-lived", { timeout: 5_000 });

    await row(page, "e2e-listed").getByRole("button", { name: "Delete the topic e2e-listed" }).click();
    const dialog = page.getByRole("alertdialog", { name: "Delete the topic e2e-listed" });
    await preview(dialog);
    await dialog.getByLabel("Type e2e-listed to confirm").fill("e2e-listed");
    await dialog.getByRole("button", { name: "Apply" }).click();
    await expect(notice(page, "Delete the topic e2e-listed: applied")).toBeVisible();
    await expect(row(page, "e2e-listed")).toHaveCount(0, { timeout: 5_000 });
    // and the click in the dialog did not open the row under it
    expect(new URL(page.url()).pathname).toBe("/topics");
  });
});

// E2E_RPC is the command that runs an expression inside the node, which is its last argument.
test.describe("a node whose broker stopped", () => {
  const rpc = (process.env.E2E_RPC ?? "").split(" ").filter(Boolean);
  const run = (expression: string) => execFileSync(rpc[0] as string, [...rpc.slice(1), expression]);
  test.skip(rpc.length === 0, "E2E_RPC names no command");
  test.use({ storageState: session("viewer") });
  test.afterEach(() => {
    run(":sys.resume(Malachi.LogBroker)");
  });

  test("is Down, says why, and is Live again once it answers", async ({ page }) => {
    test.setTimeout(90_000);
    await page.goto("/");
    const status = page.getByRole("banner").getByRole("status");
    await expect(status).toHaveText("Live");
    run(":sys.suspend(Malachi.LogBroker)");
    await expect(status).toContainText("Down", { timeout: 30_000 });
    await expect(status).toHaveAttribute("title", "Down, reads and writes: the broker of this node does not answer.");
    await page.screenshot({ path: "test-results/screens/light-down.png" });
    run(":sys.resume(Malachi.LogBroker)");
    await expect(status).toHaveText("Live", { timeout: 30_000 });
  });
});
