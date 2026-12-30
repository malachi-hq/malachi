import AxeBuilder from "@axe-core/playwright";
import type { Locator, Page } from "@playwright/test";
import { expect, password, session, signIn, test } from "../fixtures";

// The changes of the console, made in a browser against the node: each one previewed, confirmed as its blast radius
// asks, applied or refused, and found again in Access > Audit. They change the seeded data, so they run after every
// screen was looked at.

// One pattern: Playwright reads a two element array given to an option as [value, options].
test.use({
  storageState: session("admin"),
  allowed: [/^console: Failed to load resource: the server responded with a status of (401|409)/],
});

// A notice's title, in the notifications region: Base UI also repeats it for screen readers in an alert, and hides
// the region's own toasts from the accessibility tree while it announces one, so the text is matched, not the role.
const notice = (page: Page, title: string) =>
  page.getByRole("region", { name: "Notifications" }).getByText(title, { exact: true });

async function look(page: Page, dialog: Locator, name: string, theme = "light") {
  await page.screenshot({ path: `test-results/screens/${theme}-${name}.png` });
  const { violations } = await new AxeBuilder({ page }).include(await selectorOf(dialog)).analyze();
  const serious = violations.filter(({ impact }) => impact === "serious" || impact === "critical");
  expect(serious.map(({ id, nodes }) => `${id}: ${nodes.map(({ html }) => html).join(" ")}`)).toEqual([]);
}

// axe takes a CSS selector: the dialog's own id, which Base UI always gives it.
async function selectorOf(dialog: Locator) {
  return `#${await dialog.getAttribute("id")}`;
}

async function preview(dialog: Locator) {
  await dialog.getByRole("button", { name: "Preview" }).click();
  await expect(dialog.getByRole("button", { name: "Apply" })).toBeVisible();
}

/** The audit id the last notice offers, read from its text. */
async function noticeAuditId(page: Page) {
  const text = await page
    .getByText(/^Audit id [A-Za-z0-9_-]{22}$/)
    .last()
    .textContent();
  return (text ?? "").replace("Audit id ", "");
}

for (const theme of ["light", "dark"] as const) {
  test.describe(`${theme}, the dialogs before anything is applied`, () => {
    test.use({ colorScheme: theme });

    test("deleting a topic", async ({ page }) => {
      await page.goto("/topics/orders");
      await page.getByRole("button", { name: "Delete the topic" }).click();
      const dialog = page.getByRole("alertdialog", { name: "Delete the topic orders" });
      await preview(dialog);
      await expect(dialog.getByLabel("Type orders to confirm")).toBeVisible();
      await look(page, dialog, "dialog-topic-delete", theme);
      await dialog.getByRole("button", { name: "Cancel" }).click();
    });

    test("defining a policy", async ({ page }) => {
      await page.goto("/topics?tab=policies");
      await page.getByRole("button", { name: "Define a policy" }).click();
      const dialog = page.getByRole("dialog", { name: "Define a policy" });
      await dialog.getByLabel("Policy name").fill("e2e-unused");
      await look(page, dialog, "dialog-policy-define", theme);
      await dialog.getByRole("button", { name: "Cancel" }).click();
    });

    test("revoking the sessions of an account", async ({ page }) => {
      await page.goto("/access");
      await page
        .getByRole("row", { name: /e2e-viewer/ })
        .getByRole("button", { name: "Revoke sessions" })
        .click();
      const dialog = page.getByRole("dialog", { name: "Revoke every session of e2e-viewer" });
      await preview(dialog);
      await expect(dialog.getByText("Applied as soon as you confirm.")).toBeVisible();
      await look(page, dialog, "dialog-revoke-sessions", theme);
      await dialog.getByRole("button", { name: "Cancel" }).click();
    });

    test("the audit", async ({ page }) => {
      await page.goto("/access?tab=audit");
      await expect(page.getByRole("table", { name: "Audit" }).getByRole("row").nth(1)).toBeVisible();
      await look(page, page.getByRole("tabpanel"), "audit", theme);
    });
  });
}

test("a topic is deleted only on its exact name, and its entry is found from the notice", async ({ page }) => {
  await page.goto("/topics/e2e-doomed");
  await page.getByRole("button", { name: "Delete the topic" }).click();
  const dialog = page.getByRole("alertdialog", { name: "Delete the topic e2e-doomed" });
  await preview(dialog);
  // the count is the plan's, not a guess of the screen
  await expect(dialog.getByText("Discards 25 records")).toBeVisible();
  const apply = dialog.getByRole("button", { name: "Apply" });
  await expect(apply).toBeDisabled();
  await dialog.getByLabel("Type e2e-doomed to confirm").fill("e2e-Doomed");
  await expect(apply).toBeDisabled();
  await dialog.getByLabel("Type e2e-doomed to confirm").fill("e2e-doomed");
  await apply.click();
  await expect(notice(page, "Delete the topic e2e-doomed: applied")).toBeVisible();
  const auditId = await noticeAuditId(page);
  await page.getByRole("button", { name: "Open in Audit" }).click();

  const sheet = page.getByRole("dialog", { name: auditId });
  await expect(sheet.getByRole("region", { name: "Request" }).getByText("topics.delete")).toBeVisible();
  // Outcomes are written after the answer; the sheet reads them again every 15 seconds while it is open.
  await expect
    .poll(async () => sheet.getByText("Recorded by the change").count(), { timeout: 20_000 })
    .toBeGreaterThan(0);
  // The topic list is a view that catches up within the second the preview stated.
  await expect
    .poll(async () => {
      const topics = await page.request.get("/api/v1/topics?page_size=1000");
      return (await topics.json()).topics.map(({ name }: { name: string }) => name);
    })
    .not.toContain("e2e-doomed");
});

test("a state that moved behind the preview is refused, named, and nothing is applied", async ({ page, context }) => {
  await page.goto("/topics?tab=policies");
  await page
    .getByRole("row", { name: /e2e-scratch/ })
    .getByRole("button", { name: "Delete" })
    .click();
  const stale = page.getByRole("dialog", { name: "Delete the policy e2e-scratch" });
  await preview(stale);

  // a second tab changes the policy meanwhile, through the console too
  const other = await context.newPage();
  await other.goto("/topics?tab=policies");
  await other.getByRole("button", { name: "Define a policy" }).click();
  const define = other.getByRole("dialog", { name: "Define a policy" });
  await define.getByLabel("Policy name").fill("e2e-scratch");
  await define.getByRole("combobox", { name: "retention.max_age_ms" }).selectOption("set");
  await define.getByRole("textbox", { name: "retention.max_age_ms" }).fill("7200000");
  await preview(define);
  await define.getByRole("button", { name: "Apply" }).click();
  await expect(notice(other, "Define the policy e2e-scratch: applied")).toBeVisible({ timeout: 15_000 });
  await other.close();

  await stale.getByRole("button", { name: "Apply" }).click();
  await expect(notice(page, "Delete the policy e2e-scratch: applying in a few seconds")).toBeVisible();
  await expect(notice(page, "Delete the policy e2e-scratch: not applied, the state changed")).toBeVisible({
    timeout: 15_000,
  });
  await page.screenshot({ path: "test-results/screens/light-stale-notice.png" });
  const policies = await (await page.request.get("/api/v1/policies")).json();
  expect(policies.policies.map(({ name }: { name: string }) => name)).toContain("e2e-scratch");

  // Preview again shows the change against what is there now
  await page
    .getByRole("row", { name: /e2e-scratch/ })
    .getByRole("button", { name: "Delete" })
    .click();
  const again = page.getByRole("dialog", { name: "Delete the policy e2e-scratch" });
  await preview(again);
  await expect(again.getByText("7200000")).toBeVisible();
  await again.getByRole("button", { name: "Cancel" }).click();
});

test("the audit lists the previews, the applies and the failed apply, by mutation and actor", async ({ page }) => {
  await page.goto("/access?tab=audit&mutation=policies.delete&actor=e2e-admin");
  const list = page.getByRole("table", { name: "Audit" });
  await expect(list.getByRole("row", { name: /Preview/ }).first()).toBeVisible();
  await page.goto("/access?tab=audit&mutation=policies.delete&outcome=failure");
  await expect(list.getByRole("row", { name: /Apply.*Failed/ }).first()).toBeVisible();
  await expect(list.getByRole("row", { name: /Succeeded/ })).toHaveCount(0);
});

// The seed turns batch_format on, the one flag a node can pause.
test("a pause undone is never applied, and a pause then an enable round trip", async ({ page }) => {
  const flagState = async () => {
    const flags = (await (await page.request.get("/api/v1/flags")).json()).flags as { name: string; state: string }[];
    return flags.find(({ name }) => name === "batch_format")?.state;
  };
  expect(await flagState()).toBe("on");

  await page.goto("/cluster?tab=compatibility");
  const row = page.getByRole("row", { name: /batch_format/ });
  await row.getByRole("button", { name: "Pause" }).click();
  let dialog = page.getByRole("dialog", { name: "Pause batch_format" });
  await preview(dialog);
  await dialog.getByRole("button", { name: "Apply" }).click();
  await page.getByRole("button", { name: "Undo" }).click();
  await expect(notice(page, "Pause batch_format: undone, nothing was applied")).toBeVisible();
  await page.waitForTimeout(6_000);
  expect(await flagState()).toBe("on");

  await row.getByRole("button", { name: "Pause" }).click();
  dialog = page.getByRole("dialog", { name: "Pause batch_format" });
  await preview(dialog);
  await dialog.getByRole("button", { name: "Apply" }).click();
  await expect(notice(page, "Pause batch_format: applied")).toBeVisible({ timeout: 15_000 });
  await expect.poll(flagState).toBe("paused");

  await row.getByRole("button", { name: "Enable" }).click();
  // batch_format always has a rollback floor, so its enable is irreversible: an alert dialog that asks for its name.
  const enable = page.getByRole("alertdialog", { name: "Enable batch_format" });
  await preview(enable);
  const gate = enable.getByLabel("Type batch_format to confirm");
  const apply = enable.getByRole("button", { name: "Apply" });
  await expect(gate).toBeVisible();
  await expect(apply).toBeDisabled();
  await gate.fill("batch_format");
  await apply.click();
  await expect(notice(page, "Enable batch_format: applied")).toBeVisible({ timeout: 15_000 });
  await expect.poll(flagState).toBe("on");
});

test("revoking every session of an account signs it out at once", async ({ page, browser }) => {
  const revokee = await browser.newContext({ storageState: undefined });
  const theirs = await revokee.newPage();
  await theirs.goto("/login");
  await signIn(theirs, "e2e-revokee", password);
  await expect(theirs.getByRole("button", { name: "Account of e2e-revokee" })).toBeVisible();

  await page.goto("/access");
  await page
    .getByRole("row", { name: /e2e-revokee/ })
    .getByRole("button", { name: "Revoke sessions" })
    .click();
  const dialog = page.getByRole("dialog", { name: "Revoke every session of e2e-revokee" });
  await preview(dialog);
  await expect(dialog.getByText(/Ends 1 session/)).toBeVisible();
  await dialog.getByRole("button", { name: "Apply" }).click();
  await expect(notice(page, "Revoke every session of e2e-revokee: applied")).toBeVisible();

  await theirs.goto("/topics");
  await expect(theirs.getByRole("heading", { name: "Sign in" })).toBeVisible();
  await revokee.close();
});

test("a lockout is cleared after its undo window", async ({ page }) => {
  await page.goto("/access?tab=lockouts");
  const row = page.getByRole("row", { name: /e2e-locked/ });
  await row.getByRole("button", { name: "Clear" }).click();
  const dialog = page.getByRole("dialog", { name: "Clear the lockout of e2e-locked" });
  await preview(dialog);
  await expect(dialog.getByText("Clears 1 lockout")).toBeVisible();
  await dialog.getByRole("button", { name: "Apply" }).click();
  await expect(notice(page, "Clear the lockout of e2e-locked: applied")).toBeVisible({ timeout: 15_000 });
  await expect(row).toHaveCount(0);
});
