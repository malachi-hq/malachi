import { readFile } from "node:fs/promises";
import { expect, session, test } from "./fixtures";

// A user has two searches at a time on a node, and one whose page went away keeps its place until the node next writes
// to it. A search that finds both taken is refused, waits and asks again by itself, but the browser logs the refusal.
test.use({
  storageState: session("editor"),
  allowed: [/^console: Failed to load resource: the server responded with a status of 429/],
});

const search = "Search";

test("the end of the data is told from a stop at the limit", async ({ page }) => {
  await page.goto("/records?topic=orders&seek=earliest&limit=50");
  await expect(page.getByText("Search to see records")).toBeVisible();
  await page.getByRole("button", { name: search, exact: true }).click();
  await expect(page.getByText("Stopped at the limit")).toBeVisible();
  await expect(page.getByRole("button", { name: "orders-1", exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Next records" }).click();
  await expect(page.getByRole("button", { name: "orders-51", exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "orders-1", exact: true })).toHaveCount(0);

  await page.getByLabel("Key", { exact: true }).fill("orders-7");
  await page.getByRole("button", { name: search, exact: true }).click();
  await expect(page.getByText("Reached the end")).toBeVisible();
  await expect(page.getByRole("button", { name: /^orders-/ })).toHaveText(["orders-7"]);
});

test("a split shows where the range ended", async ({ page }) => {
  await page.goto("/records?topic=payments&seek=earliest");
  await page.getByRole("button", { name: search, exact: true }).click();
  await expect(page.getByText(/Range 0 ends here and goes on in 1, 2/)).toBeVisible();
});

test("a value is text, with its digits, whatever it holds", async ({ page }) => {
  await page.goto("/records?topic=orders&seek=earliest&limit=50");
  await page.getByRole("button", { name: search, exact: true }).click();
  await page.getByRole("button", { name: "orders-1", exact: true }).click();
  const value = page.getByRole("region", { name: "Value content" });
  await expect(value).toContainText("<b>not markup</b>");
  await expect(value.locator("b")).toHaveCount(0);

  await page.goto("/records?topic=mixed&seek=earliest");
  await page.getByRole("button", { name: search, exact: true }).click();
  await page.getByRole("button", { name: "json", exact: true }).click();
  await expect(value).toContainText('"id": 9007199254740993');
  await expect(value).toContainText('"rate": 1.10');
});

test("a value too large to show is downloaded whole from its page", async ({ page }) => {
  await page.goto("/records?topic=mixed&seek=earliest");
  await page.getByRole("button", { name: search, exact: true }).click();
  await page.getByRole("button", { name: "large", exact: true }).click();
  await page.getByRole("link", { name: "Open its page" }).click();
  await expect(page.getByText(/the value is too large to show here/)).toBeVisible();
  const downloading = page.waitForEvent("download");
  await page.getByRole("link", { name: "Download the value" }).click();
  const file = await readFile(await (await downloading).path(), "utf8");
  expect(file).toBe("large ".repeat(20_000));
});

test("a record opens from its row, and its parts are copied exactly", async ({ page, context, baseURL }) => {
  await context.grantPermissions(["clipboard-read", "clipboard-write"], { origin: baseURL });
  await page.goto("/records?topic=mixed&seek=earliest");
  await page.getByRole("button", { name: search, exact: true }).click();
  const row = page.getByRole("row").filter({ has: page.getByRole("button", { name: "json", exact: true }) });
  await row.getByText(/9007199254740993/).click();
  const sheet = page.getByRole("dialog", { name: "json" });
  await sheet.getByRole("button", { name: "Text", exact: true }).last().click();
  await sheet.getByRole("button", { name: "Copy the value" }).click();
  await expect(sheet.getByRole("button", { name: "Copied" })).toBeVisible();
  const shown = await sheet.getByRole("region", { name: "Value content" }).innerText();
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(shown);
});

test("a clipboard that refuses shows the text selected", async ({ page }) => {
  await page.addInitScript(() => {
    Object.defineProperty(navigator, "clipboard", { value: undefined });
  });
  await page.goto("/records?topic=orders&seek=earliest&limit=50");
  await page.getByRole("button", { name: search, exact: true }).click();
  await page.getByRole("button", { name: "orders-1", exact: true }).click();
  await page.getByRole("button", { name: "Copy the key" }).click();
  const dialog = page.getByRole("dialog", { name: "Copy the key" });
  await expect(dialog.getByRole("textbox")).toBeFocused();
  const selected = () => {
    const field = document.activeElement as HTMLTextAreaElement;
    return field.value.slice(field.selectionStart, field.selectionEnd);
  };
  expect(await page.evaluate(selected)).toBe("orders-1");
});
