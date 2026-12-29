import { expect, test } from "../fixtures";

// A Bearer API token of the admin account: the credential, not the role, is what the console offers nothing for.
// No trace for this file: a trace keeps the request headers, and the report is uploaded.
const token = process.env.E2E_TOKEN ?? "";
test.use({
  storageState: { cookies: [], origins: [] },
  extraHTTPHeaders: { authorization: `Bearer ${token}` },
  trace: "off",
});

test("is offered no change, whatever its owner's role, and is told why", async ({ page }) => {
  test.skip(!token, "no E2E_TOKEN: the seed's token was not handed to the suite");
  await page.goto("/topics/orders");
  await expect(page.getByText("Read-only credential")).toBeVisible();
  const sheet = page.getByRole("dialog", { name: "orders" });
  await expect(sheet.getByRole("tab", { name: "Ranges" })).toBeVisible();
  await expect(sheet.getByRole("button", { name: "Delete the topic" })).toHaveCount(0);
  await expect(sheet.getByRole("button", { name: "Bind a policy" })).toHaveCount(0);
  await page.goto("/cluster?tab=compatibility");
  await expect(page.getByRole("table", { name: "Feature flags" }).getByRole("row").nth(1)).toBeVisible();
  await expect(page.getByRole("button", { name: /^(Pause|Enable)$/ })).toHaveCount(0);
});
