import { expect, signIn, test } from "./fixtures";

// The browser logs every refused request by itself, and these tests are about refusals.
test.use({ allowed: [/^console: Failed to load resource: the server responded with a status of (401|429)/] });

test("a visitor signs in, lands where they were going, and signs out", async ({ page, context }) => {
  await page.goto("/topics/orders?view=ranges");
  await expect(page).toHaveURL(/\/login\?/);
  await signIn(page, "e2e-viewer", "not the password");
  await expect(page.getByRole("alert")).toContainText("Could not sign in");
  await signIn(page, "e2e-viewer");
  await expect(page).toHaveURL(/\/topics\/orders\?view=ranges$/);
  await expect(page.getByRole("dialog", { name: "orders" })).toBeVisible();
  const cookie = (await context.cookies()).find(({ name }) => name === "malachi_token");
  expect(cookie).toMatchObject({ httpOnly: true, sameSite: "Strict" });

  await page.goto("/settings");
  await page.getByRole("button", { name: "Account of e2e-viewer" }).click();
  await page.getByRole("menuitem", { name: "Sign out" }).click();
  await expect(page).toHaveURL(/\/login$/);
  // the node ended it as well: the old cookie opens nothing
  if (cookie) await context.addCookies([cookie]);
  expect((await context.request.get("/api/v1/me")).status()).toBe(401);
});

test("a session that ends is noticed once, and the next login goes through at once", async ({ page, context }) => {
  await page.goto("/login");
  await signIn(page, "e2e-viewer");
  await expect(page.getByRole("button", { name: "Account of e2e-viewer" })).toBeVisible();
  await page.goto("/cluster");
  await expect(page.getByRole("table", { name: "Nodes" })).toBeVisible();

  let refused = 0;
  page.on("response", (response) => {
    if (response.status() === 401) refused += 1;
  });
  const [cookie] = (await context.cookies()).filter(({ name }) => name === "malachi_token");
  if (!cookie) throw new Error("signed in without a session cookie");
  await context.addCookies([{ ...cookie, value: "a-session-nobody-has" }]);
  await page.getByRole("button", { name: "Refresh" }).click();
  await expect(page).toHaveURL(/\/login\?/);
  // Those already on their way when the first refusal came may be refused too, and nothing asks again after that.
  await page.waitForTimeout(6000);
  expect(refused).toBeLessThanOrEqual(4);
  await signIn(page, "e2e-viewer");
  await expect(page).toHaveURL(/\/cluster$/);
});

test("an address out of attempts is told how long to wait", async ({ page }) => {
  await page.goto("/login");
  await expect(async () => {
    await signIn(page, "e2e-nobody", "not the password");
    await expect(page.getByRole("button", { name: /^Wait \d+ s$/ })).toBeDisabled({ timeout: 700 });
  }).toPass({ timeout: 25_000, intervals: [100] });
});
