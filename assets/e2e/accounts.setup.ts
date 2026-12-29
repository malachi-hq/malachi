import { type Account, expect, session, test as setup, signIn } from "./fixtures";

// One login for each role, kept for every test that follows.
for (const account of ["admin", "editor", "viewer", "nobody"] satisfies Account[]) {
  setup(`${account} signs in`, async ({ page }) => {
    await page.goto("/login");
    await signIn(page, `e2e-${account}`);
    await expect(page.getByRole("button", { name: `Account of e2e-${account}` })).toBeVisible();
    await page.context().storageState({ path: session(account) });
  });
}
