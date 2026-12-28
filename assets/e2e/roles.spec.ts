import { expect, session, test } from "./fixtures";

const everything = [
  "Overview",
  "Topics",
  "Ranges",
  "Segments",
  "Consumers",
  "Records",
  "Cluster",
  "Signals",
  "Access",
  "Settings",
];
const reach = {
  admin: everything,
  editor: everything.filter((name) => name !== "Access"),
  viewer: everything.filter((name) => name !== "Access" && name !== "Records"),
  nobody: ["Settings"],
} as const;

for (const account of ["admin", "editor", "viewer", "nobody"] as const) {
  test.describe(account, () => {
    test.use({ storageState: session(account) });

    test("is offered the sections the role reaches", async ({ page }) => {
      await page.goto("/settings");
      const sections = page.getByRole("navigation", { name: "Sections" }).getByRole("link");
      await expect(sections).toHaveCount(reach[account].length);
      for (const [index, name] of reach[account].entries()) await expect(sections.nth(index)).toContainText(name);
    });
  });
}

test.describe("out of reach", () => {
  test.describe("viewer", () => {
    test.use({ storageState: session("viewer") });
    test("a link to a screen of another role says which role it takes", async ({ page }) => {
      await page.goto("/access");
      await expect(page.getByText("Requires the admin role")).toBeVisible();
      await page.goto("/records?topic=orders");
      await expect(page.getByText("Requires the editor role")).toBeVisible();
    });

    test("a change is there to see, and says what it takes", async ({ page }) => {
      await page.goto("/topics/orders");
      const button = page.getByRole("button", { name: "Delete the topic" });
      await button.focus();
      await expect(button).toBeFocused();
      await expect(button).toHaveAccessibleDescription("Requires the admin role");
    });
  });

  test.describe("nobody", () => {
    test.use({ storageState: session("nobody") });
    test("an account with no role is told how to get one", async ({ page }) => {
      await page.goto("/");
      await expect(page.getByText("This account cannot read the cluster")).toBeVisible();
    });
  });
});
