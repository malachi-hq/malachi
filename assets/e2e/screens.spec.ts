import AxeBuilder from "@axe-core/playwright";
import type { Page } from "@playwright/test";
import { expect, session, test } from "./fixtures";

// Every screen from a link straight to it, in both themes: what it has to show, what axe finds, and a picture.
type Screen = { name: string; path: string; ready: (page: Page) => Promise<unknown> };
const table = (name: string) => (page: Page) =>
  expect(page.getByRole("table", { name, exact: true }).getByRole("row").nth(1)).toBeVisible();
const search = async (page: Page) => {
  await page.getByRole("button", { name: "Search", exact: true }).click();
  await expect(page.getByText("Reached the end")).toBeVisible();
};

const screens: Screen[] = [
  {
    name: "overview",
    path: "/",
    ready: async (page) => {
      await table("Nodes now")(page);
      await expect(page.getByRole("figure", { name: "Throughput" })).toBeVisible();
    },
  },
  { name: "topics", path: "/topics", ready: table("Topics") },
  { name: "topic", path: "/topics/orders?view=segments", ready: table("Segments") },
  { name: "policies", path: "/topics?tab=policies", ready: table("Policies") },
  { name: "ranges", path: "/ranges?topic=payments", ready: table("Range lineage") },
  { name: "segments", path: "/segments?topic=payments", ready: table("Segments") },
  { name: "consumers", path: "/consumers", ready: table("Consumers") },
  { name: "group", path: "/consumers/billing?topic=orders", ready: table("Positions") },
  { name: "records", path: "/records?topic=mixed&seek=earliest", ready: search },
  { name: "nodes", path: "/cluster", ready: table("Nodes") },
  { name: "state-machines", path: "/cluster?tab=machines", ready: table("State machines") },
  { name: "compatibility", path: "/cluster?tab=compatibility", ready: table("Feature flags") },
  { name: "ring", path: "/cluster?tab=ring", ready: (page) => expect(page.getByText("No vnodes")).toBeVisible() },
  { name: "signals", path: "/signals", ready: table("Signals") },
  { name: "access", path: "/access", ready: table("Users") },
  { name: "sessions", path: "/access?tab=sessions", ready: table("Sessions") },
  {
    name: "settings",
    path: "/settings",
    ready: (page) => expect(page.getByRole("heading", { name: "Appearance" })).toBeVisible(),
  },
];

async function check(page: Page, theme: "light" | "dark", screen: string) {
  // the page takes the browser's theme by itself: without it, the dark run would be a second light one
  await expect(page.locator("html")).toHaveAttribute("data-theme", theme);
  await page.screenshot({ path: `test-results/screens/${theme}-${screen}.png` });
  const { violations } = await new AxeBuilder({ page }).analyze();
  const serious = violations.filter(({ impact }) => impact === "serious" || impact === "critical");
  expect(serious.map(({ id, nodes }) => `${id}: ${nodes.map(({ html }) => html).join(" ")}`)).toEqual([]);
}

for (const theme of ["light", "dark"] as const) {
  test.describe(theme, () => {
    test.use({ colorScheme: theme, storageState: session("admin") });
    for (const { name, path, ready } of screens) {
      test(name, async ({ page }) => {
        await page.goto(path);
        await ready(page);
        await check(page, theme, name);
      });
    }

    test("search", async ({ page }) => {
      await page.goto("/settings");
      await page.getByRole("button", { name: /^Search/ }).click();
      await expect(page.getByRole("option", { name: "orders", exact: true })).toBeVisible();
      await check(page, theme, "search");
    });
  });

  test.describe(`${theme}, signed out`, () => {
    test.use({ colorScheme: theme });
    test("login", async ({ page }) => {
      await page.goto("/login");
      await expect(page.getByRole("heading", { name: "Sign in" })).toBeVisible();
      await check(page, theme, "login");
    });
  });
}
