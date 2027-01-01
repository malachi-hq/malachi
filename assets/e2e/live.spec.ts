import type { Page } from "@playwright/test";
import { expect, session, test } from "./fixtures";

test.use({ storageState: session("viewer") });

const status = (page: Page) => page.getByRole("banner").getByRole("status");

test("the live view pauses, and goes on from the last event", async ({ page }) => {
  const resumed: (string | undefined)[] = [];
  page.on("request", (request) => {
    if (request.url().endsWith("/api/v1/stream")) resumed.push(request.headers()["last-event-id"]);
  });
  await page.goto("/");
  await expect(status(page)).toHaveText("Live");
  await expect(page.getByRole("region", { name: "Sealed bytes by topic" })).toContainText("payments");
  await page.getByRole("button", { name: "Pause the live view" }).click();
  await expect(status(page)).toHaveText("Paused");
  await page.getByRole("button", { name: "Resume the live view" }).click();
  await expect(status(page)).toHaveText("Live");
  expect(resumed).toEqual([undefined, expect.stringMatching(/\S/)]);
});

test("the indicator moves while the node serves, and stands still for who asked for less motion", async ({ page }) => {
  await page.goto("/");
  await expect(status(page)).toHaveText("Live");
  const shape = status(page).locator(".live-pulse");
  await expect(shape).toHaveCSS("animation-name", "live-pulse");
  await page.emulateMedia({ reducedMotion: "reduce" });
  await expect(shape).toHaveCSS("animation-name", "none");
});

test("a seventh tab still works, since a hidden one lets its stream go", async ({ context }) => {
  const pages: Page[] = [];
  for (let tab = 0; tab < 7; tab += 1) {
    // a headless browser calls every tab visible, so the one left behind is told it is not
    await pages.at(-1)?.evaluate(() => {
      Object.defineProperty(document, "hidden", { value: true, configurable: true });
      document.dispatchEvent(new Event("visibilitychange"));
    });
    const page = await context.newPage();
    await page.goto("/topics");
    await expect(page.getByRole("link", { name: "orders" })).toBeVisible();
    await expect(status(page)).toHaveText("Live");
    pages.push(page);
  }
});
