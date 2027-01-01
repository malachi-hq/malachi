import AxeBuilder from "@axe-core/playwright";
import type { Locator, Page } from "@playwright/test";
import { expect } from "./fixtures";

// A notice's title, in the notifications region: Base UI also repeats it for screen readers in an alert, and hides
// the region's own toasts from the accessibility tree while it announces one, so the text is matched, not the role.
export const notice = (page: Page, title: string) =>
  page.getByRole("region", { name: "Notifications" }).getByText(title, { exact: true });

/** A picture of the page with `dialog` open, in which axe finds nothing serious. */
export async function look(page: Page, dialog: Locator, name: string, theme = "light") {
  await page.screenshot({ path: `test-results/screens/${theme}-${name}.png` });
  const { violations } = await new AxeBuilder({ page }).include(await selectorOf(dialog)).analyze();
  const serious = violations.filter(({ impact }) => impact === "serious" || impact === "critical");
  expect(serious.map(({ id, nodes }) => `${id}: ${nodes.map(({ html }) => html).join(" ")}`)).toEqual([]);
}

// axe takes a CSS selector: the dialog's own id, which Base UI always gives it.
async function selectorOf(dialog: Locator) {
  return `#${await dialog.getAttribute("id")}`;
}

/** Asks what the change would do, and waits for the button that does it. */
export async function preview(dialog: Locator, apply = "Apply") {
  await dialog.getByRole("button", { name: "Preview" }).click();
  await expect(dialog.getByRole("button", { name: apply, exact: true })).toBeVisible();
}
