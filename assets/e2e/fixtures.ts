import { test as base, expect, type Page } from "@playwright/test";

export { expect };

export const password = process.env.E2E_PASS ?? "";
export type Account = "admin" | "editor" | "viewer" | "nobody";
/** Where the session of an account is kept between tests. */
export const session = (account: Account) => `test-results/.auth/${account}.json`;

export async function signIn(page: Page, account: string, secret = password) {
  await page.getByLabel("Username").fill(account);
  await page.getByLabel("Password").fill(secret);
  await page.getByRole("button", { name: "Sign in" }).click();
}

/** A page that fails its test for anything the policy refuses, any uncaught error and any error in the console. */
export const test = base.extend<{ complaints: string[]; allowed: RegExp[] }>({
  // what a test provokes on purpose, a refused request above all, which the browser logs by itself
  allowed: [[], { option: true }],
  complaints: [
    async ({ context, allowed }, use) => {
      const complaints: string[] = [];
      await context.exposeFunction("reportViolation", (violation: string) => complaints.push(violation));
      await context.addInitScript(() => {
        document.addEventListener("securitypolicyviolation", ({ violatedDirective, blockedURI, sourceFile }) => {
          const { reportViolation } = window as unknown as { reportViolation: (violation: string) => void };
          reportViolation(
            `policy: ${violatedDirective} refused ${blockedURI || "inline"} of ${sourceFile || "the page"}`,
          );
        });
      });
      context.on("weberror", (error) => complaints.push(`uncaught: ${error.error().message}`));
      context.on("console", (message) => {
        if (message.type() === "error") complaints.push(`console: ${message.text()}`);
      });
      await use(complaints);
      expect(complaints.filter((complaint) => !allowed.some((pattern) => pattern.test(complaint)))).toEqual([]);
    },
    { auto: true },
  ],
});
