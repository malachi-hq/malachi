import { defineConfig } from "@playwright/test";

// Against a node that runs a release with the bundle in it and the data of e2e/seed.exs:
//
//   E2E_URL=http://localhost:4041 E2E_PASS=... npx playwright test
//
// E2E_CHROMIUM names a browser already installed, for a machine whose version is not the pinned one.
const { E2E_URL = "http://localhost:4041", E2E_CHROMIUM } = process.env;

export default defineConfig({
  testDir: "e2e",
  outputDir: "test-results",
  // One after another: the node counts the logins and the requests of an address, and so do the tests.
  workers: 1,
  forbidOnly: Boolean(process.env.CI),
  retries: 0,
  timeout: 30_000,
  expect: { timeout: 10_000 },
  reporter: [["list"], ["html", { open: "never" }]],
  use: {
    baseURL: E2E_URL,
    locale: "en-US",
    viewport: { width: 1360, height: 860 },
    screenshot: "only-on-failure",
    trace: "retain-on-failure",
    ...(E2E_CHROMIUM ? { launchOptions: { executablePath: E2E_CHROMIUM } } : {}),
  },
  projects: [
    { name: "accounts", testMatch: "accounts.setup.ts" },
    { name: "console", testMatch: "*.spec.ts", testIgnore: "login.spec.ts", dependencies: ["accounts"] },
    // Last, because it spends the logins this address has for a minute.
    { name: "login", testMatch: "login.spec.ts", dependencies: ["console"] },
  ],
});
