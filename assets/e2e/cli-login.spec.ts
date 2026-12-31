import { createHash, randomBytes } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import AxeBuilder from "@axe-core/playwright";
import { expect, session, test } from "./fixtures";

// What malachi-tui does, without it: it invents the verifier, opens this address and waits on its own port.
const secret = () => randomBytes(32).toString("base64url");
const pkce = () => {
  const verifier = secret();
  return { verifier, challenge: createHash("sha256").update(verifier).digest("base64url") };
};

/** Listens as the terminal does, and says what the browser asked for. */
async function terminal() {
  let arrived: (url: URL) => void = () => {};
  const asked = new Promise<URL>((resolve) => {
    arrived = resolve;
  });
  const server = createServer((request, response) => {
    const url = new URL(request.url ?? "/", "http://127.0.0.1");
    // the browser asks for an icon as well
    if (url.pathname === "/callback") arrived(url);
    response.end("You can close this page.");
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return { port: (server.address() as AddressInfo).port, asked, close: () => server.close() };
}

for (const theme of ["light", "dark"] as const) {
  test.describe(theme, () => {
    test.use({ colorScheme: theme, storageState: session("viewer") });

    test("a terminal's login is approved and goes back to its port", async ({ page, request, baseURL }) => {
      const { verifier, challenge } = pkce();
      const state = secret();
      const listener = await terminal();
      await page.goto(`/authorize-cli?${new URLSearchParams({ challenge, state, port: String(listener.port) })}`);
      const approve = page.getByRole("button", { name: "Approve the login" });
      await expect(approve).toBeVisible();
      await expect(page.getByRole("definition").filter({ hasText: "e2e-viewer" })).toBeVisible();
      await page.screenshot({ path: `test-results/screens/${theme}-authorize-cli.png` });
      const { violations } = await new AxeBuilder({ page }).analyze();
      expect(violations.filter(({ impact }) => impact === "serious" || impact === "critical")).toEqual([]);

      await approve.click();
      await expect(page).toHaveURL(new RegExp(`^http://127\\.0\\.0\\.1:${listener.port}/callback\\?`));
      const came = await listener.asked;
      listener.close();
      expect(came.searchParams.get("state")).toBe(state);

      const answer = await request.post("/cli/token", { data: { code: came.searchParams.get("code"), verifier } });
      expect(answer.status()).toBe(200);
      const { token } = (await answer.json()) as { token: string };
      const as = (path: string, method = "GET") =>
        fetch(new URL(path, baseURL), {
          method,
          headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
          ...(method === "POST" ? { body: "{}" } : {}),
        });
      expect(await (await as("/api/v1/me")).json()).toMatchObject({ username: "e2e-viewer", role: "viewer" });
      const refused = await as("/cli/authorize", "POST");
      expect(refused.status).toBe(403);
      expect(await refused.json()).toMatchObject({ type: "errors.auth.terminal_cannot_approve" });
      expect((await as("/logout", "POST")).status).toBe(200);
      expect((await as("/api/v1/me")).status).toBe(401);
    });
  });
}

test.describe("a terminal that listens nowhere", () => {
  test.use({ storageState: session("viewer") });
  test("is given a code to paste", async ({ page, request }) => {
    const { verifier, challenge } = pkce();
    await page.goto(`/authorize-cli?${new URLSearchParams({ challenge, state: secret() })}`);
    await page.getByRole("button", { name: "Approve the login" }).click();
    const code = await page.getByRole("status").locator("code").innerText();
    expect(code).toMatch(/^[\w-]{43}$/);
    expect((await request.post("/cli/token", { data: { code, verifier } })).status()).toBe(200);
  });
});
