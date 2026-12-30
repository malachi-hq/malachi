import { expect, session, test } from "../fixtures";
import { command, Tui } from "../tui";

// What malachi-tui changes, against the node: each change previewed and confirmed there, and found again through the
// console's API.
test.describe("malachi-tui", () => {
  test.skip(command === "", "E2E_TUI names no command");
  test.use({ storageState: session("admin") });

  let tui: Tui | undefined;
  test.afterEach(() => {
    tui?.kill();
  });

  test("sends a record, finds and copies it, and binds and deletes a topic", async ({ page }) => {
    test.setTimeout(90_000);
    tui = new Tui();
    await tui.signIn(page, "e2e-admin");
    tui.press("2");
    await tui.shows("e2e-typed");
    tui.press("/e2e-typed\r");
    await tui.shows(/\/e2e-typed {2}1 \/ /);

    tui.press("n");
    await tui.shows("Send a record to e2e-typed");
    tui.press('from-the-terminal\t\t\u001b[200~{\r\t"id": 9007199254740993\r}\u001b[201~');
    await tui.shows("9007199254740993");
    tui.press("\t\t\t\r");
    await tui.shows(/Goes to {2}range \d/);
    tui.press("\t\r");
    await tui.shows(/Sent to range \d/);
    // the button after the way out opens it
    tui.press("\t\r");
    await tui.shows(/6 Records[\s\S]*from-the-terminal/);
    tui.press("y");
    await tui.shows("clipboard");
    const copied = [...tui.sent.matchAll(/␛\]52;c;([^␇]*)␇/g)].map(([, text = ""]) => atob(text));
    expect(copied).toEqual(["from-the-terminal"]);
    const stored = await page.request.get("/api/v1/records?topic=e2e-typed&seek=earliest");
    expect((await stored.text()).match(/from-the-terminal/g)).toHaveLength(1);

    tui.press("\u001b");
    await tui.shows(/2 Topics[\s\S]*\/e2e-typed/);
    tui.press("b");
    await tui.shows("Bind e2e-typed to a policy");
    await tui.shows("short-lived");
    // up to the first there is, which is none, and down to the one that is wanted
    tui.press("\u001b[A\u001b[A\u001b[A");
    for (let tries = 0; tries < 5 && !tui.text().includes("[short-lived]"); tries += 1) {
      tui.press("\u001b[B");
      await page.waitForTimeout(200);
    }
    await tui.shows("[short-lived]");
    tui.press("\t\t\r");
    await tui.shows("Applied as soon as you confirm");
    tui.press("\t\r");
    await tui.shows("Bind e2e-typed to a policy: applied");
    tui.press("\r");
    const topics = async () => (await (await page.request.get("/api/v1/topics?page_size=1000")).json()).topics;
    await expect.poll(topics).toContainEqual(expect.objectContaining({ name: "e2e-typed", policy: "short-lived" }));

    tui.press("d");
    await tui.shows("Type e2e-typed to confirm");
    tui.press("e2e-typed\t\t\r");
    await tui.shows("Delete the topic e2e-typed: applied");
    tui.press("\r");
    await expect
      .poll(async () => (await topics()).map(({ name }: { name: string }) => name))
      .not.toContain("e2e-typed");
    expect(await tui.quit()).toBe(0);
  });
});
