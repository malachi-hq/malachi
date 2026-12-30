import { type ChildProcess, spawn } from "node:child_process";
import { expect, session, test } from "./fixtures";

// malachi-tui against the node, its login approved in the browser. E2E_TUI is the command that runs it in a terminal of
// 120 columns and 40 rows, for a shell; without it there is nothing to test here.
const command = process.env.E2E_TUI ?? "";

// The two control characters that delimit a terminal's codes, as the visible signs that stand for them: a pattern may
// not hold the characters themselves.
const visible = (sent: string) => sent.replaceAll(String.fromCharCode(27), "␛").replaceAll(String.fromCharCode(7), "␇");

/** What a terminal shows of what it is sent: enough of one for a program that says where each text goes. */
class Screen {
  private rows = Array.from({ length: 40 }, () => Array<string>(120).fill(" "));
  private row = 0;
  private column = 0;
  private rest = "";

  write(sent: string) {
    const text = this.rest + visible(sent);
    // a code whose end has not come yet waits for it
    const open = text.match(/␛(?:\[[0-?]*|\][^␇␛]*␛?|)$/)?.index ?? text.length;
    this.rest = text.slice(open);
    const parts = /␛\[([0-?]*)([@-~])|␛\][^␇␛]*(?:␇|␛\\)|␛.|([^␛])/gu;
    for (const [, parameters = "", code, character] of text.slice(0, open).matchAll(parts)) {
      if (code === "H") {
        const [row = 1, column = 1] = parameters.split(";").map((parameter) => Number(parameter) || 1);
        this.row = row - 1;
        this.column = column - 1;
      } else if (code === "J") {
        for (const row of this.rows) row.fill(" ");
      } else if (character && character >= " ") {
        const row = this.rows[this.row];
        if (row && this.column < row.length) row[this.column] = character;
        this.column += 1;
      }
    }
  }

  text() {
    return this.rows.map((row) => row.join("").trimEnd()).join("\n");
  }
}

test.describe("malachi-tui", () => {
  test.skip(command === "", "E2E_TUI names no command");
  test.use({ storageState: session("admin") });

  let tui: ChildProcess | undefined;
  test.afterEach(() => {
    tui?.kill();
  });

  test("signs in through the browser and shows the ten sections", async ({ page }) => {
    const screen = new Screen();
    tui = spawn("sh", ["-c", command], { stdio: ["pipe", "pipe", "inherit"] });
    tui.stdout?.setEncoding("utf8").on("data", (sent: string) => screen.write(sent));
    const ended = new Promise<number | null>((resolve) => tui?.on("exit", resolve));
    const press = (keys: string) => tui?.stdin?.write(keys);
    const shows = (text: string | RegExp) => expect.poll(() => screen.text(), { timeout: 15_000 }).toMatch(text);

    // the address is the only thing that starts at the first column, over as many lines as it needs
    const address = () =>
      screen
        .text()
        .match(/^http\S*(?:\n\S+)*/m)?.[0]
        .replaceAll("\n", "") ?? "";
    await expect.poll(address, { timeout: 15_000 }).toMatch(/&state=[\w-]{43}$/);
    await page.goto(address());
    await page.getByRole("button", { name: "Approve the login" }).click();
    press(await page.getByRole("status").locator("code").innerText());
    await shows(/Code {2}•{43}/);
    press("\r");

    // each with something only the data of this node could fill
    await shows(/1 Overview.*e2e-admin \(admin\)/);
    for (const [key, title, holds] of [
      ["2", "Topics", "payments"],
      ["3", "Ranges", "Lineage depth 1"],
      ["4", "Segments", "Copies"],
      ["5", "Consumers", "ledger"],
      ["6", "Records", "Search to see records"],
      ["7", "Cluster", "alive"],
      ["8", "Signals", "Retention is not running"],
      ["9", "Access", "e2e-viewer"],
      ["0", "Settings", "Shapes"],
      ["1", "Overview", "Nodes now"],
    ] as const) {
      press(key);
      await shows(new RegExp(`${key} ${title} .*e2e-admin[\\s\\S]*${holds}`));
    }

    // a search, which this role may make, on the topic that is chosen
    press("6");
    await shows("Search to see records");
    press("t");
    await shows("enter choose");
    press("orders\r");
    await shows(/Topic orders/);
    press("\r");
    await shows(/orders-300/);

    press("q");
    tui.stdin?.end();
    expect(await ended).toBe(0);
  });
});
