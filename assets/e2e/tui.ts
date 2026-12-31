import { type ChildProcess, spawn } from "node:child_process";
import type { Page } from "@playwright/test";
import { expect } from "./fixtures";

/**
 * The command that runs malachi-tui in a terminal of 120 columns and 40 rows, for a shell. Without it there is nothing
 * to test here.
 */
export const command = process.env.E2E_TUI ?? "";

// The two control characters that delimit a terminal's codes, as the visible signs that stand for them: a pattern may
// not hold the characters themselves.
const visible = (sent: string) => sent.replaceAll(String.fromCharCode(27), "␛").replaceAll(String.fromCharCode(7), "␇");

/** What a terminal shows of what it is sent: enough of one for a program that says where each text goes. */
export class Screen {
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

/** malachi-tui against the node. */
export class Tui {
  private readonly screen = new Screen();
  private readonly program: ChildProcess;
  private readonly ended: Promise<number | null>;
  /** Everything the terminal was sent, with the signs that stand for its codes. */
  sent = "";

  constructor() {
    this.program = spawn("sh", ["-c", command], { stdio: ["pipe", "pipe", "inherit"] });
    this.program.stdout?.setEncoding("utf8").on("data", (sent: string) => {
      this.screen.write(sent);
      this.sent += visible(sent);
    });
    this.ended = new Promise((resolve) => this.program.on("exit", resolve));
  }

  text() {
    return this.screen.text();
  }

  press(keys: string) {
    this.program.stdin?.write(keys);
  }

  shows(text: string | RegExp) {
    return expect.poll(() => this.text(), { timeout: 15_000 }).toMatch(text);
  }

  /** Signs in through the browser of `page`, whose account approves it. */
  async signIn(page: Page, account: string) {
    // the address is the only thing that starts at the first column, over as many lines as it needs
    const address = () =>
      this.text()
        .match(/^http\S*(?:\n\S+)*/m)?.[0]
        .replaceAll("\n", "") ?? "";
    await expect.poll(address, { timeout: 15_000 }).toMatch(/&state=[\w-]{43}$/);
    await page.goto(address());
    await page.getByRole("button", { name: "Approve the login" }).click();
    this.press(await page.getByRole("status").locator("code").innerText());
    await this.shows(/Code {2}•{43}/);
    this.press("\r");
    await this.shows(new RegExp(`1 Overview.*${account} `));
  }

  /** Quits, and answers how the program ended. */
  quit() {
    this.press("q");
    this.program.stdin?.end();
    return this.ended;
  }

  kill() {
    this.program.kill();
  }
}
