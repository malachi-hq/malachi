import { expect, session, test } from "./fixtures";
import { command, Tui } from "./tui";

test.describe("malachi-tui", () => {
  test.skip(command === "", "E2E_TUI names no command");
  test.use({ storageState: session("admin") });

  let tui: Tui | undefined;
  test.afterEach(() => {
    tui?.kill();
  });

  test("signs in through the browser and shows the ten sections", async ({ page }) => {
    tui = new Tui();
    await tui.signIn(page, "e2e-admin");
    // each with something only the data of this node could fill
    await tui.shows(/1 Overview.*e2e-admin \(admin\)/);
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
      tui.press(key);
      await tui.shows(new RegExp(`${key} ${title} .*e2e-admin[\\s\\S]*${holds}`));
    }

    // a search, which this role may make, on the topic that is chosen
    tui.press("6");
    await tui.shows("Search to see records");
    tui.press("t");
    await tui.shows("enter choose");
    tui.press("orders\r");
    await tui.shows(/Topic orders/);
    tui.press("\r");
    await tui.shows(/orders-300/);

    expect(await tui.quit()).toBe(0);
  });
});
