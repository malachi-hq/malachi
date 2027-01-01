import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, test, vi } from "vitest";
import type { Topic } from "./generated/api";
import { live } from "./lib/live";
import { preferences, setPreference } from "./lib/preferences";
import { account, answers, open, refuses, server, streams } from "./test/api";

const nav = () => screen.findByRole("navigation", { name: "Sections" });

describe("the login", () => {
  const signIn = async (user = userEvent.setup()) => {
    await user.type(await screen.findByLabelText("Username"), "ana");
    await user.type(screen.getByLabelText("Password"), "secret");
    await user.click(screen.getByRole("button", { name: "Sign in" }));
  };

  test("a right password goes back to the screen that asked for it", async () => {
    server.use(http.post("*/login", () => HttpResponse.json({ s: "ok" })));
    const { router } = open("/login?next=%2Fsettings");
    // whose cluster this is, is for those who are in
    expect(screen.queryByText("staging")).not.toBeInTheDocument();
    await signIn();
    await waitFor(() => expect(router.state.location.pathname).toBe("/settings"));
    expect(await screen.findByText("staging", { selector: "a" })).toBeInTheDocument();
  });

  test("a right one with nowhere it can go back to goes to the first screen", async () => {
    server.use(http.post("*/login", () => HttpResponse.json({ s: "ok" })));
    const { router } = open("/login?next=//[");
    await signIn();
    await waitFor(() => expect(router.state.location.pathname).toBe("/"));
  });

  test("a wrong one says so and stays", async () => {
    server.use(refuses("/login", "errors.auth.invalid_credentials", 401, {}, "post"));
    const { router } = open("/login");
    await signIn();
    expect(await screen.findByRole("alert")).toHaveTextContent("The username or password is wrong.");
    expect(router.state.location.pathname).toBe("/login");
  });

  test("a spent budget says how long to wait, and lets go when it is over", async () => {
    server.use(refuses("/login", "errors.http.rate_limited", 429, { retry_after_ms: 1500 }, "post"));
    open("/login");
    await signIn();
    expect(await screen.findByRole("button", { name: /Wait [12] s/ })).toBeDisabled();
    expect(await screen.findByRole("button", { name: "Sign in" })).toBeEnabled();
  });

  test("only a text of the catalogue is shown as the reason", async () => {
    open("/login?reason=errors.auth.session_expired");
    expect(await screen.findByText("Your session expired. Sign in again.")).toBeInTheDocument();
    open("/login?reason=errors.auth.call%20555%20now");
    expect(screen.queryByText(/555/)).not.toBeInTheDocument();
  });
});

describe("the shell", () => {
  test("a session that is over asks for the login once, keeping the place", async () => {
    let asked = 0;
    server.use(
      http.get("*/api/v1/me", () => {
        asked += 1;
        return HttpResponse.json({ type: "errors.auth.session_expired", status: 401 }, { status: 401 });
      }),
    );
    const { router } = open("/settings?x=1");
    await waitFor(() => expect(router.state.location.pathname).toBe("/login"));
    const search = new URLSearchParams(router.state.location.search);
    expect(Object.fromEntries(search)).toEqual({ next: "/settings?x=1", reason: "errors.auth.session_expired" });
    expect(asked).toBe(1);
  });

  test("whoever never signed in is asked without a reason", async () => {
    server.use(refuses("/api/v1/me", "errors.auth.unauthenticated", 401));
    const { router } = open("/settings");
    await waitFor(() => expect(router.state.location.search).toBe("?next=%2Fsettings"));
  });

  test("a node that cannot say who is asking can be asked again", async () => {
    server.use(refuses("/api/v1/me", "errors.auth.isolated" as never, 404));
    open("/settings");
    expect(await screen.findByRole("alert")).toHaveTextContent("The console could not start");
    server.use(answers("/api/v1/me", account()));
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await nav()).toBeInTheDocument();
  });

  test("the sections are the ones the role reaches", async () => {
    server.use(answers("/api/v1/me", account({ role: "viewer", capabilities: ["read_cluster"] })));
    open("/settings");
    const links = within(await nav())
      .getAllByRole("link")
      .map((link) => link.getAttribute("href"));
    expect(links).toContain("/topics");
    expect(links).not.toContain("/records");
    expect(links).not.toContain("/access");
  });

  test("the cluster's name, colour and icon come from the account", async () => {
    document.head.innerHTML = '<link rel="icon" href="/logo.svg">';
    const favicon = () => document.querySelector("link")?.getAttribute("href");
    const { cluster } = account();
    const { unmount } = open("/settings");
    const sidebar = (await nav()).closest("aside") as HTMLElement;
    const tile = within(sidebar).getByText(String(cluster.name)).previousElementSibling as HTMLElement;
    expect(tile).toHaveStyle({ backgroundColor: String(cluster.color) });
    expect(tile.querySelector("svg")).toHaveClass("lucide-flask-conical");
    expect(favicon()).toContain(encodeURIComponent(`fill="${cluster.color}"`));
    unmount();
    expect(favicon()).toBe("/logo.svg");
    document.head.innerHTML = "";
  });

  test("a cluster nobody named has the console's own", async () => {
    server.use(answers("/api/v1/me", account({ cluster: { name: null, color: null, icon: null } })));
    open("/settings");
    const tile = within((await nav()).closest("aside") as HTMLElement).getByText("cluster").previousElementSibling;
    expect(tile).not.toHaveAttribute("style");
    expect(tile?.querySelector("svg")).toHaveClass("lucide-box");
  });

  test("an address of no screen says so and leads back", async () => {
    open("/nowhere");
    expect(await screen.findByRole("link", { name: "Back to Overview" })).toHaveAttribute("href", "/");
  });

  /** The node's live view, once it told which checks fail, or null before it did. */
  const told = (failing: string[] | null) => {
    const reads = !failing?.some((check) => ["broker", "metadata_read"].includes(check));
    const serving = failing && { reads, writes: failing.length === 0, failing };
    streams("/api/v1/stream", [
      { event: "snapshot", id: "e.1", data: { system: {}, topics: [], available: true, serving } },
    ]);
  };

  test("the live view shows its state, and pauses and resumes", async () => {
    told([]);
    open("/settings");
    const shape = (await screen.findByText("Live")).firstElementChild;
    expect(shape).toHaveClass("live-pulse", "bg-state-active");
    await userEvent.click(screen.getByRole("button", { name: "Pause the live view" }));
    expect(screen.getByText("Paused")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Resume the live view" }));
    expect(await screen.findByText("Live")).toBeInTheDocument();
  });

  test("a node that has not told is connecting", async () => {
    told(null);
    open("/settings");
    const chip = await screen.findByText("Connecting");
    await waitFor(() => expect(live.get()).toMatchObject({ status: "live", loaded: true }));
    expect(chip).toHaveTextContent("Connecting");
    expect(chip.firstElementChild).not.toHaveClass("live-pulse");
  });

  test.each([
    [["control_plane"], "Down, writes: this node cannot reach a quorum of part of the control plane."],
    [["replica_floor"], "Down, writes: too few nodes are alive to open a segment."],
    [["active_segments"], "Down, writes: a segment this node leads cannot take a write."],
    [["broker", "control_plane"], "Down, reads and writes: the broker of this node does not answer."],
    [["metadata_read"], "Down, reads and writes: this node has not read all its metadata yet."],
  ])("a node that fails %s is down, says why and stands still", async (failing, reason) => {
    told(failing);
    open("/settings");
    const chip = await screen.findByTitle(reason);
    expect(chip).toHaveTextContent(/^Down$/);
    expect(chip.firstElementChild).toHaveClass("bg-state-damaged");
    expect(chip.firstElementChild).not.toHaveClass("live-pulse");
  });

  test("the sidebar folds, and stays folded", async () => {
    open("/settings");
    await userEvent.click(await screen.findByRole("button", { name: "Toggle the sidebar" }));
    expect(screen.getByRole("button", { name: "Toggle the sidebar" })).toHaveAttribute("aria-expanded", "false");
    expect(localStorage.getItem("malachi.console.preferences")).toContain('"sidebar":"collapsed"');
  });

  test("the bar reads again, opens the search and changes the theme", async () => {
    let asked = 0;
    server.use(
      http.get("*/api/v1/me", () => {
        asked += 1;
        return HttpResponse.json(account());
      }),
    );
    const { router } = open("/signals");
    await userEvent.click(await screen.findByRole("button", { name: "Refresh" }));
    await waitFor(() => expect(asked).toBe(2));

    await userEvent.click(screen.getByRole("button", { name: "Dark" }));
    expect(screen.getByRole("button", { name: "Dark" })).toHaveAttribute("aria-pressed", "true");
    await userEvent.click(screen.getByRole("button", { name: /^Search/ }));
    await userEvent.type(await screen.findByPlaceholderText(/Go to a section/), "settings{Enter}");
    await waitFor(() => expect(router.state.location.pathname).toBe("/settings"));
  });

  test("the account's menu leads to the settings", async () => {
    const { router } = open("/signals");
    await userEvent.click(await screen.findByRole("button", { name: "Account of ana" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Settings" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/settings"));
  });

  test("the first stop of the keyboard skips to the content", async () => {
    open("/settings");
    await screen.findByRole("heading", { name: "Appearance" });
    await userEvent.tab();
    expect(document.activeElement).toHaveTextContent("Skip to");
  });

  test("the language changes on the spot", async () => {
    open("/settings");
    await userEvent.click(await screen.findByRole("button", { name: "Language" }));
    await userEvent.click(await screen.findByRole("menuitemradio", { name: "Português" }));
    expect(await screen.findByRole("heading", { name: "Aparência" })).toBeInTheDocument();
  });
});

describe("signing out", () => {
  const signOut = async () => {
    await userEvent.click(await screen.findByRole("button", { name: "Account of ana" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Sign out" }));
  };

  test("goes to the login, and the next account is asked for afresh", async () => {
    server.use(
      http.post("*/logout", () => HttpResponse.json({ s: "ok" })),
      http.post("*/login", () => HttpResponse.json({ s: "ok" })),
    );
    const { router } = open("/settings");
    await signOut();
    await waitFor(() => expect(router.state.location.pathname).toBe("/login"));
    server.use(answers("/api/v1/me", account({ username: "bia", role: "viewer", capabilities: ["read_cluster"] })));
    await userEvent.type(await screen.findByLabelText("Username"), "bia");
    await userEvent.type(screen.getByLabelText("Password"), "x");
    await userEvent.click(screen.getByRole("button", { name: "Sign in" }));
    expect(await screen.findByRole("button", { name: "Account of bia" })).toBeInTheDocument();
  });

  test("a session that expired leaves nothing of its account to the next one", async () => {
    server.use(http.post("*/login", () => HttpResponse.json({ s: "ok" })));
    const { router } = open("/settings");
    await screen.findByRole("button", { name: "Account of ana" });
    server.use(refuses("/api/v1/me", "errors.auth.session_expired", 401));
    await userEvent.click(screen.getByRole("button", { name: "Refresh" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/login"));

    // the answer about who came next is still on its way: a console that remembered ana would show ana's meanwhile
    let tell = () => {};
    const told = new Promise<void>((resolve) => {
      tell = resolve;
    });
    server.use(
      http.get("*/api/v1/me", async () => {
        await told;
        return HttpResponse.json(account({ username: "bia" }));
      }),
    );
    await userEvent.type(await screen.findByLabelText("Username"), "bia");
    await userEvent.type(screen.getByLabelText("Password"), "x");
    await userEvent.click(screen.getByRole("button", { name: "Sign in" }));
    expect(await screen.findByRole("status", { name: /console/ })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Account of ana" })).not.toBeInTheDocument();
    tell();
    expect(await screen.findByRole("button", { name: "Account of bia" })).toBeInTheDocument();
  });

  test("a node that does not confirm it is said, and dismissed", async () => {
    server.use(http.post("*/logout", () => HttpResponse.error()));
    const { router } = open("/settings");
    await signOut();
    await waitFor(() => expect(router.state.location.pathname).toBe("/login"));
    expect(await screen.findByText("The node did not confirm the sign out")).toBeInTheDocument();
    await userEvent.click(screen.getByLabelText("Close"));
    await waitFor(() => expect(screen.queryByText("The node did not confirm the sign out")).not.toBeInTheDocument());
  });

  test("with authentication off there is nothing to sign out of", async () => {
    server.use(answers("/api/v1/me", account({ username: null, authenticated: false })));
    open("/settings");
    await userEvent.click(await screen.findByRole("button", { name: "Account of authentication is off" }));
    expect(await screen.findByRole("menuitem", { name: "Settings" })).toBeInTheDocument();
    expect(screen.queryByRole("menuitem", { name: "Sign out" })).not.toBeInTheDocument();
  });
});

describe("the keyboard", () => {
  beforeEach(() => {
    streams("/api/v1/stream", [
      {
        event: "snapshot",
        id: "e.1",
        data: { system: {}, topics: [{ name: "orders", groups: ["billing"] } as Topic], available: true },
      },
    ]);
  });

  test("a digit opens its section, and moves the focus to the content", async () => {
    const { router } = open("/settings");
    await nav();
    await userEvent.keyboard("2");
    await waitFor(() => expect(router.state.location.pathname).toBe("/topics"));
    await waitFor(() => expect(screen.getByRole("main")).toHaveFocus());
  });

  test("a section out of reach has no key, and neither has anything when they are off", async () => {
    server.use(answers("/api/v1/me", account({ role: "viewer", capabilities: ["read_cluster"] })));
    const { router } = open("/settings");
    await nav();
    await userEvent.keyboard("9");
    expect(router.state.location.pathname).toBe("/settings");
    setPreference("shortcuts", "off");
    await waitFor(() => expect(preferences.get().shortcuts).toBe("off"));
    await screen.findByRole("heading", { name: "Appearance" });
    await userEvent.keyboard("2");
    expect(router.state.location.pathname).toBe("/settings");
  });

  test("r reads again, and p pauses", async () => {
    let asked = 0;
    server.use(
      http.get("*/api/v1/me", () => {
        asked += 1;
        return HttpResponse.json(account());
      }),
    );
    open("/settings");
    await nav();
    await userEvent.keyboard("r");
    await waitFor(() => expect(asked).toBe(2));
    await waitFor(() => expect(live.get().status).toBe("live"));
    await userEvent.keyboard("p");
    expect(live.get().status).toBe("paused");
  });

  test("the palette goes to a section, a topic or a group by name", async () => {
    const { router } = open("/settings");
    await nav();
    await waitFor(() => expect(live.get().loaded).toBe(true));
    await userEvent.keyboard("{Control>}k{/Control}");
    await userEvent.type(await screen.findByPlaceholderText(/Go to a section/), "orders{Enter}");
    await waitFor(() => expect(router.state.location.pathname).toBe("/topics/orders"));
    await userEvent.click(await screen.findByRole("button", { name: "Close" }));

    await userEvent.click(screen.getByRole("button", { name: /Search/ }));
    await userEvent.type(await screen.findByPlaceholderText(/Go to a section/), "billing{Enter}");
    await waitFor(() => expect(router.state.location.pathname).toBe("/consumers/billing"));
    expect(router.state.location.search).toBe("?topic=orders");
    await userEvent.click(await screen.findByRole("button", { name: "Close" }));

    await userEvent.click(screen.getByRole("button", { name: /Search/ }));
    await userEvent.type(await screen.findByPlaceholderText(/Go to a section/), "zzz");
    expect(await screen.findByText("Nothing matches")).toBeInTheDocument();
    await userEvent.clear(screen.getByPlaceholderText(/Go to a section/));
    await userEvent.click(screen.getByRole("option", { name: /Refresh/ }));
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  });
});

describe("settings", () => {
  test("every choice applies, and the release and the notices are named", async () => {
    open("/settings");
    await userEvent.click(await screen.findByRole("button", { name: "Compact" }));
    expect(preferences.get().density).toBe("compact");
    // pressing the chosen one again leaves it chosen
    await userEvent.click(screen.getByRole("button", { name: "Compact" }));
    expect(preferences.get().density).toBe("compact");
    await userEvent.click(screen.getByRole("button", { name: "Off" }));
    expect(preferences.get().shortcuts).toBe("off");
    expect(await screen.findByText(/malachi@node-1/)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "third-party-licenses.txt" })).toHaveAttribute(
      "href",
      "/third-party-licenses.txt",
    );
  });

  test("an account with no role still has its settings, and reads nothing of the cluster", async () => {
    const asked = vi.fn();
    server.use(
      answers("/api/v1/me", account({ role: null, capabilities: [], permissions: [], username: null })),
      http.get("*/api/v1/cluster", asked),
    );
    open("/settings");
    expect(await screen.findByText("no console role")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Pause the live view" })).not.toBeInTheDocument();
    expect(asked).not.toHaveBeenCalled();
  });
});
