import { HttpResponse, http } from "msw";
import { describe, expect, test, vi } from "vitest";
import keymap from "../keymap.json";
import paths from "../paths.json";
import { safeReturn, sections, sectionsFor, to } from "../sections";
import { account, answers, example, refuses, server } from "../test/api";
import { setSystemDark } from "../test/setup";
import {
  ApiError,
  endSession,
  login,
  logout,
  onSessionEnd,
  read,
  readUrl,
  startSession,
  UnreachableError,
} from "./api";
import { cn } from "./cn";
import { retryAfter } from "./events";
import { formatBytes, formatDuration, formatInt, formatTime, formatTotal } from "./format";
import { resolveLocale, translator } from "./i18n";
import { applyFavicon, clusterIcon, wantsDarkText } from "./identity";
import { parseJson, printJson } from "./json";
import { applyAppearance, loadPreferences, preferences, setPreference } from "./preferences";
import { mergeCoverage, shouldRetry } from "./queries";

const problem = (type: string, status: number, members = {}) =>
  new ApiError({ type, status, ...members } as ConstructorParameters<typeof ApiError>[0]);

describe("json", () => {
  test("an integer past what a number holds stays exact, both ways", () => {
    const text = '{\n  "big": 9007199254740993,\n  "small": 7,\n  "rate": 0.5\n}';
    expect(parseJson(text)).toEqual({ big: 9007199254740993n, small: 7, rate: 0.5 });
    expect(printJson(parseJson(text))).toBe(text);
    expect(printJson(undefined)).toBe("");
  });

  test("a text that looks like the mark of a bigint stays a text", () => {
    expect(printJson({ a: "int:5" })).toContain('"int:5"');
  });
});

describe("requests", () => {
  test("path parameters and queries are encoded, and an empty one is left out", () => {
    expect(readUrl("/api/v1/topics/{topic}/ranges", { params: { topic: "a/b ?" }, query: { page_token: "" } })).toBe(
      "/api/v1/topics/a%2Fb%20%3F/ranges",
    );
    expect(readUrl("/api/v1/groups/{group}", { params: { group: "g" }, query: { topic: "t&x" } })).toBe(
      "/api/v1/groups/g?topic=t%26x",
    );
  });

  test("a refusal carries the server's problem", async () => {
    server.use(refuses("/api/v1/topics", "errors.auth.missing_role", 403, { required_role: "viewer" }));
    await expect(read("/api/v1/topics")).rejects.toMatchObject({ status: 403, problem: { required_role: "viewer" } });
  });

  test.each(["<html>bad gateway</html>", '{"error": "no type"}', "null"])(
    "a proxy's own answer is unavailable: %s",
    async (body) => {
      server.use(http.get("*/api/v1/topics", () => new HttpResponse(body, { status: 502 })));
      await expect(read("/api/v1/topics")).rejects.toMatchObject({
        problem: { type: "errors.http.unavailable", status: 502 },
      });
    },
  );

  test("no answer at all is told from a refusal", async () => {
    server.use(http.get("*/api/v1/topics", () => HttpResponse.error()));
    await expect(read("/api/v1/topics")).rejects.toBeInstanceOf(UnreachableError);
  });

  test("the first 401 ends the session: nothing else is sent until the next login", async () => {
    let asked = 0;
    server.use(
      http.get("*/api/v1/flags", () => {
        asked += 1;
        return HttpResponse.json({ type: "errors.auth.session_expired", status: 401 }, { status: 401 });
      }),
      // a request in flight when the session ends
      http.get("*/api/v1/topics", () => new Promise(() => {})),
    );
    const ended = vi.fn();
    onSessionEnd(ended);
    const inFlight = read("/api/v1/topics");
    const both = Promise.allSettled([read("/api/v1/flags"), inFlight]);
    const [expired, stopped] = await both;
    expect(expired).toMatchObject({ reason: { status: 401 } });
    expect(stopped).toMatchObject({ reason: { name: "AbortError" } });
    await expect(read("/api/v1/flags")).rejects.toMatchObject({ name: "AbortError" });
    expect(asked).toBe(1);
    expect(ended).toHaveBeenCalledTimes(1);

    startSession();
    server.use(answers("/api/v1/flags", example("/api/v1/flags")));
    await expect(read("/api/v1/flags")).resolves.toBeDefined();
  });

  test("a caller can stop its own request without ending the session", async () => {
    const stop = new AbortController();
    const reading = read("/api/v1/topics", {}, stop.signal);
    stop.abort();
    await expect(reading).rejects.toMatchObject({ name: "AbortError" });
    await expect(read("/api/v1/topics")).resolves.toBeDefined();
  });

  test("a login sends the token it was given and opens the session again", async () => {
    let sent: unknown;
    endSession();
    server.use(
      http.post("*/login", async ({ request }) => {
        sent = await request.json();
        return HttpResponse.json({ s: "ok" });
      }),
    );
    await login("ana", "secret");
    expect(sent).toEqual({ username: "ana", password: "secret", csrf_token: "example" });
    await expect(read("/api/v1/me")).resolves.toBeDefined();
  });

  test("a logout stops the session here even when the node does not confirm it", async () => {
    server.use(refuses("/logout", "errors.auth.csrf_rejected", 403, {}, "post"));
    await expect(logout()).rejects.toBeInstanceOf(ApiError);
    await expect(read("/api/v1/me")).rejects.toMatchObject({ name: "AbortError" });
  });

  test("only what may answer next time is asked again", () => {
    expect(shouldRetry(0, new UnreachableError("down"))).toBe(true);
    expect(shouldRetry(0, problem("errors.http.unavailable", 503))).toBe(true);
    expect(shouldRetry(0, problem("errors.http.rate_limited", 429))).toBe(true);
    expect(shouldRetry(0, problem("errors.topics.not_found", 404))).toBe(false);
    expect(shouldRetry(0, new DOMException("", "AbortError"))).toBe(false);
    expect(shouldRetry(2, new UnreachableError("down"))).toBe(false);
  });

  test("a wait is the server's when it gives one, and never shorter than ours", () => {
    expect(retryAfter(problem("errors.http.rate_limited", 429, { retry_after_ms: 9000 }), 1000)).toBe(9000);
    expect(retryAfter(problem("errors.http.rate_limited", 429, { retry_after_ms: 10 }), 1000)).toBe(1000);
    expect(retryAfter(problem("errors.http.unavailable", 503), 1000)).toBe(1000);
    expect(retryAfter(new Error("x"), 1000)).toBe(1000);
  });

  test("the coverage of several pages is that of the worst", () => {
    expect(
      mergeCoverage([
        { stale: true, unanswered_nodes: ["a"], membership: { state: "unavailable" } },
        { complete: false, unanswered_nodes: ["a", "b"], unsupported_nodes: ["c"], sampled_at: "later" },
      ]),
    ).toEqual({
      complete: false,
      stale: true,
      unanswered_nodes: ["a", "b"],
      unsupported_nodes: ["c"],
      unanswered_coordinators: 0,
      sampled_at: "later",
      membership: { state: "unavailable" },
    });
    expect(mergeCoverage([])).toMatchObject({ complete: true, stale: false });
  });
});

describe("formatting", () => {
  test("numbers", () => {
    expect(formatInt(9007199254740993n)).toBe("9,007,199,254,740,993");
    expect(formatTotal({ count: 10_000, relation: "gte" })).toBe("10,000+");
    expect(formatTotal({ count: 3, relation: "eq" })).toBe("3");
    expect([0, 999, 1000, 1_024_000, 999_960, 5_000_000_000_000_000_000_000n].map(formatBytes)).toEqual([
      "0 B",
      "999 B",
      "1 KB",
      "1.02 MB",
      "1 MB",
      "5,000 EB",
    ]);
  });

  test("durations use one unit", () => {
    expect([4.213, 1400, 180_000, 7_300_000, 432_000_000].map(formatDuration)).toEqual([
      "4.21 ms",
      "1.4 s",
      "3 min",
      "2 h",
      "5 d",
    ]);
  });

  test("a time carries its offset", () => {
    expect(formatTime("2026-12-28T10:00:00.123Z", "utc")).toBe("2026-12-28T10:00:00Z");
    const offset = vi.spyOn(Date.prototype, "getTimezoneOffset");
    offset.mockReturnValue(180);
    expect(formatTime("2026-12-28T10:00:00Z", "browser")).toBe("2026-12-28T07:00:00-03:00");
    offset.mockReturnValue(-330);
    expect(formatTime("2026-12-28T10:00:00Z", "browser")).toBe("2026-12-28T15:30:00+05:30");
    offset.mockRestore();
    expect(formatTime("never", "utc")).toBe("never");
  });

  test("of two classes for one property the last wins", () => {
    expect(cn("px-2", false, "px-4")).toBe("px-4");
  });
});

describe("texts", () => {
  test("this browser's choice comes first, then the account's, then the browser's language", () => {
    expect(resolveLocale("pt_BR", "en_US", "en")).toBe("pt_BR");
    expect(resolveLocale("auto", "pt_BR", "en")).toBe("pt_BR");
    expect(resolveLocale("auto", null, "pt-PT")).toBe("pt_BR");
    expect(resolveLocale("auto", "de_DE", "de")).toBe("en_US");
  });

  test("zero is singular in Portuguese and plural in English", () => {
    const silent = (locale: "en_US" | "pt_BR", count: number) =>
      translator(locale).tCount("coverage.coordinators", count).split(",")[0];
    expect(silent("pt_BR", 0)).toBe("0 coordenador de grupos não respondeu");
    expect(silent("en_US", 0)).toBe("0 group coordinators did not answer");
    expect(silent("en_US", 1)).toBe("1 group coordinator did not answer");
  });

  test("a value is never read for placeholders, and a missing text shows its key", () => {
    const { t, tServer } = translator("en_US");
    expect(t("denied.role", { role: "%{required_role}", required_role: "x" })).toContain("%{required_role}");
    expect(t("denied.role")).toContain("%{role}");
    expect(tServer("errors.of.the.future")).toBe("errors.of.the.future");
  });
});

describe("preferences", () => {
  test("what is saved comes back, and what is not recognised is the default", () => {
    localStorage.setItem("malachi.console.preferences", '{"theme":"dark","density":"huge","extra":1}');
    expect(loadPreferences()).toMatchObject({ theme: "dark", density: "default" });
    localStorage.setItem("malachi.console.preferences", "not json");
    expect(loadPreferences()).toMatchObject({ theme: "auto" });
  });

  test("a browser that keeps nothing still applies the choice", () => {
    const refused = vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
      throw new Error("denied");
    });
    setPreference("theme", "light");
    refused.mockRestore();
    expect(preferences.get().theme).toBe("light");
  });

  test("the theme follows the system until one is chosen", () => {
    const root = document.documentElement;
    const stop = applyAppearance();
    expect(root.dataset.theme).toBe("light");
    setSystemDark(true);
    expect(root.dataset.theme).toBe("dark");
    setPreference("theme", "light");
    setPreference("density", "compact");
    expect(root.dataset.theme).toBe("light");
    expect(root).toHaveClass("density-compact");
    stop();
    setPreference("theme", "dark");
    expect(root.dataset.theme).toBe("light");
  });
});

describe("the cluster's identity", () => {
  test("an icon the console does not carry is the default", () => {
    expect(clusterIcon("nothing-like-it")).toBe(clusterIcon(null));
    expect(clusterIcon("flask")).not.toBe(clusterIcon(null));
  });

  // the colour an operator gave the cluster, which is no token of the design
  const configured = (digits: string) => `#${digits}`;

  test("the text on the colour is the one that reads", () => {
    expect(wantsDarkText(configured("ffffff"))).toBe(true);
    expect(wantsDarkText(configured("facc15"))).toBe(true);
    expect(wantsDarkText(configured("000000"))).toBe(false);
    expect(wantsDarkText(configured("1e3a8a"))).toBe(false);
  });

  test("the tab takes the colour, and only a colour", () => {
    applyFavicon(configured("2563eb"));
    document.head.innerHTML = '<link rel="icon" href="/logo.svg">';
    const icon = () => document.querySelector("link")?.getAttribute("href");
    applyFavicon(configured("2563eb"));
    expect(icon()).toContain(encodeURIComponent(`fill="${configured("2563eb")}"`));
    applyFavicon('"><script>');
    expect(icon()).toBe("/logo.svg");
    document.head.innerHTML = "";
  });
});

describe("sections", () => {
  test("no two actions share a key, and every section has one", () => {
    const keys = Object.values(keymap);
    expect(new Set(keys).size).toBe(keys.length);
    for (const { id } of sections) {
      expect(keymap).toHaveProperty(id);
      expect(paths).toHaveProperty(id);
    }
  });

  test("a section the account cannot use is not offered", () => {
    const seen = (capabilities: ReturnType<typeof account>["capabilities"]) =>
      sectionsFor(account({ capabilities })).map(({ id }) => id);
    expect(seen([])).toEqual(["settings"]);
    expect(seen(["read_cluster"])).not.toContain("records");
    expect(seen(["read_cluster", "inspect_records"])).toContain("records");
    expect(seen(["read_cluster"])).not.toContain("access");
  });

  test("an address encodes what it names", () => {
    expect(to("topic", { topic: "a/b" }, { tab: "x&y" })).toBe("/topics/a%2Fb?tab=x%26y");
  });

  test.each([
    [null, "/"],
    ["", "/"],
    ["/topics/a%2Fb?tab=segments", "/topics/a%2Fb?tab=segments"],
    ["https://evil.example/x", "/"],
    ["//evil.example/x", "/"],
    ["/\\evil.example", "/"],
    ["javascript:alert(1)", "/"],
    ["topics", "/"],
    ["/login?next=/login", "/"],
    ["//[", "/"],
    ["//a:b", "/"],
  ])("a login returns only inside the console: %s", (target, expected) => {
    expect(safeReturn(target)).toBe(expected);
  });
});
