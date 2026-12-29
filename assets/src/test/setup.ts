import "@testing-library/jest-dom/vitest";
import { cleanup, configure } from "@testing-library/react";
import { afterAll, afterEach, beforeAll, beforeEach } from "vitest";
import { onSessionEnd, startSession } from "../lib/api";
import { accountLocale } from "../lib/i18n";
import { loadPreferences, preferences } from "../lib/preferences";
import { installStreams, resetStreams, server } from "./api";

configure({ asyncUtilTimeout: 5000 });

// What a browser has and jsdom does not.
const dark = { matches: false, listeners: new Set<() => void>() };
export function setSystemDark(matches: boolean) {
  dark.matches = matches;
  for (const listener of dark.listeners) listener();
}
Object.defineProperty(window, "matchMedia", {
  value: (query: string) => ({
    get matches() {
      return query.includes("dark") && dark.matches;
    },
    media: query,
    addEventListener: (_: string, listener: () => void) => dark.listeners.add(listener),
    removeEventListener: (_: string, listener: () => void) => dark.listeners.delete(listener),
  }),
});
window.ResizeObserver ??= class {
  observe() {}
  unobserve() {}
  disconnect() {}
};
window.IntersectionObserver ??= class {
  root = null;
  rootMargin = "";
  scrollMargin = "";
  thresholds = [];
  observe() {}
  unobserve() {}
  disconnect() {}
  takeRecords() {
    return [];
  }
};
Element.prototype.scrollIntoView ??= () => {};
Element.prototype.getAnimations ??= () => [];

beforeAll(() => {
  server.listen({ onUnhandledFrame: "error" });
  installStreams();
});
beforeEach(() => {
  resetStreams();
  localStorage.clear();
  preferences.set(loadPreferences());
  accountLocale.set(null);
  startSession();
});
afterEach(() => {
  cleanup();
  server.resetHandlers();
  onSessionEnd(() => {});
  setSystemDark(false);
});
afterAll(() => server.close());
