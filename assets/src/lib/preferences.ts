import { createStore, useStore } from "./store";

const choices = {
  theme: ["auto", "light", "dark"],
  density: ["comfortable", "default", "compact"],
  timezone: ["utc", "browser"],
  locale: ["auto", "en_US", "pt_BR"],
  shortcuts: ["on", "off"],
  sidebar: ["open", "collapsed"],
} as const;

type Choices = typeof choices;
export type Preferences = { [Name in keyof Choices]: Choices[Name][number] };

const defaults: Preferences = {
  theme: "auto",
  density: "default",
  timezone: "utc",
  locale: "auto",
  shortcuts: "on",
  sidebar: "open",
};

const key = "malachi.console.preferences";

/** What this browser chose before. Anything it does not recognise falls back to the default. */
export function loadPreferences(): Preferences {
  let saved: Record<string, unknown> = {};
  try {
    saved = Object(JSON.parse(localStorage.getItem(key) ?? "{}"));
  } catch {
    // storage is off, or holds something else
  }
  const known = Object.entries(choices).filter(([name, values]) =>
    (values as readonly unknown[]).includes(saved[name]),
  );
  return { ...defaults, ...Object.fromEntries(known.map(([name]) => [name, saved[name]])) };
}

export const preferences = createStore(loadPreferences());

export function usePreferences() {
  return useStore(preferences);
}

export function setPreference<Name extends keyof Preferences>(name: Name, value: Preferences[Name]) {
  const next = { ...preferences.get(), [name]: value };
  preferences.set(next);
  try {
    localStorage.setItem(key, JSON.stringify(next));
  } catch {
    // the choice lasts as long as the page
  }
}

/** Puts the theme and the density on the document, and keeps them there. Returns how to stop. */
export function applyAppearance(): () => void {
  const system = window.matchMedia("(prefers-color-scheme: dark)");
  const apply = () => {
    const { theme, density } = preferences.get();
    const dark = theme === "dark" || (theme === "auto" && system.matches);
    const root = document.documentElement;
    root.dataset.theme = dark ? "dark" : "light";
    root.classList.toggle("density-comfortable", density === "comfortable");
    root.classList.toggle("density-compact", density === "compact");
  };
  apply();
  system.addEventListener("change", apply);
  const stop = preferences.subscribe(apply);
  return () => {
    system.removeEventListener("change", apply);
    stop();
  };
}
