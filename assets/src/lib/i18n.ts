import { useMemo } from "react";
import en from "../generated/i18n/en_US.json";
import pt from "../generated/i18n/pt_BR.json";
import { usePreferences } from "./preferences";
import { createStore, useStore } from "./store";

export type Locale = "en_US" | "pt_BR";
export type TextKey = keyof typeof en;
/** A text with one form per plural category, `<name>.one` and `<name>.other`. */
export type PluralKey = TextKey extends infer Key ? (Key extends `${infer Name}.other` ? Name : never) : never;
export type Values = Record<string, unknown>;

const catalogues: Record<Locale, Record<string, string>> = { en_US: en, pt_BR: pt };
export const languageTag = (locale: Locale) => locale.replace("_", "-");

/** The locale the signed in account reports, until this browser chooses its own. */
export const accountLocale = createStore<string | null>(null);

export function resolveLocale(chosen: string, account: string | null, browser: string): Locale {
  if (chosen === "en_US" || chosen === "pt_BR") return chosen;
  if (account === "en_US" || account === "pt_BR") return account;
  return browser.toLowerCase().startsWith("pt") ? "pt_BR" : "en_US";
}

export function translator(locale: Locale) {
  const catalogue = catalogues[locale];
  const plural = new Intl.PluralRules(languageTag(locale));
  const number = new Intl.NumberFormat("en-US");

  // A key with no text shows as itself, so what is missing is seen. One pass, as on the server: a value is never
  // read for placeholders of its own.
  const text = (key: string, values: Values = {}) =>
    (catalogue[key] ?? key).replace(/%\{(\w+)\}/g, (placeholder, name: string) =>
      values[name] === undefined ? placeholder : String(values[name]),
    );

  return {
    locale,
    t: (key: TextKey, values?: Values) => text(key, values),
    /** The text of a key that came from the server. */
    tServer: text,
    /** The text for `count` things; `%{count}` is the count, grouped. */
    tCount: (key: PluralKey, count: number | bigint, values?: Values) => {
      const form = plural.select(Number(count)) === "one" ? "one" : "other";
      return text(`${key}.${form}`, { count: number.format(count), ...values });
    },
  };
}

export type Translator = ReturnType<typeof translator>;

export function useI18n(): Translator {
  const { locale } = usePreferences();
  const account = useStore(accountLocale);
  const resolved = resolveLocale(locale, account, navigator.language);
  return useMemo(() => translator(resolved), [resolved]);
}
