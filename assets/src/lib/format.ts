import type { Int, Total } from "../generated/api";
import type { Preferences } from "./preferences";

const whole = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const three = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 3 });

/** `8,433`, in every locale, so a number reads the same in a screenshot and in a log. */
export function formatInt(value: Int): string {
  return whole.format(value);
}

/** `10,000+` when there may be more than was counted. */
export function formatTotal({ count, relation }: Total): string {
  return relation === "gte" ? `${formatInt(count)}+` : formatInt(count);
}

const byteUnits = ["B", "KB", "MB", "GB", "TB", "PB", "EB"];

export function formatBytes(value: Int): string {
  let amount = Number(value);
  let unit = 0;
  while (amount >= 999.5 && unit < byteUnits.length - 1) {
    amount /= 1000;
    unit += 1;
  }
  return `${unit === 0 ? whole.format(amount) : three.format(amount)} ${byteUnits[unit]}`;
}

/** `4.21 ms`, `1.4 s`, `3 min`, `2 h`, `5 d`: one unit, the largest that says something. */
export function formatDuration(ms: Int): string {
  const value = Number(ms);
  if (value < 1000) return `${three.format(value)} ms`;
  if (value < 60_000) return `${three.format(value / 1000)} s`;
  if (value < 3_600_000) return `${Math.floor(value / 60_000)} min`;
  if (value < 86_400_000) return `${Math.floor(value / 3_600_000)} h`;
  return `${Math.floor(value / 86_400_000)} d`;
}

/** An RFC 3339 time to the second, in UTC or with the browser's offset. */
export function formatTime(value: string | number | Date, timezone: Preferences["timezone"]): string {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return String(value);
  if (timezone === "utc") return `${date.toISOString().slice(0, 19)}Z`;
  const offset = -date.getTimezoneOffset();
  const local = new Date(date.getTime() + offset * 60_000).toISOString().slice(0, 19);
  const two = (part: number) => String(Math.floor(Math.abs(part))).padStart(2, "0");
  return `${local}${offset < 0 ? "-" : "+"}${two(offset / 60)}:${two(offset % 60)}`;
}
