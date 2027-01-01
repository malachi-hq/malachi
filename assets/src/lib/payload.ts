import type { Bytes } from "../generated/api";

/** The bytes the producer wrote. */
export function toBytes({ encoding, data }: Bytes): Uint8Array {
  return encoding === "utf8" ? new TextEncoder().encode(data) : Uint8Array.from(atob(data), (c) => c.charCodeAt(0));
}

const base64 = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

/** What a reader typed, as the node takes it; `undefined` while it is not the Base64 they said it is. */
export function typedBytes(encoding: Bytes["encoding"], text: string): Bytes | undefined {
  if (encoding === "utf8") return { encoding, data: text };
  // a Base64 text is often pasted over several lines
  const data = text.replace(/\s+/g, "");
  return base64.test(data) ? { encoding, data } : undefined;
}

const tokens = /"[^"\\]*(?:\\.[^"\\]*)*"|[{}[\],:]|[^\s{}[\],:"]+/g;
const deepest = 64;

/**
 * JSON text over several lines, or null for a text that is not JSON. Only the space between the tokens changes: a
 * number keeps every digit, and a name written twice shows twice, which reading and writing it back would lose.
 */
export function indentJson(text: string): string | null {
  try {
    JSON.parse(text);
  } catch {
    return null;
  }
  const lines: string[] = [];
  let line = "";
  let depth = 0;
  let opened = false;
  const breakLine = () => {
    lines.push(line);
    line = "  ".repeat(depth);
  };
  for (const [token] of text.matchAll(tokens)) {
    const closes = token === "}" || token === "]";
    if (closes) depth -= 1;
    // an empty object or list stays on its line
    if (opened !== closes) breakLine();
    opened = token === "{" || token === "[";
    if (opened) depth += 1;
    // the indentation of a very deep text would outgrow the text itself
    if (depth > deepest) return null;
    line += token === ":" ? ": " : token;
    if (token === ",") breakLine();
  }
  lines.push(line);
  return lines.join("\n");
}

const hex = (byte: number) => byte.toString(16).padStart(2, "0");

/** Sixteen bytes to a line: where the line starts, the bytes, and those that are printable ASCII. */
export function hexDump(bytes: Uint8Array): string {
  const lines: string[] = [];
  for (let start = 0; start < bytes.length; start += 16) {
    const part = Array.from(bytes.subarray(start, start + 16));
    const ascii = part.map((byte) => (byte >= 32 && byte < 127 ? String.fromCharCode(byte) : ".")).join("");
    lines.push(`${start.toString(16).padStart(8, "0")}  ${part.map(hex).join(" ").padEnd(47)}  ${ascii}`);
  }
  return lines.join("\n");
}

const previewed = 160;
const inHex = (bytes: Uint8Array) => `0x${Array.from(bytes, hex).join("")}`;

/** A whole payload as its preview writes it: its text, or its bytes when they are not text. */
export const onOneLine = (payload: Bytes) => (payload.encoding === "utf8" ? payload.data : inHex(toBytes(payload)));

/** The start of a payload on one line: its text, or its bytes when they are not text. */
export function preview(payload: Bytes): string {
  if (payload.encoding === "utf8") {
    const { data } = payload;
    return data.length > previewed ? `${data.slice(0, previewed)}…` : data;
  }
  // four characters of base64 are three bytes
  const start = toBytes({ encoding: "base64", data: payload.data.slice(0, 44) });
  return `${inHex(start.subarray(0, 32))}${start.length > 32 ? "…" : ""}`;
}
