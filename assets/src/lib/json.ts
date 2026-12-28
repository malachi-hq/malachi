import { isInteger, parse } from "lossless-json";

/** Reads JSON keeping every integer exact: one a number cannot hold becomes a bigint. */
export function parseJson(text: string): unknown {
  return parse(text, undefined, (digits) => {
    const number = Number(digits);
    return isInteger(digits) && !Number.isSafeInteger(number) ? BigInt(digits) : number;
  });
}

/** JSON for people to read, with every bigint written as the number it is. */
export function printJson(value: unknown): string {
  // A bigint has no JSON form of its own, so it goes in as marked text and comes out bare.
  const mark = "\u0000int:";
  const text = JSON.stringify(value, (_key, item) => (typeof item === "bigint" ? `${mark}${item}` : item), 2) ?? "";
  return text.replace(/"\\u0000int:(-?\d+)"/g, "$1");
}
