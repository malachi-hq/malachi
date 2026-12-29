// @vitest-environment node
import { describe, expect, test } from "vitest";
import { allowed, refused } from "./check-licenses.mjs";
import { generate, typeOf } from "./generate-types.mjs";

describe("licenses", () => {
  test("an alternative needs one allowed license, a combination every one", () => {
    expect(allowed("(GPL-3.0 OR MIT)", ["MIT"])).toBe(true);
    expect(allowed("MIT AND ISC", ["MIT"])).toBe(false);
    expect(allowed(undefined, ["MIT"])).toBe(false);
  });

  test("a license good for a tool may not be good for the bundle", () => {
    const packages = { "": { license: "MIT" }, "node_modules/a": { license: "MPL-2.0" } };
    expect(refused(packages)).toEqual(["node_modules/a: MPL-2.0"]);
    packages["node_modules/a"].dev = true;
    expect(refused(packages)).toEqual([]);
  });
});

describe("types", () => {
  test("a 64 bit integer is not a number, and null is kept", () => {
    expect(typeOf({ type: ["integer", "null"], format: "int64" })).toBe("Int | null");
    expect(typeOf({ type: "integer" })).toBe("number");
    expect(typeOf({ type: ["string", "null"], enum: ["a", null] })).toBe('"a" | null');
  });

  test("a member that may be missing is optional", () => {
    const schema = { type: "object", properties: { a: { type: "string" }, "b-c": {} }, required: ["a"] };
    expect(typeOf(schema)).toBe('{\na: string;\n"b-c"?: unknown;\n}');
  });

  test("a keyword or a type it does not know stops it", () => {
    expect(() => typeOf({ type: "string", pattern: "x" })).toThrow("pattern");
    expect(() => typeOf({ type: "date" })).toThrow("date");
  });

  test("a stream answers its events", () => {
    const events = { "text/event-stream": { "x-events": { gap: { $ref: "#/components/schemas/Gap" } } } };
    const document = {
      components: { schemas: { Gap: { type: "string" } }, parameters: {} },
      paths: { "/s": { get: { responses: { 200: { content: events } } } } },
    };
    expect(generate(document)).toContain('"/s": { query: { [name: string]: never }; answer: { gap: Gap; } };');
  });

  test("a mutation is its apply's path, with the dry run's body and both answers", () => {
    const answer = (name) => ({
      200: { content: { "application/json": { schema: { $ref: `#/components/schemas/${name}` } } } },
    });
    const body = { content: { "application/json": { schema: { $ref: "#/components/schemas/Body" } } } };
    const document = {
      components: {
        schemas: { Body: { type: "object" }, Plan: { type: "object" }, Result: { type: "object" } },
        parameters: {},
      },
      paths: {
        "/m/{a}/x": { post: { responses: answer("Result") } },
        "/m/{a}/x/dry_run": { post: { requestBody: body, responses: answer("Plan") } },
        "/login": { post: { responses: answer("Result") } },
      },
    };
    const text = generate(document);
    expect(text).toContain('"/m/{a}/x": { params: "a"; body: Body; plan: Plan; result: Result };');
    expect(text).not.toContain('"/login": { params');
  });
});
