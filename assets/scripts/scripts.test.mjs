// @vitest-environment node
import { describe, expect, test } from "vitest";
import { allowed, refused } from "./check-licenses.mjs";
import { generateRust } from "./generate-rust.mjs";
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

describe("the terminal interface's types", () => {
  const text = { type: "string" };
  const page = {
    type: "object",
    properties: {
      rows: { type: "array", items: { $ref: "#/components/schemas/Row" } },
      next_page_token: text,
      complete: { type: "boolean" },
      membership: { type: "object", properties: { state: text }, required: ["state"] },
    },
    required: ["rows", "next_page_token", "complete"],
  };
  const row = {
    type: "object",
    properties: {
      type: text,
      size: { type: ["integer", "null"], format: "int64" },
      state: { type: "string", enum: ["on", "of-the-future"] },
      membership: { type: "object", properties: { state: text }, required: ["state"] },
      value: { type: ["integer", "string", "null"] },
      parent: { anyOf: [{ $ref: "#/components/schemas/Row" }, { type: "null" }] },
    },
    required: ["type", "size", "state", "membership", "value", "parent"],
  };
  const problem = { type: "object", properties: { type: { enum: ["a", "b"] } }, additionalProperties: true };
  const get = {
    operationId: "listRows",
    summary: "The rows",
    parameters: [
      { name: "topic", in: "path", required: true, schema: text },
      { name: "page_token", in: "query", schema: text },
    ],
    responses: { 200: { content: { "application/json": { schema: { $ref: "#/components/schemas/RowPage" } } } } },
  };
  const written = (schemas = {}, paths = {}) =>
    generateRust({
      components: { schemas: { Problem: problem, Row: row, RowPage: page, ...schemas }, parameters: {} },
      paths: { "/t/{topic}/rows": { get }, ...paths },
    });

  test("a member keeps its width, its null and its place", () => {
    const rust = written();
    for (const line of [
      '#[serde(rename = "type")]\n    pub kind: Text,',
      "pub size: Option<Int>,",
      "pub state: RowState,",
      'OfTheFuture = "of-the-future",',
      "pub value: Plain,",
      "pub parent: Option<Row>,",
      "#[serde(flatten)]\n    pub members: Members,",
    ]) {
      expect(rust).toContain(line);
    }
  });

  test("one type stands for an object many answers carry", () => {
    const rust = written();
    expect(rust.match(/pub struct Membership /g)).toHaveLength(1);
    expect(rust).toContain("pub membership: Option<Membership>,");
    expect(rust).toContain("membership_unread: self.membership.is_some(),");
  });

  test("a listing goes on to its next page, and its path is encoded", () => {
    const rust = written();
    expect(rust).toContain('.literal("/t/")\n            .part(&self.topic)\n            .literal("/rows")');
    expect(rust).toContain("impl Paged for ListRows {\n    type Row = Row;");
  });

  test("what the interface cannot send has no type at all", () => {
    const post = { operationId: "deleteRow", summary: "Delete", responses: {} };
    const rust = written({ DeleteRow: { type: "object", properties: { a: text } } }, { "/t": { post } });
    expect(rust).not.toContain("DeleteRow");
  });

  test("a change the interface makes has its plan and its result, and what it sends can be written", () => {
    const answered = (name) => ({
      content: { "application/json": { schema: { $ref: `#/components/schemas/${name}` } } },
    });
    const part = { type: "object", properties: { data: text }, required: ["data"] };
    const sent = {
      type: "object",
      properties: { value: { $ref: "#/components/schemas/Part" }, tag: text },
      required: ["value"],
    };
    const plan = {
      type: "object",
      properties: {
        expected: { type: "object", properties: { root: {} } },
        part: { $ref: "#/components/schemas/Part" },
      },
      required: ["expected", "part"],
    };
    const operation = {
      operationId: "sendRecord",
      summary: "Send",
      parameters: [{ name: "topic", in: "path", required: true, schema: text }],
      requestBody: answered("Sent"),
    };
    const path = "/api/v1/topics/{topic}/records/send";
    const rust = written(
      { Part: part, Sent: sent, SendPlan: plan, Done: part },
      {
        [path]: { post: { ...operation, responses: { 200: answered("Done") } } },
        [`${path}/dry_run`]: { post: { ...operation, responses: { 200: answered("SendPlan") } } },
      },
    );
    expect(rust).toContain("impl Mutation for SendRecord {\n    type Plan = SendPlan;\n    type Done = Done;");
    expect(rust).toContain("PartialEq, Serialize)]\npub struct Sent {");
    expect(rust).toContain('#[serde(skip_serializing_if = "Option::is_none")]\n    pub tag: Option<Text>,');
    expect(rust).toContain("PartialEq, Serialize)]\npub struct Part {");
    // it goes back as it came, and no type may touch it
    expect(rust).not.toContain("pub expected");
  });

  test("a shape it does not know stops it", () => {
    const broken = (value) => () => written({ Row: { type: "object", properties: { value } } });
    expect(broken({ type: "date" })).toThrow("date");
    expect(broken({ type: "object" })).toThrow("no members");
    expect(broken({ $ref: "#/components/schemas/Gone" })).toThrow("Gone");
    expect(broken({ anyOf: [text, { type: "integer" }] })).toThrow("anyOf");
  });
});
