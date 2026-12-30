// The Rust half of generate-types.mjs: the types of what the terminal interface reads, and one request type for every
// GET. It covers only what a GET or a login answers. The mutations are left out on purpose: a client that cannot name
// one cannot send it.
//
// What the generated code stands on (Text, Int, Plain, words!, the traits) is written by hand in
// tui/crates/malachi-client/src/wire.rs.

const REF = "#/components/schemas/";
const REFUSAL = "Problem";
// A translation key, of which a newer node may have more, and which is only ever looked up in the catalogue.
const TEXTS = new Set(["Problem.type"]);
// Reads the terminal interface has no use for: the token of a browser's form, and the audit the web console lists.
const UNREAD = new Set(["/csrf", "/api/v1/audit", "/api/v1/audit/{audit_id}"]);
// Names the generated file already uses for something else.
const TAKEN = new Set(["Address", "Coverage", "Event", "Members", "Node", "Page", "Request", "Stream", "Text"]);
const KEYWORDS = { type: "kind" };

const words = (name) => name.split(/[^A-Za-z0-9]+|(?<=[a-z0-9])(?=[A-Z])/).filter(Boolean);
const pascal = (name) =>
  words(name)
    .map((word) => word[0].toUpperCase() + word.slice(1))
    .join("");
const singular = (name) => name.replace(/ies$/, "y").replace(/s$/, "");
const doc = (text, indent = "") => (text ? `${indent}/// ${text}\n` : "");
const refName = (schema) => schema.$ref?.replace(REF, "");

class Types {
  constructor(schemas) {
    this.schemas = schemas;
    this.done = new Map();
    this.shapes = new Map();
  }

  /** The Rust type of a component, declared the first time it is asked for. */
  component(name) {
    if (!this.done.has(name)) {
      const schema = this.schemas[name];
      if (!schema) throw new Error(`generate-rust does not know the schema ${name}`);
      this.done.set(name, "");
      const declared = this.declare(name, schema);
      if (declared !== name) this.done.set(name, `${doc(schema.description)}pub type ${name} = ${declared};\n`);
    }
    return name;
  }

  /** The Rust type of a schema: `name` says where it sits, and `field` what it is called there. */
  of(schema, name, field = name) {
    if (schema.$ref) return this.component(refName(schema));
    if (schema.anyOf) {
      const some = schema.anyOf.filter(({ type }) => type !== "null");
      if (some.length !== 1) throw new Error(`generate-rust takes one type or null, not anyOf at ${name}`);
      return some.length < schema.anyOf.length
        ? `Option<${this.of(some[0], name, field)}>`
        : this.of(some[0], name, field);
    }
    if (Array.isArray(schema.type)) {
      const some = schema.type.filter((type) => type !== "null");
      if (some.length !== 1) return "Plain";
      const type = this.of({ ...schema, type: some[0] }, name, field);
      return some.length < schema.type.length ? `Option<${type}>` : type;
    }
    if (schema.enum) return this.declare(name, schema);
    switch (schema.type) {
      case "string":
        return "Text";
      case "integer":
        return "Int";
      case "number":
        return "f64";
      case "boolean":
        return "bool";
      case "array":
        return `Vec<${this.of(schema.items, singular(name), singular(field))}>`;
      case "object":
        return schema.properties ? this.inline(name, field, schema) : this.map(name, schema);
      default:
        throw new Error(`generate-rust does not know the type ${schema.type} at ${name}`);
    }
  }

  map(name, { additionalProperties }) {
    if (!additionalProperties || additionalProperties === true) throw new Error(`an object with no members at ${name}`);
    return `BTreeMap<Text, ${this.of(additionalProperties, singular(name))}>`;
  }

  // Many answers carry the same small object: one type stands for all of them. It is named after its member alone
  // unless that name is taken.
  inline(name, field, schema) {
    const shape = JSON.stringify(schema.properties, (key, value) => (key === "description" ? undefined : value));
    if (!this.shapes.has(shape)) {
      const short = pascal(field);
      const free = !this.schemas[short] && !this.done.has(short) && !TAKEN.has(short);
      this.shapes.set(shape, this.declare(free ? short : name, schema));
    }
    return this.shapes.get(shape);
  }

  declare(name, schema) {
    if (schema.enum) {
      const variants = schema.enum
        .filter((value) => value !== null)
        .map((value) => `    ${pascal(value)} = ${JSON.stringify(value)},\n`);
      this.done.set(
        name,
        `words! {\n${doc(schema.description, "    ")}    ${name} {\n    ${variants.join("    ")}    }\n}\n`,
      );
      return name;
    }
    if (schema.type !== "object" || !schema.properties) return this.of(schema, name);
    this.done.set(name, "");
    const fields = Object.entries(schema.properties).map(([field, inner]) => {
      const type = TEXTS.has(`${name}.${field}`) ? "Text" : this.of(inner, name + pascal(field), field);
      const optional = !(schema.required ?? []).includes(field) && !type.startsWith("Option<");
      const renamed = KEYWORDS[field] ? `    #[serde(rename = "${field}")]\n` : "";
      return `${doc(inner.description, "    ")}${renamed}    pub ${KEYWORDS[field] ?? field}: ${optional ? `Option<${type}>` : type},\n`;
    });
    if (schema.additionalProperties === true) {
      fields.push("    /// The members that depend on the kind.\n    #[serde(flatten)]\n    pub members: Members,\n");
    }
    this.done.set(
      name,
      `${doc(schema.description)}#[derive(Clone, Debug, Deserialize, PartialEq)]\npub struct ${name} {\n${fields.join("")}}\n`,
    );
    return name;
  }
}

function covered(name, { properties = {} }) {
  const has = (field, value, otherwise) => `            ${field}: ${properties[field] ? value : otherwise},\n`;
  const membership = properties.membership;
  // a read of the cluster itself says how fresh its membership is, the others only that there was none
  const unread = membership?.$ref
    ? "self.membership.state != SampleStateState::Fresh"
    : membership
      ? "self.membership.is_some()"
      : "false";
  const sampled = properties.sampled_at ? "Some(self.sampled_at.clone())" : "None";
  return (
    `impl Covered for ${name} {\n    fn coverage(&self) -> Coverage {\n        Coverage {\n` +
    has("complete", "self.complete", "true") +
    has("stale", "self.stale", "false") +
    `            sampled_at: ${sampled},\n` +
    has("unanswered_nodes", "self.unanswered_nodes.clone()", "Vec::new()") +
    has("unsupported_nodes", "self.unsupported_nodes.clone()", "Vec::new()") +
    has("unanswered_coordinators", "self.unanswered_coordinators", "0") +
    `            membership_unread: ${unread},\n` +
    "        }\n    }\n}\n"
  );
}

function request(path, operation, parameters, types) {
  const name = pascal(operation.operationId);
  const all = [...(operation.parameters ?? [])].map((one) => (one.$ref ? parameters[one.$ref.split("/").at(-1)] : one));
  const fields = all.filter(({ in: place }) => place === "path" || place === "query");
  const typeOf = (field) => {
    if (field.schema.enum) return types.of(field.schema, name + pascal(field.name));
    return field.schema.type === "integer" ? "u32" : "String";
  };
  const members = fields.map((field) => {
    const type = typeOf(field);
    return `${doc(field.description, "    ")}    pub ${field.name}: ${field.required ? type : `Option<${type}>`},\n`;
  });
  // the literal parts of the path, whole, between the ones a value fills
  const steps = path
    .split(/\{(\w+)\}/)
    .map((part, index) => (index % 2 ? `.part(&self.${part})` : part && `.literal("${part}")`))
    .filter(Boolean);
  const query = fields
    .filter(({ in: place }) => place === "query")
    .map((field) =>
      field.required
        ? `.query("${field.name}", Some(&self.${field.name}))`
        : `.query("${field.name}", self.${field.name}.as_ref())`,
    );
  const lines = [
    `/// \`GET ${path}\`: ${operation.summary}.\n#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]\n` +
      (members.length ? `pub struct ${name} {\n${members.join("")}}\n` : `pub struct ${name};\n`),
    `impl Request for ${name} {\n    fn address(&self) -> Address {\n        Address::default()\n` +
      `${[...steps, ...query].map((step) => `            ${step}\n`).join("")}    }\n}\n`,
  ];

  const [type, media] = Object.entries(operation.responses["200"].content)[0];
  if (type === "application/json") {
    const answer = types.of(media.schema, `${name}Answer`);
    lines.push(`impl Read for ${name} {\n    type Answer = ${answer};\n}\n`);
    const { properties } = types.schemas[answer];
    if (properties.next_page_token) {
      const [rows, row] = Object.entries(properties).find(([, { type: kind }]) => kind === "array");
      lines.push(
        `impl Paged for ${name} {\n    type Row = ${refName(row.items)};\n\n` +
          "    fn at_page(&self, token: String) -> Self {\n" +
          "        Self { page_token: Some(token), ..self.clone() }\n    }\n\n" +
          `    fn page(answer: Self::Answer) -> Page<Self::Row> {\n` +
          `        Page { coverage: answer.coverage(), total: answer.total, next: answer.next_page_token, rows: answer.${rows} }\n    }\n}\n`,
      );
    }
    return { lines, answer };
  }
  if (!media["x-events"]) {
    lines.push(`impl Download for ${name} {}\n`);
    return { lines };
  }
  const events = Object.entries(media["x-events"]).map(([event, schema]) => [event, types.of(schema, event)]);
  lines.push(
    `/// What \`${name}\` sends.\n#[derive(Clone, Debug, PartialEq)]\npub enum ${name}Event {\n` +
      `${events.map(([event, inner]) => `    ${pascal(event)}(${inner}),\n`).join("")}}\n`,
    `impl Event for ${name}Event {\n    fn parse(name: &str, data: &str) -> serde_json::Result<Option<Self>> {\n` +
      "        Ok(match name {\n" +
      events
        .map(([event]) => `            "${event}" => Some(Self::${pascal(event)}(serde_json::from_str(data)?)),\n`)
        .join("") +
      "            _ => None,\n        })\n    }\n}\n",
    `impl Stream for ${name} {\n    type Event = ${name}Event;\n}\n`,
  );
  return { lines };
}

export function generateRust({ components, paths }) {
  const types = new Types(components.schemas);
  types.component(REFUSAL);
  const requests = [];
  const answers = new Set();
  for (const [path, { get }] of Object.entries(paths)) {
    if (!get || UNREAD.has(path)) continue;
    const { lines, answer } = request(path, get, components.parameters, types);
    requests.push(...lines);
    if (answer) answers.add(answer);
  }
  const declared = [...types.done].sort(([a], [b]) => (a < b ? -1 : 1)).map(([, text]) => text);
  const coverage = [...answers].sort().map((name) => covered(name, components.schemas[name]));
  return [
    "// Generated by assets/scripts/generate-types.mjs from docs/api/openapi.json. Do not edit.\n",
    "use std::collections::BTreeMap;\n\nuse serde::Deserialize;\n",
    "use crate::wire::{\n    Address, Covered, Coverage, Download, Event, Int, Members, Page, Paged, Plain, Read, Request, Stream, Text, words,\n};\n",
    ...declared,
    ...coverage,
    ...requests,
  ].join("\n");
}
