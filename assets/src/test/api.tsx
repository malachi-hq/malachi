import { render } from "@testing-library/react";
import { type HttpHandler, HttpResponse, http } from "msw";
import { setupServer } from "msw/node";
import { createMemoryRouter } from "react-router";
import document from "../../../docs/api/openapi.json?raw";
import { App, routes } from "../app";
import type { Me, Problem, Reads } from "../generated/api";
import type { ReadPath } from "../lib/api";
import { parseJson, printJson } from "../lib/json";

// The contract's own examples stand in for the node, so a screen is tested against what the node is tested to answer.
type Operation = {
  responses: Record<string, { content?: Record<string, { example?: unknown }> }>;
};
const { paths } = parseJson(document) as { paths: Record<string, { get?: Operation }> };

/** The example the API's description gives for a read. */
export function example<P extends ReadPath>(path: P): Reads[P]["answer"] {
  const answer = paths[path]?.get?.responses["200"]?.content?.["application/json"]?.example;
  if (answer === undefined) throw new Error(`${path} has no example`);
  return structuredClone(answer) as Reads[P]["answer"];
}

const json = (body: unknown, status = 200) =>
  new HttpResponse(printJson(body), { status, headers: { "content-type": "application/json" } });

const pattern = (path: string) => `*${path.replace(/\{(\w+)\}/g, ":$1")}`;

/** Answers a read with `body`, or with what `body` says of the request. */
export function answers<P extends ReadPath>(
  path: P,
  body: Reads[P]["answer"] | ((url: URL) => Reads[P]["answer"]),
): HttpHandler {
  return http.get(pattern(path), ({ request }) =>
    json(typeof body === "function" ? (body as (url: URL) => unknown)(new URL(request.url)) : body),
  );
}

/** Refuses a request with a problem. */
export function refuses(
  path: string,
  type: Problem["type"],
  status: number,
  members: Record<string, unknown> = {},
  method: "get" | "post" = "get",
): HttpHandler {
  return http[method](pattern(path), () => json({ type, status, ...members }, status));
}

type SentEvent = { event: string; id?: string; data: unknown };
type StreamHandler = (request: Request) => Response;
const streamHandlers = new Map<string, StreamHandler>();

/** The wire form of `events`. */
export const eventText = (events: SentEvent[]) =>
  events
    .map(({ event, id, data }) => `${id ? `id: ${id}\n` : ""}event: ${event}\ndata: ${JSON.stringify(data)}\n\n`)
    .join("");

/** A stream that sends `text` and stays open until it is stopped, or closes when told to. */
export function streamOf(text: string, { signal }: Request, close = false): Response {
  const body = new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(text));
      if (close) controller.close();
      else signal.addEventListener("abort", () => controller.error(signal.reason));
    },
  });
  return new Response(body, { headers: { "content-type": "text/event-stream" } });
}

/** Answers the event stream at `path`: with these events and then silence, or as a function says. */
export function streams(path: string, answer: SentEvent[] | StreamHandler) {
  const handler = typeof answer === "function" ? answer : (request: Request) => streamOf(eventText(answer), request);
  streamHandlers.set(path, handler);
}

/** Puts the streams in front of `fetch`: the mock server cannot have one open when the client stops it. */
export function installStreams() {
  const send = globalThis.fetch;
  globalThis.fetch = async (input, init) => {
    const url = new URL(String(input), window.location.href);
    const handler = streamHandlers.get(url.pathname);
    if (!handler) return send(input, init);
    return handler(streamRequest(url, init));
  };
}

const streamRequest = (url: URL, init: RequestInit = {}) =>
  ({ url: url.href, headers: new Headers(init.headers), signal: init.signal }) as Request;

export function resetStreams() {
  streamHandlers.clear();
  streams("/api/v1/stream", []);
}

const plain = Object.entries(paths)
  .filter(([, item]) => item.get?.responses["200"]?.content?.["application/json"]?.example !== undefined)
  .map(([path]) => answers(path as ReadPath, example(path as ReadPath)));

export const server = setupServer(...plain);

/** The account of the example, with `changes`. */
export const account = (changes: Partial<Me> = {}): Me => ({ ...example("/api/v1/me"), ...changes });

/** Opens the console at `address`. */
export function open(address: string) {
  const router = createMemoryRouter(routes, { initialEntries: [address] });
  return { router, ...render(<App router={router as Parameters<typeof App>[0]["router"]} />) };
}
