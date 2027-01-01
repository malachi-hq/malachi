import type { CliCode, Problem, Reads } from "../generated/api";
import { parseJson } from "./json";

/** A refusal the server explained, or an answer that was not one of its own. */
export class ApiError extends Error {
  readonly problem: Problem;
  /** False when it was not the node that answered, so nothing says what the node did. */
  readonly explained: boolean;

  constructor(problem: Problem, explained = true) {
    super(problem.type);
    this.name = "ApiError";
    this.problem = problem;
    this.explained = explained;
  }

  get status() {
    return this.problem.status;
  }
}

/** The request got no answer: the node is down or the network is. */
export class UnreachableError extends Error {
  constructor(cause: unknown) {
    super("the node did not answer", { cause });
    this.name = "UnreachableError";
  }
}

export type ReadPath = keyof Reads;
type PathParams<P extends string> = P extends `${string}{${infer Name}}${infer Rest}` ? Name | PathParams<Rest> : never;

export type ReadOptions<P extends ReadPath> = {
  params?: Record<PathParams<P>, string>;
  query?: Partial<Reads[P]["query"]>;
};

/** The address of a read, with its path parameters and query encoded. */
export function readUrl<P extends ReadPath>(path: P, { params, query }: ReadOptions<P> = {}): string {
  const filled = path.replace(/\{(\w+)\}/g, (_match, name: string) =>
    encodeURIComponent((params as Record<string, string>)[name] ?? ""),
  );
  const search = new URLSearchParams();
  for (const [name, value] of Object.entries(query ?? {})) {
    if (value !== undefined && value !== "") search.set(name, String(value));
  }
  return search.size > 0 ? `${filled}?${search}` : filled;
}

/** A change that was never sent, because the session had ended first: nothing was applied. */
export class NotSentError extends Error {
  constructor() {
    super("the session ended before the change was sent");
    this.name = "NotSentError";
  }
}

// One session per page. When it ends, every request in flight and every one asked for afterwards stops before it
// is sent: the node charges each expired credential to the address, out of the budget the next login needs.
let live = new AbortController();
let onEnd: (problem: Problem) => void = () => {};
const enders = new Set<() => void>();

/** Calls `listener` every time the session ends, by a logout or a 401; answers how to stop listening. */
export function whenSessionEnds(listener: () => void): () => void {
  enders.add(listener);
  return () => enders.delete(listener);
}

function end(session: AbortController) {
  if (session.signal.aborted) return;
  session.abort();
  for (const listener of enders) listener();
}

/** Calls `handler` the first time a request finds the session over. */
export function onSessionEnd(handler: (problem: Problem) => void) {
  onEnd = handler;
}

/** Allows requests again, after a login. */
export function startSession() {
  if (live.signal.aborted) live = new AbortController();
}

/** Stops everything the session was doing. */
export function endSession() {
  end(live);
}

/** Sends a request of the session: throws `ApiError` for a refusal and `UnreachableError` for no answer. */
export async function request(url: string, init: RequestInit = {}): Promise<Response> {
  const session = live;
  const signal = init.signal ? AbortSignal.any([init.signal, session.signal]) : session.signal;
  const response = await send(url, { ...init, signal });
  if (response.ok) return response;

  throw await refusal(session, response);
}

/**
 * Sends a change. It is never sent once the session has ended (`NotSentError`), and once sent it is never stopped:
 * neither a logout nor a 401 on another request cuts it off, since the node may already be applying it.
 */
export async function applyRequest(url: string, init: RequestInit = {}): Promise<Response> {
  const session = live;
  if (session.signal.aborted) throw new NotSentError();
  const { signal: _ignored, ...unstoppable } = init;
  const response = await send(url, unstoppable);
  if (response.ok) return response;
  throw await refusal(session, response);
}

async function refusal(session: AbortController, response: Response) {
  const error = await readRefusal(response);
  const { problem } = error;
  if (problem.status === 401 && !session.signal.aborted) {
    end(session);
    onEnd(problem);
  }
  return error;
}

/** Reads `path` of the API. */
export async function read<P extends ReadPath>(
  path: P,
  options: ReadOptions<P> = {},
  signal?: AbortSignal,
): Promise<Reads[P]["answer"]> {
  const response = await request(readUrl(path, options), signal ? { signal } : {});
  return parseJson(await response.text()) as Reads[P]["answer"];
}

const json = { "content-type": "application/json" };

/** Signs in. The session comes back as a cookie no script can read. */
export async function login(username: string, password: string) {
  const csrf = await answered(await send("/csrf"));
  const { csrf_token } = (await csrf.json()) as Reads["/csrf"]["answer"];
  await answered(
    await send("/login", { method: "POST", headers: json, body: JSON.stringify({ username, password, csrf_token }) }),
  );
  startSession();
}

/** Approves a terminal's login: the code it answers opens a session only for the terminal that holds the verifier. */
export async function approveTerminal(challenge: string): Promise<CliCode> {
  const init = { method: "POST", headers: json, body: JSON.stringify({ challenge }) };
  return parseJson(await (await request("/cli/authorize", init)).text()) as CliCode;
}

/** Signs out, on the node and here. */
export async function logout() {
  endSession();
  await answered(await send("/logout", { method: "POST", headers: json, body: "{}" }));
}

async function answered(response: Response) {
  if (!response.ok) throw await readRefusal(response);
  return response;
}

async function send(url: string, init: RequestInit = {}) {
  try {
    return await fetch(url, { credentials: "same-origin", redirect: "error", ...init });
  } catch (error) {
    if (init.signal?.aborted) throw new DOMException("the request was stopped", "AbortError");
    throw new UnreachableError(error);
  }
}

// What a proxy in front of the node answers is not a problem document; its status is all there is to go by.
async function readRefusal(response: Response): Promise<ApiError> {
  try {
    const body = parseJson(await response.text());
    if (isProblem(body)) return new ApiError(body);
  } catch {
    // not JSON
  }
  return new ApiError({ type: "errors.http.unavailable", status: response.status }, false);
}

function isProblem(body: unknown): body is Problem {
  return typeof body === "object" && body !== null && "type" in body && "status" in body;
}
