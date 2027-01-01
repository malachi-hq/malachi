import { parse, stringify } from "lossless-json";
import type { Mutations } from "../generated/api";
import { applyRequest, request } from "./api";
import { parseJson } from "./json";

/** A mutation, named by its apply's path. */
export type MutationPath = keyof Mutations;
export type MutationParams<P extends MutationPath> = Record<Mutations[P]["params"], string>;
export type MutationBody<P extends MutationPath> = Mutations[P]["body"];
export type MutationPlan<P extends MutationPath> = Mutations[P]["plan"];
export type MutationResult<P extends MutationPath> = Mutations[P]["result"];

/**
 * What a dry run answered: its plan, read for showing and comparing (an integer a number cannot hold is a bigint),
 * and its `expected` exactly as it came, for the apply to send back unchanged. `expected` is compared by the node
 * with `===`, so `1.0` must go back as `1.0`; lossless-json keeps each number's own digits.
 */
export type DryRun<P extends MutationPath> = { plan: MutationPlan<P>; expected: unknown };

const json = { "content-type": "application/json" };

/** The address of mutation `path` with its parameters filled in. */
export function mutationUrl<P extends MutationPath>(path: P, params: MutationParams<P>): string {
  return path.replace(/\{(\w+)\}/g, (_match, name: string) =>
    encodeURIComponent((params as Record<string, string>)[name] ?? ""),
  );
}

/** Asks the node what `path` would do, changing nothing. Stopped by `signal`, and by the session's end. */
export async function dryRun<P extends MutationPath>(
  path: P,
  params: MutationParams<P>,
  body: MutationBody<P>,
  signal: AbortSignal,
): Promise<DryRun<P>> {
  const response = await request(`${mutationUrl(path, params)}/dry_run`, {
    method: "POST",
    headers: json,
    // A bound typed above 2^53 is a bigint: written with its own digits, as the apply writes them.
    body: stringify(body as object) as string,
    signal,
  });
  // Read once, decoded twice: once for everything shown, once only for `expected`, which goes back as it came.
  const text = await response.text();
  const { expected } = parse(text) as { expected: unknown };
  return { plan: parseJson(text) as MutationPlan<P>, expected };
}

/** The body an apply sends: the dry run's body and its `expected`, every number written with its own digits. */
export function applyBody(body: object, expected: unknown): string {
  // An object always has a JSON form: stringify answers undefined only for a function or undefined itself.
  return stringify({ ...body, expected }) as string;
}

/** Applies `path`. Never stopped once sent: see `applyRequest`. */
export async function apply<P extends MutationPath>(
  path: P,
  params: MutationParams<P>,
  body: MutationBody<P>,
  expected: unknown,
): Promise<MutationResult<P>> {
  const response = await applyRequest(mutationUrl(path, params), {
    method: "POST",
    headers: json,
    body: applyBody(body as object, expected),
  });
  return parseJson(await response.text()) as MutationResult<P>;
}
