import type { Me, Role } from "../generated/api";
import { useMe } from "./me";

const ranks: Record<Role, number> = { viewer: 1, editor: 2, admin: 3 };

/**
 * Whether the signed in credential may make a change that needs `needs`: `hidden` for an API token, which no
 * change accepts whatever its owner's role (so the console offers none), `denied` with the role that is missing,
 * or `allowed`. The node decides either way; this only keeps the console from offering what it would refuse.
 */
export type MutationAccess = { kind: "hidden" } | { kind: "denied"; needs: Role } | { kind: "allowed" };

export function mutationAccess({ read_only, role }: Pick<Me, "read_only" | "role">, needs: Role): MutationAccess {
  if (read_only) return { kind: "hidden" };
  if (role === null || ranks[role] < ranks[needs]) return { kind: "denied", needs };
  return { kind: "allowed" };
}

export function useMutationAccess(needs: Role): MutationAccess {
  return mutationAccess(useMe(), needs);
}
