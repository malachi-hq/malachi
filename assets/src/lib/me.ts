import { createContext, useContext } from "react";
import type { Me } from "../generated/api";

const MeContext = createContext<Me | null>(null);
export const MeProvider = MeContext.Provider;

/** The signed in account. Only for what the shell renders, which always has one. */
export function useMe(): Me {
  const me = useContext(MeContext);
  if (!me) throw new Error("useMe outside the shell");
  return me;
}
