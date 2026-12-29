import {
  ActivityIcon,
  GaugeIcon,
  GitForkIcon,
  HardDriveIcon,
  LayersIcon,
  type LucideIcon,
  SearchIcon,
  ServerIcon,
  SettingsIcon,
  ShieldIcon,
  UsersIcon,
} from "lucide-react";
import { generatePath } from "react-router";
import type { Me } from "./generated/api";
import type { TextKey } from "./lib/i18n";
import paths from "./paths.json";

export type SectionId =
  | "overview"
  | "topics"
  | "ranges"
  | "segments"
  | "consumers"
  | "records"
  | "cluster"
  | "signals"
  | "access"
  | "settings";
export type Capability = Me["capabilities"][number];

export type Section = { id: SectionId; icon: LucideIcon; label: TextKey; needs: Capability | null };

/** The ten sections, in the order of their number keys, each with what it takes to use it. */
export const sections: readonly Section[] = [
  { id: "overview", icon: GaugeIcon, label: "nav.overview", needs: "read_cluster" },
  { id: "topics", icon: LayersIcon, label: "nav.topics", needs: "read_cluster" },
  { id: "ranges", icon: GitForkIcon, label: "nav.ranges", needs: "read_cluster" },
  { id: "segments", icon: HardDriveIcon, label: "nav.segments", needs: "read_cluster" },
  { id: "consumers", icon: UsersIcon, label: "nav.consumers", needs: "read_cluster" },
  { id: "records", icon: SearchIcon, label: "nav.records", needs: "inspect_records" },
  { id: "cluster", icon: ServerIcon, label: "nav.cluster", needs: "read_cluster" },
  { id: "signals", icon: ActivityIcon, label: "nav.signals", needs: "read_cluster" },
  { id: "access", icon: ShieldIcon, label: "nav.access", needs: "manage_users" },
  { id: "settings", icon: SettingsIcon, label: "nav.settings", needs: null },
];

/** The sections `me` can use: one it cannot is not offered. */
export function sectionsFor(me: Me): Section[] {
  return sections.filter(({ needs }) => needs === null || me.capabilities.includes(needs));
}

/** The address of a screen, with its parameters encoded and its query. */
export function to(name: keyof typeof paths, params: Record<string, string> = {}, query: Record<string, string> = {}) {
  const path = generatePath(paths[name], params);
  const search = new URLSearchParams(query);
  return search.size > 0 ? `${path}?${search}` : path;
}

/** Where to go after a login: a path of this console, or the first screen for anything else. */
export function safeReturn(target: string | null): string {
  const base = "http://console.invalid";
  if (!target || !URL.canParse(target, base)) return paths.overview;
  // resolved as the browser would, so `//host`, `/\host` and a scheme all show as another origin
  const url = new URL(target, base);
  const inside = url.origin === base && target.startsWith("/") && url.pathname !== paths.login;
  return inside ? url.pathname + url.search : paths.overview;
}
