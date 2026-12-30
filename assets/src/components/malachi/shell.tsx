import { useQueryClient } from "@tanstack/react-query";
import { lazy, type ReactNode, Suspense, useEffect, useRef, useState } from "react";
import { Outlet, useLocation, useNavigate } from "react-router";
import keymap from "../../keymap.json";
import { onSessionEnd } from "../../lib/api";
import { accountLocale, useI18n } from "../../lib/i18n";
import { applyFavicon } from "../../lib/identity";
import { followLive, live, setLivePaused } from "../../lib/live";
import { MeProvider, useMe } from "../../lib/me";
import { dropAll } from "../../lib/pending";
import { usePreferences } from "../../lib/preferences";
import { useRead } from "../../lib/queries";
import { type Capability, type SectionId, sectionsFor, to } from "../../sections";
import { LinesSkeleton } from "./answer";
import { Denied, EmptyState, InlineError } from "./notices";
import { Sidebar } from "./sidebar";
import { setNoticeNavigation } from "./toaster";
import { Topbar } from "./topbar";

// Fetched when first opened: most visits never search.
const Palette = lazy(async () => ({ default: (await import("./palette")).Palette }));

/** Everything behind the login: it asks who is there before it draws anything. */
export function Shell() {
  const { t } = useI18n();
  const navigate = useNavigate();
  const client = useQueryClient();
  const location = useLocation();
  const here = useRef("");
  here.current = location.pathname + location.search;

  useEffect(() => {
    onSessionEnd((problem) => {
      client.clear();
      const query: Record<string, string> = { next: here.current };
      if (problem.type !== "errors.auth.unauthenticated") query.reason = problem.type;
      navigate(to("login", {}, query), { replace: true });
    });
    return () => onSessionEnd(() => {});
  }, [client, navigate]);

  useEffect(() => {
    setNoticeNavigation((path) => navigate(path));
    return () => setNoticeNavigation((path) => window.location.assign(path));
  }, [navigate]);

  const me = useRead("/api/v1/me", { every: 60_000 });
  // Another account in this browser: nothing confirmed by the one before is sent on its cookie.
  const username = me.data?.username;
  const signedIn = useRef<string | null | undefined>(undefined);
  useEffect(() => {
    if (username === undefined) return;
    if (signedIn.current !== undefined && signedIn.current !== username) dropAll("account_changed");
    signedIn.current = username;
  }, [username]);
  const locale = me.data?.locale ?? null;
  const color = me.data?.cluster.color ?? null;
  useEffect(() => accountLocale.set(locale), [locale]);
  useEffect(() => {
    applyFavicon(color);
    return () => applyFavicon(null);
  }, [color]);

  if (!me.data) {
    return (
      <main className="mx-auto grid max-w-lg gap-4 p-8">
        {me.error ? (
          <InlineError title={t("shell.unavailable")} error={me.error} onRetry={() => void me.refetch()} />
        ) : (
          <div role="status" aria-label={t("common.loading", { what: t("shell.console") })}>
            <LinesSkeleton />
          </div>
        )}
      </main>
    );
  }
  return (
    <MeProvider value={me.data}>
      <Frame />
    </MeProvider>
  );
}

function Frame() {
  const { t } = useI18n();
  const me = useMe();
  const [searching, setSearching] = useState(false);
  const main = useRef<HTMLElement>(null);
  const { pathname } = useLocation();
  const section = pathname.split("/")[1];
  const reads = me.capabilities.includes("read_cluster");

  useEffect(() => (reads ? followLive() : undefined), [reads]);
  useShortcuts(() => setSearching(true));

  // A new section is a new page for whoever reads it by ear or by keyboard; the first one has the focus already.
  const previous = useRef(section);
  useEffect(() => {
    if (previous.current !== section) main.current?.focus();
    previous.current = section;
  }, [section]);

  return (
    <div className="flex h-screen">
      <a
        href="#main"
        className="absolute z-50 -translate-y-full rounded-md bg-primary px-3 py-2 text-primary-foreground focus:translate-y-2"
      >
        {t("shell.skip")}
      </a>
      <Sidebar />
      <div className="flex min-w-0 flex-1 flex-col">
        <Topbar onSearch={() => setSearching(true)} />
        <main id="main" ref={main} tabIndex={-1} className="flex-1 overflow-auto p-5 outline-none">
          <div className="mx-auto max-w-(--content-max)">
            <Suspense fallback={<LinesSkeleton />}>
              <Outlet />
            </Suspense>
          </div>
        </main>
      </div>
      <Suspense fallback={null}>{searching ? <Palette open onOpenChange={setSearching} /> : null}</Suspense>
    </div>
  );
}

/** A screen only for those who can use it; for anyone else, what they would need. */
export function Requires({ capability, children }: { capability: Capability; children: ReactNode }) {
  const { t } = useI18n();
  const me = useMe();
  if (me.capabilities.includes(capability)) return children;
  if (me.role === null) {
    return <EmptyState title={t("no_role.title")} description={t("no_role.description", { user: me.username })} />;
  }
  return <Denied requiredRole={requiredRoles[capability]} role={me.role} />;
}

const requiredRoles: Record<Capability, string> = {
  read_cluster: "viewer",
  manage_policies: "editor",
  inspect_records: "editor",
  manage_users: "admin",
  manage_acls: "admin",
  diagnostics: "admin",
};

const typing = "input, textarea, select, [contenteditable], [role=dialog], [role=menu]";

function useShortcuts(openPalette: () => void) {
  const navigate = useNavigate();
  const client = useQueryClient();
  const me = useMe();
  const { shortcuts } = usePreferences();
  const act = useRef<(event: KeyboardEvent) => void>(() => {});
  act.current = (event) => {
    if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
      event.preventDefault();
      return openPalette();
    }
    const busy = event.target instanceof Element && event.target.closest(typing);
    if (shortcuts === "off" || busy || event.metaKey || event.ctrlKey || event.altKey) return;
    const [action] = Object.entries(keymap).find(([, key]) => key === event.key) ?? [];
    if (action === "refresh") void client.invalidateQueries();
    else if (action === "pause") setLivePaused(live.get().status !== "paused");
    else if (action === "filter") {
      event.preventDefault();
      document.querySelector<HTMLInputElement>("[data-filter]")?.focus();
    } else if (sectionsFor(me).some(({ id }) => id === action)) navigate(to(action as SectionId));
  };
  useEffect(() => {
    const listener = (event: KeyboardEvent) => act.current(event);
    window.addEventListener("keydown", listener);
    return () => window.removeEventListener("keydown", listener);
  }, []);
}
