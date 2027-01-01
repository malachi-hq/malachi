import { useIsFetching, useQueryClient } from "@tanstack/react-query";
import {
  ChevronRightIcon,
  CircleUserIcon,
  LanguagesIcon,
  LockIcon,
  MonitorIcon,
  MoonIcon,
  PanelLeftIcon,
  PauseIcon,
  PlayIcon,
  RotateCwIcon,
  SearchIcon,
  SunIcon,
} from "lucide-react";
import { Fragment } from "react";
import { Link, useNavigate } from "react-router";
import { logout } from "../../lib/api";
import { useI18n } from "../../lib/i18n";
import { live, setLivePaused, standing } from "../../lib/live";
import { useMe } from "../../lib/me";
import { setPreference, usePreferences } from "../../lib/preferences";
import { useStore } from "../../lib/store";
import { to } from "../../sections";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "../ui/dropdown-menu";
import { describeError } from "./notices";
import { usePage } from "./page";
import { Segmented } from "./segmented";
import { type State, StateShape } from "./state";
import { notify } from "./toaster";

const liveStates: Record<ReturnType<typeof standing>, State> = {
  connecting: "unknown",
  live: "active",
  down: "damaged",
  reconnecting: "behind",
  paused: "sealed",
  disconnected: "damaged",
};

export function Topbar({ onSearch }: { onSearch: () => void }) {
  const { t } = useI18n();
  const { sidebar, theme } = usePreferences();
  const client = useQueryClient();
  const me = useMe();
  const reads = me.capabilities.includes("read_cluster");
  const readOnly = me.read_only;
  const refreshing = useIsFetching() > 0;
  return (
    <header className="relative flex min-h-(--topbar-h) flex-wrap items-center gap-x-3 gap-y-1 border-b bg-background px-3 py-1">
      <Button
        variant="ghost"
        size="icon-sm"
        className="max-md:hidden"
        aria-label={t("shell.toggle_sidebar")}
        aria-expanded={sidebar === "open"}
        onClick={() => setPreference("sidebar", sidebar === "open" ? "collapsed" : "open")}
      >
        <PanelLeftIcon aria-hidden="true" />
      </Button>
      <Breadcrumb />
      <div className="ml-auto flex flex-wrap items-center gap-2">
        {readOnly ? (
          <Badge variant="outline" title={t("mutation.read_only_hint")}>
            <LockIcon aria-hidden="true" />
            {t("mutation.read_only")}
          </Badge>
        ) : null}
        {reads ? <LiveControl /> : null}
        <Button
          variant="ghost"
          size="icon-sm"
          aria-label={t("shell.refresh")}
          title={t("shell.refresh")}
          onClick={() => void client.invalidateQueries()}
        >
          <RotateCwIcon aria-hidden="true" />
        </Button>
        <Button variant="outline" size="sm" onClick={onSearch} className="text-muted-foreground">
          <SearchIcon aria-hidden="true" />
          {t("palette.open")}
          <kbd className="font-mono text-xs">{/Mac/.test(navigator.userAgent) ? "⌘K" : "Ctrl K"}</kbd>
        </Button>
        <Segmented
          label={t("settings.theme")}
          value={theme}
          onChange={(next) => setPreference("theme", next)}
          options={[
            { value: "auto", label: t("settings.theme.auto"), icon: MonitorIcon },
            { value: "light", label: t("settings.theme.light"), icon: SunIcon },
            { value: "dark", label: t("settings.theme.dark"), icon: MoonIcon },
          ]}
        />
        <LanguageMenu />
        <UserMenu />
      </div>
      {refreshing ? <div className="absolute inset-x-0 -bottom-px h-0.5 bg-brand-accent" data-refreshing="" /> : null}
    </header>
  );
}

function Breadcrumb() {
  const { t } = useI18n();
  const { crumbs, count } = usePage();
  const { cluster } = useMe();
  const trail = [{ label: cluster.name ?? t("shell.cluster"), to: to("overview") }, ...crumbs];
  return (
    <nav aria-label={t("shell.breadcrumb")} className="min-w-0">
      <ol className="flex items-center gap-1.5">
        {trail.map((crumb, index) => {
          const last = index === trail.length - 1;
          return (
            // biome-ignore lint/suspicious/noArrayIndexKey: a crumb is its place in the trail
            <Fragment key={index}>
              {index > 0 ? (
                <ChevronRightIcon aria-hidden="true" className="size-3.5 shrink-0 text-muted-foreground" />
              ) : null}
              <li className="truncate" {...(last ? { "aria-current": "page" as const } : {})}>
                {crumb.to && !last ? (
                  <Link to={crumb.to} className="text-muted-foreground hover:text-foreground">
                    {crumb.label}
                  </Link>
                ) : (
                  <span className="font-medium">{crumb.label}</span>
                )}
              </li>
            </Fragment>
          );
        })}
        {count ? (
          <li className="font-mono text-sm text-muted-foreground tabular-nums">
            ({count.shown}/{count.total})
          </li>
        ) : null}
      </ol>
    </nav>
  );
}

function LiveControl() {
  const { t, tServer } = useI18n();
  const state = useStore(live);
  const now = standing(state);
  const paused = now === "paused";
  const [failing] = state.serving?.failing ?? [];
  const reason =
    now === "down"
      ? t(state.serving?.reads ? "live.down_writes" : "live.down_both", { reason: tServer(`live.check.${failing}`) })
      : undefined;
  return (
    <div className="flex items-center gap-1">
      <span
        role="status"
        className="inline-flex h-6 items-center gap-1.5 rounded-full border px-2.5 text-xs font-medium"
        title={reason}
      >
        <StateShape state={liveStates[now]} className={now === "live" ? "live-pulse" : undefined} />
        {t(`live.${now}`)}
      </span>
      <Button
        variant="ghost"
        size="icon-sm"
        aria-label={paused ? t("live.resume") : t("live.pause")}
        title={paused ? t("live.resume") : t("live.pause")}
        onClick={() => setLivePaused(!paused)}
      >
        {paused ? <PlayIcon aria-hidden="true" /> : <PauseIcon aria-hidden="true" />}
      </Button>
    </div>
  );
}

function LanguageMenu() {
  const { t, locale } = useI18n();
  return (
    <DropdownMenu>
      <DropdownMenuTrigger render={<Button variant="ghost" size="icon-sm" aria-label={t("settings.language")} />}>
        <LanguagesIcon aria-hidden="true" />
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="min-w-40">
        <DropdownMenuRadioGroup value={locale} onValueChange={(next) => setPreference("locale", next)}>
          <DropdownMenuRadioItem value="en_US">English</DropdownMenuRadioItem>
          <DropdownMenuRadioItem value="pt_BR">Português</DropdownMenuRadioItem>
        </DropdownMenuRadioGroup>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

function UserMenu() {
  const i18n = useI18n();
  const { t } = i18n;
  const me = useMe();
  const navigate = useNavigate();
  const client = useQueryClient();
  const name = me.username ?? t("shell.anonymous");
  const signOut = async () => {
    try {
      await logout();
    } catch (error) {
      // The session here is over either way; the one on the node may not be.
      notify({ title: t("shell.sign_out_failed"), description: describeError(error, i18n).message });
    }
    client.clear();
    navigate(to("login"));
  };
  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        render={<Button variant="ghost" size="icon-sm" aria-label={t("shell.account", { user: name })} />}
      >
        <CircleUserIcon aria-hidden="true" />
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="min-w-52">
        <DropdownMenuGroup>
          <DropdownMenuLabel>
            <span className="block text-base text-foreground">{name}</span>
            {me.role ?? t("shell.no_role")}
          </DropdownMenuLabel>
        </DropdownMenuGroup>
        <DropdownMenuSeparator />
        <DropdownMenuItem onClick={() => navigate(to("settings"))}>{t("nav.settings")}</DropdownMenuItem>
        {me.authenticated ? <DropdownMenuItem onClick={signOut}>{t("shell.sign_out")}</DropdownMenuItem> : null}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
