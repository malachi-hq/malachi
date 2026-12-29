import { NavLink } from "react-router";
import keymap from "../../keymap.json";
import { cn } from "../../lib/cn";
import { useI18n } from "../../lib/i18n";
import { clusterIcon, wantsDarkText } from "../../lib/identity";
import { useMe } from "../../lib/me";
import { usePreferences } from "../../lib/preferences";
import { sectionsFor, to } from "../../sections";

export function ClusterTile({ className }: { className?: string }) {
  const { cluster } = useMe();
  const Icon = clusterIcon(cluster.icon);
  const dark = cluster.color === null || wantsDarkText(cluster.color);
  return (
    <span
      aria-hidden="true"
      className={cn(
        "inline-flex size-6 shrink-0 items-center justify-center rounded-sm bg-cluster-teal",
        dark ? "text-cluster-foreground" : "text-destructive-foreground",
        className,
      )}
      style={cluster.color ? { backgroundColor: cluster.color } : undefined}
    >
      <Icon className="size-3.5" />
    </span>
  );
}

export function Sidebar() {
  const { t } = useI18n();
  const me = useMe();
  const collapsed = usePreferences().sidebar === "collapsed";
  return (
    <aside
      className={cn(
        "flex shrink-0 flex-col border-r border-sidebar-border bg-sidebar text-sidebar-foreground max-md:w-(--sidebar-w-icon)",
        collapsed ? "w-(--sidebar-w-icon)" : "w-(--sidebar-w)",
      )}
    >
      <div className="flex h-(--topbar-h) items-center gap-2 border-b border-sidebar-border px-3">
        <ClusterTile />
        <span className={cn("truncate font-semibold max-md:sr-only", collapsed && "sr-only")}>
          {me.cluster.name ?? t("shell.cluster")}
        </span>
      </div>
      <nav aria-label={t("shell.sections")} className="grid gap-0.5 overflow-y-auto p-2">
        {sectionsFor(me).map(({ id, icon: Icon, label }) => (
          <NavLink
            key={id}
            to={to(id)}
            end={id === "overview"}
            title={t(label)}
            className={({ isActive }) =>
              cn(
                "flex h-8 items-center gap-2 rounded-md px-2 outline-none hover:bg-sidebar-accent focus-visible:ring-3 focus-visible:ring-sidebar-ring/50",
                isActive && "bg-sidebar-accent font-medium text-sidebar-accent-foreground",
              )
            }
          >
            <Icon aria-hidden="true" className="size-4 shrink-0" />
            <span className={cn("flex-1 truncate max-md:sr-only", collapsed && "sr-only")}>{t(label)}</span>
            <span
              aria-hidden="true"
              className={cn("font-mono text-2xs text-muted-foreground max-md:hidden", collapsed && "hidden")}
            >
              {keymap[id]}
            </span>
          </NavLink>
        ))}
      </nav>
    </aside>
  );
}
