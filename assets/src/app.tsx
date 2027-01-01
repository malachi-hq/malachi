import { CSPProvider } from "@base-ui/react/csp-provider";
import { QueryClientProvider } from "@tanstack/react-query";
import { useState } from "react";
import { createBrowserRouter, Link, type RouteObject, RouterProvider, useRouteError } from "react-router";
import { EmptyState, InlineError } from "./components/malachi/notices";
import { Page } from "./components/malachi/page";
import { Requires, Shell } from "./components/malachi/shell";
import { Toaster } from "./components/malachi/toaster";
import { TooltipProvider } from "./components/ui/tooltip";
import { useI18n } from "./lib/i18n";
import { createQueryClient } from "./lib/queries";
import paths from "./paths.json";
import { LoginScreen } from "./screens/login";
import type { Capability } from "./sections";

type Screen = () => React.ReactNode;

// Each screen is a file of its own, fetched when first opened, so the first load carries none of them.
const screen = (path: string, needs: Capability | null, load: () => Promise<Screen>): RouteObject => ({
  path,
  ErrorBoundary: ScreenError,
  lazy: async () => {
    const Loaded = await load();
    return {
      element: needs ? (
        <Requires capability={needs}>
          <Loaded />
        </Requires>
      ) : (
        <Loaded />
      ),
    };
  },
});

export const routes: RouteObject[] = [
  { path: paths.login, Component: LoginScreen, ErrorBoundary: ScreenError },
  {
    Component: Shell,
    ErrorBoundary: ScreenError,
    HydrateFallback: Blank,
    children: [
      // The last part is what the side sheet shows, so one screen answers for the list and for each thing in it.
      screen(paths.overview, "read_cluster", async () => (await import("./screens/overview")).OverviewScreen),
      screen(`${paths.topic}?`, "read_cluster", async () => (await import("./screens/topics")).TopicsScreen),
      screen(paths.ranges, "read_cluster", async () => (await import("./screens/ranges")).RangesScreen),
      screen(paths.segments, "read_cluster", async () => (await import("./screens/segments")).SegmentsScreen),
      screen(`${paths.group}?`, "read_cluster", async () => (await import("./screens/consumers")).ConsumersScreen),
      screen(paths.records, "inspect_records", async () => (await import("./screens/records")).RecordsScreen),
      screen(paths.record, "inspect_records", async () => (await import("./screens/record")).RecordScreen),
      screen(paths.cluster, "read_cluster", async () => (await import("./screens/cluster")).ClusterScreen),
      screen(paths.signals, "read_cluster", async () => (await import("./screens/signals")).SignalsScreen),
      screen(paths.access, "manage_users", async () => (await import("./screens/access")).AccessScreen),
      screen(paths.settings, null, async () => (await import("./screens/settings")).SettingsScreen),
      screen(paths.authorize_cli, null, async () => (await import("./screens/authorize-cli")).AuthorizeCliScreen),
      { path: "*", Component: NotFound },
    ],
  },
];

export function App({ router }: { router?: ReturnType<typeof createBrowserRouter> }) {
  const [client] = useState(createQueryClient);
  const [browser] = useState(() => router ?? createBrowserRouter(routes));
  return (
    // The page's policy refuses a style element, so no component may write one.
    <CSPProvider disableStyleElements>
      <QueryClientProvider client={client}>
        <TooltipProvider>
          <RouterProvider router={browser} />
          <Toaster />
        </TooltipProvider>
      </QueryClientProvider>
    </CSPProvider>
  );
}

// While the first screen's file is on its way: a moment, and a flash of anything would be worse.
function Blank() {
  return null;
}

function NotFound() {
  const { t } = useI18n();
  return (
    <Page title={t("not_found.title")}>
      <EmptyState
        title={t("not_found.title")}
        description={t("not_found.description")}
        action={
          <Link to={paths.overview} className="font-medium underline underline-offset-4">
            {t("not_found.back")}
          </Link>
        }
      />
    </Page>
  );
}

// A screen that throws, or whose file a newer release replaced, fails in its own place: the shell stays.
function ScreenError() {
  const { t } = useI18n();
  const error = useRouteError();
  return (
    <div className="p-4">
      <InlineError title={t("screen.crashed")} error={error} onRetry={() => window.location.reload()} />
    </div>
  );
}
