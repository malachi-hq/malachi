import { useId } from "react";
import { DataTable } from "../components/malachi/data-table";
import { Page } from "../components/malachi/page";
import { Facts, Panel } from "../components/malachi/panel";
import { Segmented, type SegmentedOption } from "../components/malachi/segmented";
import keymap from "../keymap.json";
import { useI18n } from "../lib/i18n";
import { useMe } from "../lib/me";
import { type Preferences, setPreference, usePreferences } from "../lib/preferences";
import { useRead } from "../lib/queries";
import { sections } from "../sections";

export function SettingsScreen() {
  const { t } = useI18n();
  return (
    <Page title={t("nav.settings")}>
      <div className="grid items-start gap-4 lg:grid-cols-2">
        <div className="grid gap-4">
          <Appearance />
          <About />
        </div>
        <Keyboard />
      </div>
    </Page>
  );
}

function Choice<Name extends keyof Preferences>({
  name,
  label,
  options,
}: {
  name: Name;
  label: string;
  options: SegmentedOption<Preferences[Name]>[];
}) {
  const value = usePreferences()[name];
  const id = useId();
  return (
    <div className="flex flex-wrap items-center justify-between gap-2">
      <span id={id}>{label}</span>
      <Segmented label={label} value={value} options={options} onChange={(next) => setPreference(name, next)} />
    </div>
  );
}

function Appearance() {
  const { t } = useI18n();
  return (
    <Panel title={t("settings.appearance")}>
      <div className="grid gap-4">
        <Choice
          name="theme"
          label={t("settings.theme")}
          options={[
            { value: "auto", label: t("settings.theme.auto") },
            { value: "light", label: t("settings.theme.light") },
            { value: "dark", label: t("settings.theme.dark") },
          ]}
        />
        <Choice
          name="density"
          label={t("settings.density")}
          options={[
            { value: "comfortable", label: t("settings.density.comfortable") },
            { value: "default", label: t("settings.density.default") },
            { value: "compact", label: t("settings.density.compact") },
          ]}
        />
        <Choice
          name="locale"
          label={t("settings.language")}
          options={[
            { value: "auto", label: t("settings.language.auto") },
            { value: "en_US", label: "English" },
            { value: "pt_BR", label: "Português" },
          ]}
        />
        <Choice
          name="timezone"
          label={t("settings.timezone")}
          options={[
            { value: "utc", label: t("settings.timezone.utc") },
            { value: "browser", label: t("settings.timezone.browser") },
          ]}
        />
        <p className="text-sm text-muted-foreground">{t("settings.saved_here")}</p>
      </div>
    </Panel>
  );
}

function Keyboard() {
  const { t } = useI18n();
  const rows = [
    ...sections.map(({ id, label }) => ({ key: keymap[id], action: t(label) })),
    { key: keymap.filter, action: t("settings.keymap.filter") },
    { key: keymap.refresh, action: t("shell.refresh") },
    { key: keymap.pause, action: t("settings.keymap.pause") },
    { key: "Ctrl K, ⌘K", action: t("settings.keymap.palette") },
  ];
  return (
    <Panel title={t("settings.keymap")} flush>
      <div className="p-4">
        <Choice
          name="shortcuts"
          label={t("settings.shortcuts")}
          options={[
            { value: "on", label: t("settings.shortcuts.on") },
            { value: "off", label: t("settings.shortcuts.off") },
          ]}
        />
      </div>
      <DataTable
        label={t("settings.keymap")}
        rows={rows}
        rowId={(row) => row.key}
        columns={[
          { id: "key", header: t("settings.keymap.key"), value: (row) => row.key, mono: true },
          { id: "action", header: t("settings.keymap.action"), value: (row) => row.action },
        ]}
      />
    </Panel>
  );
}

const link = "underline underline-offset-4";

function About() {
  const { t } = useI18n();
  const me = useMe();
  const cluster = useRead("/api/v1/cluster", { enabled: me.capabilities.includes("read_cluster") });
  const releases = cluster.data?.nodes.filter((node) => node.version).map((node) => `${node.version} (${node.name})`);
  return (
    <Panel title={t("settings.about")}>
      <Facts
        items={[
          { label: t("settings.about.user"), value: me.username ?? t("shell.anonymous") },
          { label: t("settings.about.role"), value: me.role ?? t("shell.no_role") },
          { label: t("settings.about.permissions"), value: me.permissions.join(", ") || "-" },
          { label: t("settings.about.release"), value: releases?.join(", ") || t("common.unknown") },
          {
            label: t("settings.about.source"),
            value: (
              <a className={link} href="https://github.com/malachi-hq/malachi" target="_blank" rel="noreferrer">
                github.com/malachi-hq/malachi
              </a>
            ),
          },
          {
            label: t("settings.about.licenses"),
            value: (
              <a className={link} href="/third-party-licenses.txt" target="_blank" rel="noreferrer">
                third-party-licenses.txt
              </a>
            ),
          },
        ]}
      />
    </Panel>
  );
}
