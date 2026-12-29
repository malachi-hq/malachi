import { type Column, ListPanel } from "../components/malachi/data-table";
import { MutationButton } from "../components/malachi/mutation-button";
import { EmptyState } from "../components/malachi/notices";
import { Page } from "../components/malachi/page";
import { UrlTabs } from "../components/malachi/url-tabs";
import type { AclGrant, Lockout, Session, User } from "../generated/api";
import { formatDuration } from "../lib/format";
import { type Translator, useI18n } from "../lib/i18n";
import { type ListingQuery, useListing } from "../lib/queries";
import { known, timeCell, useColumns } from "./columns";

const page = { query: { page_size: 1000 }, every: 15_000 };

export function AccessScreen() {
  const { t } = useI18n();
  return (
    <Page title={t("nav.access")}>
      <UrlTabs
        label={t("nav.access")}
        tabs={[
          { id: "users", label: t("access.users"), content: <Users /> },
          { id: "grants", label: t("access.grants"), content: <Grants /> },
          { id: "sessions", label: t("access.sessions"), content: <Sessions /> },
          { id: "lockouts", label: t("access.lockouts"), content: <Lockouts /> },
        ]}
      />
    </Page>
  );
}

const useUsers = () => useListing("/api/v1/users", "users", page);

const userColumns = ({ t }: Translator): Column<User>[] => [
  { id: "user", header: t("access.user"), value: ({ username }) => username, mono: true },
  {
    id: "role",
    header: t("access.role"),
    value: ({ effective_role }) => effective_role ?? "-",
    mono: true,
    facet: true,
  },
  {
    id: "permissions",
    header: t("access.permissions"),
    value: ({ permissions }) => permissions.join(" ") || "-",
    mono: true,
  },
  { id: "grants", header: t("access.grants"), value: ({ acls }) => acls.length, numeric: true },
  {
    id: "created",
    header: t("access.created"),
    value: ({ created_at }) => created_at,
    ...timeCell(({ created_at }: User) => created_at),
  },
  {
    id: "actions",
    header: t("common.actions"),
    value: () => null,
    cell: () => (
      <MutationButton size="xs" needs="admin">
        {t("access.revoke_all")}
      </MutationButton>
    ),
  },
];

function Users() {
  const { t } = useI18n();
  return (
    <ListPanel
      title={t("access.users")}
      query={useUsers()}
      columns={useColumns(userColumns)}
      rowId={({ username }) => username}
      empty={<EmptyState title={t("access.no_users")} />}
    />
  );
}

type Grant = AclGrant & { username: string };

const grantColumns = ({ t }: Translator): Column<Grant>[] => [
  { id: "user", header: t("access.user"), value: ({ username }) => username, mono: true, facet: true },
  { id: "operation", header: t("access.operation"), value: ({ operation }) => operation, mono: true, facet: true },
  { id: "resource", header: t("access.resource"), value: ({ resource }) => resource, mono: true },
];

function Grants() {
  const { t } = useI18n();
  const users = useUsers();
  const rows = users.data?.rows.flatMap(({ username, acls }) => acls.map((grant) => ({ username, ...grant })));
  const query: ListingQuery<Grant> = {
    ...users,
    data: users.data &&
      rows && {
        ...users.data,
        rows,
        total: { count: rows.length, relation: users.data.hasMore ? "gte" : "eq" },
      },
  };
  return (
    <ListPanel
      title={t("access.grants")}
      query={query}
      columns={useColumns(grantColumns)}
      rowId={({ username, operation, resource }) => `${username}\n${operation}\n${resource}`}
      footer={<span className="font-sans">{t("access.grants_note")}</span>}
      empty={<EmptyState title={t("access.no_grants")} description={t("access.grants_note")} />}
    />
  );
}

const sessionColumns = ({ t }: Translator): Column<Session>[] => [
  { id: "user", header: t("access.user"), value: ({ username }) => username, mono: true, facet: true },
  { id: "address", header: t("access.address"), value: ({ ip }) => ip, mono: true },
  { id: "node", header: t("node.label"), value: ({ node }) => node, mono: true, facet: true },
  {
    id: "started",
    header: t("access.started"),
    value: ({ created_at }) => created_at,
    ...timeCell(({ created_at }: Session) => created_at),
  },
  {
    id: "last",
    header: t("access.last_request"),
    value: ({ last_activity }) => last_activity,
    ...timeCell(({ last_activity }: Session) => last_activity),
  },
  {
    id: "expires",
    header: t("access.expires"),
    value: ({ expires_at }) => expires_at,
    ...timeCell(({ expires_at }: Session) => expires_at),
  },
  {
    id: "actions",
    header: t("common.actions"),
    value: () => null,
    cell: () => (
      <MutationButton size="xs" needs="admin">
        {t("access.revoke")}
      </MutationButton>
    ),
  },
];

function Sessions() {
  const { t } = useI18n();
  return (
    <ListPanel
      title={t("access.sessions")}
      query={useListing("/api/v1/sessions", "sessions", page)}
      columns={useColumns(sessionColumns)}
      rowId={({ session }) => session}
      empty={<EmptyState title={t("access.no_sessions")} />}
    />
  );
}

const lockoutColumns = ({ t }: Translator): Column<Lockout>[] => [
  { id: "user", header: t("access.user"), value: ({ username }) => username, mono: true },
  { id: "address", header: t("access.address"), value: ({ ip }) => ip, mono: true },
  { id: "attempts", header: t("access.attempts"), value: ({ attempts }) => attempts, numeric: true },
  {
    id: "since",
    header: t("access.locked_since"),
    value: ({ locked_at }) => locked_at,
    ...timeCell(({ locked_at }: Lockout) => locked_at),
  },
  {
    id: "remaining",
    header: t("access.remaining"),
    value: ({ remaining_ms }) => remaining_ms,
    cell: ({ remaining_ms }) => known(remaining_ms, formatDuration),
    numeric: true,
  },
  {
    id: "actions",
    header: t("common.actions"),
    value: () => null,
    cell: () => (
      <MutationButton size="xs" needs="admin">
        {t("access.clear")}
      </MutationButton>
    ),
  },
];

function Lockouts() {
  const { t } = useI18n();
  return (
    <ListPanel
      title={t("access.lockouts")}
      query={useListing("/api/v1/lockouts", "lockouts", page)}
      columns={useColumns(lockoutColumns)}
      rowId={({ username, ip }) => `${username}\n${ip}`}
      empty={<EmptyState title={t("access.no_lockouts")} description={t("access.no_lockouts_hint")} />}
    />
  );
}
