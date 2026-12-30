import { HistoryIcon } from "lucide-react";
import { useState } from "react";
import { useLocation, useNavigate, useSearchParams } from "react-router";
import { Answer } from "../components/malachi/answer";
import { type Column, DataTable, ListPanel } from "../components/malachi/data-table";
import { DetailSheet, SheetPart } from "../components/malachi/detail-sheet";
import { mutationName } from "../components/malachi/mutation/mutation-dialog";
import { EmptyState } from "../components/malachi/notices";
import { Facts } from "../components/malachi/panel";
import { Time } from "../components/malachi/time";
import { Button } from "../components/ui/button";
import { Input } from "../components/ui/input";
import { NativeSelect, NativeSelectOption } from "../components/ui/native-select";
import type { AuditEntry, AuditOutcome, Reads } from "../generated/api";
import { ApiError } from "../lib/api";
import { type Translator, useI18n } from "../lib/i18n";
import { printJson } from "../lib/json";
import type { MutationPath } from "../lib/mutations";
import { useListing, useRead } from "../lib/queries";
import { timeCell, useColumns } from "./columns";

type Filters = Reads["/api/v1/audit"]["query"];

const mutationPaths: MutationPath[] = [
  "/api/v1/policies/{policy}/define",
  "/api/v1/policies/{policy}/delete",
  "/api/v1/topics/{topic}/policy/bind",
  "/api/v1/topics/{topic}/ranges/{range}/seal",
  "/api/v1/topics/{topic}/delete",
  "/api/v1/flags/{flag}/enable",
  "/api/v1/flags/{flag}/pause",
  "/api/v1/sessions/{session}/revoke",
  "/api/v1/users/{username}/sessions/revoke",
  "/api/v1/lockouts/{username}/clear",
];
/** Every mutation's name, as the filter offers them. */
export const mutationNames = mutationPaths.map(mutationName).sort();

const kinds = ["dry_run", "apply"] as const;
const outcomes = ["success", "failure"] as const;

/** A name the node takes as a user's: 1 to 255 UTF-8 bytes, with no control or format character and no line or
 * paragraph separator (spaces are fine). */
export const actorName = (name: string) =>
  new TextEncoder().encode(name).length <= 255 && name.length > 0 && !/[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/u.test(name);

/** The filters the address holds, those the node accepts only: a hand-written address cannot ask for a 400. */
export function auditFilters(search: URLSearchParams): Filters {
  const filters: Filters = { page_size: 50 };
  const kind = search.get("kind");
  const outcome = search.get("outcome");
  const mutation = search.get("mutation");
  const actor = search.get("actor");
  if (kind && (kinds as readonly string[]).includes(kind)) filters.kind = kind as (typeof kinds)[number];
  if (outcome && (outcomes as readonly string[]).includes(outcome)) {
    filters.outcome = outcome as (typeof outcomes)[number];
  }
  if (mutation && mutationNames.includes(mutation)) filters.mutation = mutation;
  if (actor && actorName(actor)) filters.actor = actor;
  return filters;
}

const outcomeText = (
  { outcome, outcome_unknown }: Pick<AuditEntry, "outcome" | "outcome_unknown">,
  { t }: Translator,
) =>
  outcome_unknown
    ? `${t("audit.outcome.failure")}, ${t("audit.may_have_applied")}`
    : t(outcome === "success" ? "audit.outcome.success" : "audit.outcome.failure");

const auditColumns = (i18n: Translator): Column<AuditEntry>[] => {
  const { t, tServer } = i18n;
  return [
    { id: "at", header: t("audit.at"), value: ({ at }) => at, ...timeCell(({ at }: AuditEntry) => at) },
    {
      id: "kind",
      header: t("audit.kind"),
      value: ({ kind }) => t(kind === "apply" ? "audit.kind.apply" : "audit.kind.dry_run"),
    },
    { id: "mutation", header: t("audit.mutation"), value: ({ mutation, action }) => mutation ?? action, mono: true },
    { id: "actor", header: t("audit.actor"), value: ({ actor }) => actor, mono: true },
    {
      id: "outcome",
      header: t("audit.outcome"),
      value: (entry) => outcomeText(entry, i18n),
      cell: (entry) => (
        <span className={entry.outcome === "failure" ? "text-state-damaged" : undefined}>
          {outcomeText(entry, i18n)}
        </span>
      ),
    },
    {
      id: "reason",
      header: t("audit.reason"),
      value: ({ reason }) => (reason ? tServer(reason) : "-"),
      cell: ({ reason, outcomes_elsewhere }) => (
        <span className="grid gap-0.5">
          <span>{reason ? tServer(reason) : "-"}</span>
          {outcomes_elsewhere ? <span className="text-xs text-muted-foreground">{t("audit.elsewhere")}</span> : null}
        </span>
      ),
    },
    { id: "node", header: t("node.label"), value: ({ node }) => node, mono: true },
  ];
};

/** Access > Audit: every preview and apply of a console change, newest first, gathered from every node. */
export function AuditTab() {
  const { t } = useI18n();
  const [search] = useSearchParams();
  const { search: here } = useLocation();
  const filters = auditFilters(search);
  const query = useListing("/api/v1/audit", "entries", { query: filters, every: 15_000 });
  const open = search.get("audit_id");
  const link = (auditId: string) => {
    const next = new URLSearchParams(here);
    next.set("audit_id", auditId);
    return `?${next.toString()}`;
  };
  // A page can come back empty with more to read: the walk stops at a bound per node. Going on is asked for.
  const empty = query.data?.hasMore ? (
    <EmptyState
      icon={HistoryIcon}
      title={t("audit.scanned")}
      action={
        <Button
          size="sm"
          variant="outline"
          disabled={query.isFetchingNextPage}
          onClick={() => void query.fetchNextPage()}
        >
          {t("audit.continue")}
        </Button>
      }
    />
  ) : (
    <EmptyState icon={HistoryIcon} title={t("audit.empty")} description={t("audit.empty_hint")} />
  );
  return (
    <>
      <ListPanel
        title={t("access.audit")}
        query={query}
        columns={useColumns(auditColumns)}
        rowId={({ audit_id }) => audit_id}
        rowHref={({ audit_id }) => link(audit_id)}
        isSelected={({ audit_id }) => audit_id === open}
        counted={false}
        actions={<AuditFilters filters={filters} />}
        empty={empty}
      />
      {open ? <AuditSheet key={open} auditId={open} /> : null}
    </>
  );
}

function AuditFilters({ filters }: { filters: Filters }) {
  const { t } = useI18n();
  const [, setSearch] = useSearchParams();
  const [actor, setActor] = useState(filters.actor ?? "");
  const set = (name: string, value: string) =>
    setSearch(
      (current) => {
        const next = new URLSearchParams(current);
        next.delete(name);
        next.delete("audit_id");
        if (value) next.set(name, value);
        return next;
      },
      { replace: true },
    );
  const trimmed = actor.trim();
  // A name the node would refuse filters nothing: it is said here, not sent.
  const invalid = trimmed !== "" && !actorName(trimmed);
  const apply = () => {
    if (!invalid) set("actor", trimmed);
  };
  return (
    <>
      <NativeSelect
        size="sm"
        aria-label={t("audit.kind")}
        value={filters.kind ?? ""}
        onChange={(event) => set("kind", event.target.value)}
      >
        <NativeSelectOption value="">{`${t("audit.kind")}: ${t("audit.any")}`}</NativeSelectOption>
        <NativeSelectOption value="dry_run">{t("audit.kind.dry_run")}</NativeSelectOption>
        <NativeSelectOption value="apply">{t("audit.kind.apply")}</NativeSelectOption>
      </NativeSelect>
      <NativeSelect
        size="sm"
        aria-label={t("audit.outcome")}
        value={filters.outcome ?? ""}
        onChange={(event) => set("outcome", event.target.value)}
      >
        <NativeSelectOption value="">{`${t("audit.outcome")}: ${t("audit.any")}`}</NativeSelectOption>
        <NativeSelectOption value="success">{t("audit.outcome.success")}</NativeSelectOption>
        <NativeSelectOption value="failure">{t("audit.outcome.failure")}</NativeSelectOption>
      </NativeSelect>
      <NativeSelect
        size="sm"
        aria-label={t("audit.mutation")}
        value={filters.mutation ?? ""}
        onChange={(event) => set("mutation", event.target.value)}
      >
        <NativeSelectOption value="">{`${t("audit.mutation")}: ${t("audit.any")}`}</NativeSelectOption>
        {mutationNames.map((name) => (
          <NativeSelectOption key={name} value={name}>
            {name}
          </NativeSelectOption>
        ))}
      </NativeSelect>
      <form
        onSubmit={(event) => {
          event.preventDefault();
          apply();
        }}
      >
        <Input
          aria-label={t("audit.actor")}
          aria-invalid={invalid}
          aria-describedby={invalid ? "audit-actor-invalid" : undefined}
          placeholder={t("audit.actor")}
          value={actor}
          className="h-8 w-36 font-mono"
          onChange={(event) => setActor(event.target.value)}
          onBlur={apply}
        />
        {invalid && (
          <p id="audit-actor-invalid" className="text-state-damaged text-xs">
            {t("audit.actor_invalid")}
          </p>
        )}
      </form>
    </>
  );
}

const outcomeColumns = ({ t }: Translator): Column<AuditOutcome>[] => [
  { id: "at", header: t("audit.at"), value: ({ at }) => at, ...timeCell(({ at }: AuditOutcome) => at) },
  {
    id: "kind",
    header: t("audit.kind"),
    value: ({ answered }) => t(answered ? "audit.answered" : "audit.recorded"),
  },
  { id: "event", header: t("audit.mutation"), value: ({ event_type }) => event_type, mono: true },
  { id: "status", header: t("audit.outcome"), value: ({ status }) => status, mono: true },
  { id: "node", header: t("node.label"), value: ({ node }) => node, mono: true },
];

function AuditSheet({ auditId }: { auditId: string }) {
  const i18n = useI18n();
  const { t, tServer } = i18n;
  const navigate = useNavigate();
  const { search } = useLocation();
  // Outcomes are written after the answer, and on other nodes: the sheet reads them again while it is open.
  const query = useRead("/api/v1/audit/{audit_id}", { params: { audit_id: auditId }, every: 15_000 });
  const columns = useColumns(outcomeColumns);
  const close = () => {
    const kept = new URLSearchParams(search);
    kept.delete("audit_id");
    navigate({ search: kept.toString() });
  };
  const missing = query.error instanceof ApiError && query.error.problem.status === 404;
  return (
    <DetailSheet title={auditId} description={t("audit.detail")} onClose={close}>
      {missing ? (
        <EmptyState title={t("audit.not_found")} description={t("audit.not_found_hint")} />
      ) : (
        <Answer query={query} what={t("audit.detail")} coverage={(detail) => detail}>
          {({ request, outcomes, truncated }) => (
            <>
              <SheetPart title={t("audit.request")}>
                <Facts
                  items={[
                    { label: t("audit.at"), value: <Time value={request.at} /> },
                    {
                      label: t("audit.kind"),
                      value: t(request.kind === "apply" ? "audit.kind.apply" : "audit.kind.dry_run"),
                    },
                    { label: t("audit.mutation"), value: request.mutation ?? request.action },
                    { label: t("audit.actor"), value: request.actor },
                    { label: t("access.address"), value: request.ip ?? "-" },
                    { label: t("node.label"), value: request.node },
                    { label: t("audit.outcome"), value: outcomeText(request, i18n) },
                    ...(request.reason ? [{ label: t("audit.reason"), value: tServer(request.reason) }] : []),
                  ]}
                />
              </SheetPart>
              <SheetPart title={t("audit.outcomes")}>
                {truncated ? <p className="text-sm text-muted-foreground">{t("audit.truncated")}</p> : null}
                {outcomes.length ? (
                  <DataTable
                    label={t("audit.outcomes")}
                    columns={columns}
                    rows={outcomes}
                    rowId={({ event_id }) => event_id}
                  />
                ) : (
                  <p className="text-sm text-muted-foreground">{t("audit.no_outcomes")}</p>
                )}
              </SheetPart>
              <SheetPart title={t("audit.details")}>
                <pre className="overflow-auto rounded-md border bg-muted/40 p-2 font-mono text-xs whitespace-pre-wrap break-all">
                  {printJson(request.details)}
                </pre>
              </SheetPart>
            </>
          )}
        </Answer>
      )}
    </DetailSheet>
  );
}
