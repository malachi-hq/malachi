import type { LucideIcon } from "lucide-react";
import { useId, useState } from "react";
import { MutationButton } from "../components/malachi/mutation-button";
import { Input } from "../components/ui/input";
import { Label } from "../components/ui/label";
import { NativeSelect, NativeSelectOption } from "../components/ui/native-select";
import type { Cluster, PolicyField, PolicyFields, PolicyValue } from "../generated/api";
import { useI18n } from "../lib/i18n";
import { useRead } from "../lib/queries";

// What a policy change makes stale: the policies, every topic's policy in force, and the topics' own policy column.
export const policyKeys = [
  ["read", "/api/v1/policies"],
  ["read", "/api/v1/topics/{topic}/policy"],
  ["listing", "/api/v1/topics"],
];

/**
 * The lowest policy machine version any node reports, the one a new field has to wait for; `null` when no node
 * reports one, and then every field is offered and the node checks them.
 */
export function policyVersion(cluster: Cluster | undefined): number | null {
  const versions = (cluster?.nodes ?? []).flatMap(({ machine_versions }) =>
    (machine_versions ?? []).filter(({ machine }) => machine === "policy").map(({ effective }) => Number(effective)),
  );
  return versions.length ? Math.min(...versions) : null;
}

type Mode = "inherit" | "set" | "off";
export type FieldDraft = { mode: Mode; text: string };
export type Draft = Record<string, FieldDraft>;

/** The value typed for `field`, or `undefined` while it is not one the field accepts. */
export function fieldValue(field: PolicyField, text: string): PolicyValue | undefined {
  const trimmed = text.trim();
  if (field.type === "bound") {
    if (!/^\d{1,19}$/.test(trimmed)) return undefined;
    const value = BigInt(trimmed);
    if (field.min !== null && value < BigInt(field.min)) return undefined;
    return value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value;
  }
  if (field.type === "names") {
    const names = trimmed.split(/\s+/).filter(Boolean);
    return names.length >= 1 && names.length <= 64 ? names : undefined;
  }
  return trimmed ? trimmed : undefined;
}

/** The fields a draft sets: left out when inherited, `null` when off. `undefined` while one is not valid yet. */
export function draftFields(fields: PolicyField[], draft: Draft): PolicyFields | undefined {
  const out: PolicyFields = {};
  for (const field of fields) {
    const entry = draft[field.name];
    if (!entry || entry.mode === "inherit") continue;
    if (entry.mode === "off") {
      out[field.name] = null;
      continue;
    }
    const value = fieldValue(field, entry.text);
    if (value === undefined) return undefined;
    out[field.name] = value;
  }
  return out;
}

// As the node checks it: any name but the empty one.
const validName = (name: string) => name !== "";

/** Defines a policy, new or over an existing one of that name, from the catalogue of fields the node answers. */
export function DefinePolicy({ fields }: { fields: PolicyField[] }) {
  const { t } = useI18n();
  const id = useId();
  const [name, setName] = useState("");
  const [draft, setDraft] = useState<Draft>({});
  const version = policyVersion(useRead("/api/v1/cluster", { every: 60_000 }).data);
  const set = draftFields(fields, draft);
  const ready = validName(name) && set !== undefined;
  const label = t("policy.define_what", { policy: name });

  return (
    <MutationButton
      needs="editor"
      title={t("policy.define")}
      onOpen={() => {
        setName("");
        setDraft({});
      }}
      ready={ready}
      change={{
        path: "/api/v1/policies/{policy}/define",
        params: { policy: name },
        body: { fields: set ?? {} },
        label,
        invalidates: policyKeys,
      }}
      form={
        <div className="grid gap-3">
          <div className="grid gap-1.5">
            <Label htmlFor={`${id}-name`}>{t("policy.name")}</Label>
            <Input
              id={`${id}-name`}
              value={name}
              className="font-mono"
              autoComplete="off"
              spellCheck={false}
              onChange={(event) => setName(event.target.value)}
            />
          </div>
          <fieldset className="grid gap-2">
            <legend className="mb-1 text-sm font-medium">{t("policy.fields")}</legend>
            {version === null ? <p className="text-xs text-muted-foreground">{t("policy.version_unknown")}</p> : null}
            {fields.map((field) => (
              <FieldRow
                key={field.name}
                field={field}
                version={version}
                value={draft[field.name] ?? { mode: "inherit", text: "" }}
                onChange={(next) => setDraft({ ...draft, [field.name]: next })}
              />
            ))}
          </fieldset>
        </div>
      }
    >
      {t("policy.define")}
    </MutationButton>
  );
}

function FieldRow({
  field,
  version,
  value,
  onChange,
}: {
  field: PolicyField;
  version: number | null;
  value: FieldDraft;
  onChange: (next: FieldDraft) => void;
}) {
  const { t } = useI18n();
  const id = useId();
  // A field the policy machine does not know yet is refused by it: offered inert, with the reason.
  const tooNew = version !== null && field.since > version;
  const invalid = value.mode === "set" && value.text !== "" && fieldValue(field, value.text) === undefined;
  const hints = [
    tooNew ? t("policy.field_since", { since: field.since, version }) : null,
    field.requires.length ? t("policy.field_requires", { fields: field.requires.join(", ") }) : null,
    field.type === "names" && value.mode === "set" ? t("policy.field_names_hint") : null,
  ].filter(Boolean);
  return (
    <div className="grid gap-1">
      <div className="flex items-center gap-2">
        <Label htmlFor={`${id}-mode`} className="min-w-0 flex-1 font-mono text-xs">
          {field.name}
        </Label>
        <NativeSelect
          id={`${id}-mode`}
          size="sm"
          disabled={tooNew}
          value={value.mode}
          onChange={(event) => onChange({ ...value, mode: event.target.value as Mode })}
        >
          {field.policy_only ? null : (
            <NativeSelectOption value="inherit">{t("policy.field_inherit")}</NativeSelectOption>
          )}
          {field.policy_only ? <NativeSelectOption value="inherit">{t("policy.field_off")}</NativeSelectOption> : null}
          <NativeSelectOption value="set">{t("policy.field_set")}</NativeSelectOption>
          {field.policy_only ? null : <NativeSelectOption value="off">{t("policy.field_off")}</NativeSelectOption>}
        </NativeSelect>
      </div>
      {value.mode === "set" ? (
        <Input
          aria-label={field.name}
          value={value.text}
          className="font-mono"
          inputMode={field.type === "bound" ? "numeric" : "text"}
          aria-invalid={invalid}
          onChange={(event) => onChange({ ...value, text: event.target.value })}
        />
      ) : null}
      {hints.map((hint) => (
        <p key={hint} className="text-xs text-muted-foreground">
          {hint}
        </p>
      ))}
    </div>
  );
}

/** Deletes a policy; with force, although topics are bound to it, which then follow the global values. */
export function DeletePolicy({ policy }: { policy: string }) {
  const { t } = useI18n();
  const id = useId();
  const [force, setForce] = useState(false);
  return (
    <MutationButton
      size="xs"
      needs="editor"
      title={t("policy.delete_what", { policy })}
      onOpen={() => setForce(false)}
      change={{
        path: "/api/v1/policies/{policy}/delete",
        params: { policy },
        body: force ? { force: true } : {},
        label: t("policy.delete_what", { policy }),
        invalidates: policyKeys,
      }}
      form={
        <div className="flex items-center gap-2">
          <input
            id={id}
            type="checkbox"
            className="size-4 accent-primary"
            checked={force}
            onChange={(event) => setForce(event.target.checked)}
          />
          <Label htmlFor={id}>{t("policy.force")}</Label>
        </div>
      }
    >
      {t("policy.delete")}
    </MutationButton>
  );
}

/** Binds a topic to a policy, or back to the global values. */
export function BindPolicy({ topic, current, icon }: { topic: string; current: string | null; icon?: LucideIcon }) {
  const { t } = useI18n();
  const [choice, setChoice] = useState<string>("");
  const policy = choice === "" ? null : choice;
  const what = t("policy.bind_what", { topic });
  return (
    <MutationButton
      needs="editor"
      {...(icon ? { icon } : {})}
      title={what}
      onOpen={() => setChoice(current ?? "")}
      ready={policy !== current}
      change={{
        path: "/api/v1/topics/{topic}/policy/bind",
        params: { topic },
        body: { policy },
        label: what,
        invalidates: policyKeys,
      }}
      form={<PolicyChoice value={choice} onChange={setChoice} />}
    >
      {icon ? what : t("policy.bind")}
    </MutationButton>
  );
}

// Drawn only once the dialog opens, so a list of topics does not read the policies for each of its rows.
function PolicyChoice({ value, onChange }: { value: string; onChange: (policy: string) => void }) {
  const { t } = useI18n();
  const id = useId();
  const policies = useRead("/api/v1/policies", { every: 30_000 }).data?.policies ?? [];
  // The one in force stays chosen while the policies are still being read.
  const names = policies.map(({ name }) => name);
  return (
    <div className="grid gap-1.5">
      <Label htmlFor={id}>{t("policy.label")}</Label>
      <NativeSelect id={id} className="w-full" value={value} onChange={(event) => onChange(event.target.value)}>
        <NativeSelectOption value="">{t("policy.unbind")}</NativeSelectOption>
        {(value === "" || names.includes(value) ? names : [value, ...names]).map((name) => (
          <NativeSelectOption key={name} value={name}>
            {name}
          </NativeSelectOption>
        ))}
      </NativeSelect>
    </div>
  );
}
