import { type LucideIcon, PlusIcon, XIcon } from "lucide-react";
import { type ReactNode, useId, useState } from "react";
import { MutationButton } from "../components/malachi/mutation-button";
import { Facts } from "../components/malachi/panel";
import { Segmented } from "../components/malachi/segmented";
import { followNotice } from "../components/malachi/toaster";
import { Button } from "../components/ui/button";
import { Input } from "../components/ui/input";
import { Label } from "../components/ui/label";
import { Textarea } from "../components/ui/textarea";
import type { Bytes, SendRecordDryRunRequest, SendRecordPlan } from "../generated/api";
import { formatBytes, formatDuration, formatInt } from "../lib/format";
import { type Translator, useI18n } from "../lib/i18n";
import { typedBytes } from "../lib/payload";
import { to } from "../sections";

type Encoding = Bytes["encoding"];
type Typed = { text: string; encoding: Encoding };
type Draft = {
  key: Typed;
  noKey: boolean;
  value: Typed;
  headers: { id: number; name: string; value: string }[];
  /** One for every header's value: a record with some of each is rare enough to write them all in Base64. */
  headersAs: Encoding;
};

const empty: Draft = {
  key: { text: "", encoding: "utf8" },
  noKey: false,
  value: { text: "", encoding: "utf8" },
  headers: [],
  headersAs: "utf8",
};

/** The record a draft writes, or `undefined` while a part of it is not one yet. */
export function draftRecord(draft: Draft): SendRecordDryRunRequest | undefined {
  const key = draft.noKey ? null : typedBytes(draft.key.encoding, draft.key.text);
  const value = typedBytes(draft.value.encoding, draft.value.text);
  const headers = draft.headers.map((header) => ({
    name: typedBytes("utf8", header.name) as Bytes,
    value: typedBytes(draft.headersAs, header.value),
  }));
  if (key === undefined || value === undefined) return undefined;
  if (headers.some((header) => header.name.data === "" || header.value === undefined)) return undefined;
  return { key, value, headers: headers as SendRecordDryRunRequest["headers"] & object };
}

// A key past this makes an address some browsers and proxies cut.
const longestKey = 1024;

/** Where to look for a record that may have been stored: by its key, which is the only name it has so far. */
export function lookFor(topic: string, key: Bytes | null | undefined): string {
  if (!key?.data || key.data.length > longestKey) return to("records", {}, { topic });
  const encoding: Record<string, string> = key.encoding === "base64" ? { key_encoding: "base64" } : {};
  return to("records", {}, { topic, key: key.data, ...encoding });
}

/** Sends one record to `topic`: its form, the preview of where it goes, and its outcome. */
export function SendRecord({ topic, icon }: { topic: string; icon?: LucideIcon }) {
  const i18n = useI18n();
  const { t } = i18n;
  const [draft, setDraft] = useState(empty);
  const record = draftRecord(draft);
  const title = t("send.record_to", { topic });
  return (
    <MutationButton
      needs="editor"
      {...(icon ? { icon } : {})}
      title={title}
      onOpen={() => setDraft(empty)}
      ready={record !== undefined}
      change={{
        path: "/api/v1/topics/{topic}/records/send",
        params: { topic },
        body: record ?? { value: { encoding: "utf8", data: "" } },
        label: title,
        // the record is in the active segment, which no listing of the topic counts
        invalidates: [],
        done: ({ result: { range, cursor } }) => ({
          title: t("send.sent_to", { topic }),
          description: t("send.sent_at", { range: formatInt(range), cursor }),
          actions: [
            { label: t("send.open"), onClick: () => followNotice(to("record", { topic, cursor })), closes: true },
          ],
        }),
        unknown: {
          title: t("send.unknown"),
          hint: t("send.unknown_hint"),
          look: { label: t("send.look"), path: lookFor(topic, record?.key) },
        },
      }}
      summary={({ plan }) => (
        <section aria-label={t("send.preview")}>
          <Facts items={sendFacts(plan.record, i18n)} />
        </section>
      )}
      form={<SendForm draft={draft} onChange={setDraft} />}
    >
      {icon ? title : t("send.record")}
    </MutationButton>
  );
}

const sendFacts = (record: SendRecordPlan["plan"]["record"], { t }: Translator) => [
  { label: t("send.goes_to"), value: t("send.to_range", { range: formatInt(record.range) }) },
  { label: t("record.key"), value: record.key_bytes === null ? t("record.no_key") : formatBytes(record.key_bytes) },
  { label: t("record.value"), value: formatBytes(record.value_bytes) },
  { label: t("record.headers"), value: `${formatInt(record.headers)}, ${formatBytes(record.headers_bytes)}` },
  {
    label: t("send.expires"),
    value:
      record.ttl_ms === null ? t("send.no_expiry") : t("send.expires_in", { duration: formatDuration(record.ttl_ms) }),
  },
];

function SendForm({ draft, onChange }: { draft: Draft; onChange: (draft: Draft) => void }) {
  const { t } = useI18n();
  const id = useId();
  const set = (changes: Partial<Draft>) => onChange({ ...draft, ...changes });
  const setHeader = (header: Draft["headers"][number]) =>
    set({ headers: draft.headers.map((other) => (other.id === header.id ? header : other)) });
  const bad = ({ encoding, text }: Typed) => typedBytes(encoding, text) === undefined;
  const badHeader = (text: string) => bad({ encoding: draft.headersAs, text });
  return (
    <div className="grid gap-4">
      <div className="grid gap-1.5">
        <PartHead label={<Label htmlFor={`${id}-key`}>{t("record.key")}</Label>}>
          <span className="flex items-center gap-1.5">
            <input
              id={`${id}-no-key`}
              type="checkbox"
              className="size-4 accent-primary"
              checked={draft.noKey}
              onChange={(event) => set({ noKey: event.target.checked })}
            />
            <Label htmlFor={`${id}-no-key`} className="text-xs text-muted-foreground">
              {t("send.no_key")}
            </Label>
          </span>
          <WrittenAs
            part={t("record.key")}
            value={draft.key.encoding}
            onChange={(encoding) => set({ key: { ...draft.key, encoding } })}
          />
        </PartHead>
        <Input
          id={`${id}-key`}
          className="font-mono"
          autoComplete="off"
          spellCheck={false}
          disabled={draft.noKey}
          value={draft.key.text}
          aria-invalid={!draft.noKey && bad(draft.key)}
          aria-describedby={`${id}-key-hint`}
          onChange={(event) => set({ key: { ...draft.key, text: event.target.value } })}
        />
        <Hint id={`${id}-key-hint`}>
          {draft.noKey ? null : bad(draft.key) ? t("send.invalid_base64") : draft.key.text ? null : t("send.empty_key")}
        </Hint>
      </div>
      <div className="grid gap-1.5">
        <PartHead label={<Label htmlFor={`${id}-value`}>{t("record.value")}</Label>}>
          <WrittenAs
            part={t("record.value")}
            value={draft.value.encoding}
            onChange={(encoding) => set({ value: { ...draft.value, encoding } })}
          />
        </PartHead>
        <Textarea
          id={`${id}-value`}
          className="max-h-60 font-mono"
          rows={4}
          spellCheck={false}
          value={draft.value.text}
          aria-invalid={bad(draft.value)}
          aria-describedby={`${id}-value-hint`}
          onChange={(event) => set({ value: { ...draft.value, text: event.target.value } })}
        />
        <Hint id={`${id}-value-hint`}>{bad(draft.value) ? t("send.invalid_base64") : null}</Hint>
      </div>
      <fieldset className="grid min-w-0 gap-1.5">
        <legend className="sr-only">{t("record.headers")}</legend>
        <PartHead
          label={
            <span aria-hidden="true" className="text-sm font-medium">
              {t("record.headers")}
            </span>
          }
        >
          {draft.headers.length ? (
            <WrittenAs
              part={t("record.headers")}
              value={draft.headersAs}
              onChange={(headersAs) => set({ headersAs })}
            />
          ) : null}
          <Button
            size="sm"
            variant="outline"
            onClick={() => {
              const next = Math.max(0, ...draft.headers.map((header) => header.id)) + 1;
              set({ headers: [...draft.headers, { id: next, name: "", value: "" }] });
            }}
          >
            <PlusIcon aria-hidden="true" />
            {t("send.add_header")}
          </Button>
        </PartHead>
        <div className="grid max-h-44 gap-2 overflow-y-auto">
          {draft.headers.map((header, index) => (
            <div key={header.id} className="grid grid-cols-[1fr_1fr_auto] items-center gap-2">
              <Input
                aria-label={t("send.header_name", { number: index + 1 })}
                className="font-mono"
                autoComplete="off"
                spellCheck={false}
                aria-invalid={header.name === ""}
                value={header.name}
                onChange={(event) => setHeader({ ...header, name: event.target.value })}
              />
              <Input
                aria-label={t("send.header_value", { number: index + 1 })}
                className="font-mono"
                autoComplete="off"
                spellCheck={false}
                aria-invalid={badHeader(header.value)}
                value={header.value}
                onChange={(event) => setHeader({ ...header, value: event.target.value })}
              />
              <Button
                size="icon-sm"
                variant="ghost"
                aria-label={t("send.remove_header", { number: index + 1 })}
                onClick={() => set({ headers: draft.headers.filter((other) => other.id !== header.id) })}
              >
                <XIcon aria-hidden="true" />
              </Button>
            </div>
          ))}
        </div>
        <Hint id={`${id}-headers-hint`}>
          {draft.headers.some((header) => badHeader(header.value)) ? t("send.invalid_base64") : null}
        </Hint>
      </fieldset>
    </div>
  );
}

const PartHead = ({ label, children }: { label: ReactNode; children: ReactNode }) => (
  <div className="flex min-h-8 items-center justify-between gap-2">
    {label}
    <span className="flex items-center gap-3">{children}</span>
  </div>
);

const Hint = ({ id, children }: { id: string; children: ReactNode }) => (
  <p id={id} className="text-xs text-muted-foreground empty:hidden">
    {children}
  </p>
);

function WrittenAs({ part, value, onChange }: { part: string; value: Encoding; onChange: (value: Encoding) => void }) {
  const { t } = useI18n();
  return (
    <Segmented
      label={t("send.written_as", { part })}
      value={value}
      options={[
        { value: "utf8", label: t("payload.text") },
        { value: "base64", label: "Base64" },
      ]}
      onChange={onChange}
    />
  );
}
