import { useState } from "react";
import type { Bytes } from "../../generated/api";
import { formatBytes } from "../../lib/format";
import { useI18n } from "../../lib/i18n";
import { hexDump, indentJson, toBytes } from "../../lib/payload";
import { CopyButton } from "./cursor-chip";
import { Segmented } from "./segmented";

type Form = "json" | "text" | "hex";
const dumped = 4096;

/**
 * What a producer wrote, as text whatever it says: never markup. It opens as the first form that fits it, and is copied
 * whole in the form shown, even where the screen cuts it.
 */
export function Payload({ payload, label, copy }: { payload: Bytes; label: string; copy: string }) {
  const { t } = useI18n();
  const [chosen, setChosen] = useState<Form | null>(null);
  const text = payload.encoding === "utf8" ? payload.data : null;
  const json = text === null ? null : indentJson(text);
  const forms: Form[] = [
    ...(json === null ? [] : ["json" as const]),
    ...(text === null ? [] : ["text" as const]),
    "hex",
  ];
  const form = chosen && forms.includes(chosen) ? chosen : (forms[0] ?? "hex");
  const bytes = toBytes(payload);
  if (bytes.length === 0) return <p className="text-sm text-muted-foreground">{t("payload.empty")}</p>;
  const shown = { json, text, hex: form === "hex" ? hexDump(bytes.subarray(0, dumped)) : null }[form];
  const whole = () => ({ json, text, hex: null })[form] ?? hexDump(bytes);
  return (
    <div className="grid grid-cols-1 gap-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <Segmented
          label={t("payload.form", { what: label })}
          value={form}
          options={forms.map((value) => ({ value, label: t(`payload.${value}`) }))}
          onChange={setChosen}
        />
        <CopyButton text={whole} label={copy} />
      </div>
      <section
        aria-label={t("payload.content", { what: label })}
        // biome-ignore lint/a11y/noNoninteractiveTabindex: it scrolls, so the keyboard has to reach it
        tabIndex={0}
        className="max-h-[60vh] w-full overflow-auto rounded-md bg-muted p-3 outline-none focus-visible:ring-3 focus-visible:ring-ring/50"
      >
        <pre className="font-mono text-xs break-words whitespace-pre-wrap">{shown}</pre>
      </section>
      {form === "hex" && bytes.length > dumped ? (
        <p className="text-sm text-muted-foreground">
          {t("payload.cut", { shown: formatBytes(dumped), size: formatBytes(bytes.length) })}
        </p>
      ) : null}
    </div>
  );
}
