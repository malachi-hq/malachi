import { CheckIcon, CopyIcon } from "lucide-react";
import { useEffect, useState } from "react";
import { useI18n } from "../../lib/i18n";
import { notify } from "./toaster";

/** Copies `text`, and says for a moment that it did. */
export function CopyButton({ text, label, children }: { text: string; label: string; children?: string }) {
  const { t } = useI18n();
  const [copied, setCopied] = useState(false);
  useEffect(() => {
    if (!copied) return;
    const timer = setTimeout(() => setCopied(false), 1500);
    return () => clearTimeout(timer);
  }, [copied]);
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text);
      setCopied(true);
    } catch {
      // Over plain HTTP the browser offers no clipboard, except on localhost.
      notify({ title: t("common.copy_failed"), description: text });
    }
  };
  return (
    <button
      type="button"
      onClick={copy}
      title={text}
      aria-label={copied ? t("common.copied") : label}
      className="inline-flex h-6 max-w-full items-center gap-1.5 rounded-sm border bg-muted px-2 font-mono text-xs whitespace-nowrap text-foreground outline-none focus-visible:ring-3 focus-visible:ring-ring/50"
    >
      {children ? <span className="max-w-[11ch] truncate">{children}</span> : null}
      {copied ? (
        <CheckIcon aria-hidden="true" className="size-3 shrink-0 text-state-active" />
      ) : (
        <CopyIcon aria-hidden="true" className="size-3 shrink-0" />
      )}
    </button>
  );
}

/**
 * A position in the log: opaque, copied whole, never a number to count with. It is cut short by the style alone, so
 * what is seen stays part of the name it is called by.
 */
export function CursorChip({ cursor }: { cursor: string }) {
  const { t } = useI18n();
  return (
    <CopyButton text={cursor} label={t("cursor.copy", { cursor })}>
      {cursor}
    </CopyButton>
  );
}
