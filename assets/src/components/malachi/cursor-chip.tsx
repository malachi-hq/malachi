import { CheckIcon, CopyIcon } from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { useI18n } from "../../lib/i18n";
import { Button } from "../ui/button";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "../ui/dialog";
import { Textarea } from "../ui/textarea";

/**
 * Copies `text`, and says for a moment that it did. Where the browser refuses, as it does over plain HTTP except on
 * localhost, the text is shown selected, to be copied by hand. A text that costs something to write is given as a
 * function, and written when it is asked for.
 */
export function CopyButton({
  text,
  label,
  children,
}: {
  text: string | (() => string);
  label: string;
  children?: string;
}) {
  const { t } = useI18n();
  const [copied, setCopied] = useState(false);
  const [refused, setRefused] = useState<string | null>(null);
  useEffect(() => {
    if (!copied) return;
    const timer = setTimeout(() => setCopied(false), 1500);
    return () => clearTimeout(timer);
  }, [copied]);
  const copy = async (whole: string) => {
    try {
      await navigator.clipboard.writeText(whole);
      setCopied(true);
      setRefused(null);
    } catch {
      setRefused(whole);
    }
  };
  return (
    <>
      <button
        type="button"
        onClick={() => void copy(typeof text === "string" ? text : text())}
        title={label}
        aria-label={copied ? t("common.copied") : label}
        className="inline-flex h-6 min-w-6 max-w-full items-center justify-center gap-1.5 rounded-sm border bg-muted px-1.5 font-mono text-xs whitespace-nowrap text-foreground outline-none focus-visible:ring-3 focus-visible:ring-ring/50"
      >
        {children ? <span className="max-w-[11ch] truncate">{children}</span> : null}
        {copied ? (
          <CheckIcon aria-hidden="true" className="size-3 shrink-0 text-state-active" />
        ) : (
          <CopyIcon aria-hidden="true" className="size-3 shrink-0" />
        )}
      </button>
      {refused === null ? null : (
        <CopyByHand text={refused} label={label} onRetry={() => void copy(refused)} onClose={() => setRefused(null)} />
      )}
    </>
  );
}

function CopyByHand({
  text,
  label,
  onRetry,
  onClose,
}: {
  text: string;
  label: string;
  onRetry: () => void;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const field = useRef<HTMLTextAreaElement>(null);
  return (
    <Dialog open onOpenChange={onClose}>
      <DialogContent initialFocus={field}>
        <DialogHeader>
          <DialogTitle className="pr-8 break-words">{label}</DialogTitle>
          <DialogDescription>{t("common.copy_refused")}</DialogDescription>
        </DialogHeader>
        <Textarea
          ref={field}
          readOnly
          value={text}
          aria-label={t("common.copy_text")}
          onFocus={(event) => event.currentTarget.select()}
          className="max-h-[50vh] font-mono text-xs break-words"
        />
        <DialogFooter>
          <Button variant="outline" onClick={onClose}>
            {t("common.close")}
          </Button>
          <Button onClick={onRetry}>{t("common.copy_retry")}</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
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
