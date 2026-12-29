import { XIcon } from "lucide-react";
import type { ReactNode } from "react";
import { useI18n } from "../../lib/i18n";
import { Button } from "../ui/button";
import { Sheet, SheetClose, SheetContent, SheetDescription, SheetTitle } from "../ui/sheet";

/** One thing of a list, beside the list. It is open while the address names it. */
export function DetailSheet({
  title,
  description,
  onClose,
  footer,
  children,
}: {
  title: string;
  description: string;
  onClose: () => void;
  footer?: ReactNode;
  children: ReactNode;
}) {
  const { t } = useI18n();
  return (
    <Sheet open onOpenChange={(open) => (open ? undefined : onClose())}>
      <SheetContent showCloseButton={false} className="gap-0 data-[side=right]:w-full data-[side=right]:sm:max-w-160">
        <header className="flex items-start gap-3 border-b px-4 py-3">
          <div className="min-w-0 flex-1">
            <SheetTitle className="font-mono text-base break-all">{title}</SheetTitle>
            <SheetDescription>{description}</SheetDescription>
          </div>
          <SheetClose render={<Button variant="ghost" size="icon-sm" aria-label={t("common.close")} />}>
            <XIcon aria-hidden="true" />
          </SheetClose>
        </header>
        <div className="grid flex-1 grid-cols-1 content-start gap-4 overflow-auto p-4">{children}</div>
        {footer ? <footer className="flex flex-wrap items-center gap-2 border-t px-4 py-3">{footer}</footer> : null}
      </SheetContent>
    </Sheet>
  );
}

/** A heading for one part of a sheet. */
export function SheetPart({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section aria-label={title} className="grid min-w-0 grid-cols-1 gap-2">
      <h3 className="text-sm font-semibold text-muted-foreground">{title}</h3>
      {children}
    </section>
  );
}
