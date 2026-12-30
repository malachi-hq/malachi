import type { ReactNode } from "react";
import { useState } from "react";
import type { Role } from "../../generated/api";
import { useI18n } from "../../lib/i18n";
import { useMutationAccess } from "../../lib/mutation-access";
import type { Change } from "../../lib/mutation-flow";
import type { MutationPath, MutationPlan } from "../../lib/mutations";
import { Button } from "../ui/button";
import { InertButton } from "./inert-button";
import { MutationDialog } from "./mutation/mutation-dialog";

/**
 * Where a change starts. Nothing for an API token, which no change accepts; an inert button naming the role for an
 * account below `needs`; otherwise a button that opens the change's dialog.
 */
export function MutationButton<P extends MutationPath>({
  needs,
  size = "sm",
  variant = "outline",
  children,
  change,
  title,
  description,
  form,
  ready,
  summary,
  onOpen,
}: {
  needs: Role;
  size?: "xs" | "sm";
  variant?: "outline" | "destructive";
  children: string;
  change: Change<P>;
  title?: string;
  description?: string;
  form?: ReactNode;
  ready?: boolean;
  summary?: (plan: MutationPlan<P>) => ReactNode;
  /** Called when the dialog opens, as for a form that starts from what is there. */
  onOpen?: () => void;
}) {
  const { t } = useI18n();
  const access = useMutationAccess(needs);
  const [open, setOpen] = useState(false);
  if (access.kind === "hidden") return null;
  if (access.kind === "denied") {
    return (
      <InertButton size={size} variant="outline" reason={t("mutation.needs_role", { required_role: access.needs })}>
        {children}
      </InertButton>
    );
  }
  return (
    <>
      <Button
        size={size}
        variant={variant}
        onClick={() => {
          onOpen?.();
          setOpen(true);
        }}
      >
        {children}
      </Button>
      {open ? (
        <MutationDialog
          open={open}
          onOpenChange={setOpen}
          change={change}
          title={title ?? children}
          {...(description ? { description } : {})}
          {...(form ? { form } : {})}
          {...(ready !== undefined ? { ready } : {})}
          {...(summary ? { summary } : {})}
        />
      ) : null}
    </>
  );
}
