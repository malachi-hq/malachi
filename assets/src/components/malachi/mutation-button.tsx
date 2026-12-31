import type { LucideIcon } from "lucide-react";
import type { ReactNode } from "react";
import { useState } from "react";
import type { Role } from "../../generated/api";
import { useI18n } from "../../lib/i18n";
import { useMutationAccess } from "../../lib/mutation-access";
import type { Change } from "../../lib/mutation-flow";
import type { MutationPath, MutationPlan } from "../../lib/mutations";
import { Button } from "../ui/button";
import { Tooltip, TooltipContent, TooltipTrigger } from "../ui/tooltip";
import { InertButton } from "./inert-button";
import { MutationDialog } from "./mutation/mutation-dialog";

type Looks = {
  needs: Role;
  size?: "xs" | "sm";
  variant?: "outline" | "destructive";
  icon?: LucideIcon;
  children: string;
};

/**
 * The button a change starts at. Nothing for an API token, which no change accepts; an inert button naming the role for
 * an account below `needs`; otherwise a button that calls `onStart`. With an icon, as in a table's row, the label is its
 * name and its tooltip.
 */
export function MutationTrigger({
  needs,
  size = "sm",
  variant = "outline",
  icon: Icon,
  children,
  onStart,
}: Looks & { onStart: () => void }) {
  const { t } = useI18n();
  const access = useMutationAccess(needs);
  if (access.kind === "hidden") return null;
  const face = Icon ? <Icon aria-hidden="true" /> : children;
  const looks = Icon ? ({ size: "icon-sm", variant: "ghost", "aria-label": children } as const) : { size, variant };
  if (access.kind === "denied") {
    return (
      <InertButton
        {...looks}
        variant={Icon ? "ghost" : "outline"}
        reason={t("mutation.needs_role", { required_role: access.needs })}
      >
        {face}
      </InertButton>
    );
  }
  if (!Icon) {
    return (
      <Button {...looks} onClick={onStart}>
        {face}
      </Button>
    );
  }
  // the label is over the same button of the row above, which a pointer on its way there has to reach
  return (
    <Tooltip disableHoverablePopup>
      <TooltipTrigger render={<Button {...looks} onClick={onStart} />}>{face}</TooltipTrigger>
      <TooltipContent>{children}</TooltipContent>
    </Tooltip>
  );
}

/**
 * A change's button with its dialog beside it. In a row of a long table the dialog goes away with the row, so one with
 * something to type is kept outside of it, by a `MutationTrigger` and a `MutationDialog` of its own.
 */
export function MutationButton<P extends MutationPath>({
  change,
  title,
  description,
  form,
  ready,
  summary,
  onOpen,
  ...trigger
}: Looks & {
  change: Change<P>;
  title?: string;
  description?: string;
  form?: ReactNode;
  ready?: boolean;
  summary?: (plan: MutationPlan<P>) => ReactNode;
  /** Called when the dialog opens, as for a form that starts from what is there. */
  onOpen?: () => void;
}) {
  const [open, setOpen] = useState(false);
  const start = () => {
    onOpen?.();
    setOpen(true);
  };
  return (
    <>
      <MutationTrigger {...trigger} onStart={start} />
      {open ? (
        <MutationDialog
          open={open}
          onOpenChange={setOpen}
          change={change}
          title={title ?? trigger.children}
          {...(description ? { description } : {})}
          {...(form ? { form } : {})}
          {...(ready !== undefined ? { ready } : {})}
          {...(summary ? { summary } : {})}
        />
      ) : null}
    </>
  );
}
