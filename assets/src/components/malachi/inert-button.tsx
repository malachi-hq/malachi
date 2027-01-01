import type { ComponentProps, ReactNode } from "react";
import { Button } from "../ui/button";
import { Tooltip, TooltipContent, TooltipTrigger } from "../ui/tooltip";

/**
 * A control that cannot be used here, visible and saying why. It stays in the tab order, because the reason is what
 * a reader without a pointer needs from it.
 */
export function InertButton({
  reason,
  children,
  ...props
}: { reason: string; children: ReactNode } & Pick<ComponentProps<typeof Button>, "variant" | "size" | "aria-label">) {
  return (
    <Tooltip>
      <TooltipTrigger render={<Button {...props} aria-disabled="true" aria-description={reason} />}>
        {children}
      </TooltipTrigger>
      <TooltipContent>{reason}</TooltipContent>
    </Tooltip>
  );
}
