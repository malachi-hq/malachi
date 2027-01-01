// Copied from shadcn/ui (base-vega), MIT License, Copyright (c) 2023 shadcn.
// Changed: a skeleton does not pulse.
import { cn } from "../../lib/cn";

function Skeleton({ className, ...props }: React.ComponentProps<"div">) {
  return <div data-slot="skeleton" className={cn("rounded-md bg-muted", className)} {...props} />;
}

export { Skeleton };
