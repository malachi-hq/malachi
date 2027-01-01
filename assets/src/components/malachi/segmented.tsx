import type { LucideIcon } from "lucide-react";
import { ToggleGroup, ToggleGroupItem } from "../ui/toggle-group";

export type SegmentedOption<T extends string> = { value: T; label: string; icon?: LucideIcon };

/** A choice of a few values, all in sight. With an icon the label is its name, and shows on hover. */
export function Segmented<T extends string>({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: T;
  options: readonly SegmentedOption<T>[];
  onChange: (value: T) => void;
}) {
  return (
    <ToggleGroup
      aria-label={label}
      value={[value]}
      // pressing the chosen one would leave none chosen
      onValueChange={([next]) => next && onChange(next as T)}
      variant="outline"
      size="sm"
      spacing={0}
    >
      {options.map(({ value: option, label: name, icon: Icon }) => (
        <ToggleGroupItem key={option} value={option} {...(Icon ? { "aria-label": name, title: name } : {})}>
          {Icon ? <Icon aria-hidden="true" /> : name}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}
