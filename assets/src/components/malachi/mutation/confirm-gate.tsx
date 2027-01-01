import { useId } from "react";
import { useI18n } from "../../../lib/i18n";
import { Input } from "../../ui/input";
import { Label } from "../../ui/label";

/** Asks for `name` to be typed, exactly, before the change can be applied. */
export function ConfirmGate({
  name,
  value,
  onChange,
}: {
  name: string;
  value: string;
  onChange: (next: string) => void;
}) {
  const { t } = useI18n();
  const id = useId();
  return (
    <div className="grid gap-1.5">
      <Label htmlFor={id}>{t("confirm.type_name", { name })}</Label>
      <Input
        id={id}
        value={value}
        autoComplete="off"
        spellCheck={false}
        className="font-mono"
        onChange={(event) => onChange(event.target.value)}
      />
    </div>
  );
}
