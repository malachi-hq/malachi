import type { Role } from "../../generated/api";
import { useI18n } from "../../lib/i18n";
import { useMe } from "../../lib/me";
import { InertButton } from "./inert-button";

const ranks: Record<Role, number> = { viewer: 1, editor: 2, admin: 3 };

/**
 * A change the API already takes and the console does not make yet. It says which of the two keeps it from being
 * pressed: the role that is missing, or the console.
 */
export function MutationButton({
  needs,
  size = "sm",
  children,
}: {
  needs: Role;
  size?: "xs" | "sm";
  children: string;
}) {
  const { t } = useI18n();
  const { role } = useMe();
  const allowed = role !== null && ranks[role] >= ranks[needs];
  const reason = allowed ? t("mutation.not_here_yet") : t("mutation.needs_role", { required_role: needs });
  return (
    <InertButton size={size} variant="outline" reason={reason}>
      {children}
    </InertButton>
  );
}
