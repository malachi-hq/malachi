import type { MouseEvent } from "react";

/**
 * Whether a click that reached a row is the row's own. It is not when it was on a link or a button of the row, when it
 * ended a selection of text, or when it was in a dialog that one of the row's cells opened: React sends those here too,
 * though the dialog is elsewhere on the page.
 */
export function isRowClick({ target, currentTarget }: MouseEvent<HTMLElement>): boolean {
  return (
    target instanceof Element &&
    currentTarget.contains(target) &&
    !target.closest("a, button") &&
    !window.getSelection()?.toString()
  );
}
