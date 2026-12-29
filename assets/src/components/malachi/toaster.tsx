import { Toast } from "@base-ui/react/toast";
import { XIcon } from "lucide-react";
import { useI18n } from "../../lib/i18n";
import { Button } from "../ui/button";

const manager = Toast.createToastManager();

/** A button of a notice: Undo, Copy, or a link to where the change can be looked at. */
export type NoticeAction = { label: string; onClick: () => void; closes?: boolean };

type Notice = {
  title: string;
  description?: string;
  /** The notice this one replaces; by default its title, so the same title twice is one notice, not a stack. */
  id?: string;
  actions?: NoticeAction[];
  /** How long it stays, in milliseconds; 0 keeps it until it is closed. */
  timeout?: number;
  /** Something that went wrong, read out at once. */
  urgent?: boolean;
};

/** Says something that has no place of its own on the screen. */
export function notify({ title, description, id = title, actions, timeout, urgent }: Notice) {
  manager.add({
    id,
    title,
    ...(description ? { description } : {}),
    ...(timeout !== undefined ? { timeout } : {}),
    ...(urgent ? { priority: "high" as const } : {}),
    data: { actions: actions ?? [] },
  });
}

// Where a notice's link goes: the router's, once the shell has one, or a page load before that.
let go: (path: string) => void = (path) => window.location.assign(path);

/** Lets notices follow links without a page load. */
export function setNoticeNavigation(navigate: (path: string) => void) {
  go = navigate;
}

/** Follows a notice's link. */
export const followNotice = (path: string) => go(path);

export function Toaster() {
  return (
    <Toast.Provider toastManager={manager}>
      <Toast.Portal>
        <Toast.Viewport className="fixed right-4 bottom-4 z-50 grid w-80 gap-2">
          <Notices />
        </Toast.Viewport>
      </Toast.Portal>
    </Toast.Provider>
  );
}

function Notices() {
  const { t } = useI18n();
  const { toasts } = Toast.useToastManager();
  return toasts.map((toast) => {
    const actions = ((toast.data as { actions?: NoticeAction[] } | undefined)?.actions ?? []) as NoticeAction[];
    return (
      <Toast.Root
        key={toast.id}
        toast={toast}
        className="flex items-start gap-2 rounded-lg border bg-popover p-3 text-popover-foreground shadow-lg"
      >
        <div className="min-w-0 flex-1">
          <Toast.Title className="text-base font-medium" />
          <Toast.Description className="mt-0.5 text-sm break-words text-muted-foreground" />
          {actions.length ? (
            <div className="mt-2 flex flex-wrap gap-1.5">
              {actions.map(({ label, onClick, closes = false }) => (
                <Button
                  key={label}
                  size="xs"
                  variant="outline"
                  onClick={() => {
                    onClick();
                    if (closes) manager.close(toast.id);
                  }}
                >
                  {label}
                </Button>
              ))}
            </div>
          ) : null}
        </div>
        <Toast.Close render={<Button variant="ghost" size="icon-xs" aria-label={t("common.close")} />}>
          <XIcon aria-hidden="true" />
        </Toast.Close>
      </Toast.Root>
    );
  });
}
