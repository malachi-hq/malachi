import { Toast } from "@base-ui/react/toast";
import { XIcon } from "lucide-react";
import { useI18n } from "../../lib/i18n";
import { Button } from "../ui/button";

const manager = Toast.createToastManager();

/** Says something that has no place of its own on the screen. The same title twice is one notice, not a stack. */
export function notify({ title, description }: { title: string; description?: string }) {
  manager.add({ id: title, title, ...(description ? { description } : {}) });
}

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
  return toasts.map((toast) => (
    <Toast.Root
      key={toast.id}
      toast={toast}
      className="flex items-start gap-2 rounded-lg border bg-popover p-3 text-popover-foreground shadow-lg"
    >
      <div className="min-w-0 flex-1">
        <Toast.Title className="text-base font-medium" />
        <Toast.Description className="mt-0.5 text-sm break-words text-muted-foreground" />
      </div>
      <Toast.Close render={<Button variant="ghost" size="icon-xs" aria-label={t("common.close")} />}>
        <XIcon aria-hidden="true" />
      </Toast.Close>
    </Toast.Root>
  ));
}
