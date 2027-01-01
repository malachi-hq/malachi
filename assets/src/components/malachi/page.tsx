import { type ReactNode, useEffect } from "react";
import { useI18n } from "../../lib/i18n";
import { createStore, useStore } from "../../lib/store";

export type Crumb = { label: string; to?: string; mono?: boolean };
type PageState = { crumbs: Crumb[]; count: { shown: string; total: string } | null };

const page = createStore<PageState>({ crumbs: [], count: null });

export function usePage() {
  return useStore(page);
}

/** The live count beside the breadcrumb, `(3/14)`; null takes it away. */
export function setPageCount(count: PageState["count"]) {
  page.set({ ...page.get(), count });
}

/** A screen: its place in the breadcrumb, its title for the browser and for a screen reader, and its content. */
export function Page({ title, crumbs = [], children }: { title: string; crumbs?: Crumb[]; children: ReactNode }) {
  const trail = JSON.stringify([{ label: title }, ...crumbs]);
  useEffect(() => {
    page.set({ ...page.get(), crumbs: JSON.parse(trail) as Crumb[] });
  }, [trail]);
  const { t } = useI18n();
  const name = [...crumbs.map((crumb) => crumb.label).reverse(), title].join(" · ");
  return (
    <div className="grid grid-cols-1 gap-4">
      <title>{t("page.title", { page: name })}</title>
      <h1 className="sr-only">{name}</h1>
      {children}
    </div>
  );
}
