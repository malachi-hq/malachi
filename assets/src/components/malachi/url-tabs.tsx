import type { ReactNode } from "react";
import { useSearchParams } from "react-router";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "../ui/tabs";

/** Tabs whose choice is in the address, so a link opens the right one. The first is the one with no choice made. */
export function UrlTabs({
  label,
  param = "tab",
  tabs,
}: {
  label: string;
  param?: string;
  tabs: { id: string; label: string; content: ReactNode }[];
}) {
  const [search, setSearch] = useSearchParams();
  const first = tabs[0]?.id ?? "";
  const chosen = tabs.find(({ id }) => id === search.get(param))?.id ?? first;
  const choose = (id: string) =>
    setSearch(
      (current) => {
        const next = new URLSearchParams(current);
        next.delete(param);
        // The filters belong to the table of the tab that is left; those of a sheet's list stay behind the sheet.
        if (param === "tab") for (const name of ["q", "f"]) next.delete(name);
        if (id !== first) next.set(param, id);
        return next;
      },
      { replace: true },
    );
  return (
    <Tabs value={chosen} onValueChange={choose} className="gap-4">
      <TabsList aria-label={label}>
        {tabs.map((tab) => (
          <TabsTrigger key={tab.id} value={tab.id}>
            {tab.label}
          </TabsTrigger>
        ))}
      </TabsList>
      {tabs.map((tab) => (
        <TabsContent key={tab.id} value={tab.id} className="grid min-w-0 grid-cols-1 gap-4">
          {tab.content}
        </TabsContent>
      ))}
    </Tabs>
  );
}
