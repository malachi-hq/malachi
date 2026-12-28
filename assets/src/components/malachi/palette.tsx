import { useQueryClient } from "@tanstack/react-query";
import { LayersIcon, RotateCwIcon, UsersIcon } from "lucide-react";
import { useNavigate } from "react-router";
import keymap from "../../keymap.json";
import { useI18n } from "../../lib/i18n";
import { live } from "../../lib/live";
import { useMe } from "../../lib/me";
import { useStore } from "../../lib/store";
import { sectionsFor, to } from "../../sections";
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandShortcut,
} from "../ui/command";
import { Dialog, DialogContent, DialogDescription, DialogTitle } from "../ui/dialog";

// cmdk's own score finds the letters of a name scattered in another: typing "orders" put Records before the topic.
function rank(_: string, search: string, names: string[] = []): number {
  const sought = search.trim().toLowerCase();
  const scores = names.map((name) => {
    const text = name.toLowerCase();
    if (text === sought) return 1;
    if (text.startsWith(sought)) return 0.8;
    return text.includes(sought) ? 0.5 : 0;
  });
  return Math.max(0, ...scores);
}

/** Goes anywhere by name: a section, a topic, a consumer group. */
export function Palette({ open, onOpenChange }: { open: boolean; onOpenChange: (open: boolean) => void }) {
  const { t } = useI18n();
  const me = useMe();
  const navigate = useNavigate();
  const client = useQueryClient();
  const { topics } = useStore(live);
  const groups = [...new Set(topics.flatMap((topic) => topic.groups.map((group) => `${group}\n${topic.name}`)))];
  const run = (action: () => void) => () => {
    onOpenChange(false);
    action();
  };
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent showCloseButton={false} className="top-1/3 translate-y-0 overflow-hidden p-0">
        <DialogTitle className="sr-only">{t("palette.title")}</DialogTitle>
        <DialogDescription className="sr-only">{t("palette.description")}</DialogDescription>
        <Command label={t("palette.title")} filter={rank}>
          <CommandInput placeholder={t("palette.placeholder")} />
          <CommandList>
            <CommandEmpty>{t("table.no_match")}</CommandEmpty>
            <CommandGroup heading={t("palette.commands")}>
              {sectionsFor(me).map(({ id, icon: Icon, label }) => (
                <CommandItem
                  key={id}
                  value={`section ${id}`}
                  keywords={[t(label)]}
                  onSelect={run(() => navigate(to(id)))}
                >
                  <Icon aria-hidden="true" />
                  {t(label)}
                  <CommandShortcut>{keymap[id]}</CommandShortcut>
                </CommandItem>
              ))}
              <CommandItem
                value="refresh"
                keywords={[t("shell.refresh")]}
                onSelect={run(() => void client.invalidateQueries())}
              >
                <RotateCwIcon aria-hidden="true" />
                {t("shell.refresh")}
                <CommandShortcut>{keymap.refresh}</CommandShortcut>
              </CommandItem>
            </CommandGroup>
            {topics.length > 0 ? (
              <CommandGroup heading={t("nav.topics")}>
                {topics.map(({ name }) => (
                  <CommandItem
                    key={name}
                    value={`topic ${name}`}
                    keywords={[name]}
                    onSelect={run(() => navigate(to("topic", { topic: name })))}
                  >
                    <LayersIcon aria-hidden="true" />
                    <span className="font-mono">{name}</span>
                  </CommandItem>
                ))}
              </CommandGroup>
            ) : null}
            {groups.length > 0 ? (
              <CommandGroup heading={t("nav.consumers")}>
                {groups.map((entry) => {
                  const [group = "", topic = ""] = entry.split("\n");
                  return (
                    <CommandItem
                      key={entry}
                      value={`group ${group} ${topic}`}
                      keywords={[group]}
                      onSelect={run(() => navigate(to("group", { group }, { topic })))}
                    >
                      <UsersIcon aria-hidden="true" />
                      <span className="font-mono">{group}</span>
                      <span className="font-mono text-xs text-muted-foreground">{topic}</span>
                    </CommandItem>
                  );
                })}
              </CommandGroup>
            ) : null}
          </CommandList>
        </Command>
      </DialogContent>
    </Dialog>
  );
}
