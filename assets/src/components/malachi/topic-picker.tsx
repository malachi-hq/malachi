import { useId, useState } from "react";
import { useSearchParams } from "react-router";
import { useI18n } from "../../lib/i18n";
import { live } from "../../lib/live";
import { useRead } from "../../lib/queries";
import { useStore } from "../../lib/store";
import { NativeSelect, NativeSelectOption } from "../ui/native-select";

/** The topic a per topic screen is about: the one in the address, or the first there is. */
export function useTopicChoice() {
  const [search, setSearch] = useSearchParams();
  const { topics, loaded } = useStore(live);
  // The live view knows every topic; while it is not there the first page of the listing stands in.
  const listing = useRead("/api/v1/topics", { enabled: !loaded, query: { page_size: 1000 } });
  const known = loaded ? topics : listing.data?.topics;
  const names = (known ?? []).map(({ name }) => name);
  const asked = search.get("topic");
  // Kept while it exists: a topic created meanwhile, whose name sorts before it, must not take its place.
  const [first, setFirst] = useState<string | null>(null);
  const standing = first !== null && names.includes(first) ? first : (names[0] ?? null);
  if (known !== undefined && standing !== first) setFirst(standing);
  const topic = asked ?? standing;
  const choose = (name: string) => setSearch({ topic: name });
  return {
    topic,
    names: topic === null || names.includes(topic) ? names : [topic, ...names],
    choose,
    /** Set once it is known that there is no topic at all. */
    none: known !== undefined && topic === null,
    error: loaded ? null : listing.error,
    refetch: listing.refetch,
  };
}

export function TopicPicker({
  topic,
  names,
  choose,
}: Pick<ReturnType<typeof useTopicChoice>, "topic" | "names" | "choose">) {
  const { t } = useI18n();
  const id = useId();
  return (
    <div className="flex items-center gap-2 text-sm">
      <label htmlFor={id} className="text-muted-foreground">
        {t("topic.label")}
      </label>
      <NativeSelect id={id} className="font-mono" value={topic ?? ""} onChange={(event) => choose(event.target.value)}>
        {names.map((name) => (
          <NativeSelectOption key={name} value={name}>
            {name}
          </NativeSelectOption>
        ))}
      </NativeSelect>
    </div>
  );
}
