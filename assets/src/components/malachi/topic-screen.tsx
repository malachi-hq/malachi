import { LayersIcon } from "lucide-react";
import type { ReactNode } from "react";
import { useI18n } from "../../lib/i18n";
import { LinesSkeleton } from "./answer";
import { EmptyState, InlineError } from "./notices";
import { Page } from "./page";
import { TopicPicker, useTopicChoice } from "./topic-picker";

/** A screen about one topic: the choice of topic, and what there is to say of it. */
export function TopicScreen({ title, children }: { title: string; children: (topic: string) => ReactNode }) {
  const { t } = useI18n();
  const { topic, names, choose, none, error, refetch } = useTopicChoice();
  return (
    <Page title={title} crumbs={topic ? [{ label: topic, mono: true }] : []}>
      {topic !== null ? (
        <>
          <TopicPicker topic={topic} names={names} choose={choose} />
          {children(topic)}
        </>
      ) : none ? (
        <EmptyState icon={LayersIcon} title={t("topics.empty")} description={t("topics.empty_hint")} />
      ) : error ? (
        <InlineError title={t("error.load", { what: t("nav.topics") })} error={error} onRetry={() => void refetch()} />
      ) : (
        <div role="status" aria-label={t("common.loading", { what: title })}>
          <LinesSkeleton />
        </div>
      )}
    </Page>
  );
}
