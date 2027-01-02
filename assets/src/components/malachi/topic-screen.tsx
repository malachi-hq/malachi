import { LayersIcon } from "lucide-react";
import type { ReactNode } from "react";
import { useI18n } from "../../lib/i18n";
import { LinesSkeleton } from "./answer";
import { EmptyState, InlineError } from "./notices";
import { type Crumb, Page } from "./page";
import { TopicPicker, useTopicChoice } from "./topic-picker";

/** The breadcrumb of a screen about `topic`. */
export const topicCrumbs = (topic: string | null): Crumb[] => (topic ? [{ label: topic, mono: true }] : []);

/**
 * The choice of topic, and what there is to say of the one chosen. Whoever draws the page holds the choice
 * (`useTopicChoice`), since the page's breadcrumb names the topic: a crumb set from in here would be overwritten by the
 * page's own.
 */
export function TopicChoice({
  choice,
  title,
  children,
}: {
  choice: ReturnType<typeof useTopicChoice>;
  /** What is being loaded, for a screen reader. */
  title: string;
  children: (topic: string) => ReactNode;
}) {
  const { t } = useI18n();
  const { topic, names, choose, none, error, refetch } = choice;
  if (topic !== null) {
    return (
      <>
        <TopicPicker topic={topic} names={names} choose={choose} />
        {children(topic)}
      </>
    );
  }
  if (none) return <EmptyState icon={LayersIcon} title={t("topics.empty")} description={t("topics.empty_hint")} />;
  if (error) {
    return (
      <InlineError title={t("error.load", { what: t("nav.topics") })} error={error} onRetry={() => void refetch()} />
    );
  }
  return (
    <div role="status" aria-label={t("common.loading", { what: title })}>
      <LinesSkeleton />
    </div>
  );
}

/** A screen about one topic: the choice of topic, and what there is to say of it. */
export function TopicScreen({ title, children }: { title: string; children: (topic: string) => ReactNode }) {
  const choice = useTopicChoice();
  return (
    <Page title={title} crumbs={topicCrumbs(choice.topic)}>
      <TopicChoice choice={choice} title={title}>
        {children}
      </TopicChoice>
    </Page>
  );
}
