import { FileCogIcon, SearchIcon, SendIcon, Trash2Icon } from "lucide-react";
import { type ReactNode, useCallback, useState } from "react";
import { Link } from "react-router";
import { InertButton } from "../components/malachi/inert-button";
import { MutationDialog } from "../components/malachi/mutation/mutation-dialog";
import { MutationTrigger } from "../components/malachi/mutation-button";
import { buttonVariants } from "../components/ui/button";
import { Tooltip, TooltipContent, TooltipTrigger } from "../components/ui/tooltip";
import { useI18n } from "../lib/i18n";
import { useMe } from "../lib/me";
import { to } from "../sections";
import { BindPolicyDialog } from "./policy-forms";
import { SendRecordDialog } from "./send-record";

type Action = "send" | "bind" | "delete";
type Topic = { name: string; policy: string | null };

/**
 * The dialog of an action on a topic, and what opens it. It is drawn beside the list and not in the row: a refresh may
 * take the row out of view, or out of the list, and what was typed would go with it.
 */
export function useTopicDialog(topics: Topic[]): [ReactNode, (action: Action, topic: Topic) => void] {
  const [acting, setActing] = useState<{ action: Action; topic: Topic } | null>(null);
  const act = useCallback((action: Action, topic: Topic) => setActing({ action, topic }), []);
  if (!acting) return [null, act];
  const { action, topic } = acting;
  const { name, policy } = topics.find((other) => other.name === topic.name) ?? topic;
  const onClose = () => setActing(null);
  const dialogs = {
    send: <SendRecordDialog topic={name} onClose={onClose} />,
    bind: <BindPolicyDialog topic={name} current={policy} onClose={onClose} />,
    delete: <DeleteTopicDialog topic={name} onClose={onClose} />,
  };
  return [dialogs[action], act];
}

/** What can be done with a topic: the same four, in the same order, in its sheet and, as icons, in its row. */
export function TopicActions({
  topic,
  onAct,
  inRow = false,
}: {
  topic: Topic;
  onAct: (action: Action, topic: Topic) => void;
  inRow?: boolean;
}) {
  const { t } = useI18n();
  const { name } = topic;
  return (
    <div className={inRow ? "flex gap-0.5" : "contents"}>
      <MutationTrigger needs="editor" {...(inRow ? { icon: SendIcon } : {})} onStart={() => onAct("send", topic)}>
        {inRow ? t("send.record_to", { topic: name }) : t("send.record")}
      </MutationTrigger>
      <SeeRecords topic={name} inRow={inRow} />
      <MutationTrigger needs="editor" {...(inRow ? { icon: FileCogIcon } : {})} onStart={() => onAct("bind", topic)}>
        {inRow ? t("policy.bind_what", { topic: name }) : t("policy.bind")}
      </MutationTrigger>
      <MutationTrigger
        needs="admin"
        variant="destructive"
        {...(inRow ? { icon: Trash2Icon } : {})}
        onStart={() => onAct("delete", topic)}
      >
        {inRow ? t("topic.delete_what", { topic: name }) : t("topic.delete")}
      </MutationTrigger>
    </div>
  );
}

function DeleteTopicDialog({ topic, onClose }: { topic: string; onClose: () => void }) {
  const { t } = useI18n();
  const what = t("topic.delete_what", { topic });
  return (
    <MutationDialog
      open
      onOpenChange={onClose}
      title={what}
      change={{
        path: "/api/v1/topics/{topic}/delete",
        params: { topic },
        body: {},
        label: what,
        invalidates: [
          ["listing", "/api/v1/topics"],
          ["listing", "/api/v1/groups"],
        ],
      }}
    />
  );
}

function SeeRecords({ topic, inRow }: { topic: string; inRow: boolean }) {
  const { t } = useI18n();
  const me = useMe();
  const name = inRow ? t("topic.records_of", { topic }) : t("nav.records");
  const face = (
    <>
      <SearchIcon aria-hidden="true" />
      {inRow ? null : name}
    </>
  );
  const looks = inRow
    ? ({ size: "icon-sm", variant: "ghost" } as const)
    : ({ size: "sm", variant: "outline" } as const);
  if (!me.capabilities.includes("inspect_records")) {
    return (
      <InertButton {...looks} aria-label={name} reason={t("mutation.needs_role", { required_role: "editor" })}>
        {face}
      </InertButton>
    );
  }
  const place = { to: to("records", {}, { topic }), className: buttonVariants(looks) };
  if (!inRow) return <Link {...place}>{face}</Link>;
  return (
    <Tooltip disableHoverablePopup>
      <TooltipTrigger render={<Link {...place} aria-label={name} />}>{face}</TooltipTrigger>
      <TooltipContent>{name}</TooltipContent>
    </Tooltip>
  );
}
