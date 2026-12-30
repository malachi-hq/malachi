import { FileCogIcon, SearchIcon, SendIcon, Trash2Icon } from "lucide-react";
import { Link } from "react-router";
import { InertButton } from "../components/malachi/inert-button";
import { MutationButton } from "../components/malachi/mutation-button";
import { buttonVariants } from "../components/ui/button";
import { Tooltip, TooltipContent, TooltipTrigger } from "../components/ui/tooltip";
import { useI18n } from "../lib/i18n";
import { useMe } from "../lib/me";
import { to } from "../sections";
import { BindPolicy } from "./policy-forms";
import { SendRecord } from "./send-record";

/** What can be done with a topic: the same four, in the same order, in its sheet and, as icons, in its row. */
export function TopicActions({
  topic,
  policy,
  inRow = false,
}: {
  topic: string;
  policy: string | null;
  inRow?: boolean;
}) {
  const { t } = useI18n();
  const what = t("topic.delete_what", { topic });
  return (
    <div className={inRow ? "flex gap-0.5" : "contents"}>
      <SendRecord topic={topic} {...(inRow ? { icon: SendIcon } : {})} />
      <SeeRecords topic={topic} inRow={inRow} />
      <BindPolicy topic={topic} current={policy} {...(inRow ? { icon: FileCogIcon } : {})} />
      <MutationButton
        needs="admin"
        variant="destructive"
        {...(inRow ? { icon: Trash2Icon } : {})}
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
      >
        {inRow ? what : t("topic.delete")}
      </MutationButton>
    </div>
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
    <Tooltip>
      <TooltipTrigger render={<Link {...place} aria-label={name} />}>{face}</TooltipTrigger>
      <TooltipContent>{name}</TooltipContent>
    </Tooltip>
  );
}
