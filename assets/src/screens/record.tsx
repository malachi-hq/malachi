import { useParams } from "react-router";
import { Answer } from "../components/malachi/answer";
import { Page } from "../components/malachi/page";
import { Panel } from "../components/malachi/panel";
import { DownloadValue, RecordView } from "../components/malachi/record-view";
import { useI18n } from "../lib/i18n";
import { useRead } from "../lib/queries";
import { to } from "../sections";

/** One record at an address of its own, to send to somebody or to reach a value too large for the list. */
export function RecordScreen() {
  const { t } = useI18n();
  const { topic = "", cursor = "" } = useParams();
  // a record never changes, and each time it is read is an entry in the audit log
  const query = useRead("/api/v1/topics/{topic}/records/{cursor}", { params: { topic, cursor }, once: true });
  return (
    <Page
      title={t("nav.records")}
      crumbs={[
        { label: topic, to: to("records", {}, { topic }), mono: true },
        { label: cursor, mono: true },
      ]}
    >
      <Panel
        title={t("record.label")}
        actions={query.data ? <DownloadValue topic={topic} cursor={cursor} /> : null}
        flush
      >
        <Answer query={query} what={t("record.label")}>
          {(record) => (
            <div className="grid grid-cols-1 gap-4 p-4">
              <RecordView record={record} />
            </div>
          )}
        </Answer>
      </Panel>
    </Page>
  );
}
