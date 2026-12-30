import { CheckIcon, SquareTerminalIcon } from "lucide-react";
import { useState } from "react";
import { useSearchParams } from "react-router";
import { CopyButton } from "../components/malachi/cursor-chip";
import { EmptyState, InlineError } from "../components/malachi/notices";
import { Page } from "../components/malachi/page";
import { Facts, Panel } from "../components/malachi/panel";
import { Button } from "../components/ui/button";
import type { CliCode } from "../generated/api";
import { approveTerminal } from "../lib/api";
import { useI18n } from "../lib/i18n";
import { leaveFor } from "../lib/leave";
import { useMe } from "../lib/me";

/** What the terminal asked for, in the address it opened. `port` is null when it waits for the code to be pasted. */
type Asked = { challenge: string; port: number | null; state: string };

/** Reads the terminal's request, or null when the address is not one a terminal of ours writes. */
export function readRequest(search: URLSearchParams): Asked | null {
  const challenge = search.get("challenge") ?? "";
  const state = search.get("state") ?? "";
  if (!/^[\w-]{43}$/.test(challenge) || !/^[\w-]{43}$/.test(state)) return null;
  const written = search.get("port");
  if (written === null) return { challenge, state, port: null };
  const port = /^\d{4,5}$/.test(written) ? Number(written) : 0;
  return port >= 1024 && port <= 65_535 ? { challenge, state, port } : null;
}

/** Where the terminal listens. Only ever this machine: the address names a port and nothing else. */
const callback = (port: number, code: string, state: string) =>
  `http://127.0.0.1:${port}/callback?${new URLSearchParams({ code, state })}`;

/** Lets a terminal in as whoever is signed in here, once they say so. */
export function AuthorizeCliScreen() {
  const { t } = useI18n();
  const me = useMe();
  const [search] = useSearchParams();
  const [approved, setApproved] = useState<CliCode | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const asked = readRequest(search);
  const title = t("cli_login.title");

  if (!asked || !me.authenticated) {
    return (
      <Page title={title}>
        <EmptyState
          icon={SquareTerminalIcon}
          title={t(asked ? "cli_login.not_needed" : "cli_login.invalid")}
          description={t(asked ? "cli_login.not_needed_hint" : "cli_login.invalid_hint")}
        />
      </Page>
    );
  }

  const approve = async () => {
    setBusy(true);
    setError(null);
    try {
      const answer = await approveTerminal(asked.challenge);
      setApproved(answer);
      if (asked.port !== null) leaveFor(callback(asked.port, answer.code, asked.state));
    } catch (failure) {
      setError(failure);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Page title={title}>
      <div className="mx-auto grid w-full max-w-lg gap-4">
        <Panel title={title}>
          <div className="grid gap-4">
            {approved ? (
              <Approved answer={approved} pasted={asked.port === null} />
            ) : (
              <>
                <p>{t("cli_login.question")}</p>
                <Facts
                  items={[
                    { label: t("access.user"), value: me.username },
                    { label: t("access.role"), value: me.role ?? t("cli_login.no_role") },
                    ...(me.cluster.name ? [{ label: t("nav.cluster"), value: me.cluster.name }] : []),
                    { label: t("cli_login.node"), value: me.node },
                  ]}
                />
                <p className="text-sm text-muted-foreground">{t("cli_login.warning")}</p>
                {error ? <InlineError title={t("cli_login.failed")} error={error} /> : null}
                <Button onClick={approve} disabled={busy}>
                  {t("cli_login.approve")}
                </Button>
              </>
            )}
          </div>
        </Panel>
      </div>
    </Page>
  );
}

function Approved({ answer, pasted }: { answer: CliCode; pasted: boolean }) {
  const { t } = useI18n();
  return (
    <div role="status" className="grid gap-3">
      <div className="flex items-center gap-2 font-medium">
        <CheckIcon aria-hidden="true" className="size-4 text-state-active" />
        {t("cli_login.approved")}
      </div>
      {pasted ? (
        <>
          <p>{t("cli_login.paste", { seconds: Math.floor(Number(answer.expires_in_ms) / 1000) })}</p>
          <div className="flex flex-wrap items-center gap-2">
            <code className="rounded-md border bg-muted px-3 py-2 font-mono text-sm break-all">{answer.code}</code>
            <CopyButton text={answer.code} label={t("cli_login.copy")} />
          </div>
          <p className="text-sm text-muted-foreground">{t("cli_login.never_share")}</p>
        </>
      ) : (
        <p>{t("cli_login.returning")}</p>
      )}
    </div>
  );
}
