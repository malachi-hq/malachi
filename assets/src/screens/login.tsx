import { type FormEvent, useEffect, useState } from "react";
import { useNavigate, useSearchParams } from "react-router";
import { InlineError } from "../components/malachi/notices";
import { Panel } from "../components/malachi/panel";
import { Button } from "../components/ui/button";
import { Input } from "../components/ui/input";
import { Label } from "../components/ui/label";
import { ApiError, login } from "../lib/api";
import { useI18n } from "../lib/i18n";
import { safeReturn } from "../sections";

/** Signing in. It names no cluster: that is for those who are in. */
export function LoginScreen() {
  const { t, tServer } = useI18n();
  const navigate = useNavigate();
  const [search] = useSearchParams();
  const [error, setError] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const [waitUntil, setWaitUntil] = useState(0);
  const waiting = useCountdown(waitUntil);
  // the address can be written by anyone, so only a text of the catalogue is ever shown
  const reason = search.get("reason") ?? "";
  const known = reason.startsWith("errors.auth.") && tServer(reason) !== reason;

  const submit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    setBusy(true);
    setError(null);
    try {
      await login(String(form.get("username")), String(form.get("password")));
      navigate(safeReturn(search.get("next")), { replace: true });
    } catch (failure) {
      setError(failure);
      const retry = failure instanceof ApiError ? Number(failure.problem.retry_after_ms) : 0;
      if (retry > 0) setWaitUntil(Date.now() + retry);
    } finally {
      setBusy(false);
    }
  };

  return (
    <main className="grid min-h-screen place-items-center p-6">
      <title>{t("page.title", { page: t("login.title") })}</title>
      <div className="grid w-full max-w-sm gap-4">
        <div className="flex items-center gap-2 text-lg font-semibold">
          <img src="/logo.svg" alt="" className="h-8" />
          Malachi
        </div>
        <Panel title={t("login.title")}>
          <form onSubmit={submit} className="grid gap-4">
            {error ? (
              <InlineError title={t("login.failed")} error={error} />
            ) : known ? (
              <p role="status" className="text-sm text-muted-foreground">
                {tServer(reason)}
              </p>
            ) : null}
            <Label className="grid gap-1.5">
              {t("login.username")}
              <Input
                name="username"
                autoComplete="username"
                autoCapitalize="none"
                spellCheck={false}
                required
                autoFocus
              />
            </Label>
            <Label className="grid gap-1.5">
              {t("login.password")}
              <Input name="password" type="password" autoComplete="current-password" required />
            </Label>
            <Button type="submit" disabled={busy || waiting > 0}>
              {waiting > 0 ? t("login.wait", { seconds: waiting }) : t("login.submit")}
            </Button>
          </form>
        </Panel>
      </div>
    </main>
  );
}

/** Whole seconds left until `end`. */
function useCountdown(end: number): number {
  const [now, setNow] = useState(() => Date.now());
  const left = Math.max(0, Math.ceil((end - now) / 1000));
  useEffect(() => {
    if (end <= Date.now()) return;
    setNow(Date.now());
    const timer = setInterval(() => {
      setNow(Date.now());
      if (Date.now() >= end) clearInterval(timer);
    }, 1000);
    return () => clearInterval(timer);
  }, [end]);
  return left;
}
