import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, test, vi } from "vitest";
import { leaveFor } from "../lib/leave";
import { account, answers, open, refuses, server } from "../test/api";
import { readRequest } from "./authorize-cli";

vi.mock("../lib/leave", () => ({ leaveFor: vi.fn() }));

const challenge = "c".repeat(43);
const state = "s".repeat(43);
const address = (query: Record<string, string>) =>
  `/authorize-cli?${new URLSearchParams({ challenge, state, ...query })}`;
const approve = async () => userEvent.click(await screen.findByRole("button", { name: "Approve the login" }));

let sent: unknown[] = [];
beforeEach(() => {
  sent = [];
  vi.mocked(leaveFor).mockClear();
  server.use(
    http.post("*/cli/authorize", async ({ request }) => {
      sent.push(await request.json());
      return HttpResponse.json({ s: "ok", code: "the-code", expires_in_ms: 120_000 });
    }),
  );
});

describe("a terminal's login", () => {
  test("says who it lets in and where, and nothing happens until they approve", async () => {
    open(address({ port: "49152" }));
    expect(await screen.findByText("ana")).toBeInTheDocument();
    expect(screen.getByText("malachi@10.0.0.1")).toBeInTheDocument();
    expect(screen.getByText(/It will be able to read and change everything you can/)).toBeInTheDocument();
    expect(screen.getByText(/Approve only a terminal you opened yourself/)).toBeInTheDocument();
    expect(sent).toEqual([]);
    expect(leaveFor).not.toHaveBeenCalled();
  });

  test("goes back to the terminal's port on this machine with the code and its state", async () => {
    open(address({ port: "49152" }));
    await approve();
    expect(await screen.findByText("Login approved")).toBeInTheDocument();
    expect(leaveFor).toHaveBeenCalledExactlyOnceWith(`http://127.0.0.1:49152/callback?code=the-code&state=${state}`);
    expect(sent).toEqual([{ challenge }]);
    expect(screen.queryByText("the-code")).not.toBeInTheDocument();
  });

  test("shows the code to paste when the terminal listens nowhere", async () => {
    open(address({}));
    await approve();
    expect(await screen.findByText("the-code")).toBeInTheDocument();
    expect(screen.getByText(/within 120 seconds/)).toBeInTheDocument();
    expect(screen.getByText(/Never send it to anyone/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Copy the code" })).toBeInTheDocument();
    expect(leaveFor).not.toHaveBeenCalled();
  });

  test("a refusal is said and can be tried again", async () => {
    server.use(refuses("/cli/authorize", "errors.http.rate_limited", 429, { retry_after_ms: 9000 }, "post"));
    open(address({}));
    await approve();
    expect(await screen.findByRole("alert")).toHaveTextContent("Could not approve the login");
    expect(screen.getByRole("button", { name: "Approve the login" })).toBeEnabled();
  });

  test("whoever is not signed in goes through the login and comes back to the same request", async () => {
    server.use(refuses("/api/v1/me", "errors.auth.unauthenticated", 401));
    const { router } = open(address({ port: "49152" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/login"));
    expect(new URLSearchParams(router.state.location.search).get("next")).toBe(address({ port: "49152" }));
  });

  test("an account without a role is told the terminal will show nothing", async () => {
    server.use(
      answers(
        "/api/v1/me",
        account({ role: null, capabilities: [], cluster: { name: null, color: null, icon: null } }),
      ),
    );
    open(address({}));
    expect(await screen.findByText(/nothing to show/)).toBeInTheDocument();
  });

  test("a node without authentication needs none", async () => {
    server.use(answers("/api/v1/me", account({ authenticated: false, username: null })));
    open(address({}));
    expect(await screen.findByText("No login is needed")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Approve the login" })).not.toBeInTheDocument();
  });

  test("a link that is not a terminal's is not approved", async () => {
    open("/authorize-cli?challenge=short");
    expect(await screen.findByText("This is not a terminal's login link")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Approve the login" })).not.toBeInTheDocument();
  });
});

test("only a port of this machine is ever read as where to go back to", () => {
  const read = (query: Record<string, string>) => readRequest(new URLSearchParams({ challenge, state, ...query }));
  expect(read({ port: "1024" })?.port).toBe(1024);
  expect(read({ port: "65535" })?.port).toBe(65_535);
  for (const port of ["", "80", "1023", "65536", "99999", "-4915", "4915.5", "1e4", "8080@evil.example", " 8080"]) {
    expect(read({ port }), port).toBeNull();
  }
  expect(read({ state: "" })).toBeNull();
  expect(read({ state: `${"s".repeat(42)}&` })).toBeNull();
  expect(read({ challenge: `${challenge}c` })).toBeNull();
});
