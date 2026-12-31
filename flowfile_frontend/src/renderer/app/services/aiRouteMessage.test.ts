// @vitest-environment happy-dom
import axios from "axios";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { fakeStorage } from "../__fixtures__/mount";
import {
  fakeServer,
  loadSession,
  storeSession,
  WARM_UP_MS,
  warmSession,
} from "../__fixtures__/session";

const original = axios.defaults.adapter;

beforeAll(() => warmSession(() => import("./aiStreamClient")), WARM_UP_MS);

afterEach(() => {
  axios.defaults.adapter = original;
  vi.unstubAllGlobals();
});

const answered = async (body: Record<string, unknown>) => {
  vi.stubGlobal("localStorage", fakeStorage());
  vi.stubGlobal("sessionStorage", fakeStorage());
  storeSession(3_600_000);
  await loadSession(fakeServer(() => ({ status: 200, data: {} })).adapter);
  vi.stubGlobal(
    "fetch",
    vi.fn(async () => new Response(JSON.stringify(body), { status: 200 })),
  );
  const { routeMessage } = await import("./aiStreamClient");
  return routeMessage({ message: "how many currencies are there?", provider: "p" });
};

describe("the router's answer", () => {
  it("says a question about the data is one also where the route answers chat", async () => {
    const onServer = await answered({
      verdict: "chat",
      kind: "data",
      confidence: 0.85,
      reason: "-",
      latency_ms: 3,
      data_question: true,
    });
    expect([onServer.verdict, onServer.dataQuestion]).toEqual(["chat", true]);
  });

  it("reads an ask from a core that does not say as a question about the data", async () => {
    const older = await answered({
      verdict: "ask",
      kind: "data",
      confidence: 0.85,
      reason: "-",
      latency_ms: 3,
    });
    const chat = await answered({
      verdict: "chat",
      kind: "chat",
      confidence: 0.9,
      reason: "-",
      latency_ms: 3,
    });
    expect(older.dataQuestion).toBe(true);
    expect(chat.dataQuestion).toBe(false);
  });

  it("keeps follow on a build with no flow open, so the new flow gets the conversation's tables", async () => {
    const route = { kind: "build", confidence: 0.85, reason: "-", latency_ms: 3, follow: true };
    const build = await answered({ ...route, verdict: "agent" });
    const ask = await answered({ ...route, verdict: "ask", kind: "data" });
    const chat = await answered({ ...route, verdict: "chat", kind: "chat" });
    expect([build.follow, ask.follow, chat.follow]).toEqual([true, true, false]);
  });

  it("reads follow beside node as a yes to the app's question, never as a follow", async () => {
    const route = { verdict: "chat", confidence: 0.9, reason: "-", latency_ms: 3 };
    const yes = await answered({ ...route, kind: "node", node: true, follow: true });
    const request = await answered({ ...route, kind: "node", node: true });
    const chat = await answered({ ...route, kind: "chat", follow: true });
    expect([yes, request, chat].map((r) => [r.node, r.confirmsNode, r.follow])).toEqual([
      [true, true, false],
      [true, false, false],
      [false, false, false],
    ]);
  });

  it("reads a run and a mode change only from a chat verdict, and a mode change only with its mode", async () => {
    const route = { verdict: "chat", confidence: 0.9, reason: "-", latency_ms: 3 };
    const run = await answered({ ...route, kind: "run", execution_mode: null });
    const debugRun = await answered({ ...route, kind: "run", execution_mode: "Development" });
    const mode = await answered({ ...route, kind: "mode", execution_mode: "Performance" });
    const noMode = await answered({ ...route, kind: "mode" });
    const unknown = await answered({ ...route, kind: "run", execution_mode: "Turbo" });
    const chat = await answered({ ...route, kind: "chat", execution_mode: "Development" });
    const agent = await answered({ ...route, verdict: "agent", kind: "run" });
    expect([run, debugRun, mode, noMode, unknown, chat, agent].map((r) => r.flowRun)).toEqual([
      { run: true, mode: null },
      { run: true, mode: "Development" },
      { run: false, mode: "Performance" },
      undefined,
      { run: true, mode: null },
      undefined,
      undefined,
    ]);
  });
});
