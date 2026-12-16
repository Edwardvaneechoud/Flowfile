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

const SENT = { level: "structure", sources: [], facts: {}, calls: ["chat"] };
const original = axios.defaults.adapter;

beforeAll(() => warmSession(() => import("./aiStreamClient")), WARM_UP_MS);

afterEach(() => {
  axios.defaults.adapter = original;
  vi.unstubAllGlobals();
});

describe("the chat stream's done event", () => {
  it("hands the record id and what was sent to the reader", async () => {
    vi.stubGlobal("localStorage", fakeStorage());
    vi.stubGlobal("sessionStorage", fakeStorage());
    storeSession(3_600_000);
    await loadSession(fakeServer(() => ({ status: 200, data: {} })).adapter);
    const body = `event: done\ndata: ${JSON.stringify({ finish_reason: "stop", record_id: "r1", sent: SENT })}\n\n`;
    vi.stubGlobal(
      "fetch",
      vi.fn(
        async () =>
          new Response(body, { status: 200, headers: { "Content-Type": "text/event-stream" } }),
      ),
    );
    const { streamChat } = await import("./aiStreamClient");
    const onDone = vi.fn();

    await streamChat({ provider: "p", messages: [] }, { onDone, onError: vi.fn() });

    expect(onDone).toHaveBeenCalledWith("stop", { recordId: "r1", sent: SENT });
  });
});
