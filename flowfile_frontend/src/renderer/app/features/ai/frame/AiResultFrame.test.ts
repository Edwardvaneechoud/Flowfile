// @vitest-environment happy-dom
// The frame's states: waiting, an error as one sentence, "not set up" as the one notice, and the
// result with its footer (the model, the pills of what it was given, the thumbs).
import { describe, expect, it, vi } from "vitest";
import { h, type Component } from "vue";
import { mountIn, text } from "../../../__fixtures__/mount";

const held = vi.hoisted(() => ({ notAllowed: false, policy: null as unknown }));

vi.mock("../../../api/ai.api", () => ({
  judgeRecord: vi.fn(),
  AiDisabledError: class AiDisabledError extends Error {},
}));
vi.mock("../../../stores/ai-settings-store", () => ({
  useAiSettingsStore: () => ({
    aiDisabled: false,
    notAllowed: held.notAllowed,
    policy: held.policy,
    canSetupLocal: false,
    loadProviders: vi.fn(),
  }),
}));
vi.mock("../../../components/ai/LocalModelSetupCard.vue", () => ({
  __esModule: true,
  default: { render: () => h("div", { "data-testid": "local-card" }) },
}));
vi.mock("../../assistant/host", async () => {
  const { fakeAssistantHost } = await import("../../../__fixtures__/assistantHost");
  const { host } = fakeAssistantHost();
  return { assistantHost: () => host };
});
vi.mock("../../../views/AiSettingsView/localModelApi", () => ({
  LOCAL_PROVIDER_ID: "local",
  LOCAL_PROVIDER_LABEL: "On-device AI",
}));

import AiResultFrame from "./AiResultFrame.vue";
import { NOT_ALLOWED_TEXT, NOT_SET_UP_TEXT } from "./aiError";

const result = { default: () => h("p", { class: "the-result" }, "Qorvath sold the most.") };

const mountFrame = (props: Record<string, unknown>) =>
  mountIn({ render: () => h(AiResultFrame as Component, props, result) });

describe("AiResultFrame", () => {
  it("tells someone the server's policy leaves out why, and offers them nothing to set up", async () => {
    held.notAllowed = true;
    const refused = await mountFrame({
      state: "error",
      error: { response: { status: 409, data: { code: "AI_NOT_SET_UP", local_available: true } } },
    });
    held.notAllowed = false;
    const notice = refused.querySelector("[data-testid='ai-not-set-up']");
    expect(text(notice)).toBe(NOT_ALLOWED_TEXT);
    expect(refused.querySelector("[data-testid='ai-not-set-up-settings']")).toBeNull();
    expect(refused.querySelector("[data-testid='local-card']")).toBeNull();
  });

  it("says what the server's extension says in place of the app's own advice", async () => {
    const note = "Ask the controller's administrator.";
    for (const title of ["No provider answers yet", "No provider answers yet."]) {
      held.policy = { setBy: "the controller", note: { title, note } };
      const refused = await mountFrame({
        state: "error",
        error: { response: { status: 409, data: { code: "AI_NOT_SET_UP" } } },
      });
      held.policy = null;
      const notice = text(refused.querySelector("[data-testid='ai-not-set-up']"));
      expect(notice).toContain(`No provider answers yet. ${note}`);
      expect(notice).not.toContain(NOT_SET_UP_TEXT);
    }
  });

  it("shows each state, and the footer only once the result is done", async () => {
    const waiting = await mountFrame({ state: "waiting", waitingText: "Writing a flow…" });
    expect(text(waiting.querySelector("[data-testid='ai-frame-waiting']"))).toBe("Writing a flow…");
    expect(waiting.querySelector("[data-testid='ai-frame-footer']")).toBeNull();

    const failed = await mountFrame({
      state: "error",
      error: { response: { status: 500, data: { detail: "The worker stopped." } } },
    });
    expect(text(failed.querySelector("[data-testid='ai-frame-error']"))).toBe(
      "The worker stopped.",
    );

    const notSetUp = await mountFrame({
      state: "error",
      error: { response: { status: 409, data: { code: "AI_NOT_SET_UP", local_available: true } } },
    });
    expect(text(notSetUp.querySelector("[data-testid='ai-not-set-up']"))).toContain(
      NOT_SET_UP_TEXT,
    );
    expect(notSetUp.querySelector("[data-testid='local-card']")).not.toBeNull();
    expect(notSetUp.querySelector("[data-testid='ai-frame-error']")).toBeNull();

    const done = await mountFrame({
      state: "done",
      recordId: "r1",
      testid: "answer",
      model: { provider: "local", model: "qwen-4b" },
      sent: {
        level: "structure",
        sources: [
          {
            name: "cat.sales.orders",
            kind: "table",
            columns: 4,
            rows_sampled: 0,
            columns_kept_back: 0,
            used: ["region"],
          },
        ],
        facts: {},
        calls: ["ask"],
      },
    });
    expect(text(done.querySelector(".the-result"))).toBe("Qorvath sold the most.");
    expect(text(done.querySelector("[data-testid='ai-frame-model']"))).toBe(
      "Answered by qwen-4b (On-device AI)",
    );
    // the same pill as above the box, without its remove button, then its column and the words
    const pill = done.querySelector("[data-testid='sent-pill']");
    expect(text(pill)).toBe("orders");
    expect(pill?.querySelector("button")).toBeNull();
    expect(text(done.querySelector("[data-testid='sent-column']"))).toBe("region");
    expect(text(done.querySelector("[data-testid='sent-words']"))).toBe("Names and types");
    expect(done.querySelector("[data-testid='answer-right']")).not.toBeNull();
  });

  it("names the model without a record and offers no thumbs; an accepted change says so", async () => {
    const unrecorded = await mountFrame({
      state: "done",
      testid: "chart",
      model: { provider: "openai", model: "gpt-6-luna" },
    });
    expect(text(unrecorded.querySelector("[data-testid='ai-frame-model']"))).toBe(
      "Answered by gpt-6-luna (OpenAI)",
    );
    expect(unrecorded.querySelector("[data-testid='chart-right']")).toBeNull();

    const accepted = await mountFrame({
      state: "done",
      recordId: "r2",
      testid: "agent-run",
      change: "accepted",
    });
    expect(text(accepted.querySelector("[data-testid='agent-run-accepted']"))).toBe("Accepted");
    expect(accepted.querySelector("[data-testid='agent-run-right']")).toBeNull();
  });
});
