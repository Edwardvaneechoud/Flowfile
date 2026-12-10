// @vitest-environment happy-dom
// An agent run that stages nothing ends with one line; its words show once, as its reply. A run
// that works out a question about the data says where the answer shows.
import { describe, expect, it, vi } from "vitest";
import { createPinia } from "pinia";
import { mountIn, text } from "../../__fixtures__/mount";
import type { AgentEvent } from "../../stores/ai-agent-store";

// the sign-in service reads storage as it loads
vi.hoisted(() => {
  const kept = new Map<string, string>();
  const storage = {
    getItem: (key: string) => kept.get(key) ?? null,
    setItem: (key: string, value: string) => void kept.set(key, value),
    removeItem: (key: string) => void kept.delete(key),
    clear: () => kept.clear(),
  };
  Object.defineProperty(globalThis, "localStorage", { value: storage, configurable: true });
  Object.defineProperty(globalThis, "sessionStorage", { value: storage, configurable: true });
});

vi.mock("../../api/ai.api", () => ({
  judgeRecord: vi.fn(),
  AiDisabledError: class AiDisabledError extends Error {},
}));
const diffs = vi.hoisted(() => ({ accepted: [] as string[] }));
vi.mock("../../stores/ai-diff-store", () => ({
  useAiDiffStore: () => ({ acceptedDiffIds: diffs.accepted }),
}));

import AiAgentRun from "./AiAgentRun.vue";

const WORDS = "Here is the **code**: `df = flowfile_ctx.read_input()`.";
const closing = (el: HTMLElement) => text(el.querySelector(".ai-agent-event--complete"));
const ended = (rationale: string | null): AgentEvent => ({
  kind: "complete",
  payload: { op_count: 0, rationale, stopped_early: false, applied: [] },
  at: 300,
});

describe("AiAgentRun's closing line", () => {
  it("says only Nothing to stage. when its words were shown as its reply", async () => {
    const events: AgentEvent[] = [
      { kind: "started", payload: {}, at: 100 },
      { kind: "thinking", payload: { text: WORDS }, at: 200 },
      ended(WORDS),
    ];
    const el = await mountIn(AiAgentRun, { props: { events }, pinia: createPinia() });

    expect(closing(el)).toBe("Nothing to stage.");
    expect(text(el).split("df = flowfile_ctx.read_input()").length - 1).toBe(1);
  });

  it("adds the model's words when nothing showed them, and says so plainly with none", async () => {
    const silent = await mountIn(AiAgentRun, {
      props: { events: [{ kind: "started", payload: {}, at: 100 }, ended(WORDS)] },
      pinia: createPinia(),
    });
    const wordless = await mountIn(AiAgentRun, {
      props: { events: [ended(null)] },
      pinia: createPinia(),
    });

    expect(closing(silent)).toContain("Nothing to stage. The model says:");
    expect(closing(wordless)).toBe("Agent finished: nothing to stage.");
  });

  it("renders the model's closing words as a reply's text, not as raw Markdown", async () => {
    const el = await mountIn(AiAgentRun, {
      props: { events: [{ kind: "started", payload: {}, at: 100 }, ended(WORDS)] },
      pinia: createPinia(),
    });
    const words = el.querySelector(".ai-agent-event--complete");

    expect(words?.querySelector("strong")?.textContent).toBe("code");
    expect(words?.querySelector("code")?.textContent).toBe("df = flowfile_ctx.read_input()");
    expect(closing(el)).not.toContain("`");
    expect(closing(el)).not.toContain("**");
  });

  it("does not show core's own note that a follow-up read the flow again", async () => {
    const el = await mountIn(AiAgentRun, {
      props: {
        events: [
          {
            kind: "info",
            payload: { message: "followup; re-snapshotted graph", previous_status: "completed" },
            at: 100,
          },
          { kind: "thinking", payload: { text: "The filter step keeps the USD rows." }, at: 200 },
        ],
      },
      pinia: createPinia(),
    });

    expect(text(el)).toContain("The filter step keeps the USD rows.");
    expect(el.querySelector(".ai-agent-event--info")).toBeNull();
  });
});

describe("AiAgentRun after a script that changed nothing", () => {
  it("says the app's own sentence, not the model's comment about a change", async () => {
    const el = await mountIn(AiAgentRun, {
      props: {
        events: [
          {
            kind: "complete",
            payload: {
              op_count: 0,
              rationale: null,
              note: "The model wrote the flow back as it stands.",
              applied: [],
            },
            at: 300,
          },
        ],
      },
      pinia: createPinia(),
    });

    expect(closing(el)).toBe("Nothing to stage. The model wrote the flow back as it stands.");
    expect(text(el)).not.toContain("The model says");
  });
});

describe("AiAgentRun for a question about the data", () => {
  const staged = (diffId: string): AgentEvent => ({
    kind: "complete",
    payload: { op_count: 1, rationale: "Counts the currencies.", diff_id: diffId, applied: [] },
    at: 300,
  });
  const hint = (el: HTMLElement) => text(el.querySelector('[data-testid="agent-run-answer-hint"]'));

  it("says where the answer shows once its steps are in the flow, and nothing for any other run", async () => {
    const asked = await mountIn(AiAgentRun, {
      props: { events: [staged("d-1")], answersQuestion: true },
      pinia: createPinia(),
    });
    const other = await mountIn(AiAgentRun, {
      props: { events: [staged("d-2")] },
      pinia: createPinia(),
    });
    const nothing = await mountIn(AiAgentRun, {
      props: { events: [ended("No change.")], answersQuestion: true },
      pinia: createPinia(),
    });
    diffs.accepted = ["d-3"];
    const accepted = await mountIn(AiAgentRun, {
      props: { events: [staged("d-3")], answersQuestion: true },
      pinia: createPinia(),
    });
    diffs.accepted = [];

    expect(hint(asked)).toBe(
      "To see the answer, accept the change, then click the last step it adds and press Fetch Data.",
    );
    expect(other.querySelector('[data-testid="agent-run-answer-hint"]')).toBeNull();
    expect(nothing.querySelector('[data-testid="agent-run-answer-hint"]')).toBeNull();
    expect(hint(accepted)).toBe(
      "To see the answer, click the last step it added and press Fetch Data.",
    );
  });
});
