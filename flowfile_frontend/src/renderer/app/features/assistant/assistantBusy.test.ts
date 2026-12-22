import { describe, expect, it, vi } from "vitest";
import { reactive } from "vue";

const stores = vi.hoisted(() => ({
  ai: { isStreaming: false },
  agent: { status: "idle" as string },
  diff: { loading: false },
  ask: { uploading: 0 },
  paste: { phase: "idle" as string },
  fix: { runs: {} as Record<number, { phase: string }> },
  node: { busy: false },
}));

vi.mock("../../stores/ai-store", () => ({ useAiStore: () => stores.ai }));
vi.mock("../../stores/ai-agent-store", () => ({ useAiAgentStore: () => stores.agent }));
vi.mock("../../stores/ai-diff-store", () => ({ useAiDiffStore: () => stores.diff }));
vi.mock("../../stores/assistant-ask-store", () => ({ useAssistantAskStore: () => stores.ask }));
vi.mock("../../stores/assistant-paste-store", () => ({
  useAssistantPasteStore: () => stores.paste,
}));
vi.mock("../../stores/assistant-fix-store", () => ({ useAssistantFixStore: () => stores.fix }));
vi.mock("../../stores/ai-node-designer-store", () => ({
  useAiNodeDesignerStore: () => stores.node,
}));

import {
  isAssistantBusy,
  setRemoteAssistantBusy,
  useAssistantBusy,
  type AssistantActivity,
} from "./assistantBusy";

const idle: AssistantActivity = {
  chatStreaming: false,
  nodeTurn: false,
  agentStatus: "idle",
  diffLoading: false,
  pastePhase: "idle",
  fixPhases: [],
  uploading: 0,
};

describe("isAssistantBusy", () => {
  it("is idle with nothing going on, and after runs, pastes and fixes that ended", () => {
    expect(isAssistantBusy(idle)).toBe(false);
    for (const agentStatus of [
      "completed",
      "aborted",
      "failed",
      "awaiting_user_input",
      "paused_user_action",
    ] as const) {
      expect(isAssistantBusy({ ...idle, agentStatus })).toBe(false);
    }
    expect(isAssistantBusy({ ...idle, pastePhase: "done", fixPhases: ["done", "failed"] })).toBe(
      false,
    );
  });

  it.each<[string, Partial<AssistantActivity>]>([
    ["a reply or a chat ask", { chatStreaming: true }],
    ["a node-building turn", { nodeTurn: true }],
    ["an agent run", { agentStatus: "running" }],
    ["an agent run paused on drift", { agentStatus: "paused_drift" }],
    ["a change being accepted or rejected", { diffLoading: true }],
    ["a paste being staged", { pastePhase: "working" }],
    ["a failure being explained", { fixPhases: ["done", "explaining"] }],
    ["a fix being staged", { fixPhases: ["fixing"] }],
    ["a file uploading", { uploading: 1 }],
  ])("is busy during %s", (_, activity) => {
    expect(isAssistantBusy({ ...idle, ...activity })).toBe(true);
  });
});

describe("useAssistantBusy", () => {
  it("follows the assistant's stores", () => {
    Object.assign(stores, {
      ai: reactive({ isStreaming: false }),
      agent: reactive({ status: "idle" }),
      diff: reactive({ loading: false }),
      ask: reactive({ uploading: 0 }),
      paste: reactive({ phase: "idle" }),
      fix: reactive({ runs: {} }),
    });
    const busy = useAssistantBusy();
    expect(busy.value).toBe(false);
    stores.fix.runs[4] = { phase: "fixing" };
    expect(busy.value).toBe(true);
    stores.fix.runs[4].phase = "done";
    expect(busy.value).toBe(false);
    stores.ask.uploading = 2;
    expect(busy.value).toBe(true);
  });

  it("is busy in the main window while the popped-out assistant reports a response in flight", () => {
    Object.assign(stores, {
      ai: reactive({ isStreaming: false }),
      agent: reactive({ status: "idle" }),
      diff: reactive({ loading: false }),
      ask: reactive({ uploading: 0 }),
      paste: reactive({ phase: "idle" }),
      fix: reactive({ runs: {} }),
    });
    const busy = useAssistantBusy();
    expect(busy.value).toBe(false);
    setRemoteAssistantBusy(true);
    expect(busy.value).toBe(true);
    setRemoteAssistantBusy(false);
    expect(busy.value).toBe(false);
  });
});
