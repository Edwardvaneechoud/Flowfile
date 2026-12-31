// @vitest-environment happy-dom
// The buttons under a message that send its words as a build, or take a change back; and the mark on
// the Ask AI button while a proposal waits.
import { reactive } from "vue";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { mountIn, settle, text } from "../../__fixtures__/mount";
import type { ChatMessage } from "../../stores/ai-store";

const mocks = vi.hoisted(() => ({
  ai: {} as Record<string, unknown>,
  diff: { currentDiff: null as { flow_id: number; diff_id?: string } | null },
  context: { designerFlowId: 1 as number | null },
  poppedOut: false,
  sameFlow: true,
}));

vi.mock("../../stores/ai-store", () => ({ useAiStore: () => mocks.ai }));
vi.mock("../../stores/ai-diff-store", () => ({ useAiDiffStore: () => mocks.diff }));
vi.mock("../../stores/ai-agent-store", () => ({ useAiAgentStore: () => ({}) }));
vi.mock("../../stores/ai-settings-store", () => ({ useAiSettingsStore: () => ({}) }));
vi.mock("../../stores/ai-node-designer-store", () => ({
  useAiNodeDesignerStore: () => ({ cards: {} }),
}));
vi.mock("../../stores/assistant-ask-store", () => ({
  ASK_MAX_SOURCES: 6,
  useAssistantAskStore: () => ({ tasks: {} }),
}));
vi.mock("../assistant/host", () => ({ assistantHost: () => ({ context: mocks.context }) }));
vi.mock("../assistant/AnswerCardHost.vue", () => ({ default: { render: () => null } }));
vi.mock("./nodeDesigner/NodeDesignHost.vue", () => ({ default: { render: () => null } }));
vi.mock("./frame/AiResultFrame.vue", async () => {
  const { h } = await import("vue");
  return {
    default: {
      render: (self: { $slots: { default?: () => never } }) => h("div", self.$slots.default?.()),
    },
  };
});
vi.mock("../../composables/useAssistantEntry", async () => {
  const { computed } = await import("vue");
  return {
    useAssistantEntry: () => ({
      poppedOut: computed(() => mocks.poppedOut),
      isOn: computed(() => false),
      tooltip: computed(() => "Ask AI"),
      activate: () => undefined,
    }),
  };
});

import AiAssistantTrigger from "./AiAssistantTrigger.vue";
import AiMessage from "./AiMessage.vue";

const reply = (over: Partial<ChatMessage>): ChatMessage => ({
  id: 3,
  createdAt: 1,
  role: "assistant",
  content: "Here is how.",
  typedReply: true,
  ...over,
});
const find = (el: HTMLElement, id: string) =>
  el.querySelector<HTMLButtonElement>(`[data-testid='${id}']`);

beforeEach(() => {
  mocks.ai = {
    canBuildFrom: () => mocks.sameFlow,
    handsToAgent: true,
    handsToNewFlow: false,
    undoing: false,
    designerFlowId: 1,
    matchesReply: () => true,
    chatSources: { files: [], table_ids: [] },
  };
  mocks.diff = reactive({ currentDiff: null });
  mocks.poppedOut = false;
  mocks.sameFlow = true;
});

describe("AiMessage", () => {
  it("offers Build this instead in place of Do this in the flow under an unsure reply", async () => {
    const pressed = vi.fn();
    const unsure = await mountIn(AiMessage, {
      props: { message: reply({ mayBuild: true }), last: true, onBuildInstead: pressed },
    });
    find(unsure, "chat-build-instead")!.click();
    expect(pressed).toHaveBeenCalledWith(3);
    expect(find(unsure, "chat-hand-to-agent")).toBeNull();

    mocks.sameFlow = false;
    const elsewhere = await mountIn(AiMessage, {
      props: { message: reply({ mayBuild: true }), last: true },
    });
    expect(find(elsewhere, "chat-build-instead")).toBeNull();
    mocks.sameFlow = true;

    const sure = await mountIn(AiMessage, { props: { message: reply({}), last: true } });
    expect(find(sure, "chat-build-instead")).toBeNull();
    expect(find(sure, "chat-hand-to-agent")).not.toBeNull();
  });

  it("shows Undo until it was used, on its own flow only, and Reject while a proposal waits", async () => {
    const message = reactive(reply({ typedReply: false, undoOffer: "undo", undoFlowId: 1 }));
    const pressed = vi.fn();
    const el = await mountIn(AiMessage, { props: { message, onTakeBack: pressed } });
    expect(text(find(el, "chat-take-back"))).toBe("Undo");
    find(el, "chat-take-back")!.click();
    expect(pressed).toHaveBeenCalledWith(3);

    message.undoFlowId = 2;
    await settle();
    expect(find(el, "chat-take-back")).toBeNull();

    Object.assign(message, { undoFlowId: 1, undoOffer: "reject", undoDiffId: "x" });
    await settle();
    expect(find(el, "chat-take-back")).toBeNull();
    mocks.diff.currentDiff = { flow_id: 1, diff_id: "x" };
    await settle();
    expect(text(find(el, "chat-take-back"))).toBe("Reject");
    // a newer proposal took its place
    mocks.diff.currentDiff = { flow_id: 1, diff_id: "y" };
    await settle();
    expect(find(el, "chat-take-back")).toBeNull();
    mocks.diff.currentDiff = { flow_id: 1, diff_id: "x" };

    message.undoOfferDone = true;
    await settle();
    expect(find(el, "chat-take-back")).toBeNull();
  });
});

describe("the question whether a flow may be run", () => {
  it("offers its three answers until one was given, on its own flow only", async () => {
    const message = reactive(reply({ typedReply: false, runOffer: true, runFlowId: 1 }));
    const pressed = vi.fn();
    const el = await mountIn(AiMessage, { props: { message, onAnswerRun: pressed } });
    expect(
      ["chat-run-deny", "chat-run-once", "chat-run-flow"].map((id) => text(find(el, id))),
    ).toEqual(["Deny", "Allow once", "Always allow in this flow"]);
    find(el, "chat-run-deny")!.click();
    find(el, "chat-run-once")!.click();
    find(el, "chat-run-flow")!.click();
    expect(pressed.mock.calls).toEqual([
      [3, "deny"],
      [3, "once"],
      [3, "flow"],
    ]);

    message.runFlowId = 2;
    await settle();
    expect(find(el, "chat-run-once")).toBeNull();

    Object.assign(message, { runFlowId: 1, runOfferDone: true });
    await settle();
    expect(find(el, "chat-run-once")).toBeNull();
  });
});

describe("AiAssistantTrigger", () => {
  it("shows a mark while a proposal waits in the open flow", async () => {
    const el = await mountIn(AiAssistantTrigger);
    expect(find(el, "ai-trigger-waiting")).toBeNull();
    mocks.diff.currentDiff = { flow_id: 2 };
    await settle();
    expect(find(el, "ai-trigger-waiting")).toBeNull();
    mocks.diff.currentDiff = { flow_id: 1 };
    await settle();
    expect(find(el, "ai-trigger-waiting")).not.toBeNull();
  });
});
