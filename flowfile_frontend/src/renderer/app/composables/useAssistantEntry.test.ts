// The assistant's button in the main window: a toggle of the dock, or, while the assistant has its own
// window, a dot, a "Focus" tooltip and a click that focuses that window; and its mark while a proposal waits.
import { createPinia, setActivePinia } from "pinia";
import { reactive } from "vue";
import { beforeEach, describe, expect, it, vi } from "vitest";

const focusPopoutWindow = vi.hoisted(() => vi.fn(async () => undefined));
vi.mock("../../lib/desktop", () => ({ desktop: { focusPopoutWindow } }));
const mocks = vi.hoisted(() => ({
  diff: { currentDiff: null as { flow_id: number } | null },
  context: { designerFlowId: 1 as number | null },
}));
vi.mock("../stores/ai-diff-store", () => ({ useAiDiffStore: () => mocks.diff }));
vi.mock("../features/assistant/host", () => ({
  assistantHost: () => ({ context: mocks.context }),
}));
vi.mock("../utils/shortcuts", () => ({ IS_MAC: true }));

import { useEditorStore } from "../stores/editor-store";
import { useAssistantEntry } from "./useAssistantEntry";

beforeEach(() => {
  setActivePinia(createPinia());
  focusPopoutWindow.mockClear();
  mocks.diff = reactive({ currentDiff: null });
  mocks.context = reactive({ designerFlowId: 1 });
});

describe("useAssistantEntry", () => {
  it("toggles the dock while the assistant is docked", () => {
    const entry = useAssistantEntry("Assistant");
    expect(entry.tooltip.value).toBe("Assistant (⌘K)");
    entry.activate();
    expect(entry.isOn.value).toBe(true);
    expect(entry.poppedOut.value).toBe(false);
  });

  it("focuses the AI window while it is out", () => {
    const entry = useAssistantEntry("Assistant");
    useEditorStore().markPoppedOut("ai", 0);
    expect(entry.poppedOut.value).toBe(true);
    expect(entry.tooltip.value).toBe("Focus AI Assistant (⌘K)");
    entry.activate();
    expect(entry.isOn.value).toBe(false);
    expect(focusPopoutWindow).toHaveBeenCalledExactlyOnceWith("ai", 0);
  });

  it("marks a proposal that waits in the open flow, only while the assistant is docked", () => {
    const entry = useAssistantEntry("Assistant");
    expect(entry.waiting.value).toBe(false);
    mocks.diff.currentDiff = { flow_id: 2 };
    expect(entry.waiting.value).toBe(false);
    mocks.diff.currentDiff = { flow_id: 1 };
    expect(entry.waiting.value).toBe(true);
    expect(entry.tooltip.value).toBe("Assistant (⌘K): a change waits for your review");
    mocks.context.designerFlowId = null;
    expect(entry.waiting.value).toBe(false);
    mocks.context.designerFlowId = 1;
    useEditorStore().markPoppedOut("ai", 0);
    expect(entry.waiting.value).toBe(false);
  });
});
