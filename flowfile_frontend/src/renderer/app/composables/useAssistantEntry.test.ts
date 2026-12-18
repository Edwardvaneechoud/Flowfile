// The assistant's buttons in the main window: a toggle of the dock, or, while the assistant has its own
// window, a dot, a "Focus" tooltip and a click that focuses that window.
import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";

const focusPopoutWindow = vi.hoisted(() => vi.fn(async () => undefined));
vi.mock("../../lib/desktop", () => ({ desktop: { focusPopoutWindow } }));
vi.mock("../utils/shortcuts", () => ({ IS_MAC: true }));

import { useEditorStore } from "../stores/editor-store";
import { useAssistantEntry } from "./useAssistantEntry";

beforeEach(() => {
  setActivePinia(createPinia());
  focusPopoutWindow.mockClear();
});

describe("useAssistantEntry", () => {
  it("toggles the dock while the assistant is docked", () => {
    const entry = useAssistantEntry("Ask AI");
    expect(entry.tooltip.value).toBe("Ask AI (⌘K)");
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
});
