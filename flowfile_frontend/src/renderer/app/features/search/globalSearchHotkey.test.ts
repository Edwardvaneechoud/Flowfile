// @vitest-environment happy-dom
import { describe, expect, it } from "vitest";
import { assistantShortcutLabel, isAssistantShortcut } from "./globalSearchHotkey";

const key = (init: Partial<KeyboardEvent>) =>
  ({
    key: "k",
    code: "KeyK",
    metaKey: false,
    ctrlKey: false,
    shiftKey: false,
    altKey: false,
    isComposing: false,
    keyCode: 75,
    defaultPrevented: false,
    target: document.body,
    ...init,
  }) as KeyboardEvent;

describe("isAssistantShortcut", () => {
  it("is Cmd or Ctrl+K, but not while typing, composing or already handled", () => {
    expect(isAssistantShortcut(key({ metaKey: true }))).toBe(true);
    expect(isAssistantShortcut(key({ ctrlKey: true }))).toBe(true);
    expect(isAssistantShortcut(key({}))).toBe(false);
    expect(
      isAssistantShortcut(key({ metaKey: true, target: document.createElement("input") })),
    ).toBe(false);
    expect(isAssistantShortcut(key({ metaKey: true, isComposing: true }))).toBe(false);
    expect(isAssistantShortcut(key({ metaKey: true, keyCode: 229 }))).toBe(false);
    expect(isAssistantShortcut(key({ metaKey: true, defaultPrevented: true }))).toBe(false);
    expect(assistantShortcutLabel(true)).toBe("⌘K");
    expect(assistantShortcutLabel(false)).toBe("Ctrl+K");
  });
});
