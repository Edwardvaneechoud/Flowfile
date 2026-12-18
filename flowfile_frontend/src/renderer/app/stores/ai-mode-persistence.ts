// The send mode of the assistant, kept per tab in sessionStorage (`flowfile.ai.mode`): it survives a
// refresh and starts fresh in a new tab.

import { isAssistantParked } from "../features/assistant/assistantParking";
import type { AiMode } from "../features/ai/chatTrail";

export const MODE_STORAGE_KEY = "flowfile.ai.mode";

const AI_MODES: ReadonlyArray<AiMode> = ["chat", "auto", "agent", "simple"];

export const isAiMode = (value: unknown): value is AiMode =>
  typeof value === "string" && (AI_MODES as ReadonlyArray<string>).includes(value);

interface ModeStorage {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
}

const resolveStorage = (storage?: ModeStorage | null): ModeStorage | null => {
  if (storage) return storage;
  if (typeof window === "undefined") return null;
  try {
    return window.sessionStorage;
  } catch {
    return null;
  }
};

/** The mode this tab kept, or null when none (or storage is unavailable). */
export const loadPersistedMode = (storage?: ModeStorage | null): AiMode | null => {
  try {
    const raw = resolveStorage(storage)?.getItem(MODE_STORAGE_KEY) ?? null;
    return isAiMode(raw) ? raw : null;
  } catch {
    return null;
  }
};

/** Keeps the mode for this tab; nothing while the assistant is parked. */
export const persistMode = (value: AiMode, storage?: ModeStorage | null): void => {
  if (isAssistantParked()) return;
  try {
    resolveStorage(storage)?.setItem(MODE_STORAGE_KEY, value);
  } catch {
    // Quota exceeded / storage disabled: the mode still works in memory.
  }
};

/** The mode a store starts in: the tab's own, else the legacy `autoPromote` (false → chat), else auto. */
export const seedMode = (legacyAutoPromote: boolean | null | undefined): AiMode =>
  loadPersistedMode() ?? (legacyAutoPromote === false ? "chat" : "auto");
