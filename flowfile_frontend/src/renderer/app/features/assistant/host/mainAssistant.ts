// Main-window assistant stores while the AI window is out: parked, mirroring, then taken back.
import { useAiNodeDesignerStore } from "../../../stores/ai-node-designer-store";
import { useAiSettingsStore } from "../../../stores/ai-settings-store";
import { useAiStore, type ChatMessage } from "../../../stores/ai-store";
import { loadPersistedAiState, persistAiState } from "../../../stores/ai-store-persistence";
import { aiStorageOwner } from "../../../stores/aiStorageOwner";
import { REPLY_CANCELLED } from "../../ai/chatTrail";
import { setRemoteAssistantBusy, type BusyKind } from "../assistantBusy";
import type { AssistantEntry } from "../assistantEntries";
import { setAssistantParked } from "../assistantParking";
import { exportAssistantState, importAssistantState } from "../assistantState";

/** How the assistant came back to the main window. */
export interface TakeBack {
  /** The AI window's last state the main window mirrored; null when none came. */
  state: Record<string, unknown> | null;
  /** The state is the one the AI window sent as it docked back. */
  final: boolean;
  /** What was in flight in the AI window when it went; null for nothing. */
  busy: BusyKind | null;
  /** The session ended: the stores reset for the next one, so nothing is taken back. */
  discard: boolean;
}

export interface MainAssistant {
  setParked(on: boolean): void;
  exportState(): Record<string, unknown>;
  /** Shows the AI window's state while parked; false, and nothing changed, when it is malformed. */
  mirror(state: Record<string, unknown>): boolean;
  /** Runs right after unparking. */
  takeBack(back: TakeBack): void;
  rehydrateSettings(): void;
  onSettingsSaved(listener: () => void): () => void;
  /** Whether a response is in flight in the AI window, as `useAssistantBusy` reads it here. */
  setRemoteBusy(busy: boolean): void;
  /** Carries out here an entry the AI window never got. */
  runEntry(entry: AssistantEntry): Promise<unknown>;
}

/**
 * Marks a reply that died with the window as stopped: an empty reply says `REPLY_CANCELLED` and a
 * message whose reply was never kept gets one. Cards and replies with text stay as they are.
 */
export const stoppedTrail = (messages: ChatMessage[], now = Date.now()): ChatMessage[] => {
  const last = messages[messages.length - 1];
  if (!last) return messages;
  if (last.role === "user") {
    const id = Math.max(...messages.map((m) => m.id)) + 1;
    const reply: ChatMessage = {
      id,
      createdAt: now,
      role: "assistant",
      content: REPLY_CANCELLED,
      pending: false,
      error: null,
    };
    return [...messages, reply];
  }
  const emptyReply =
    last.role === "assistant" &&
    !last.content.trim() &&
    last.askTaskId === undefined &&
    last.agentRunAt === undefined;
  return emptyReply ? [...messages.slice(0, -1), { ...last, content: REPLY_CANCELLED }] : messages;
};

/** Writes the stopped reply into the kept chat, which the store reads back next. */
const keepStoppedReply = (): void => {
  const owner = aiStorageOwner();
  const kept = loadPersistedAiState(undefined, undefined, owner);
  const messages = stoppedTrail(kept.messages);
  if (messages === kept.messages) return;
  persistAiState(
    { messages, agentModeAccepted: kept.agentModeAccepted ?? null },
    undefined,
    undefined,
    owner,
  );
};

/**
 * Docked back (`final`): the last state, written here too. Gone: that state, then the newer chat
 * from shared storage, an in-flight reply or run marked stopped. AI settings are reread either way.
 */
export const takeAssistantBack = ({ state, final, busy, discard }: TakeBack): void => {
  if (discard) return;
  if (state !== null) importAssistantState(state);
  if (!final) {
    if (busy === "reply" || busy === "agent") keepStoppedReply();
    useAiStore().rehydrateMessages();
  }
  useAiSettingsStore().rehydrate();
};

/** Node cards are kept in memory and do not move with the conversation, so each move drops this
 * window's: they would come back as cards of a trail the other window went on with. */
const parkAssistant = (on: boolean): void => {
  setAssistantParked(on);
  useAiNodeDesignerStore().reset();
};

/** The main window's stores. */
export const mainAssistant = (): MainAssistant => ({
  setParked: parkAssistant,
  exportState: () => exportAssistantState() as unknown as Record<string, unknown>,
  mirror: (state) => importAssistantState(state),
  takeBack: takeAssistantBack,
  rehydrateSettings: () => useAiSettingsStore().rehydrate(),
  onSettingsSaved: (listener) => useAiSettingsStore().onSaved(listener),
  setRemoteBusy: setRemoteAssistantBusy,
  // Imported when used: the delivery module reaches the bridge, which reaches this one.
  runEntry: (entry) => import("../assistantDelivery").then((m) => m.runAssistantEntry(entry)),
});
