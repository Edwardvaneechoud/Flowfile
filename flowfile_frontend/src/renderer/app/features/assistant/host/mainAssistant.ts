/**
 * The main window's assistant stores as its bridge works them while the assistant has its own window:
 * parked and mirroring that window, then taken back when it docks back, goes away or the session ends.
 */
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
 * A trail whose response died with the window, as a stopped reply reads: an assistant reply with no
 * text says `REPLY_CANCELLED`, and a person's message the reply of which was never kept gets one that
 * says it. A card or a reply with text stays as it is.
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
 * Docked back (`final`): the AI window's last state, now written to this window's storage too, its
 * agent trail included. Gone without docking back: that last state, then only the chat's messages as
 * the AI window kept them in the shared storage, which are at least as new, with a reply or an agent
 * run that was in flight marked stopped (an upload, a paste or a fix leaves no reply to mark). The AI
 * settings are read again either way.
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

/** The main window's stores. */
export const mainAssistant = (): MainAssistant => ({
  setParked: setAssistantParked,
  exportState: () => exportAssistantState() as unknown as Record<string, unknown>,
  mirror: (state) => importAssistantState(state),
  takeBack: takeAssistantBack,
  rehydrateSettings: () => useAiSettingsStore().rehydrate(),
  onSettingsSaved: (listener) => useAiSettingsStore().onSaved(listener),
  setRemoteBusy: setRemoteAssistantBusy,
  // Imported when used: the delivery module reaches the bridge, which reaches this one.
  runEntry: (entry) => import("../assistantDelivery").then((m) => m.runAssistantEntry(entry)),
});
