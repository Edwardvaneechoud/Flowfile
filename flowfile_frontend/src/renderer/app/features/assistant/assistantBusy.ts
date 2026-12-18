// Whether the assistant is doing something that must not be interrupted, in one place.
import { computed, ref, type ComputedRef } from "vue";
import { useAiAgentStore, type AgentStoreStatus } from "../../stores/ai-agent-store";
import { useAiDiffStore } from "../../stores/ai-diff-store";
import { useAiStore } from "../../stores/ai-store";
import { useAssistantAskStore } from "../../stores/assistant-ask-store";
import { useAssistantFixStore, type FixPhase } from "../../stores/assistant-fix-store";
import { useAssistantPasteStore, type PastePhase } from "../../stores/assistant-paste-store";

/** Why Pop out and Dock back are off while the assistant is busy. */
export const MOVE_WHILE_BUSY = "Wait for the current response to finish before moving the window";

export interface AssistantActivity {
  /** The chat's own work: a reply streaming, the router asked, an ask's card waiting on its task, a
   * draft flow being opened (`aiStore.isStreaming`). */
  chatStreaming: boolean;
  agentStatus: AgentStoreStatus;
  /** A change being staged, accepted or rejected. */
  diffLoading: boolean;
  pastePhase: PastePhase;
  fixPhases: FixPhase[];
  /** Files still uploading to the sources row. */
  uploading: number;
}

/** True while a reply streams, an agent run runs or waits on drift, a chat ask waits, a change is
 * being accepted or rejected, a paste is staged, a fix runs or a file uploads. */
export const isAssistantBusy = (a: AssistantActivity): boolean =>
  a.chatStreaming ||
  a.agentStatus === "running" ||
  a.agentStatus === "paused_drift" ||
  a.diffLoading ||
  a.pastePhase === "working" ||
  a.fixPhases.some((phase) => phase === "explaining" || phase === "fixing") ||
  a.uploading > 0;

/** What is in flight: a reply (or a chat ask), an agent run, or other work (a change being accepted,
 * a paste, a fix, an upload). */
export type BusyKind = "reply" | "agent" | "other";

export const busyKindOf = (a: AssistantActivity): BusyKind | null => {
  if (a.chatStreaming) return "reply";
  if (a.agentStatus === "running" || a.agentStatus === "paused_drift") return "agent";
  return isAssistantBusy(a) ? "other" : null;
};

const remoteBusy = ref(false);
const moving = ref(false);

/** The main window's bridge: whether the popped-out assistant reports work in flight. */
export const setRemoteAssistantBusy = (busy: boolean): void => {
  remoteBusy.value = busy;
};

/** Set for the whole of a pop out or a dock back, so nothing starts while the conversation moves. */
export const setAssistantMoving = (on: boolean): void => {
  moving.value = on;
};

export const isAssistantMoving = (): boolean => moving.value;

/** What this window's own stores have in flight, whatever another window or a move says. */
export const useAssistantWork = (): ComputedRef<BusyKind | null> => {
  const aiStore = useAiStore();
  const agentStore = useAiAgentStore();
  const diffStore = useAiDiffStore();
  const askStore = useAssistantAskStore();
  const pasteStore = useAssistantPasteStore();
  const fixStore = useAssistantFixStore();
  return computed(() =>
    busyKindOf({
      chatStreaming: aiStore.isStreaming,
      agentStatus: agentStore.status,
      diffLoading: diffStore.loading,
      pastePhase: pasteStore.phase,
      fixPhases: Object.values(fixStore.runs).map((run) => run.phase),
      uploading: askStore.uploading,
    }),
  );
};

/** The one busy predicate: this window's work, the AI window's while it has the assistant, or a move. */
export const useAssistantBusy = (): ComputedRef<boolean> => {
  const work = useAssistantWork();
  return computed(() => remoteBusy.value || moving.value || work.value !== null);
};
