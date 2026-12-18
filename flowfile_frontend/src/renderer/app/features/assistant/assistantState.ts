// The assistant's whole state as one blob, so the conversation can move to another window and back.
import { parseAgentState, type AgentState } from "../../stores/ai-agent-store-persistence";
import { useAiAgentStore } from "../../stores/ai-agent-store";
import { parseDiffState, useAiDiffStore, type DiffState } from "../../stores/ai-diff-store";
import { parseChat, type ChatState } from "../../stores/ai-store-persistence";
import { useAiStore } from "../../stores/ai-store";
import {
  parseAskState,
  useAssistantAskStore,
  type AskState,
} from "../../stores/assistant-ask-store";

export const ASSISTANT_STATE_VERSION = 1;

/** The blob one window hands another: each store's `live` export under one version. */
export interface AssistantStateBlob {
  version: typeof ASSISTANT_STATE_VERSION;
  chat: ChatState;
  agent: AgentState;
  diff: DiffState;
  ask: AskState;
}

/** This window's conversation, agent run, staged diff and asks, as plain JSON. */
export const exportAssistantState = (): AssistantStateBlob => ({
  version: ASSISTANT_STATE_VERSION,
  chat: useAiStore().exportState("live"),
  agent: useAiAgentStore().exportState("live"),
  diff: useAiDiffStore().exportState(),
  ask: useAssistantAskStore().exportState(),
});

/**
 * Takes another window's `exportAssistantState()` in place of this window's. Every part is checked
 * before any is applied, so a blob of another version or with any malformed part changes nothing
 * (false). The diff goes first so the agent leaves it staged, and the chat last so its banner meets
 * its run and its cards read the tasks just taken.
 */
export const importAssistantState = (value: unknown): boolean => {
  if (typeof value !== "object" || value === null) return false;
  const blob = value as Record<string, unknown>;
  const valid =
    blob.version === ASSISTANT_STATE_VERSION &&
    parseChat(blob.chat, { variant: "live", strict: true }) !== null &&
    parseAgentState(blob.agent, { variant: "live", strict: true }) !== null &&
    parseDiffState(blob.diff) !== null &&
    parseAskState(blob.ask) !== null;
  if (!valid) return false;
  useAiDiffStore().importState(blob.diff);
  useAssistantAskStore().importState(blob.ask);
  useAiAgentStore().importState(blob.agent, "live");
  useAiStore().importState(blob.chat, "live");
  return true;
};
