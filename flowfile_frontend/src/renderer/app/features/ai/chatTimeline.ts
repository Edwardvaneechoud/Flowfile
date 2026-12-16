// The chat trail as the panel draws it: messages and agent runs in time order.
import type { AgentEvent } from "../../stores/ai-agent-store";
import type { ChatMessage } from "../../stores/ai-store";
import { isAgentEventHidden } from "./argSummary";

export type ChatTimelineItem = { kind: "message"; at: number; data: ChatMessage };
// A run whose events are gone (another tab, a restart) shows from the ending kept in the trail.
export type AgentRunTimelineItem = {
  kind: "agent_run";
  at: number;
  events: AgentEvent[];
  ending?: ChatMessage;
};
export type TimelineItem = ChatTimelineItem | AgentRunTimelineItem;

/**
 * Messages and agent events merged by time (`createdAt` and `at` are both `Date.now()`), each run of
 * consecutive events one `agent_run`. A run's ending kept in the trail stands in for the run only
 * while its ending event is gone; hidden housekeeping events never open an empty run.
 */
export function chatTimeline(messages: ChatMessage[], events: AgentEvent[]): TimelineItem[] {
  type RawItem =
    | { kind: "message"; at: number; data: ChatMessage }
    | { kind: "ending"; at: number; data: ChatMessage }
    | { kind: "event"; at: number; data: AgentEvent };
  const raw: RawItem[] = [];
  const endedAt = new Set(
    events
      .filter((e) => e.kind === "complete" || e.kind === "awaiting_user_input")
      .map((e) => e.at),
  );
  for (const msg of messages) {
    if (msg.agentRunAt === undefined) {
      raw.push({ kind: "message", at: msg.createdAt, data: msg });
    } else if (!endedAt.has(msg.agentRunAt)) {
      raw.push({ kind: "ending", at: msg.createdAt, data: msg });
    }
  }
  for (const evt of events) {
    if (isAgentEventHidden(evt.kind, evt.payload)) continue;
    raw.push({ kind: "event", at: evt.at, data: evt });
  }
  raw.sort((a, b) => a.at - b.at);

  const grouped: TimelineItem[] = [];
  let currentRun: AgentRunTimelineItem | null = null;
  for (const item of raw) {
    if (item.kind === "event") {
      if (currentRun === null) {
        currentRun = { kind: "agent_run", at: item.at, events: [] };
        grouped.push(currentRun);
      }
      currentRun.events.push(item.data);
    } else if (item.kind === "ending") {
      currentRun = null;
      grouped.push({ kind: "agent_run", at: item.at, events: [], ending: item.data });
    } else {
      currentRun = null;
      grouped.push({ kind: "message", at: item.at, data: item.data });
    }
  }
  return grouped;
}
