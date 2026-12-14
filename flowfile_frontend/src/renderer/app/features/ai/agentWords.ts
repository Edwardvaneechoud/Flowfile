// The model's own words an agent event carries for the person, so a run shows them once.
import type { AgentEvent } from "../../stores/ai-agent-store";
import { isAgentEventHidden } from "./argSummary";

const said = (value: unknown): string => (typeof value === "string" ? value.trim() : "");

/**
 * The words a model wrote for the person that this event carries, trimmed: a reply during the run, the
 * step-by-step path's answer in words at its first stage (classify picking `other`), a question or
 * sentence the run ends on, or the closing words of a run that staged nothing (beside the app's `note`,
 * the model's own reason for changing nothing; under "Stopped early", what it wrote when it stopped).
 * "" for any other event.
 */
export function agentWords(event: AgentEvent): string {
  const p = event.payload ?? {};
  if (isAgentEventHidden(event.kind, p)) return "";
  switch (event.kind) {
    case "thinking":
      return said(p.text);
    case "stage_advanced":
      return p.op_kind === "other" && p.to === "classify" ? said(p.rationale) : "";
    case "awaiting_user_input":
      return said(p.question);
    case "complete": {
      const ops = typeof p.op_count === "number" ? p.op_count : 0;
      const applied = Array.isArray(p.applied) ? p.applied.length : 0;
      if (ops !== 0 || applied !== 0) return "";
      const words = said(p.rationale);
      // a stopped run's own "Stopped early: …" sentence is the summary line, not the model's words
      return p.stopped_early === true && words.startsWith("Stopped early:") ? "" : words;
    }
    default:
      return "";
  }
}
