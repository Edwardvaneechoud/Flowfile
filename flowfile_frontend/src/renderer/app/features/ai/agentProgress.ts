// What a canvas agent run says about itself, read from its events: the path it takes, the plan step it
// is on when its stage events carry one, and why a run that began in one step went step by step.
import type { AgentPath } from "../../services/aiStreamClient";
import type { AgentEvent } from "../../stores/ai-agent-store";

export interface RunProgress {
  path: AgentPath | null;
  node: { k: number; n: number } | null;
  fallback: string | null;
}

const pathOf = (value: unknown): AgentPath | null =>
  value === "one_call" || value === "staged" ? value : null;

const wholeNumber = (value: unknown): number | null =>
  typeof value === "number" && Number.isInteger(value) && value > 0 ? value : null;

const ENDS = new Set<AgentEvent["kind"]>(["complete", "awaiting_user_input", "abort"]);

const FELL_BACK = "It went step by step instead.";

/** The newest run among `events`: a `started` after a run ended begins the next one. */
export function runProgress(events: AgentEvent[]): RunProgress {
  let firstPath: AgentPath | null = null;
  let path: AgentPath | null = null;
  let node: RunProgress["node"] = null;
  let fallback: string | null = null;
  let ended = true;
  for (const { kind, payload } of events) {
    if (kind === "started") {
      if (ended) {
        firstPath = pathOf(payload.path);
        node = null;
        fallback = null;
        ended = false;
      }
      path = pathOf(payload.path) ?? path;
    } else if (kind === "stage_advanced") {
      const k = wholeNumber(payload.plan_step);
      const n = wholeNumber(payload.plan_step_count);
      if (k !== null && n !== null) node = { k: Math.min(k, n), n };
    } else if (ENDS.has(kind)) {
      ended = true;
      if (kind !== "complete") continue;
      const said = payload.fallback_reason;
      const reason = typeof said === "string" ? said.trim() : "";
      const fellBack = firstPath === "one_call" && pathOf(payload.path) === "staged";
      fallback = reason || (fellBack ? FELL_BACK : null);
    }
  }
  return { path, node, fallback };
}

const HOW: Record<AgentPath, string> = { one_call: " in one step", staged: " step by step" };

/** The line a running run shows: "Working on it step by step · node 2 of 4". */
export function workingLine(progress: RunProgress): string {
  const how = progress.path ? HOW[progress.path] : "";
  const node = progress.node ? ` · node ${progress.node.k} of ${progress.node.n}` : "";
  return `Working on it${how}${node}`;
}
