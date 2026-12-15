<script setup lang="ts">
// Single-event renderer for the planner agent event stream.
//
// Most event kinds are mechanical summaries — "Picking category…",
// "Staged filter (node 2)", "Rejected X: <detail>" — and render as
// plain text. The exception is `thinking`, which carries the LLM's
// free-form natural-language prose (markdown). Render that through
// the same restricted renderer (`renderSafeMarkdown`) that AiMessage.vue
// uses for regular assistant chat.
//
// For ``tool_call_*`` events the renderer prefers the model's
// ``rationale`` (the assistant's plain-English preamble) as the
// primary headline, with the raw tool name + arg JSON tucked into a
// collapsible ``<details>`` block. When the model didn't emit a
// preamble we fall back to the server-generated ``arg_summary``.
// Events whose ``op_kind`` is ``"meta"`` (LLM-internal routing —
// pick_category and "category narrowed" info notes) are hidden
// entirely so the user-visible chat trail only shows real graph
// mutations and schema reads.

import { computed, ref } from "vue";

import type { AgentEvent } from "../../stores/ai-agent-store";
import { agentWords } from "./agentWords";
import { isAgentEventHidden } from "./argSummary";
import { renderSafeMarkdown } from "../../lib/markdown";

// `wordsShown`: an earlier event of the run already showed the words this one carries.
const props = defineProps<{ event: AgentEvent; wordsShown?: boolean }>();

// Agent event payload accessors. Templates can't use TS type
// assertions, so unwrap with helpers that return safe defaults.
const _str = (payload: Record<string, unknown>, key: string): string => {
  const v = payload?.[key];
  return typeof v === "string" ? v : "";
};
const _num = (payload: Record<string, unknown>, key: string): number | null => {
  const v = payload?.[key];
  return typeof v === "number" ? v : null;
};

// Older runs carry the reason only in the first sentence of the rationale.
const stopped = computed(
  () => props.event.kind === "complete" && props.event.payload.stopped_early === true,
);
const stopReason = computed(() => {
  const p = props.event.payload;
  const reason =
    _str(p, "stopped_reason") || /^Stopped early: (.+?)\.(?:\s|$)/.exec(_str(p, "rationale"))?.[1];
  if (!reason) return "";
  return reason.charAt(0).toUpperCase() + reason.slice(1).replace(/[.]$/, "") + ".";
});

// Strip the dotted MCP prefix so summaries read "filter" not
// "flowfile.graph.add_filter", and "pick_upstream" not
// "flowfile.meta.pick_upstream" — meta-op rejections are surfaced in
// the chat trail.
const _shortToolName = (name: string): string => {
  if (name.startsWith("flowfile.graph.add_")) return name.slice("flowfile.graph.add_".length);
  if (name.startsWith("flowfile.meta.")) return name.slice("flowfile.meta.".length);
  if (name.startsWith("flowfile.graph.")) return name.slice("flowfile.graph.".length);
  if (name.startsWith("flowfile.schema.")) return name.slice("flowfile.schema.".length);
  if (name.startsWith("flowfile.codegen.")) return name.slice("flowfile.codegen.".length);
  return name;
};

// Payload-level accessors for the rationale-primary rendering.
const rationale = computed<string>(() => _str(props.event.payload ?? {}, "rationale"));
const argSummary = computed<string>(() => _str(props.event.payload ?? {}, "arg_summary"));

// True for tool_call_* events that are user-facing graph / schema / codegen
// operations. We render those with the rationale-primary layout. Other
// events (thinking, drift, paused, retry, abort, complete, info) keep
// their existing one-line summary.
const isToolStep = computed<boolean>(() => {
  const kind = props.event.kind;
  return (
    kind === "tool_call_proposed" ||
    kind === "tool_call_staged" ||
    kind === "tool_call_warned" ||
    kind === "tool_call_rejected" ||
    kind === "tool_call_applied"
  );
});

// Hide LLM-internal routing + housekeeping info events from the
// user-facing chat trail. Shared helper keeps this in lockstep with
// the timeline-grouping filter in AiAssistant.vue (so meta-only
// agent runs don't produce empty bubbles either).
const isHidden = computed<boolean>(
  () =>
    isAgentEventHidden(props.event.kind, props.event.payload) ||
    // core's note that a follow-up read the flow again is for the log, not the person
    (props.event.kind === "info" && "previous_status" in (props.event.payload ?? {})),
);

// Rationale-primary headline for tool_call_* events.
//
// The planner attaches the same `rationale` (the model's
// natural-language preamble) to every tool_call_* event in a round —
// proposed AND the follow-up staged/warned/rejected. Rendering the
// rationale on all of them duplicates the same prose in the chat
// trail (so a proposed + rejected pair shows the same paragraph
// twice). Anchor rationale to the `proposed` event only — that's
// where the model "speaks" — and let the outcome events render
// their kind-specific status line (`Staged X`, `Rejected X:
// <reason>`). Falls back to `arg_summary` (server-generated from
// settings) when the model skipped the preamble, then to a generic
// short-tool-name label when neither is populated.
// A read-only schema tool (read_node_schema) or a code tool comes through the staged events but stages nothing.
const looksOnly = computed<boolean>(
  () =>
    (props.event.kind === "tool_call_staged" || props.event.kind === "tool_call_warned") &&
    ["schema", "codegen"].includes(_str(props.event.payload ?? {}, "op_kind")),
);

const toolStepHeadline = computed<string>(() => {
  const name = _shortToolName(_str(props.event.payload ?? {}, "name"));
  if (looksOnly.value) {
    return _str(props.event.payload ?? {}, "op_kind") === "codegen"
      ? "Drafted code for a step"
      : "Looked at a step's columns";
  }
  if (props.event.kind === "tool_call_proposed") {
    if (rationale.value.trim()) return rationale.value.trim();
    if (argSummary.value.trim()) return argSummary.value.trim();
    return name ? `Planning: ${name}` : "Planning a step…";
  }
  if (props.event.kind === "tool_call_staged") return name ? `Staged ${name}` : "Staged a step";
  if (props.event.kind === "tool_call_warned")
    return `${name ? `Staged ${name}` : "Staged a step"}, with warnings`;
  if (props.event.kind === "tool_call_rejected") {
    const detail = _str(props.event.payload ?? {}, "detail");
    return detail ? `Rejected ${name}: ${detail}` : `Rejected ${name}`;
  }
  // agent_live applies live to the canvas; distinct wording from
  // staged so the user reads "Applied X" and knows the canvas just
  // mutated.
  if (props.event.kind === "tool_call_applied") {
    return name ? `Applied ${name}` : "Applied a step";
  }
  return name;
});

// Secondary metadata line: short tool name + the args summary or node id.
// Read by the collapsed "Show details" caption so power users / debugging
// can still see what was actually called.
const toolStepCaption = computed<string>(() => {
  const name = _shortToolName(_str(props.event.payload ?? {}, "name"));
  const nid = _num(props.event.payload ?? {}, "node_id");
  const summary = argSummary.value.trim();

  // ``arg_summary`` already encodes the gist (e.g. "Filter on `[region]=='EU'`").
  // When it's the same string as the rationale, fall back to the raw tool name
  // so the secondary line adds new information.
  const showSummaryAsCaption = summary && summary !== rationale.value.trim();

  const parts: string[] = [];
  if (name) parts.push(name);
  if (showSummaryAsCaption) parts.push(summary);
  if (nid !== null) parts.push(`node ${nid}`);
  return parts.join(" · ");
});

// Raw arguments JSON for the expanded details panel. Pretty-printed so the
// user / debugger can read it; fallback to "{}" when no args. Kept as a
// computed so we don't re-stringify on every render.
const toolStepArgsJson = computed<string>(() => {
  const args = (props.event.payload ?? {}).arguments;
  if (!args || typeof args !== "object") return "";
  try {
    return JSON.stringify(args, null, 2);
  } catch {
    return "";
  }
});

// Rejected events keep the refusal detail visible inside the
// expanded panel — useful when debugging why the model's call
// didn't validate.
const toolStepRejectionDetail = computed<string>(() => {
  if (props.event.kind !== "tool_call_rejected") return "";
  const detail = _str(props.event.payload ?? {}, "detail");
  const reason = _str(props.event.payload ?? {}, "reason");
  if (detail && reason) return `${reason}: ${detail}`;
  return detail || reason;
});

const showRejectionDetail = computed(() => toolStepRejectionDetail.value.length > 0);

// Whether the details disclosure starts open. Closed by default; user can
// toggle. ``ref`` so the user's toggle state persists across renders within
// the same component instance.
const detailsOpen = ref(false);

// Humanised stage-transition labels. The planner's agent_staged
// surface emits one ``stage_advanced`` event per state-machine
// transition (see ``planner._log_stage_transition``); without
// rendering them the chat trail goes silent between rounds. We pick
// the most-informative payload field per transition and fall back to
// a generic "stage: X → Y" label for transitions we don't enumerate.
const _renderStageAdvanced = (p: Record<string, unknown>): string => {
  const to = _str(p, "to");
  const from = _str(p, "from");
  const opKind = _str(p, "op_kind");
  const pickedNodeType = _str(p, "picked_node_type");
  const completedOp = _str(p, "completed_op");
  const upstreamRaw = (p as { picked_upstream_ids?: unknown }).picked_upstream_ids;
  const upstream = Array.isArray(upstreamRaw)
    ? upstreamRaw.filter((v): v is number => typeof v === "number")
    : [];

  // A settings change that changed nothing sends the run back to pick another way.
  if (_str(p, "op_kind_meta") === "no_change_pivot") {
    return "That step already holds those settings. Looking for another way.";
  }

  // Reset transitions (after a successful add or single-stage op):
  // ``to=classify`` with completed_op populated.
  if (to === "classify" && completedOp) {
    const shortName = completedOp.startsWith("flowfile.graph.add_")
      ? completedOp.slice("flowfile.graph.add_".length)
      : completedOp.replace(/^flowfile\.graph\./, "");
    return `Staged ${shortName}.`;
  }

  // Forward transitions:
  if (to === "pick_type" && opKind) return `Classified as ${opKind}.`;
  if (to === "pick_upstream" && pickedNodeType) return `Picked node type: ${pickedNodeType}.`;
  if (to === "fill_settings") {
    if (upstream.length === 1) return `Attaching to node ${upstream[0]}.`;
    if (upstream.length > 1) return `Attaching to nodes ${upstream.join(", ")}.`;
    return "Filling settings…";
  }
  if (to === "single_stage_op" && opKind) return `Routing to ${opKind} operation.`;

  // ``op_kind === "other"`` keeps stage at classify. Skip rendering
  // the meta-routing line entirely in that case so the chat trail
  // doesn't show a misleading *"Stage: classify → classify"* for
  // every chat-style follow-up. The LLM's actual reply rides as a
  // separate ``thinking`` event.
  if (opKind === "other" && from === "classify" && to === "classify") {
    return "";
  }

  // Fallback — muted "stage: X → Y" for any transition we didn't enumerate.
  if (from && to) return `Stage: ${from} → ${to}.`;
  return "";
};

// One-line summary used for non-tool-step kinds (thinking / drift / paused
// / retry / abort / complete / info / stage_advanced).
const summary = computed<string>(() => {
  const p = props.event.payload ?? {};
  switch (props.event.kind) {
    case "thinking":
      return _str(p, "text") || "Thinking…";
    case "drift_detected":
      return "Graph changed since the agent started. Paused.";
    case "paused":
      return "Paused, waiting for your decision.";
    case "retry": {
      const attempt = _num(p, "attempt") ?? 1;
      const max = _num(p, "max") ?? 3;
      return `Retrying step (attempt ${attempt} of ${max}).`;
    }
    case "abort":
      return "Agent aborted.";
    case "complete": {
      const ops = _num(p, "op_count") ?? 0;
      const staged = `${ops} ${ops === 1 ? "change" : "changes"} ready for review`;
      if (stopped.value) return ops ? `Build stopped early · ${staged}` : "Build stopped early";
      const applied = Array.isArray(p.applied) ? p.applied.length : 0;
      if (ops === 0 && applied > 0) {
        return `Agent finished: ${applied} ${applied === 1 ? "change" : "changes"} applied to the canvas.`;
      }
      if (ops === 0) {
        // the app's own words, when the model's script changed nothing
        const note = _str(p, "note");
        if (note) return `Nothing to stage. ${note}`;
        const said = _str(p, "rationale");
        if (!said) return "Agent finished: nothing to stage.";
        return props.wordsShown ? "Nothing to stage." : "Nothing to stage. The model says:";
      }
      return staged;
    }
    case "info": {
      const msg = _str(p, "message");
      return msg || "";
    }
    case "stage_advanced":
      return _renderStageAdvanced(p);
    default:
      return "";
  }
});

const isThinking = computed(() => props.event.kind === "thinking");

// The model's own words a run ends or answers with (a question back, an answer at the first stage, the
// words under a run that staged nothing), rendered as a reply's text is, unless already shown above.
const closingWordsHtml = computed<string>(() => {
  if (props.event.kind === "thinking" || props.wordsShown) return "";
  const words = agentWords(props.event);
  return words ? renderSafeMarkdown(words) : "";
});
const speaks = computed(() => !!closingWordsHtml.value && props.event.kind !== "complete");
// Under the app's sentence of a run that staged nothing, the model's reason is marked as the model's.
const wordsLabel = computed<string>(() => {
  const p = props.event.payload ?? {};
  const appSpoke = !!_str(p, "note") || p.stopped_early === true;
  return props.event.kind === "complete" && closingWordsHtml.value && appSpoke
    ? "The model says:"
    : "";
});

// The plan stage emits a ``stage_advanced`` event with
// ``op_kind_meta="plan"`` carrying the LLM's structured markdown
// plan in ``payload.plan``. Render it as a prominent bubble (same
// shape as ``thinking`` events) so the user sees what the agent
// intends to do before any nodes get staged. Falls back to the
// mechanical "Stage: X → Y" summary when the plan field is empty.
const isPlanStage = computed<boolean>(() => {
  if (props.event.kind !== "stage_advanced") return false;
  const meta = _str(props.event.payload ?? {}, "op_kind_meta");
  return meta === "plan";
});

const planRationale = computed<string>(() => _str(props.event.payload ?? {}, "rationale"));

const planHtml = computed<string>(() => {
  if (!isPlanStage.value) return "";
  const planText = _str(props.event.payload ?? {}, "plan");
  if (!planText.trim()) return "";
  return renderSafeMarkdown(planText);
});

// Markdown for thinking events only. Other kinds are mechanical summaries
// where markdown chars in tool args (e.g. a `*` in a filter expression)
// shouldn't be silently transformed.
const thinkingHtml = computed<string>(() => {
  if (!isThinking.value) return "";
  const text = _str(props.event.payload ?? {}, "text");
  return renderSafeMarkdown(text);
});

// An event with nothing to say draws no bar at all.
const shows = computed<boolean>(
  () =>
    isToolStep.value ||
    isPlanStage.value ||
    isThinking.value ||
    !!closingWordsHtml.value ||
    !!summary.value.trim(),
);
</script>

<template>
  <div
    v-if="!isHidden && shows"
    :class="[
      `ai-agent-event ai-agent-event--${event.kind}`,
      {
        'ai-agent-event--partial': stopped,
        'ai-agent-event--words': speaks,
        'ai-agent-event--look': looksOnly,
      },
    ]"
  >
    <!-- Rationale-primary tool_step rendering. -->
    <template v-if="isToolStep">
      <div class="ai-agent-event__rationale">{{ toolStepHeadline }}</div>
      <details
        v-if="toolStepCaption || toolStepArgsJson || showRejectionDetail"
        class="ai-agent-event__details"
        :open="detailsOpen"
      >
        <summary class="ai-agent-event__details-summary">
          <span class="ai-agent-event__caption">{{ toolStepCaption || "Show details" }}</span>
        </summary>
        <pre v-if="toolStepArgsJson" class="ai-agent-event__args">{{ toolStepArgsJson }}</pre>
        <p v-if="showRejectionDetail" class="ai-agent-event__refusal">
          {{ toolStepRejectionDetail }}
        </p>
      </details>
    </template>
    <!-- Plan stage: render the structured markdown plan + the
         one-line rationale prominently so the user sees the agent's
         intent before any nodes get staged. eslint-disable: v-html
         is sanitised. -->
    <template v-else-if="isPlanStage">
      <div class="ai-agent-event__plan-header">
        <span class="ai-agent-event__plan-label">Plan</span>
        <span v-if="planRationale" class="ai-agent-event__plan-rationale">
          {{ planRationale }}
        </span>
      </div>
      <!-- eslint-disable-next-line vue/no-v-html -->
      <div
        v-if="planHtml"
        class="ai-agent-event__plan-body ai-agent-event__markdown"
        v-html="planHtml"
      />
      <span v-else class="ai-agent-event__summary">{{ summary }}</span>
    </template>
    <!-- Thinking events → rendered markdown. eslint-disable: v-html is sanitised. -->
    <!-- eslint-disable-next-line vue/no-v-html -->
    <div
      v-else-if="isThinking && thinkingHtml"
      class="ai-agent-event__markdown"
      v-html="thinkingHtml"
    />
    <template v-else-if="stopped || closingWordsHtml">
      <i v-if="stopped" class="fa-solid fa-triangle-exclamation" aria-hidden="true"></i>
      <span v-if="summary" class="ai-agent-event__summary">{{ summary }}</span>
      <p v-if="stopped && stopReason" class="ai-agent-event__reason">{{ stopReason }}</p>
      <span v-if="wordsLabel" class="ai-agent-event__words-label">{{ wordsLabel }}</span>
      <!-- eslint-disable-next-line vue/no-v-html -->
      <div v-if="closingWordsHtml" class="ai-agent-event__markdown" v-html="closingWordsHtml" />
    </template>
    <span v-else class="ai-agent-event__summary">{{ summary }}</span>
  </div>
</template>

<style scoped>
.ai-agent-event {
  font-size: 12px;
  color: var(--color-text-muted, #6a737d);
  padding: 4px 12px;
  border-left: 2px solid var(--color-border-primary, #d0d7de);
  margin: 2px 0;
  background-color: rgba(175, 184, 193, 0.08);
}

.ai-agent-event--thinking {
  /* Promote thinking events visually — they carry the LLM's actual prose,
     not just step metadata. Match assistant chat bubble styling. */
  font-size: 12px;
  color: var(--color-text-primary, #24292e);
  background-color: var(--color-background-secondary, #f8f9fa);
  border-left-color: var(--color-accent-purple, #667eea);
  padding: 8px 12px;
}

.ai-agent-event--tool_call_proposed,
.ai-agent-event--tool_call_staged,
.ai-agent-event--tool_call_warned,
.ai-agent-event--tool_call_applied {
  /* Rationale rendering needs more breathing room than mechanical
     summaries. */
  padding: 8px 12px;
  font-size: 12px;
  color: var(--color-text-primary, #24292e);
  background-color: var(--color-background-secondary, #f8f9fa);
}

.ai-agent-event--tool_call_staged {
  border-left-color: var(--color-success, #2ea043);
}

.ai-agent-event--tool_call_warned {
  border-left-color: var(--color-warning, #d4a72c);
}

/* after the staged rules so a read-only look never shows the staged colours */
.ai-agent-event--look {
  color: var(--color-text-muted, #6a737d);
  border-left-color: var(--color-border-primary, #d0d7de);
}

/* agent_live applies show with the same accent colour as the
   live-mode surface chip so the canvas-mutation visual language is
   consistent. */
.ai-agent-event--tool_call_applied {
  border-left-color: var(--color-accent, #7c3aed);
}

.ai-agent-event--drift_detected,
.ai-agent-event--paused {
  color: var(--color-danger, #c53030);
  background-color: var(--color-danger-light, #ffe5e5);
  border-left-color: var(--color-danger, #c53030);
}

.ai-agent-event--complete {
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  background: transparent;
  border: 0;
  padding: var(--spacing-1) 0;
}

.ai-agent-event--partial {
  background: color-mix(in srgb, var(--color-warning-light) 55%, transparent);
  padding: var(--spacing-2) var(--spacing-3);
  border-radius: var(--border-radius-lg);
}

.ai-agent-event--partial .fa-triangle-exclamation {
  color: var(--color-warning-dark);
  margin-right: var(--spacing-2);
}

.ai-agent-event--partial .ai-agent-event__summary {
  font-weight: var(--font-weight-semibold, 600);
}

.ai-agent-event__reason {
  margin: var(--spacing-1) 0 0;
  color: var(--color-text-secondary);
}

/* stage_advanced events render as faint trail markers between the
   more salient tool_call_* events. Smaller font, lighter color, no
   secondary background so they read as "the agent is moving through
   its pipeline" without competing with the staged-node summaries. */
.ai-agent-event--stage_advanced {
  font-size: 11px;
  color: var(--color-text-muted, #6a737d);
  background-color: transparent;
  border-left-color: var(--color-border-primary, #d0d7de);
  padding: 2px 12px;
  font-style: italic;
}

/* Plan stage_advanced event renders prominently (not as a muted
   trail line). The plan is the agent's intent statement and is the
   load-bearing thing the user reads before any nodes get staged.
   Override the muted base style with a thinking-style bubble. */
.ai-agent-event--stage_advanced:has(.ai-agent-event__plan-header) {
  font-size: 12px;
  font-style: normal;
  color: var(--color-text-primary, #24292e);
  background-color: var(--color-background-secondary, #f8f9fa);
  border-left: 2px solid var(--color-accent-purple, #667eea);
  padding: 8px 12px;
}

/* The model's own words for the person read like a thinking event's prose. */
.ai-agent-event--words {
  font-size: 12px;
  font-style: normal;
  color: var(--color-text-primary, #24292e);
  background-color: var(--color-background-secondary, #f8f9fa);
  border-left-color: var(--color-accent-purple, #667eea);
  padding: 8px 12px;
}

.ai-agent-event__plan-header {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 6px;
  flex-wrap: wrap;
}

/* Modern pill: rounded-full with a subtle purple gradient — the same
   signature gradient used on the AI avatar and Send button. */
.ai-agent-event__plan-label {
  display: inline-flex;
  align-items: center;
  padding: 2px 8px;
  border-radius: 9999px;
  background: linear-gradient(
    135deg,
    var(--color-gradient-purple-start, #667eea) 0%,
    var(--color-gradient-purple-end, #764ba2) 100%
  );
  color: #ffffff;
  font-size: 9px;
  font-weight: 700;
  text-transform: uppercase;
  letter-spacing: 0.6px;
  line-height: 1.4;
}

.ai-agent-event__plan-rationale {
  font-size: 11px;
  color: var(--color-text-tertiary, #6a737d);
  font-style: italic;
  line-height: 1.4;
}

.ai-agent-event__plan-body {
  font-size: 12px;
  color: var(--color-text-primary, #24292e);
}

.ai-agent-event--tool_call_rejected {
  padding: 8px 12px;
  font-size: 12px;
  color: var(--color-warning, #b08800);
  border-left-color: var(--color-warning, #b08800);
}

.ai-agent-event__summary {
  white-space: pre-wrap;
  word-break: break-word;
}

.ai-agent-event__words-label {
  display: block;
  margin-top: 4px;
  color: var(--color-text-muted, #6a737d);
}

/* Rationale-primary tool_step rendering. */

.ai-agent-event__rationale {
  font-weight: 500;
  line-height: 1.4;
  white-space: pre-wrap;
  word-break: break-word;
}

.ai-agent-event__details {
  margin-top: 4px;
  font-size: 11px;
  color: var(--color-text-muted, #6a737d);
}

.ai-agent-event__details-summary {
  cursor: pointer;
  list-style: none;
  user-select: none;
}

.ai-agent-event__details-summary::-webkit-details-marker {
  display: none;
}

.ai-agent-event__details-summary::before {
  content: "▸ ";
  color: var(--color-text-muted, #6a737d);
  display: inline-block;
  width: 14px;
}

.ai-agent-event__details[open] > .ai-agent-event__details-summary::before {
  content: "▾ ";
}

.ai-agent-event__caption {
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11px;
  word-break: break-all;
}

.ai-agent-event__args {
  margin: 6px 0 0;
  padding: 6px 8px;
  border-radius: 4px;
  background-color: var(--color-background-tertiary, #f1f3f5);
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11px;
  line-height: 1.4;
  white-space: pre-wrap;
  word-break: break-word;
  overflow-x: auto;
  max-height: 240px;
}

.ai-agent-event__refusal {
  margin: 6px 0 0;
  font-style: italic;
  color: var(--color-warning, #b08800);
}

/* ------------------------------------------------------------------ */
/* Markdown styling for thinking events. Mirrors AiMessage.vue's       */
/* `.ai-message__markdown` rules so thinking text renders consistently */
/* with regular assistant content.                                     */
/* ------------------------------------------------------------------ */

.ai-agent-event__markdown {
  white-space: normal;
  font-size: 12px;
  line-height: 1.5;
}

.ai-agent-event__markdown :deep(p) {
  margin: 0 0 8px;
}
.ai-agent-event__markdown :deep(p:last-child) {
  margin-bottom: 0;
}

/* Section headings inside agent plans (Current state / Proposed
   changes / Edge cases) — small uppercase labels with a subtle bottom
   rule, replacing the heavy bold serif look. h1/h2 retain larger
   sizes for the rare case the LLM emits a top-level heading. */
.ai-agent-event__markdown :deep(h1),
.ai-agent-event__markdown :deep(h2),
.ai-agent-event__markdown :deep(h3),
.ai-agent-event__markdown :deep(h4),
.ai-agent-event__markdown :deep(h5),
.ai-agent-event__markdown :deep(h6) {
  font-weight: 600;
  line-height: 1.25;
}
.ai-agent-event__markdown :deep(h1) {
  font-size: 15px;
  margin: 12px 0 6px;
}
.ai-agent-event__markdown :deep(h2) {
  font-size: 14px;
  margin: 12px 0 6px;
}
.ai-agent-event__markdown :deep(h3),
.ai-agent-event__markdown :deep(h4),
.ai-agent-event__markdown :deep(h5),
.ai-agent-event__markdown :deep(h6) {
  font-size: 11px;
  text-transform: uppercase;
  letter-spacing: 0.5px;
  color: var(--color-text-secondary, #4a5568);
  margin: 14px 0 6px;
  padding-bottom: 4px;
  border-bottom: 1px solid var(--color-border-primary, #e2e8f0);
}
.ai-agent-event__markdown :deep(h3:first-child),
.ai-agent-event__markdown :deep(h4:first-child) {
  margin-top: 4px;
}

.ai-agent-event__markdown :deep(ul),
.ai-agent-event__markdown :deep(ol) {
  margin: 4px 0 8px;
  padding-left: 20px;
}
.ai-agent-event__markdown :deep(li) {
  margin: 4px 0;
}
.ai-agent-event__markdown :deep(li > p) {
  margin: 0 0 2px;
}

.ai-agent-event__markdown :deep(code) {
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11px;
  padding: 1px 5px;
  border-radius: 4px;
  background-color: var(--color-background-tertiary, #f1f3f5);
  color: var(--color-text-primary, #24292e);
}

.ai-agent-event__markdown :deep(pre) {
  margin: 8px 0;
  padding: 8px 10px;
  border-radius: 6px;
  background-color: var(--color-background-tertiary, #f0f1f3);
  overflow-x: auto;
}
.ai-agent-event__markdown :deep(pre code) {
  padding: 0;
  background: transparent;
  font-size: 12px;
  line-height: 1.45;
  white-space: pre;
}

.ai-agent-event__markdown :deep(strong) {
  font-weight: 600;
}
.ai-agent-event__markdown :deep(em) {
  font-style: italic;
}

.ai-agent-event__markdown :deep(a) {
  color: var(--color-accent-dark);
  text-decoration: underline;
}

.ai-agent-event__markdown :deep(blockquote) {
  margin: 8px 0;
  padding: 4px 12px;
  border-left: 3px solid var(--color-border-primary, #d0d7de);
  color: var(--color-text-muted, #6a737d);
}

.ai-agent-event__markdown :deep(table) {
  border-collapse: collapse;
  margin: 8px 0;
  font-size: 12px;
}
.ai-agent-event__markdown :deep(th),
.ai-agent-event__markdown :deep(td) {
  border: 1px solid var(--color-border-primary, #d0d7de);
  padding: 4px 8px;
  text-align: left;
}
.ai-agent-event__markdown :deep(th) {
  background-color: var(--color-background-tertiary, rgba(175, 184, 193, 0.15));
  font-weight: 600;
}
</style>
