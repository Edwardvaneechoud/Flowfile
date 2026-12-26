// Browser-side session persistence for the planner agent store.
//
// Mirrors the chat persistence pattern (`ai-store-persistence.ts`)
// — the regular chat drawer already persists across refresh; the
// agent's events / drift detail / session id need the same
// treatment so a page reload mid-run doesn't wipe everything.
// Same shape: pure helpers, no Vue/Pinia deps, `sessionStorage` for
// per-tab semantics, MAX cap to keep the JSON payload bounded.
//
// Hydration normalises an in-flight `status === "running"` to
// `"idle"` because the SSE stream is gone post-refresh and there is
// no re-attach route (the resume route is for drift-pause only).
// Same rule for `paused_drift` — the user can still see the drift
// detail and pick up from there using the existing resume buttons
// (``currentSessionId`` is captured from the wire so the buttons
// fire correctly).

import { scopedKey } from "../../config/basePath";
import type { AgentDriftDetail } from "../api/ai.api";
import type { AgentCompleteResult } from "../services/aiStreamClient";
import { isAssistantParked } from "../features/assistant/assistantParking";
import type { AgentEvent, AgentOpKind, AgentStage, AgentStoreStatus } from "./ai-agent-store";
import {
  DEFAULT_CONVERSATION_ID,
  type StateParseOptions,
  type StateVariant,
  type StorageOwner,
} from "./ai-store-persistence";
import { isGraphDiff, type GraphDiffPayload } from "../features/ai/aiDiffTypes";
import { isPlainObject, isPositiveInteger } from "./stateGuards";

/** Versioned prefix for the conversation's agent events in sessionStorage. */
export const AGENT_PERSISTENCE_KEY = scopedKey("flowfile.ai.agent.v2");

/** Conversation-scoped storage key for the AI agent store, mirroring `chatPersistenceKey`. */
export const agentPersistenceKey = (
  conversationId: string = DEFAULT_CONVERSATION_ID,
  owner?: string,
): string =>
  owner === undefined
    ? `${AGENT_PERSISTENCE_KEY}.${conversationId}`
    : `${AGENT_PERSISTENCE_KEY}.user.${encodeURIComponent(owner)}.${conversationId}`;

export const MAX_PERSISTED_AGENT_EVENTS = 200;

export interface PersistedAgentState {
  events: AgentEvent[];
  currentSessionId: string | null;
  status: AgentStoreStatus;
  driftDetail: AgentDriftDetail | null;
  lastResult: AgentCompleteResult | null;
  error: string | null;
  /** The flow the current / most recent agent run worked on. */
  runFlowId?: number | null;
  /** Every flow's proposal waiting for review, in `stored` only: another window gets them with the
   * diff store's state. Absent from a state kept before they were. */
  waitingDiffs?: GraphDiffPayload[];
}

const EMPTY_STATE: PersistedAgentState = {
  events: [],
  currentSessionId: null,
  status: "idle",
  driftDetail: null,
  lastResult: null,
  error: null,
  runFlowId: null,
};

interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

const resolveStorage = (storage?: StorageLike | null): StorageLike | null => {
  if (storage) return storage;
  if (typeof window === "undefined") return null;
  try {
    return window.sessionStorage;
  } catch {
    return null;
  }
};

const VALID_STATUSES: ReadonlySet<AgentStoreStatus> = new Set([
  "idle",
  "running",
  "paused_drift",
  "paused_user_action",
  "awaiting_user_input",
  "completed",
  "aborted",
  "failed",
]);

const VALID_EVENT_KINDS: ReadonlySet<AgentEvent["kind"]> = new Set([
  "started",
  "thinking",
  "tool_call_proposed",
  "tool_call_staged",
  "tool_call_warned",
  "tool_call_rejected",
  "tool_call_applied",
  "drift_detected",
  "paused",
  "retry",
  "abort",
  "complete",
  "awaiting_user_input",
  // ``stage_advanced`` is the kind used for the plan bubble
  // (op_kind_meta="plan") AND every classify→pick→fill transition.
  // Must be in the persistence allow-list so the chat-trail
  // continuity survives page reloads — without it only
  // tool_call_* events would persist and the entire plan + stage
  // trail would be dropped.
  "stage_advanced",
  "info",
]);

const isAgentEventKind = (value: unknown): value is AgentEvent["kind"] =>
  typeof value === "string" && VALID_EVENT_KINDS.has(value as AgentEvent["kind"]);

const sanitizeEvent = (raw: unknown): AgentEvent | null => {
  if (typeof raw !== "object" || raw === null) return null;
  const obj = raw as Record<string, unknown>;
  if (!isAgentEventKind(obj.kind)) return null;
  if (typeof obj.payload !== "object" || obj.payload === null) return null;
  if (typeof obj.at !== "number") return null;
  return {
    kind: obj.kind,
    payload: obj.payload as Record<string, unknown>,
    at: obj.at,
  };
};

const sanitizeDriftDetail = (raw: unknown): AgentDriftDetail | null => {
  if (typeof raw !== "object" || raw === null) return null;
  const obj = raw as Record<string, unknown>;
  const missing = Array.isArray(obj.missingNodeIds)
    ? obj.missingNodeIds.filter((n) => typeof n === "number")
    : [];
  const externalAdded = Array.isArray(obj.externalAddedNodeIds)
    ? obj.externalAddedNodeIds.filter((n) => typeof n === "number")
    : [];
  const nodeTypes: Record<number, string> = {};
  if (obj.nodeTypes && typeof obj.nodeTypes === "object") {
    for (const [k, v] of Object.entries(obj.nodeTypes as Record<string, unknown>)) {
      const id = Number(k);
      if (Number.isFinite(id) && typeof v === "string") nodeTypes[id] = v;
    }
  }
  return { missingNodeIds: missing, externalAddedNodeIds: externalAdded, nodeTypes };
};

const sanitizeLastResult = (raw: unknown): AgentCompleteResult | null => {
  if (typeof raw !== "object" || raw === null) return null;
  const obj = raw as Record<string, unknown>;
  if (typeof obj.session_id !== "string") return null;
  return {
    session_id: obj.session_id,
    diff_id: typeof obj.diff_id === "string" ? obj.diff_id : null,
    op_count: typeof obj.op_count === "number" ? obj.op_count : 0,
    rationale: typeof obj.rationale === "string" ? obj.rationale : null,
    diff_payload:
      obj.diff_payload && typeof obj.diff_payload === "object"
        ? (obj.diff_payload as Record<string, unknown>)
        : null,
  };
};

const normaliseStatus = (raw: unknown): AgentStoreStatus => {
  if (typeof raw !== "string") return "idle";
  if (!VALID_STATUSES.has(raw as AgentStoreStatus)) return "idle";
  // The SSE stream is dead post-refresh; there's no re-attach route.
  // A session that was "running" has effectively been orphaned —
  // collapse to "idle" so the UI shows a fresh slate.
  // `paused_drift` survives because the resume route lets the user
  // pick back up.
  if (raw === "running") return "idle";
  return raw as AgentStoreStatus;
};

/** Kept only by a running session: the staged state machine, follow-up surface, layout prompt. */
export interface AgentLiveState {
  stage: AgentStage;
  pickedOpKind: AgentOpKind | null;
  pickedNodeType: string | null;
  currentSurface: "agent" | "agent_complex" | "agent_staged" | "agent_live" | null;
  liveAppliedCount: number;
  liveLayoutPromptVisible: boolean;
}

/** The agent as `serializeAgentState` writes it: its storage format, plus the live state in `live`. */
export type AgentState = PersistedAgentState & Partial<AgentLiveState>;

const STAGES: ReadonlySet<unknown> = new Set<AgentStage>([
  "classify",
  "pick_type",
  "pick_upstream",
  "fill_settings",
  "single_stage_op",
]);
const OP_KINDS: ReadonlySet<unknown> = new Set<AgentOpKind>([
  "add",
  "modify",
  "delete",
  "connect",
  "disconnect",
  "other",
]);
const SURFACES: ReadonlySet<unknown> = new Set([
  "agent",
  "agent_complex",
  "agent_staged",
  "agent_live",
]);

/** The live state of an agent payload, or null when any part of it is malformed. */
const readAgentLive = (raw: Record<string, unknown>): AgentLiveState | null => {
  const { stage, pickedOpKind, pickedNodeType, currentSurface, liveAppliedCount } = raw;
  if (!STAGES.has(stage)) return null;
  if (pickedOpKind !== null && !OP_KINDS.has(pickedOpKind)) return null;
  if (pickedNodeType !== null && typeof pickedNodeType !== "string") return null;
  if (currentSurface !== null && !SURFACES.has(currentSurface)) return null;
  if (typeof liveAppliedCount !== "number" || !Number.isInteger(liveAppliedCount)) return null;
  if (typeof raw.liveLayoutPromptVisible !== "boolean") return null;
  return {
    stage: stage as AgentStage,
    pickedOpKind: pickedOpKind as AgentOpKind | null,
    pickedNodeType,
    currentSurface: currentSurface as AgentLiveState["currentSurface"],
    liveAppliedCount,
    liveLayoutPromptVisible: raw.liveLayoutPromptVisible,
  };
};

/** Agent state for sessionStorage (`stored`) or another window (`live`, adds `AgentLiveState`). */
export const serializeAgentState = (
  state: AgentState,
  variant: StateVariant = "stored",
): AgentState => {
  const stored: PersistedAgentState = {
    events: state.events.slice(-MAX_PERSISTED_AGENT_EVENTS),
    currentSessionId: state.currentSessionId,
    status: state.status,
    driftDetail: state.driftDetail,
    lastResult: state.lastResult,
    error: state.error,
    runFlowId: state.runFlowId ?? null,
  };
  if (variant === "stored") return { ...stored, waitingDiffs: state.waitingDiffs ?? [] };
  return {
    ...stored,
    stage: state.stage ?? "classify",
    pickedOpKind: state.pickedOpKind ?? null,
    pickedNodeType: state.pickedNodeType ?? null,
    currentSurface: state.currentSurface ?? null,
    liveAppliedCount: state.liveAppliedCount ?? 0,
    liveLayoutPromptVisible: state.liveLayoutPromptVisible ?? false,
  };
};

/** Reads `serializeAgentState` output of the same `variant`: lenient drops bad parts, `strict`
 * refuses all (null). A `running` status comes back `idle`, since its stream does not travel. */
export const parseAgentState = (
  raw: unknown,
  { variant = "stored", strict = false }: StateParseOptions = {},
): AgentState | null => {
  if (!isPlainObject(raw)) return strict ? null : { ...EMPTY_STATE, events: [] };
  const rawEvents = Array.isArray(raw.events) ? raw.events : [];
  const events = rawEvents.map(sanitizeEvent).filter((e): e is AgentEvent => e !== null);
  const state: PersistedAgentState = {
    events,
    currentSessionId: typeof raw.currentSessionId === "string" ? raw.currentSessionId : null,
    status: normaliseStatus(raw.status),
    driftDetail: sanitizeDriftDetail(raw.driftDetail),
    lastResult: sanitizeLastResult(raw.lastResult),
    error: typeof raw.error === "string" ? raw.error : null,
    runFlowId: isPositiveInteger(raw.runFlowId) ? raw.runFlowId : null,
  };
  if (strict) {
    const nullOr = (value: unknown, ok: boolean): boolean => value === null || ok;
    const valid =
      Array.isArray(raw.events) &&
      events.length === rawEvents.length &&
      VALID_STATUSES.has(raw.status as AgentStoreStatus) &&
      nullOr(raw.currentSessionId, typeof raw.currentSessionId === "string") &&
      nullOr(raw.driftDetail, isPlainObject(raw.driftDetail)) &&
      nullOr(raw.lastResult, state.lastResult !== null) &&
      nullOr(raw.error, typeof raw.error === "string") &&
      (raw.runFlowId === undefined || nullOr(raw.runFlowId, state.runFlowId !== null));
    if (!valid) return null;
  }
  if (variant === "stored") {
    if (Array.isArray(raw.waitingDiffs)) state.waitingDiffs = raw.waitingDiffs.filter(isGraphDiff);
    return state;
  }
  const extras = readAgentLive(raw);
  if (extras === null) return strict ? null : state;
  return { ...state, ...extras };
};

export const loadPersistedAgentState = (
  storage?: StorageLike | null,
  conversationId: string = DEFAULT_CONVERSATION_ID,
  owner?: StorageOwner,
): PersistedAgentState => {
  const store = resolveStorage(storage);
  if (!store || owner === null) return { ...EMPTY_STATE, events: [] };
  if (owner !== undefined) {
    try {
      store.removeItem(agentPersistenceKey(conversationId));
    } catch {
      // best effort
    }
  }

  const key = agentPersistenceKey(conversationId, owner);
  let raw: string | null;
  try {
    raw = store.getItem(key);
  } catch {
    return { ...EMPTY_STATE, events: [] };
  }
  if (raw === null) return { ...EMPTY_STATE, events: [] };

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    try {
      store.removeItem(key);
    } catch {
      // private mode / quota — best effort.
    }
    return { ...EMPTY_STATE, events: [] };
  }

  return parseAgentState(parsed) as PersistedAgentState;
};

export const persistAgentState = (
  state: PersistedAgentState,
  storage?: StorageLike | null,
  conversationId: string = DEFAULT_CONVERSATION_ID,
  owner?: StorageOwner,
): void => {
  const store = resolveStorage(storage);
  if (!store || owner === null || isAssistantParked()) return;

  let payload: string;
  try {
    payload = JSON.stringify(serializeAgentState(state));
  } catch {
    return;
  }

  try {
    store.setItem(agentPersistenceKey(conversationId, owner), payload);
  } catch {
    // QuotaExceededError or storage disabled — fail silent.
  }
};

export const clearPersistedAgentState = (
  storage?: StorageLike | null,
  conversationId: string = DEFAULT_CONVERSATION_ID,
  owner?: StorageOwner,
): void => {
  const store = resolveStorage(storage);
  if (!store || owner === null || isAssistantParked()) return;
  try {
    store.removeItem(agentPersistenceKey(conversationId, owner));
  } catch {
    // ignore
  }
};
