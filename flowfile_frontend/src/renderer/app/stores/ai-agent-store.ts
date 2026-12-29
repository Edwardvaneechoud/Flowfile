// Planner agent store: idle → running → paused_drift | completed | aborted | failed, and a
// paused_drift resumes or aborts. Each action's AbortController supersedes any in-flight one.

import { defineStore } from "pinia";
import { ref, watch } from "vue";

import {
  abortAgentSession,
  discardAgentSession,
  getAgentSession,
  type AgentDriftDetail,
  type AgentSessionState,
} from "../api/ai.api";
import {
  resumeAgentSessionStream,
  streamAgentFollowup,
  streamAgentSession,
  type AgentChatTurn,
  type AgentCompleteResult,
  type AgentFollowupRequest,
  type AgentStartRequest,
} from "../services/aiStreamClient";
import type { GraphDiffPayload } from "../features/ai/aiDiffTypes";
import { AI_OFF_TEXT, aiFailure, isAiOff } from "../features/ai/frame/aiError";
import { buildAgentHandlers } from "./ai-agent-handlers";
import {
  clearPersistedAgentState,
  loadPersistedAgentState,
  parseAgentState,
  persistAgentState,
  serializeAgentState,
  type AgentState,
} from "./ai-agent-store-persistence";
import type { StateVariant } from "./ai-store-persistence";
import { useAiDiffStore } from "./ai-diff-store";
import { useAiSettingsStore } from "./ai-settings-store";
import { aiStorageOwner } from "./aiStorageOwner";
import { onSessionEnd } from "./sessionScoped";
import { assistantHost } from "../features/assistant/host";
import { onAssistantParking } from "../features/assistant/assistantParking";
import { toPlainJson } from "../utils/structuredClone";

// Mirror of the throttle in `ai-store.ts`. Streaming events arrive
// ~10/s during an active agent run; coalescing them into ~4 writes/sec
// keeps the sessionStorage cost negligible. User-driven actions
// (start, abort, clear) flush on the next tick so the next refresh
// sees them.
const AGENT_PERSIST_THROTTLE_MS = 250;

export type AgentStoreStatus =
  | "idle"
  | "running"
  | "paused_drift"
  | "paused_user_action"
  | "awaiting_user_input"
  | "completed"
  | "aborted"
  | "failed";

export interface AgentEvent {
  kind:
    | "started"
    | "thinking"
    | "tool_call_proposed"
    | "tool_call_staged"
    | "tool_call_warned"
    | "tool_call_rejected"
    | "tool_call_applied"
    | "drift_detected"
    | "paused"
    | "retry"
    | "abort"
    | "complete"
    | "awaiting_user_input"
    | "stage_advanced"
    | "info";
  payload: Record<string, unknown>;
  at: number;
}

/** Stage in the ``agent_staged`` state machine. Mirrors the server's
 * ``PlannerStage`` literal in ``flowfile_core.ai.sessions``. */
export type AgentStage =
  | "classify"
  | "pick_type"
  | "pick_upstream"
  | "fill_settings"
  | "single_stage_op";

/** Op kind chosen by stage 0 (``classify_intent``). Mirrors
 * ``PlannerOpKind`` server-side. */
export type AgentOpKind = "add" | "modify" | "delete" | "connect" | "disconnect" | "other";

export const useAiAgentStore = defineStore("ai-agent", () => {
  const currentSessionId = ref<string | null>(null);
  const status = ref<AgentStoreStatus>("idle");
  const events = ref<AgentEvent[]>([]);
  const error = ref<string | null>(null);
  const driftDetail = ref<AgentDriftDetail | null>(null);
  const lastResult = ref<AgentCompleteResult | null>(null);
  // A 503 here turns AI off for every surface (the one flag lives in the settings store).
  const aiSettings = useAiSettingsStore();

  /** A failed request's sentence on the panel; a cancelled one shows nothing, AI off sets the shared flag. */
  const _failed = (err: unknown, what: string, { setsStatus = true } = {}): void => {
    const failure = aiFailure(err);
    if (failure.kind === "abort") return;
    if (failure.kind === "off") aiSettings.aiDisabled = true;
    else console.error(`ai-agent-store: ${what}`, err);
    error.value = failure.text;
    if (setsStatus) status.value = "failed";
  };

  // Agent_staged state-machine fields. Updated by the
  // ``stage_advanced`` SSE handler so the agent panel can render a
  // per-stage badge ("Step 1/4: classifying intent" etc.). Stays at
  // ``"classify"`` / null for legacy ``agent`` / ``agent_complex``
  // surfaces that don't drive transitions; the UI conditional checks
  // ``currentSurface === "agent_staged"`` before showing the badge.
  const stage = ref<AgentStage>("classify");
  const pickedOpKind = ref<AgentOpKind | null>(null);
  const pickedNodeType = ref<string | null>(null);
  const currentSurface = ref<"agent" | "agent_complex" | "agent_staged" | "agent_live" | null>(
    null,
  );

  // agent_live post-run layout-reorganize prompt. Counts the nodes the
  // in-flight (or just-finished) agent_live session committed live to
  // the canvas. On the ``complete`` event, if this is non-zero AND the
  // surface was agent_live, the banner shows up at the top of the chat
  // trail with a [Reorganize] / [Dismiss] choice. Reset on each new
  // session start so a re-run doesn't carry stale state.
  const liveAppliedCount = ref<number>(0);
  const liveLayoutPromptVisible = ref<boolean>(false);

  let activeAbort: AbortController | null = null;

  // ----- Conversation persistence and run target -----
  // Agent runs belong to the one conversation across pages and flows.
  // Each run records the flow it worked on (`runFlowId`) so canvas
  // reloads / layout resets only touch that flow when it is on screen,
  // and switching flow tabs or pages never swaps or aborts a live run.
  const _scopedFlowId = (id: number | null | undefined): number | null =>
    id === null || id === undefined || id <= 0 ? null : id;
  const _flowIdFromEvents = (list: AgentEvent[]): number | null => {
    for (let i = list.length - 1; i >= 0; i -= 1) {
      const payload = list[i].payload;
      if (typeof payload.flow_id === "number" && payload.flow_id > 0) return payload.flow_id;
      const diff = payload.diff_payload as { flow_id?: unknown } | null | undefined;
      if (typeof diff?.flow_id === "number" && diff.flow_id > 0) return diff.flow_id;
    }
    return null;
  };
  const _flowIdFromResult = (res: AgentCompleteResult | null): number | null => {
    const diff = res?.diff_payload as { flow_id?: unknown } | null | undefined;
    return typeof diff?.flow_id === "number" && diff.flow_id > 0 ? diff.flow_id : null;
  };
  // The window showing the app reloads or lays out its canvas only when it shows the run's flow.
  const _onRunFlow = (type: "reloadFlow" | "resetLayout"): void => {
    const flowId = runFlowId.value;
    if (flowId !== null) void assistantHost().run({ type, flowId });
  };
  // The flow the current / most recent run worked on.
  const runFlowId = ref<number | null>(null);

  // ----- Hydrate from sessionStorage -----
  // Order matters: hydrate refs BEFORE wiring the watchers so the
  // initial assignment doesn't trigger a redundant write. The
  // persistence helper normalises `running` → `idle` on load (the SSE
  // stream is dead post-refresh; there's no re-attach route).
  // `paused_drift` survives so the user can still hit the resume
  // buttons via `currentSessionId`.
  // Whose events are kept: the device's on the desktop, else the signed-in user's.
  let storageOwner = aiStorageOwner();
  const _hydrate = (state: ReturnType<typeof loadPersistedAgentState>): void => {
    if (state.events.length > 0) events.value = state.events;
    if (state.currentSessionId) currentSessionId.value = state.currentSessionId;
    status.value = state.status;
    driftDetail.value = state.driftDetail;
    lastResult.value = state.lastResult;
    if (state.error) error.value = state.error;
    runFlowId.value =
      state.runFlowId ?? _flowIdFromEvents(state.events) ?? _flowIdFromResult(state.lastResult);
  };
  // The proposals waiting for review, one per flow, go back in the diff store, unless it holds one
  // already. A state kept before they were stored has only its last run's.
  const _restoreDiff = (state: AgentState): void => {
    const last = state.lastResult?.diff_payload as unknown as GraphDiffPayload | null | undefined;
    const waiting = state.waitingDiffs ?? (last ? [last] : []);
    if (waiting.length === 0) return;
    try {
      const diffStore = useAiDiffStore();
      if (diffStore.currentDiff === null)
        for (const diff of waiting) diffStore.setCurrentDiff(diff);
    } catch (err) {
      console.error("ai-agent-store: failed to rehydrate diff store", err);
    }
  };
  const _hydrated = loadPersistedAgentState(undefined, undefined, storageOwner);
  _hydrate(_hydrated);
  _restoreDiff(_hydrated);

  /** The state `persistAgentState` writes, with the live state beside it. */
  const _snapshot = (): AgentState => ({
    events: events.value,
    currentSessionId: currentSessionId.value,
    status: status.value,
    driftDetail: driftDetail.value,
    lastResult: lastResult.value,
    error: error.value,
    runFlowId: runFlowId.value,
    waitingDiffs: useAiDiffStore().waitingDiffs,
    stage: stage.value,
    pickedOpKind: pickedOpKind.value,
    pickedNodeType: pickedNodeType.value,
    currentSurface: currentSurface.value,
    liveAppliedCount: liveAppliedCount.value,
    liveLayoutPromptVisible: liveLayoutPromptVisible.value,
  });

  let saveTimer: ReturnType<typeof setTimeout> | null = null;
  const _save = (): void => {
    saveTimer = null;
    persistAgentState(_snapshot(), undefined, undefined, storageOwner);
  };
  const _dropSave = (): void => {
    if (saveTimer !== null) clearTimeout(saveTimer);
    saveTimer = null;
  };
  const queuePersist = (): void => {
    const isStreaming = status.value === "running";
    if (saveTimer !== null) {
      if (isStreaming) return;
      _dropSave();
    }
    saveTimer = setTimeout(_save, isStreaming ? AGENT_PERSIST_THROTTLE_MS : 0);
  };
  // A write queued before parking goes out first; one queued while parked never does.
  onAssistantParking((parking) => {
    if (saveTimer === null) return;
    _dropSave();
    if (parking) _save();
  });

  // `flush: "sync"` so each mutation is evaluated against the current
  // `status` value, not the post-flush value — same posture as the
  // `ai-store.ts` watchers.
  watch(events, queuePersist, { deep: true, flush: "sync" });
  watch(currentSessionId, queuePersist, { flush: "sync" });
  watch(status, queuePersist, { flush: "sync" });
  watch(driftDetail, queuePersist, { deep: true, flush: "sync" });
  watch(lastResult, queuePersist, { deep: true, flush: "sync" });
  watch(error, queuePersist, { flush: "sync" });
  watch(runFlowId, queuePersist, { flush: "sync" });
  watch(() => useAiDiffStore().waitingDiffs, queuePersist, { flush: "sync" });

  // Bulletproof end-of-run canvas refresh for agent_live. The
  // per-handler refreshes (onComplete / onAwaitingUserInput /
  // onToolCallRejected / onError / onAbort) cover the explicit
  // terminal events. But the SSE stream can also close silently
  // (network blip, server cut, or any path where
  // ``streamAgentSession`` resolves / rejects without firing a
  // terminal event handler) and the start() catch / finally block
  // would flip status without ever touching ``requestReload``.
  // Watching ``status`` directly catches every transition from
  // ``running`` to ANY terminal state — covers the silent path
  // uniformly. Every per-handler refresh becomes belt-and-suspenders.
  //
  // The same status-transition is the canonical "agent run just
  // finished" signal across the entire codebase. Use it to flip
  // ``aiStore.lastInteractionKind`` to ``"agent"`` so the next
  // ``_dispatchPromotedAgent`` call correctly triggers the plan stage
  // (no fresh chat reasoning since the agent ran). Avoids a circular
  // ai-store ↔ ai-agent-store dependency by deferring the import until
  // the watcher fires.
  watch(status, (newStatus, oldStatus) => {
    if (oldStatus !== "running") return;
    if (newStatus === "running") return;
    if (currentSurface.value === "agent_live") _onRunFlow("reloadFlow");
    // Use a deferred import so the ai-store doesn't get pulled into
    // ai-agent-store's module graph (Pinia stores can resolve each
    // other lazily but TS module-cycle detection chokes on the static
    // form). ``lastInteractionKind`` is exposed as a writable ref on
    // the ai-store for exactly this cross-store flip.
    import("./ai-store")
      .then(({ useAiStore }) => {
        try {
          useAiStore().lastInteractionKind = "agent";
        } catch {
          /* store unavailable in test contexts */
        }
      })
      .catch(() => {
        /* dynamic-import resolution failed; non-fatal */
      });
  });

  const _newController = (): AbortController => {
    if (activeAbort) {
      try {
        activeAbort.abort();
      } catch {
        /* prior controller already done */
      }
    }
    activeAbort = new AbortController();
    return activeAbort;
  };

  // The provider and model the current run was started with, stamped on the event that ends it.
  let runPick: { provider: string | null; model: string | null } | null = null;
  // Whether the current run's prompt carried chat turns holding data values, stamped on its ending.
  let runHeldValues = false;

  const _appendEvent = (kind: AgentEvent["kind"], payload: Record<string, unknown>): void => {
    const ends = kind === "complete" || kind === "awaiting_user_input";
    const flowId = runFlowId.value;
    let stamped = payload;
    if ((kind === "started" || ends) && flowId !== null && stamped.flow_id === undefined) {
      stamped = { ...stamped, flow_id: flowId };
    }
    if (ends && runPick) {
      stamped = { ...stamped, answered_by: runPick };
    }
    if (ends && runHeldValues) {
      stamped = { ...stamped, from_values: true };
    }
    const at = Date.now();
    events.value = [...events.value, { kind, payload: stamped, at }];
    if (ends) _keepEnding(at, stamped);
  };

  // The run's ending goes into the conversation too, which outlives this tab's events.
  const _keepEnding = (at: number, payload: Record<string, unknown>): void => {
    const payloadDiff = payload.diff_payload as { flow_id?: unknown } | null | undefined;
    const flowId =
      runFlowId.value ??
      (typeof payload.flow_id === "number" && payload.flow_id > 0 ? payload.flow_id : null) ??
      (typeof payloadDiff?.flow_id === "number" && payloadDiff.flow_id > 0
        ? payloadDiff.flow_id
        : null);
    if (flowId === null) return;
    import("./ai-store")
      .then(({ useAiStore }) => useAiStore().keepAgentEnding(flowId, at, payload))
      .catch(() => {
        /* store unavailable in test contexts */
      });
  };

  // Event-handler factory lives in ai-agent-handlers.ts so the SSE→state
  // translation stays in one inspectable seam. We pass the deps inline
  // here so the factory has no knowledge of pinia / cross-store imports —
  // it just sees plain refs + callbacks.
  const _buildHandlers = () =>
    buildAgentHandlers({
      currentSessionId,
      currentSurface,
      status,
      driftDetail,
      lastResult,
      stage,
      pickedOpKind,
      pickedNodeType,
      liveAppliedCount,
      liveLayoutPromptVisible,
      error,
      events,
      appendEvent: _appendEvent,
      refreshFlow: () => _onRunFlow("reloadFlow"),
      openAiDrawer: () => {
        void assistantHost()
          .run({ type: "revealAssistant" })
          .catch(() => undefined);
      },
      setCurrentDiff: (payload) => useAiDiffStore().setCurrentDiff(payload as unknown as never),
    });

  const start = async (
    body: AgentStartRequest,
    opts: { heldValues?: boolean } = {},
  ): Promise<void> => {
    const controller = _newController();
    runPick = { provider: body.provider, model: body.model ?? null };
    runHeldValues = opts.heldValues === true;
    runFlowId.value = _scopedFlowId(body.flow_id);
    currentSessionId.value = body.session_id ?? null;
    // Keep prior runs' events visible — the chat trail accumulates across
    // agent invocations so the user can scroll up to the previous run.
    // ``currentSessionId`` / ``status`` / ``driftDetail`` / ``lastResult``
    // are per-run state and DO reset, but ``events`` is the visible
    // history. Insert a small "info" boundary so the user can see where
    // a new run started.
    if (events.value.length > 0) {
      events.value = [
        ...events.value,
        {
          kind: "info",
          payload: { message: "── new agent run ──" },
          at: Date.now(),
        },
      ];
    }
    status.value = "running";
    error.value = null;
    driftDetail.value = null;
    lastResult.value = null;
    // Fresh run, fresh state machine. The first stage_advanced event
    // from the server will overwrite these as the agent classifies
    // intent / picks node type / etc.
    stage.value = "classify";
    pickedOpKind.value = null;
    pickedNodeType.value = null;
    // Fresh run wipes the layout-prompt state so a stale banner from
    // a prior session can't linger.
    liveAppliedCount.value = 0;
    liveLayoutPromptVisible.value = false;
    // Capture the surface the run was started on so the badge UI can
    // gate on agent_staged-only without a separate prop. ``surface``
    // is required on AgentStartRequest; defensive ``?? null`` keeps
    // TypeScript happy.
    currentSurface.value = (body.surface as typeof currentSurface.value) ?? null;

    const handlers = _buildHandlers();
    try {
      await streamAgentSession(body, handlers, controller.signal);
    } catch (err) {
      _failed(err, "streamAgentSession failed");
    } finally {
      if (activeAbort === controller) activeAbort = null;
    }
  };

  // A session's own messages still hold what its runs before were given, also after a reload.
  const _keepHeldValues = (heldValues = false): void => {
    const ending = [...events.value]
      .reverse()
      .find((e) => e.kind === "complete" || e.kind === "awaiting_user_input");
    runHeldValues = runHeldValues || heldValues || ending?.payload.from_values === true;
  };

  const resumeContinue = async (sessionId: string): Promise<void> => {
    _keepHeldValues();
    const controller = _newController();
    currentSessionId.value = sessionId;
    status.value = "running";
    error.value = null;
    driftDetail.value = null;

    const handlers = _buildHandlers();
    try {
      await resumeAgentSessionStream(
        sessionId,
        handlers,
        controller.signal,
        undefined,
        aiSettings.sendsData,
      );
    } catch (err) {
      _failed(err, "resumeContinue failed");
    } finally {
      if (activeAbort === controller) activeAbort = null;
    }
  };

  const _resumeViaFollowup = async (
    sessionId: string,
    body: AgentFollowupRequest,
    heldValues = false,
  ): Promise<void> => {
    _keepHeldValues(heldValues);
    // Shared scaffolding for ``resumeAfterReject`` +
    // ``resumeAfterMessage``. Reuses ``_buildHandlers`` so the resumed
    // run renders into the same ``events`` array — no
    // ``── new agent run ──`` boundary, the chat trail continues
    // unbroken.
    const controller = _newController();
    currentSessionId.value = sessionId;
    status.value = "running";
    error.value = null;
    driftDetail.value = null;
    // ``lastResult`` carries the previous run's diff_payload — clear so
    // the diff store hand-off in onComplete doesn't see a stale entry.
    lastResult.value = null;

    const handlers = _buildHandlers();
    try {
      await streamAgentFollowup(
        sessionId,
        { ...body, send_values: aiSettings.sendsData },
        handlers,
        controller.signal,
      );
    } catch (err) {
      _failed(err, "streamAgentFollowup failed");
    } finally {
      if (activeAbort === controller) activeAbort = null;
    }
  };

  const resumeAfterReject = async (
    sessionId: string,
    note: string | null,
    rejectedDiffId: string | null = null,
    chat: { history?: AgentChatTurn[]; heldValues?: boolean } = {},
  ): Promise<void> => {
    // Called from ``ai-diff-store.reject(note?)`` after the backend
    // reject succeeded. Re-enters the same session with a synthetic
    // rejection feedback turn so the planner can course-correct.
    await _resumeViaFollowup(
      sessionId,
      {
        action: "rejected_diff",
        message: note,
        rejected_diff_id: rejectedDiffId,
        ...(chat.history?.length ? { history: chat.history } : {}),
      },
      chat.heldValues,
    );
  };

  // Follow-ups keep the original execution policy, even after a settings change.
  const sessionForFollowup = (
    flowId: number,
    surface: AgentSessionState["surface"],
  ): string | null =>
    runFlowId.value === flowId &&
    currentSurface.value === surface &&
    (status.value === "completed" || status.value === "awaiting_user_input")
      ? currentSessionId.value
      : null;

  const resumeAfterMessage = async (
    sessionId: string,
    message: string,
    context: Pick<
      AgentFollowupRequest,
      "selected_node_ids" | "table_ids" | "history" | "asked"
    > = {},
    opts: { heldValues?: boolean } = {},
  ): Promise<void> => {
    // Called from ``AiAssistant.handleSend`` when the active session
    // is ``completed`` or ``awaiting_user_input``. Routes the user's
    // typed message through the followup endpoint instead of
    // allocating a fresh session via ``start()``.
    await _resumeViaFollowup(
      sessionId,
      { action: "user_message", message, ...context },
      opts.heldValues,
    );
  };

  const resumeDiscard = async (sessionId: string): Promise<void> => {
    const controller = _newController();
    try {
      await discardAgentSession(sessionId, controller.signal);
      status.value = "aborted";
      currentSessionId.value = null;
      driftDetail.value = null;
    } catch (err) {
      _failed(err, "resumeDiscard failed", { setsStatus: false });
    } finally {
      if (activeAbort === controller) activeAbort = null;
    }
  };

  const abort = async (): Promise<void> => {
    const sid = currentSessionId.value;
    // The stream ends here, so core's own abort event never arrives.
    if (status.value === "running" || status.value === "paused_drift") {
      _appendEvent("abort", { session_id: sid });
    }
    // Always cancel any in-flight stream first.
    if (activeAbort) {
      try {
        activeAbort.abort();
      } catch {
        /* ignore */
      }
    }
    if (!sid) {
      status.value = "aborted";
      return;
    }
    try {
      await abortAgentSession(sid);
    } catch (err) {
      if (isAiOff(err)) {
        aiSettings.aiDisabled = true;
        error.value = AI_OFF_TEXT;
        return;
      }
      console.error("ai-agent-store: abort failed", err);
      // Don't surface the abort failure to the UI — local state is already aborted.
    }
    status.value = "aborted";
  };

  const refreshState = async (sessionId: string): Promise<AgentSessionState | null> => {
    try {
      const state = await getAgentSession(sessionId);
      currentSessionId.value = state.sessionId;
      currentSurface.value = state.surface;
      if (typeof state.flowId === "number" && state.flowId > 0) {
        runFlowId.value = state.flowId;
      }
      // Mirror the server's status back to the local enum (one-to-one mapping
      // except the server's "awaiting_user" which the store collapses to running).
      // ``paused_user_action`` rides through unchanged so the UI can
      // surface a cold-start re-attach prompt.
      const mapped: AgentStoreStatus =
        state.status === "running" || state.status === "awaiting_user"
          ? "running"
          : (state.status as AgentStoreStatus);
      status.value = mapped;
      driftDetail.value = state.driftDetail;
      return state;
    } catch (err) {
      if (isAiOff(err)) {
        aiSettings.aiDisabled = true;
        return null;
      }
      console.error("ai-agent-store: refreshState failed", err);
      return null;
    }
  };

  const reattach = async (): Promise<void> => {
    // Page-reload re-attach. Called once on store init (after
    // hydration has populated currentSessionId from sessionStorage).
    // Three branches:
    //
    // 1. ``paused_drift`` / ``paused_user_action`` — surface the existing
    //    pause UI; user clicks Continue / Discard. No SSE stream opened
    //    here (a click will call resumeContinue or resumeDiscard).
    // 2. ``running`` — the planner is logically still running on the server
    //    (or about to be flipped to paused_user_action by the GET itself).
    //    Open a new SSE stream via the resume route with ``Last-Event-ID``
    //    derived from server's ``step_count`` so the replay buffer can flush
    //    buffered frames newer than the cursor before the live planner
    //    resumes.
    // 3. terminal (``completed`` / ``aborted`` / ``failed``) — keep the
    //    persisted ``lastResult`` / ``events`` rendered; no streaming.
    const sid = currentSessionId.value;
    if (!sid) return;

    const state = await refreshState(sid);
    if (state === null) return;

    if (state.status === "paused_drift" || state.status === "paused_user_action") {
      // UI shows resume buttons; no SSE.
      return;
    }
    if (state.status !== "running" && state.status !== "awaiting_user") {
      // Terminal — nothing to reattach to. ``refreshState`` already mapped
      // the status into the local enum.
      return;
    }

    // Build the cursor. The server's ``step_count`` is the planner's NEXT
    // step counter; the highest emitted-step id we COULD have received is
    // ``step_count - 1``. We use that as the cursor so any frame at
    // ``step_count`` or later replays before live events resume.
    let lastEventId: string | undefined;
    if (state.stepCount > 0) {
      lastEventId = `${sid}.${state.stepCount - 1}`;
    }

    const controller = _newController();
    error.value = null;

    const handlers = _buildHandlers();
    try {
      await resumeAgentSessionStream(
        sid,
        handlers,
        controller.signal,
        lastEventId,
        aiSettings.sendsData,
      );
    } catch (err) {
      _failed(err, "reattach failed");
    } finally {
      if (activeAbort === controller) activeAbort = null;
    }
  };

  const _clearInMemory = (): void => {
    if (activeAbort) {
      try {
        activeAbort.abort();
      } catch {
        /* ignore */
      }
      activeAbort = null;
    }
    currentSessionId.value = null;
    runFlowId.value = null;
    status.value = "idle";
    events.value = [];
    error.value = null;
    driftDetail.value = null;
    lastResult.value = null;
    // Reset the staged state machine on clear so the next run starts
    // at stage 0 even if the previous run was on agent_staged.
    stage.value = "classify";
    pickedOpKind.value = null;
    pickedNodeType.value = null;
    currentSurface.value = null;
    liveAppliedCount.value = 0;
    liveLayoutPromptVisible.value = false;
  };

  const clear = (): void => {
    _clearInMemory();
    // Also wipe the persisted copy so a fresh refresh doesn't
    // resurrect the cleared state from sessionStorage.
    clearPersistedAgentState(undefined, undefined, storageOwner);
    // A proposal waiting for review outlives the conversation that made it.
    queuePersist();
  };

  /** The user changed: drop the run and its events in memory and show the next user's own. */
  const _resetForSession = (): void => {
    _dropSave();
    storageOwner = aiStorageOwner();
    runPick = null;
    runHeldValues = false;
    _clearInMemory();
    useAiDiffStore().reset();
    const next = loadPersistedAgentState(undefined, undefined, storageOwner);
    _hydrate(next);
    _restoreDiff(next);
  };
  onSessionEnd(_resetForSession);

  /** Plain JSON for sessionStorage (`stored`) or another window (`live`); no stream travels. */
  const exportState = (variant: StateVariant = "live"): AgentState =>
    toPlainJson(serializeAgentState(_snapshot(), variant));

  /** Replaces this store's state as it starts with `state`. */
  const _replace = (state: AgentState): void => {
    _clearInMemory();
    _hydrate(state);
    stage.value = state.stage ?? "classify";
    pickedOpKind.value = state.pickedOpKind ?? null;
    pickedNodeType.value = state.pickedNodeType ?? null;
    currentSurface.value = state.currentSurface ?? null;
    liveAppliedCount.value = state.liveAppliedCount ?? 0;
    liveLayoutPromptVisible.value = state.liveLayoutPromptVisible ?? false;
  };

  /** Takes another window's export; false if malformed. A running run arrives idle: `reattach`. The
   * waiting diffs of a `live` one travel with the diff store's own export. */
  const importState = (value: unknown, variant: StateVariant = "live"): boolean => {
    const next = parseAgentState(value, { variant, strict: true });
    if (next === null) return false;
    _replace(next);
    if (variant === "stored") _restoreDiff(next);
    return true;
  };

  /** Reads this store again from its sessionStorage, as at creation, writing nothing back. */
  const rehydrate = (): void => {
    const next = loadPersistedAgentState(undefined, undefined, storageOwner);
    _replace(next);
    _restoreDiff(next);
    _dropSave();
  };

  /** Move the flow id kept on this session, its events and its last diff after a Save As rekey. */
  const rekeyFlow = (from: number, to: number): void => {
    if (!from || !to || from === to || to <= 0) return;
    if (runFlowId.value === from) runFlowId.value = to;
    let changedEvents = false;
    const nextEvents = events.value.map((event) => {
      const payload = event.payload;
      const hasFlowId = payload.flow_id === from;
      const diff = payload.diff_payload as Record<string, unknown> | null | undefined;
      const hasDiffFlowId = diff != null && typeof diff === "object" && diff.flow_id === from;
      if (!hasFlowId && !hasDiffFlowId) return event;
      changedEvents = true;
      return {
        ...event,
        payload: {
          ...payload,
          ...(hasFlowId ? { flow_id: to } : {}),
          ...(hasDiffFlowId ? { diff_payload: { ...diff, flow_id: to } } : {}),
        },
      };
    });
    if (changedEvents) events.value = nextEvents;
    const cur = lastResult.value;
    const curDiff = cur?.diff_payload as Record<string, unknown> | null | undefined;
    if (cur && curDiff && typeof curDiff === "object" && curDiff.flow_id === from) {
      lastResult.value = { ...cur, diff_payload: { ...curDiff, flow_id: to } };
    }
  };

  // Drop only the persisted ``diff_payload`` from the last completed run,
  // leaving the rest of ``lastResult`` (session_id, diff_id, op_count,
  // rationale) intact so any "session complete" surfaces still render.
  // Called by the diff store on (a) successful accept / reject, and (b) a
  // 404 from the apply route — in both cases the diff is no longer live,
  // and without this clear ``ai-agent-store.ts:140-149`` would re-push the
  // stale payload into the diff store on the next refresh.
  const clearLastResultDiffPayload = (): void => {
    const current = lastResult.value;
    if (current === null) return;
    if (current.diff_payload === null || current.diff_payload === undefined) return;
    // Spread so the deep watcher fires and the persistence layer sees the
    // updated value — mutating the existing object in place is not enough.
    lastResult.value = { ...current, diff_payload: null };
  };

  // Post-run layout-reorganize prompt actions.
  //
  // ``acceptLayoutReorganize`` calls the existing canvas
  // "Reset layout graph" routine via ``flowStore.requestLayoutReset()``
  // (which Canvas.vue watches and dispatches to
  // ``handleResetLayoutGraph``). Both helpers also dismiss the banner
  // so it doesn't linger.
  const acceptLayoutReorganize = (): void => {
    _onRunFlow("resetLayout");
    liveLayoutPromptVisible.value = false;
  };
  const dismissLayoutReorganize = (): void => {
    liveLayoutPromptVisible.value = false;
  };

  return {
    // state
    currentSessionId,
    runFlowId,
    status,
    events,
    error,
    driftDetail,
    lastResult,
    // staged state-machine refs
    stage,
    pickedOpKind,
    pickedNodeType,
    currentSurface,
    // agent_live layout-reorganize prompt
    liveAppliedCount,
    liveLayoutPromptVisible,
    // actions
    start,
    resumeContinue,
    resumeDiscard,
    resumeAfterReject,
    sessionForFollowup,
    resumeAfterMessage,
    abort,
    refreshState,
    reattach,
    clear,
    rekeyFlow,
    exportState,
    importState,
    rehydrate,
    clearLastResultDiffPayload,
    acceptLayoutReorganize,
    dismissLayoutReorganize,
  };
});
