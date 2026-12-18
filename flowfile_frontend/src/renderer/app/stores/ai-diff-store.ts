// Pinia store owning the *currently staged* GraphDiff.
//
// Backed by three routes via `aiDiffClient.ts`:
//   - stage()    → POST /ai/diff/stage           returns { diff_id, op_count }
//   - accept()   → POST /ai/diff/{id}/accept     returns AcceptDiffResponse
//   - reject()   → POST /ai/diff/{id}/reject     returns RejectDiffResponse
//
// Lifecycle invariants:
//   - At most one diff is staged at a time. `stage()` and `setCurrentDiff()`
//     replace whatever was there; the inflight request (if any) is aborted.
//   - On accept-success the store clears `currentDiff` and writes
//     `lastApplyResult` so consumers can render a brief confirmation.
//   - On accept-409 (drift) the diff stays staged so the user can
//     reconcile the underlying graph and retry. `error.kind === "drift"`
//     carries the missing node ids the backend reported.
//   - On accept-422 with `error: "diff_inconsistent"` the diff also
//     stays staged so the user can Reject and ask the agent to retry.
//     `error.kind === "inconsistent"` carries the offending endpoint(s).
//   - On reject-success the store clears `currentDiff`.
//   - `clear()` is a pure local reset; it does not call the backend.

import { defineStore } from "pinia";
import { ref } from "vue";

import {
  AiDiffHttpError,
  acceptDiff,
  rejectDiff,
  stageDiff,
  type AcceptDiffResponse,
} from "../services/aiDiffClient";
import {
  type DiffStoreError,
  type GraphDiffPayload,
  isGraphDiff,
  type StageDiffRequest,
  synthesiseDiffFromStageRequest,
} from "../features/ai/aiDiffTypes";
import { answerStep } from "../features/ai/answerStep";
import { appliedText } from "../features/ai/diffWords";
import { useAiAgentStore } from "./ai-agent-store";
import { useAiStore } from "./ai-store";
import { isNumberList, isPlainObject, isStringList } from "./stateGuards";
import { assistantHost } from "../features/assistant/host";
import { toPlainJson } from "../utils/structuredClone";

const isAbortError = (err: unknown): boolean =>
  err instanceof DOMException && err.name === "AbortError";

interface DiffDriftPayload {
  error?: string;
  missing_node_ids?: number[];
  diff_id?: string;
}

interface DiffInconsistentPayload {
  error?: string;
  missing_endpoints?: Array<[number, string]>;
  diff_id?: string;
}

interface DiffRefusalPayload {
  error?: string;
  message?: string;
  refused?: Array<{ node_id?: number; node_type?: string; operation?: string }>;
}

/** Core's accept refusals that carry no fields the preview lists, as one sentence. */
const refusalSentence = (detail: DiffRefusalPayload): string | null => {
  if (detail.error === "node_changed") {
    return (
      detail.message ??
      "A node was edited after this change was staged. Rebuild on the current flow."
    );
  }
  if (detail.error === "node_policy") {
    const parts = (detail.refused ?? []).map(
      (r) => `${r.operation ?? "change"} ${r.node_type ?? "node"} (node ${r.node_id ?? "?"})`,
    );
    return `The assistant may not ${parts.length ? parts.join(", ") : "make this change"}.`;
  }
  return null;
};

const parseDiffErrorDetail = (status: number, detail: unknown): DiffStoreError => {
  // 404 from accept/reject means the staged diff is gone from the backend
  // (typically: ``flowfile_core`` was restarted and the on-disk sidecar
  // didn't survive). The store will clear ``currentDiff`` in response and
  // surface a transient toast — the inline error message here is just a
  // fallback in case the toast path is somehow bypassed. Status-only check
  // (no detail-string match) so this also covers the sibling 404 case
  // where the backend says ``Flow {id} not found`` (``diff_routes.py:130``).
  if (status === 404) {
    const message = typeof detail === "string" && detail.length > 0 ? detail : `HTTP 404`;
    return { kind: "not_found", status: 404, message, diffId: "" };
  }
  if (detail && typeof detail === "object") {
    if (status === 409) {
      const candidate = detail as DiffDriftPayload;
      if (candidate.error === "diff_drift" && Array.isArray(candidate.missing_node_ids)) {
        return {
          kind: "drift",
          status: 409,
          message: `The flow changed since this was staged: ${candidate.missing_node_ids.length} node id(s) are gone.`,
          missingNodeIds: candidate.missing_node_ids,
        };
      }
    }
    if (status === 422) {
      const candidate = detail as DiffInconsistentPayload;
      if (candidate.error === "diff_inconsistent" && Array.isArray(candidate.missing_endpoints)) {
        const missingEndpoints = candidate.missing_endpoints
          .filter(
            (entry): entry is [number, "from" | "to"] =>
              Array.isArray(entry) &&
              entry.length === 2 &&
              typeof entry[0] === "number" &&
              (entry[1] === "from" || entry[1] === "to"),
          )
          .map(([nodeId, role]) => ({ nodeId, role }));
        return {
          kind: "inconsistent",
          status: 422,
          message: "A connection here names a node that does not exist. Reject it and ask again.",
          missingEndpoints,
        };
      }
    }
  }
  const refusal =
    detail !== null && typeof detail === "object"
      ? refusalSentence(detail as DiffRefusalPayload)
      : null;
  const message =
    typeof detail === "string"
      ? detail
      : refusal !== null
        ? refusal
        : detail !== null && typeof detail === "object"
          ? JSON.stringify(detail)
          : `HTTP ${status}`;
  return { kind: "http", status, message };
};

/** What the diff store hands another window: the staged diff with its error, the last accept and
 * what this session accepted. Nothing of it is stored, since a staged diff cannot be fetched again. */
export interface DiffState {
  currentDiff: GraphDiffPayload | null;
  error: DiffStoreError | null;
  lastApplyResult: AcceptDiffResponse | null;
  acceptedDiffIds: string[];
  appliedNodeIds: Record<string, number[]>;
}

const isDiffError = (raw: unknown): raw is DiffStoreError => {
  if (!isPlainObject(raw) || typeof raw.status !== "number" || typeof raw.message !== "string") {
    return false;
  }
  if (raw.kind === "drift") return isNumberList(raw.missingNodeIds);
  if (raw.kind === "inconsistent") {
    return (
      Array.isArray(raw.missingEndpoints) &&
      raw.missingEndpoints.every(
        (e) =>
          isPlainObject(e) &&
          typeof e.nodeId === "number" &&
          (e.role === "from" || e.role === "to"),
      )
    );
  }
  if (raw.kind === "not_found") return typeof raw.diffId === "string";
  return raw.kind === "http";
};

const isApplyResult = (raw: unknown): raw is AcceptDiffResponse =>
  isPlainObject(raw) &&
  raw.status === "accepted" &&
  typeof raw.diff_id === "string" &&
  isNumberList(raw.applied_node_ids);

/** Reads another window's `DiffState`, or null when any part of it is malformed. */
export const parseDiffState = (raw: unknown): DiffState | null => {
  if (!isPlainObject(raw)) return null;
  const { currentDiff, error, lastApplyResult, acceptedDiffIds, appliedNodeIds } = raw;
  const valid =
    (currentDiff === null || isGraphDiff(currentDiff)) &&
    (error === null || isDiffError(error)) &&
    (lastApplyResult === null || isApplyResult(lastApplyResult)) &&
    isStringList(acceptedDiffIds) &&
    isPlainObject(appliedNodeIds) &&
    Object.values(appliedNodeIds).every(isNumberList);
  if (!valid) return null;
  return {
    currentDiff: currentDiff as GraphDiffPayload | null,
    error: error as DiffStoreError | null,
    lastApplyResult: lastApplyResult as AcceptDiffResponse | null,
    acceptedDiffIds: acceptedDiffIds as string[],
    appliedNodeIds: appliedNodeIds as Record<string, number[]>,
  };
};

const STALE_NOTICE_TIMEOUT_MS = 6000;
const STALE_NOTICE_MESSAGE = "This change is no longer available. Ask the agent again.";

export const useAiDiffStore = defineStore("aiDiff", () => {
  const currentDiff = ref<GraphDiffPayload | null>(null);
  const loading = ref(false);
  const error = ref<DiffStoreError | null>(null);
  const lastApplyResult = ref<AcceptDiffResponse | null>(null);
  // Changes accepted in this session, so the run that staged one says so instead of asking for a verdict.
  const acceptedDiffIds = ref<string[]>([]);
  // Per accepted change, the canvas ids of the steps it added, in the order of its additions.
  const appliedNodeIds = ref<Record<string, number[]>>({});
  // Transient banner shown after the backend reports the diff is gone (404)
  // — auto-dismisses after ``STALE_NOTICE_TIMEOUT_MS`` so it doesn't
  // accumulate across sessions. The user can also dismiss it manually via
  // ``dismissStaleNotice``.
  const staleNotice = ref<string | null>(null);
  let inflight: AbortController | null = null;
  let staleTimer: ReturnType<typeof setTimeout> | null = null;

  const cancel = (): void => {
    if (inflight !== null) {
      inflight.abort();
      inflight = null;
    }
  };

  // Push a synthetic ``role="user"`` message into the chat trail when
  // the user clicks Accept / Reject on a staged diff. Without this, the
  // chat history goes silent on the user's decision — the diff
  // disappears and the next message just shows the agent's followup
  // without any record of what the user did. The reject note in
  // particular is load-bearing context the user wants preserved (the
  // planner already gets it; the chat trail should mirror what the
  // planner sees). Lazy store-resolution so non-Pinia contexts (tests,
  // isolated imports) don't blow up — same defensive pattern reject()
  // uses for ``useAiAgentStore``.
  const _pushDecisionMessage = (content: string): void => {
    try {
      useAiStore().appendMessages({ role: "user", content });
    } catch (err) {
      console.warn("ai-diff-store: useAiStore unavailable for decision message", err);
    }
  };

  // What became of the change goes on the ending of the run that staged it, which the chat stores.
  const _noteRunChange = (
    diff: GraphDiffPayload,
    change: "accepted" | "rejected",
    applied: number[] | null,
  ): void => {
    try {
      const step = applied === null ? null : answerStep(diff, applied);
      useAiStore().noteRunChange(diff.diff_id, change, step);
    } catch (err) {
      console.warn("ai-diff-store: useAiStore unavailable to mark the run's change", err);
    }
  };

  const _cancelStaleTimer = (): void => {
    if (staleTimer !== null) {
      clearTimeout(staleTimer);
      staleTimer = null;
    }
  };

  const dismissStaleNotice = (): void => {
    _cancelStaleTimer();
    staleNotice.value = null;
  };

  const _setStaleNotice = (message: string): void => {
    _cancelStaleTimer();
    staleNotice.value = message;
    staleTimer = setTimeout(() => {
      staleNotice.value = null;
      staleTimer = null;
    }, STALE_NOTICE_TIMEOUT_MS);
  };

  const clear = (): void => {
    cancel();
    _cancelStaleTimer();
    currentDiff.value = null;
    error.value = null;
    lastApplyResult.value = null;
    staleNotice.value = null;
    loading.value = false;
  };

  const setCurrentDiff = (diff: GraphDiffPayload): void => {
    cancel();
    currentDiff.value = diff;
    error.value = null;
    lastApplyResult.value = null;
  };

  /** The staged diff and what this session accepted, as plain JSON for another window. An inflight
   * request and the stale notice's timer do not travel. */
  const exportState = (): DiffState =>
    toPlainJson({
      currentDiff: currentDiff.value,
      error: error.value,
      lastApplyResult: lastApplyResult.value,
      acceptedDiffIds: acceptedDiffIds.value,
      appliedNodeIds: appliedNodeIds.value,
    });

  /** Takes another window's `exportState()`, so the diff panel shows its staged diff; false, and
   * nothing changed, when it is malformed. */
  const importState = (value: unknown): boolean => {
    const next = parseDiffState(value);
    if (next === null) return false;
    clear();
    currentDiff.value = next.currentDiff;
    error.value = next.error;
    lastApplyResult.value = next.lastApplyResult;
    acceptedDiffIds.value = next.acceptedDiffIds;
    appliedNodeIds.value = next.appliedNodeIds;
    return true;
  };

  /** Move a staged diff's flow id when its flow gets a new id (e.g. Save As). */
  const rekeyFlow = (from: number, to: number): void => {
    if (!from || !to || from === to || to <= 0) return;
    if (currentDiff.value?.flow_id === from) {
      currentDiff.value = { ...currentDiff.value, flow_id: to };
    }
  };

  const _newController = (): AbortController => {
    cancel();
    const controller = new AbortController();
    inflight = controller;
    return controller;
  };

  // Returns the parsed error (or null on an AbortError) so callers can
  // branch on the kind without re-reading ``error.value`` — the indirection
  // through the ref defeats TS's flow narrowing inside catch blocks.
  const _handleError = (err: unknown): DiffStoreError | null => {
    if (isAbortError(err)) return null;
    const parsed: DiffStoreError =
      err instanceof AiDiffHttpError
        ? parseDiffErrorDetail(err.status, err.detail)
        : {
            kind: "http",
            status: 0,
            message: err instanceof Error ? err.message : String(err),
          };
    error.value = parsed;
    return parsed;
  };

  // Drop the agent store's persisted ``lastResult.diff_payload`` so the
  // next page refresh doesn't re-hydrate a diff that's already done with
  // (accepted, rejected, or lost on the backend). Lazy-resolved + try/catch
  // mirrors the existing posture in ``reject()`` for the agent store call.
  const _clearAgentDiffPayload = (): void => {
    try {
      useAiAgentStore().clearLastResultDiffPayload();
    } catch (storeErr) {
      console.warn("ai-diff-store: clearLastResultDiffPayload unavailable", storeErr);
    }
  };

  // Backend says the diff is gone — clear local state and surface the
  // transient toast. Called from accept/reject catch blocks when
  // ``error.value?.kind === "not_found"``.
  const _handleStaleDiff = (): void => {
    const lostDiffId = currentDiff.value?.diff_id ?? null;
    currentDiff.value = null;
    error.value = null;
    _setStaleNotice(STALE_NOTICE_MESSAGE);
    _clearAgentDiffPayload();
    if (lostDiffId !== null) {
      console.info("ai-diff-store: cleared stale diff", lostDiffId);
    }
  };

  const stage = async (request: StageDiffRequest): Promise<void> => {
    const controller = _newController();
    loading.value = true;
    error.value = null;
    lastApplyResult.value = null;
    try {
      const response = await stageDiff(request, controller.signal);
      currentDiff.value = synthesiseDiffFromStageRequest(request, response.diff_id);
    } catch (err) {
      _handleError(err);
    } finally {
      if (inflight === controller) inflight = null;
      loading.value = false;
    }
  };

  const accept = async (): Promise<void> => {
    const diff = currentDiff.value;
    if (diff === null) return;
    const controller = _newController();
    loading.value = true;
    error.value = null;
    try {
      const response = await acceptDiff(diff.diff_id, { flow_id: diff.flow_id }, controller.signal);
      // The route does not list changed steps; an accept applies the whole diff or nothing.
      const applied: AcceptDiffResponse = {
        ...response,
        modified_node_ids:
          response.modified_node_ids ?? diff.modifications.map((mod) => mod.node_id),
      };
      lastApplyResult.value = applied;
      acceptedDiffIds.value = [...acceptedDiffIds.value, diff.diff_id];
      // core may renumber an addition whose id was taken since staging; the answer has the ids it used
      appliedNodeIds.value = {
        ...appliedNodeIds.value,
        [diff.diff_id]: response.applied_node_ids ?? [],
      };
      currentDiff.value = null;
      _noteRunChange(diff, "accepted", response.applied_node_ids ?? []);
      // Mirror the accept decision in the chat trail, with what the apply changed.
      _pushDecisionMessage(`[Accepted] ${appliedText(applied)}.`);
      // Drop the persisted ``lastResult.diff_payload`` so a refresh after
      // a successful accept doesn't re-hydrate the (already-applied) diff.
      _clearAgentDiffPayload();
      // The backend mutated the live FlowGraph via `apply_diff`; the window reloads its canvas
      // when it shows that flow, and a failed reload never fails the accept.
      void assistantHost()
        .run({ type: "reloadFlow", flowId: diff.flow_id })
        .catch((reloadErr) => console.warn("ai-diff-store: requestReload failed", reloadErr));
    } catch (err) {
      const handled = _handleError(err);
      // On 409 drift the diff stays staged. On any other error we also
      // keep the diff so the user can retry without losing context —
      // the backend already rolled back the graph (per the apply
      // contract).
      // Exception: a 404 means the backend has lost the diff entirely
      // (typically: ``flowfile_core`` was restarted) — keeping it staged
      // would just guarantee another 404 on the next click. Clear it and
      // surface a toast.
      if (handled?.kind === "not_found") {
        _handleStaleDiff();
      }
    } finally {
      if (inflight === controller) inflight = null;
      loading.value = false;
    }
  };

  const reject = async (note?: string | null): Promise<void> => {
    // ``reject(note?)`` accepts an optional user-supplied rejection
    // note. When the rejected diff belongs to a still-alive completed
    // agent session, this method:
    //
    // 1. Calls the backend reject route to mark the diff rejected.
    // 2. When a reason was typed, hands off to
    //    ``aiAgentStore.resumeAfterReject(sid, note)`` so the agent
    //    re-enters the same session with a synthetic rejection turn.
    //    Without a reason the run ends at the rejection.
    //
    // Falls back to the "just clear locally" path when no agent
    // session is active or the session is not in a followup-resumable
    // status (e.g. diff came from a Cmd+K palette flow).
    const diff = currentDiff.value;
    if (diff === null) return;
    const controller = _newController();
    loading.value = true;
    error.value = null;
    try {
      await rejectDiff(diff.diff_id, controller.signal);
      const rejectedDiffId = diff.diff_id;
      currentDiff.value = null;
      lastApplyResult.value = null;
      _noteRunChange(diff, "rejected", null);
      // Mirror the reject decision in the chat trail. The note is
      // load-bearing: it's the same string forwarded to the planner as
      // the synthetic followup user-turn, so showing it in the trail
      // keeps the chat and the agent's input view in sync. Empty note
      // → bare ``[Rejected]`` so the user still sees the decision
      // happened.
      const trimmedNote = (note ?? "").trim();
      _pushDecisionMessage(trimmedNote.length > 0 ? `[Rejected] ${trimmedNote}` : "[Rejected]");

      // Hand off to the agent store if the rejected diff belongs to a
      // followup-resumable session. We resolve the agent store lazily so
      // tests / non-Pinia contexts that import the diff store in isolation
      // don't blow up on the cross-store reference.
      let agentStore: ReturnType<typeof useAiAgentStore> | null = null;
      try {
        agentStore = useAiAgentStore();
      } catch (storeErr) {
        console.warn("ai-diff-store: useAiAgentStore unavailable", storeErr);
      }
      if (agentStore !== null) {
        // Drop the persisted ``lastResult.diff_payload`` so a refresh after
        // a successful reject doesn't re-hydrate the (already-rejected) diff.
        try {
          agentStore.clearLastResultDiffPayload();
        } catch (storeErr) {
          console.warn("ai-diff-store: clearLastResultDiffPayload failed", storeErr);
        }
        const sid = agentStore.currentSessionId;
        const isResumable =
          agentStore.status === "completed" || agentStore.status === "awaiting_user_input";
        // Without a reason the run ends at the rejection; only a reason sends it back to work.
        if (sid !== null && isResumable && trimmedNote.length > 0) {
          // Fire-and-forget — the SSE stream re-renders into agentStore.events.
          // ``await`` would serialise the next user click behind the resume
          // stream, but ``reject()`` is called from the AiDiffPanel's
          // synchronous click handler and we don't need the caller to block.
          void agentStore.resumeAfterReject(sid, trimmedNote, rejectedDiffId);
        }
      }
    } catch (err) {
      const handled = _handleError(err);
      // 404 = the diff is gone server-side (e.g. backend restarted). Clear
      // local state so the user isn't stuck with a phantom panel that
      // 404s again on the next click.
      if (handled?.kind === "not_found") {
        _handleStaleDiff();
      }
    } finally {
      if (inflight === controller) inflight = null;
      loading.value = false;
    }
  };

  return {
    // state
    currentDiff,
    loading,
    error,
    lastApplyResult,
    acceptedDiffIds,
    appliedNodeIds,
    staleNotice,
    // actions
    stage,
    setCurrentDiff,
    rekeyFlow,
    exportState,
    importState,
    accept,
    reject,
    clear,
    cancel,
    dismissStaleNotice,
  };
});
