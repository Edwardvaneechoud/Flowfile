// Pinia store owning the staged GraphDiffs, at most one waiting per flow.
//
// Backed by three routes via `aiDiffClient.ts`:
//   - stage()    → POST /ai/diff/stage           returns { diff_id, op_count }
//   - accept()   → POST /ai/diff/{id}/accept     returns AcceptDiffResponse
//   - reject()   → POST /ai/diff/{id}/reject     returns RejectDiffResponse
//
// Lifecycle invariants:
//   - Each flow has at most one waiting diff. `currentDiff` is the open flow's, else the newest
//     waiting elsewhere (the panel names its flow). A newer one for the same flow replaces it and
//     its id goes to `replacedDiffIds`.
//   - On accept-success the store clears `currentDiff` and writes
//     `lastApplyResult` so consumers can render a brief confirmation.
//   - On accept-409 (drift) the diff stays staged so the user can
//     reconcile the underlying graph and retry. `error.kind === "drift"`
//     carries the missing node ids the backend reported.
//   - On accept-422 with `error: "diff_inconsistent"` the diff also
//     stays staged so the user can Reject and ask the agent to retry.
//     `error.kind === "inconsistent"` carries the offending endpoint(s).
//   - On reject-success the store clears `currentDiff`.
//   - `clear()` drops `currentDiff` and the lines about it here; it does not call the backend.
//   - An undo or redo of an accepted change is told by `noteHistoryStep` (`undoneDiffIds`).

import { defineStore } from "pinia";
import { computed, ref, watch } from "vue";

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
  opCount,
  type StageDiffRequest,
  synthesiseDiffFromStageRequest,
} from "../features/ai/aiDiffTypes";
import { answerStep } from "../features/ai/answerStep";
import { NOTHING_TO_UNDO } from "../features/ai/chatTrail";
import { appliedText } from "../features/ai/diffWords";
import { useAiAgentStore } from "./ai-agent-store";
import { useAiStore } from "./ai-store";
import { isNumberList, isPlainObject, isStringList } from "./stateGuards";
import { assistantHost } from "../features/assistant/host";
import { toPlainJson } from "../utils/structuredClone";
import type { AgentChatTurn } from "../services/aiStreamClient";
import type { HistoryAction } from "../views/DesignerView/historyAction";
import { isPopoutHash } from "../../lib/popoutWindow";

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

/** An accepted change and the undo step it became, by which an undo or redo is told to be its own. */
export interface AcceptedChange {
  diffId: string;
  flowId: number;
  /** The undo step's description in core. */
  label: string;
  /** The step whose rows answer a question about the data, put back on the run by a redo. */
  answerStep: number | null;
}

/** The staged diffs, their error and the accepts, for another window. The waiting ones are stored with
 * the agent's state (`ai-agent-store.ts`), since core has no route to read a staged diff again. */
export interface DiffState {
  currentDiff: GraphDiffPayload | null;
  /** Every flow's waiting diff, `currentDiff` among them, the newest last. */
  waitingDiffs?: GraphDiffPayload[];
  /** The diff `error` is about; null for a stage that failed. */
  errorDiffId?: string | null;
  replacedDiffIds?: string[];
  undoneDiffIds?: string[];
  acceptedChanges?: AcceptedChange[];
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

const isAcceptedChange = (raw: unknown): raw is AcceptedChange =>
  isPlainObject(raw) &&
  typeof raw.diffId === "string" &&
  typeof raw.flowId === "number" &&
  typeof raw.label === "string" &&
  (raw.answerStep === null || typeof raw.answerStep === "number");

const isListOf = <T>(raw: unknown, is: (item: unknown) => item is T): raw is T[] =>
  Array.isArray(raw) && raw.every(is);

/** Reads another window's `DiffState`, or null when any part of it is malformed. */
export const parseDiffState = (raw: unknown): DiffState | null => {
  if (!isPlainObject(raw)) return null;
  const { currentDiff, error, lastApplyResult, acceptedDiffIds, appliedNodeIds } = raw;
  const waitingDiffs = raw.waitingDiffs ?? (currentDiff ? [currentDiff] : []);
  const errorDiffId = raw.errorDiffId ?? null;
  const replacedDiffIds = raw.replacedDiffIds ?? [];
  const undoneDiffIds = raw.undoneDiffIds ?? [];
  const acceptedChanges = raw.acceptedChanges ?? [];
  const valid =
    (currentDiff === null || isGraphDiff(currentDiff)) &&
    isListOf(waitingDiffs, isGraphDiff) &&
    (errorDiffId === null || typeof errorDiffId === "string") &&
    isStringList(replacedDiffIds) &&
    isStringList(undoneDiffIds) &&
    isListOf(acceptedChanges, isAcceptedChange) &&
    (error === null || isDiffError(error)) &&
    (lastApplyResult === null || isApplyResult(lastApplyResult)) &&
    isStringList(acceptedDiffIds) &&
    isPlainObject(appliedNodeIds) &&
    Object.values(appliedNodeIds).every(isNumberList);
  if (!valid) return null;
  return {
    currentDiff: currentDiff as GraphDiffPayload | null,
    waitingDiffs,
    errorDiffId,
    replacedDiffIds,
    undoneDiffIds,
    acceptedChanges,
    error: error as DiffStoreError | null,
    lastApplyResult: lastApplyResult as AcceptDiffResponse | null,
    acceptedDiffIds: acceptedDiffIds as string[],
    appliedNodeIds: appliedNodeIds as Record<string, number[]>,
  };
};

/** The description core gives the undo step of an accepted diff (`ai/diff.py::_apply_checked`): the first line of
 * its rationale. */
export const historyLabelOf = (diff: GraphDiffPayload): string => {
  const said = (diff.rationale ?? "").trim().split("\n")[0].trim();
  return said ? `AI diff: ${said}` : `AI diff (${opCount(diff)} ops)`;
};

const STALE_NOTICE_TIMEOUT_MS = 6000;
const STALE_NOTICE_MESSAGE = "This change is no longer available. Ask the agent again.";

const inPopout = (): boolean =>
  typeof window !== "undefined" && isPopoutHash(window.location?.hash ?? "");

export const useAiDiffStore = defineStore("aiDiff", () => {
  const context = assistantHost().context;
  const openFlowId = computed<number | null>(() => context.designerFlowId ?? context.flowId);
  // One waiting diff per flow, the newest last.
  const waitingDiffs = ref<GraphDiffPayload[]>([]);
  const diffOf = (flowId: number | null): GraphDiffPayload | null =>
    waitingDiffs.value.find((diff) => diff.flow_id === flowId) ?? null;
  const currentDiff = computed<GraphDiffPayload | null>(
    () => diffOf(openFlowId.value) ?? waitingDiffs.value.at(-1) ?? null,
  );
  const loading = ref(false);
  const failure = ref<{ diffId: string | null; error: DiffStoreError } | null>(null);
  // An error shows with the diff it is about, so not on another flow's.
  const error = computed<DiffStoreError | null>(() => {
    const failed = failure.value;
    if (failed === null) return null;
    return failed.diffId === null || failed.diffId === currentDiff.value?.diff_id
      ? failed.error
      : null;
  });
  const lastApplyResult = ref<AcceptDiffResponse | null>(null);
  // Changes accepted in this session, so the run that staged one says so instead of asking for a verdict.
  const acceptedDiffIds = ref<string[]>([]);
  // Per accepted change, the canvas ids of the steps it added, in the order of its additions.
  const appliedNodeIds = ref<Record<string, number[]>>({});
  // Changes a newer one for the same flow took the place of before they were decided.
  const replacedDiffIds = ref<string[]>([]);
  // Accepted changes an undo took back, in the order they were; a redo takes one off again.
  const undoneDiffIds = ref<string[]>([]);
  const acceptedChanges = ref<AcceptedChange[]>([]);
  // Transient banner shown after the backend reports the diff is gone (404)
  // — auto-dismisses after ``STALE_NOTICE_TIMEOUT_MS`` so it doesn't
  // accumulate across sessions. The user can also dismiss it manually via
  // ``dismissStaleNotice``.
  const staleNotice = ref<string | null>(null);
  let inflight: AbortController | null = null;
  // The diff `inflight` decides about; null while one is being staged.
  let inflightDiff: string | null = null;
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
  // A model reads the line as the decision about the run's change; a change no run staged goes in other words.
  const _pushDecisionMessage = (
    change: "Accepted" | "Rejected",
    words: string,
    ofRun: boolean,
  ): void => {
    const content = words ? `[${change}] ${words}` : `[${change}]`;
    const wireContent = `I ${change.toLowerCase()} a change${words ? `: ${words}` : "."}`;
    try {
      useAiStore().appendMessages({ role: "user", content, ...(ofRun ? {} : { wireContent }) });
    } catch (err) {
      console.warn("ai-diff-store: useAiStore unavailable for decision message", err);
    }
  };

  /** Takes a decided diff off the waiting ones, whichever flow is open by now. */
  const _drop = (diffId: string): void => {
    waitingDiffs.value = waitingDiffs.value.filter((diff) => diff.diff_id !== diffId);
    if (failure.value?.diffId === diffId) failure.value = null;
  };

  /** Files a diff as its flow's waiting one; the one it replaces can no longer be accepted. */
  const _file = (diff: GraphDiffPayload): void => {
    const before = diffOf(diff.flow_id);
    if (before && before.diff_id !== diff.diff_id) {
      replacedDiffIds.value = [...replacedDiffIds.value, before.diff_id];
    }
    waitingDiffs.value = [
      ...waitingDiffs.value.filter((waiting) => waiting.flow_id !== diff.flow_id),
      diff,
    ];
  };

  // What became of the change goes on the ending of the run that staged it, which the chat stores;
  // false when no run in the chat staged it.
  const _noteRunChange = (
    diffId: string,
    change: "accepted" | "rejected" | "undone",
    step: number | null,
    label?: string,
  ): boolean => {
    try {
      return useAiStore().noteRunChange(diffId, change, step, ...(label ? [label] : []));
    } catch (err) {
      console.warn("ai-diff-store: useAiStore unavailable to mark the run's change", err);
      return true;
    }
  };

  /** The chat before a rejection, for the run its reason sends back to work. */
  const _chatSoFar = (
    note: string,
    flowId: number,
  ): { history?: AgentChatTurn[]; heldValues?: boolean } => {
    try {
      const { history, heldValues } = useAiStore().agentRequest(note, undefined, true, flowId);
      return { history, heldValues };
    } catch (err) {
      console.warn("ai-diff-store: useAiStore unavailable for the chat", err);
      return {};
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

  /** The "Applied" line and an error go: a new request, another flow, an undo or Clear. */
  const clearOutcome = (): void => {
    failure.value = null;
    lastApplyResult.value = null;
  };

  const clear = (): void => {
    cancel();
    _cancelStaleTimer();
    const shown = currentDiff.value;
    if (shown) _drop(shown.diff_id);
    clearOutcome();
    staleNotice.value = null;
    loading.value = false;
  };

  /** The user changed: nothing of the one before stays. */
  const reset = (): void => {
    waitingDiffs.value = [];
    clear();
    replacedDiffIds.value = [];
    undoneDiffIds.value = [];
    acceptedChanges.value = [];
    acceptedDiffIds.value = [];
    appliedNodeIds.value = {};
  };

  const setCurrentDiff = (diff: GraphDiffPayload): void => {
    // An accept or reject of another flow's change runs on.
    const busyWith = waitingDiffs.value.find((waiting) => waiting.diff_id === inflightDiff);
    if (!busyWith || busyWith.flow_id === diff.flow_id) cancel();
    _file(diff);
    clearOutcome();
  };

  /** A flow closed: its waiting change has nothing to go into, also not after a reload. */
  const dropFlow = (flowId: number): void => {
    const diff = diffOf(flowId);
    if (!diff) return;
    _drop(diff.diff_id);
    _clearAgentDiffPayload(diff.diff_id);
  };

  watch(() => [context.designerFlowId, context.flowId], clearOutcome, { flush: "sync" });

  /** The diff state as plain JSON; an in-flight request and the stale notice's timer stay here. */
  const exportState = (): DiffState =>
    toPlainJson({
      currentDiff: currentDiff.value,
      waitingDiffs: waitingDiffs.value,
      replacedDiffIds: replacedDiffIds.value,
      undoneDiffIds: undoneDiffIds.value,
      acceptedChanges: acceptedChanges.value,
      error: failure.value?.error ?? null,
      errorDiffId: failure.value?.diffId ?? null,
      lastApplyResult: lastApplyResult.value,
      acceptedDiffIds: acceptedDiffIds.value,
      appliedNodeIds: appliedNodeIds.value,
    });

  /** Takes another window's `exportState()`; false, changing nothing, when malformed. */
  const importState = (value: unknown): boolean => {
    const next = parseDiffState(value);
    if (next === null) return false;
    clear();
    waitingDiffs.value = next.waitingDiffs ?? [];
    replacedDiffIds.value = next.replacedDiffIds ?? [];
    undoneDiffIds.value = next.undoneDiffIds ?? [];
    acceptedChanges.value = next.acceptedChanges ?? [];
    failure.value = next.error ? { diffId: next.errorDiffId ?? null, error: next.error } : null;
    lastApplyResult.value = next.lastApplyResult;
    acceptedDiffIds.value = next.acceptedDiffIds;
    appliedNodeIds.value = next.appliedNodeIds;
    return true;
  };

  /** Move a staged diff's flow id when its flow gets a new id (e.g. Save As). */
  const rekeyFlow = (from: number, to: number): void => {
    if (!from || !to || from === to || to <= 0) return;
    waitingDiffs.value = waitingDiffs.value.map((diff) =>
      diff.flow_id === from ? { ...diff, flow_id: to } : diff,
    );
    acceptedChanges.value = acceptedChanges.value.map((change) =>
      change.flowId === from ? { ...change, flowId: to } : change,
    );
  };

  const _newController = (diffId: string | null): AbortController => {
    cancel();
    inflightDiff = diffId;
    const controller = new AbortController();
    inflight = controller;
    return controller;
  };

  // Returns the parsed error (or null on an AbortError) so callers can
  // branch on the kind without re-reading ``error.value`` — the indirection
  // through the ref defeats TS's flow narrowing inside catch blocks.
  const _handleError = (err: unknown, diffId: string | null): DiffStoreError | null => {
    if (isAbortError(err)) return null;
    const parsed: DiffStoreError =
      err instanceof AiDiffHttpError
        ? parseDiffErrorDetail(err.status, err.detail)
        : {
            kind: "http",
            status: 0,
            message: err instanceof Error ? err.message : String(err),
          };
    failure.value = { diffId, error: parsed };
    return parsed;
  };

  // Drop the agent store's persisted ``lastResult.diff_payload`` so the
  // next page refresh doesn't re-hydrate a diff that's already done with
  // (accepted, rejected, or lost on the backend). Lazy-resolved + try/catch
  // mirrors the existing posture in ``reject()`` for the agent store call.
  const _clearAgentDiffPayload = (diffId: string): void => {
    try {
      const agentStore = useAiAgentStore();
      const kept = agentStore.lastResult?.diff_payload as { diff_id?: unknown } | null | undefined;
      // Another flow's change is still waiting and comes back on a refresh.
      if (kept && kept.diff_id !== diffId) return;
      agentStore.clearLastResultDiffPayload();
    } catch (storeErr) {
      console.warn("ai-diff-store: clearLastResultDiffPayload unavailable", storeErr);
    }
  };

  // Backend says the diff is gone — clear local state and surface the
  // transient toast. Called from accept/reject catch blocks when
  // ``error.value?.kind === "not_found"``.
  const _handleStaleDiff = (lostDiffId: string): void => {
    _drop(lostDiffId);
    _setStaleNotice(STALE_NOTICE_MESSAGE);
    _clearAgentDiffPayload(lostDiffId);
    console.info("ai-diff-store: cleared stale diff", lostDiffId);
  };

  const stage = async (request: StageDiffRequest): Promise<void> => {
    const controller = _newController(null);
    loading.value = true;
    clearOutcome();
    try {
      const response = await stageDiff(request, controller.signal);
      _file(synthesiseDiffFromStageRequest(request, response.diff_id));
    } catch (err) {
      _handleError(err, null);
    } finally {
      if (inflight === controller) inflight = null;
      loading.value = false;
    }
  };

  const accept = async (): Promise<void> => {
    const diff = currentDiff.value;
    if (diff === null) return;
    const controller = _newController(diff.diff_id);
    const openAtStart = openFlowId.value;
    loading.value = true;
    failure.value = null;
    try {
      const response = await acceptDiff(diff.diff_id, { flow_id: diff.flow_id }, controller.signal);
      // The route does not list changed steps; an accept applies the whole diff or nothing.
      const applied: AcceptDiffResponse = {
        ...response,
        modified_node_ids:
          response.modified_node_ids ?? diff.modifications.map((mod) => mod.node_id),
      };
      // The line belongs to the flow it was accepted in; the person went on to another meanwhile.
      if (openFlowId.value === openAtStart) lastApplyResult.value = applied;
      acceptedDiffIds.value = [...acceptedDiffIds.value, diff.diff_id];
      // core may renumber an addition whose id was taken since staging; the answer has the ids it used
      appliedNodeIds.value = {
        ...appliedNodeIds.value,
        [diff.diff_id]: response.applied_node_ids ?? [],
      };
      _drop(diff.diff_id);
      const step = answerStep(diff, response.applied_node_ids ?? []);
      const label = historyLabelOf(diff);
      acceptedChanges.value = [
        ...acceptedChanges.value,
        {
          diffId: diff.diff_id,
          flowId: diff.flow_id,
          label,
          answerStep: step,
        },
      ];
      const ofRun = _noteRunChange(diff.diff_id, "accepted", step, label);
      // Mirror the accept decision in the chat trail, with what the apply changed.
      _pushDecisionMessage("Accepted", `${appliedText(applied)}.`, ofRun);
      // Drop the persisted ``lastResult.diff_payload`` so a refresh after
      // a successful accept doesn't re-hydrate the (already-applied) diff.
      _clearAgentDiffPayload(diff.diff_id);
      // Core changed the graph; a window showing the flow reloads, ignoring a reload error.
      void assistantHost()
        .run({ type: "reloadFlow", flowId: diff.flow_id })
        .catch((reloadErr) => console.warn("ai-diff-store: requestReload failed", reloadErr));
    } catch (err) {
      const handled = _handleError(err, diff.diff_id);
      // On 409 drift the diff stays staged. On any other error we also
      // keep the diff so the user can retry without losing context —
      // the backend already rolled back the graph (per the apply
      // contract).
      // Exception: a 404 means the backend has lost the diff entirely
      // (typically: ``flowfile_core`` was restarted) — keeping it staged
      // would just guarantee another 404 on the next click. Clear it and
      // surface a toast.
      if (handled?.kind === "not_found") {
        _handleStaleDiff(diff.diff_id);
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
    const controller = _newController(diff.diff_id);
    loading.value = true;
    failure.value = null;
    try {
      await rejectDiff(diff.diff_id, controller.signal);
      const rejectedDiffId = diff.diff_id;
      _drop(diff.diff_id);
      lastApplyResult.value = null;
      const ofRun = _noteRunChange(diff.diff_id, "rejected", null);
      // Mirror the reject decision in the chat trail. The note is
      // load-bearing: it's the same string forwarded to the planner as
      // the synthetic followup user-turn, so showing it in the trail
      // keeps the chat and the agent's input view in sync. Empty note
      // → bare ``[Rejected]`` so the user still sees the decision
      // happened.
      const trimmedNote = (note ?? "").trim();
      const chat = _chatSoFar(trimmedNote, diff.flow_id);
      _pushDecisionMessage("Rejected", trimmedNote, ofRun);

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
        _clearAgentDiffPayload(diff.diff_id);
        // The reason goes to the run that staged this change and to no other: the current session, or
        // an earlier one still in the chat. A change neither staged ends at its rejection.
        const ofCurrentRun = agentStore.currentSessionId === diff.session_id;
        const ofEarlierRun = !ofCurrentRun && ofRun;
        const sid = ofCurrentRun || ofEarlierRun ? diff.session_id : null;
        const isResumable = ofEarlierRun
          ? agentStore.status !== "running" && agentStore.status !== "paused_drift"
          : agentStore.status === "completed" || agentStore.status === "awaiting_user_input";
        if (ofEarlierRun && isResumable && trimmedNote.length > 0) {
          agentStore.runFlowId = diff.flow_id;
        }
        // Without a reason the run ends at the rejection; only a reason sends it back to work.
        if (sid !== null && isResumable && trimmedNote.length > 0) {
          // Fire-and-forget — the SSE stream re-renders into agentStore.events.
          // ``await`` would serialise the next user click behind the resume
          // stream, but ``reject()`` is called from the AiDiffPanel's
          // synchronous click handler and we don't need the caller to block.
          void agentStore.resumeAfterReject(sid, trimmedNote, rejectedDiffId, chat);
        }
      }
    } catch (err) {
      const handled = _handleError(err, diff.diff_id);
      // 404 = the diff is gone server-side (e.g. backend restarted). Clear
      // local state so the user isn't stuck with a phantom panel that
      // 404s again on the next click.
      if (handled?.kind === "not_found") {
        _handleStaleDiff(diff.diff_id);
      }
    } finally {
      if (inflight === controller) inflight = null;
      loading.value = false;
    }
  };

  const _runOfHistoryStep = (
    flowId: number,
    action: HistoryAction,
    label: string | null,
  ): Omit<AcceptedChange, "flowId"> | null => {
    try {
      return useAiStore().runOfHistoryStep(flowId, action, label);
    } catch (err) {
      console.warn("ai-diff-store: useAiStore unavailable for the run undone", err);
      return null;
    }
  };

  /**
   * An undo or redo ran on a flow. When the step was an accepted change, its run reads undone, or
   * accepted again; `description` is the step's own, as core answers it. A change accepted before the
   * page was loaded again is known only from its run in the chat (`runOfHistoryStep`).
   */
  const noteHistoryStep = (
    flowId: number,
    action: HistoryAction,
    description: string | null,
  ): void => {
    clearOutcome();
    const own = (change: AcceptedChange): boolean =>
      change.flowId === flowId && change.label === description;
    const undone = (change: AcceptedChange): boolean => undoneDiffIds.value.includes(change.diffId);
    if (
      !acceptedChanges.value.some((change) => own(change) && undone(change) !== (action === "undo"))
    ) {
      const kept = _runOfHistoryStep(flowId, action, description);
      if (kept) {
        acceptedChanges.value = [
          ...acceptedChanges.value.filter((change) => change.diffId !== kept.diffId),
          { ...kept, flowId },
        ];
        undoneDiffIds.value = undoneDiffIds.value.filter((id) => id !== kept.diffId);
        if (action === "redo") undoneDiffIds.value = [...undoneDiffIds.value, kept.diffId];
      }
    }
    if (action === "undo") {
      const change = acceptedChanges.value.findLast(
        (accepted) => own(accepted) && !undone(accepted),
      );
      if (!change) return;
      undoneDiffIds.value = [...undoneDiffIds.value, change.diffId];
      _noteRunChange(change.diffId, "undone", null);
      return;
    }
    const diffId = undoneDiffIds.value.findLast((id) =>
      acceptedChanges.value.some((change) => change.diffId === id && own(change)),
    );
    const change = acceptedChanges.value.find((accepted) => accepted.diffId === diffId);
    if (!change) return;
    undoneDiffIds.value = undoneDiffIds.value.filter((id) => id !== change.diffId);
    _noteRunChange(change.diffId, "accepted", change.answerStep);
  };

  // In its own window the assistant hears of the app window's undos and redos here, its own among them.
  watch(
    () => context.historyStep?.seq,
    () => {
      const step = context.historyStep;
      if (step && inPopout()) noteHistoryStep(step.flowId, step.action, step.description);
    },
    { flush: "sync" },
  );

  /**
   * Takes back the open flow's last change, as the toolbar's Undo does, whoever made it: `nothing` when
   * there was none, `failed` when it could not be, or when `only` names a flow that is not the open one.
   */
  const undoLastChange = async (only?: number): Promise<"done" | "nothing" | "failed"> => {
    const flowId = openFlowId.value;
    if (flowId === null || (only !== undefined && only !== flowId)) return "failed";
    try {
      await assistantHost().run({ type: "undoLastChange", flowId });
      return "done";
    } catch (err) {
      if (err instanceof Error && err.message === NOTHING_TO_UNDO) return "nothing";
      console.warn("ai-diff-store: undo failed", err);
      return "failed";
    }
  };

  return {
    // state
    currentDiff,
    waitingDiffs,
    failure,
    replacedDiffIds,
    undoneDiffIds,
    acceptedChanges,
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
    reset,
    clearOutcome,
    diffOf,
    dropFlow,
    noteHistoryStep,
    undoLastChange,
    cancel,
    dismissStaleNotice,
  };
});
