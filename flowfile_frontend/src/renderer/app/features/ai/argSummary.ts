/**
 * Predicate for the chat-trail filter: true when an event should be
 * suppressed from the user-visible timeline.
 *
 * - ``op_kind === "meta"`` SUCCESSFUL events are LLM-internal routing
 *   (``flowfile.meta.pick_category`` ✓, ``classify_intent`` ✓,
 *   ``pick_node_type`` ✓, ``pick_upstream`` ✓) and never appear in
 *   the user's chat — the host renders the resulting state via
 *   ``stage_advanced`` events or by narrowing the catalog.
 * - ``op_kind === "meta"`` REJECTED events are the user's only
 *   debugging signal when the LLM mis-fills a meta tool — e.g.
 *   llama-70b emitting ``upstream_node_ids`` as a string. We MUST
 *   show them so the refusal_detail surfaces in the chat trail;
 *   otherwise the user sees only "Retrying step (attempt 1 of 3)"
 *   with no clue why.
 * - ``info`` events without a message are server housekeeping
 *   (e.g. resume re-snapshots) — UI doesn't need to surface them
 *   either.
 */
export const isAgentEventHidden = (
  kind: string,
  payload: Record<string, unknown> | null | undefined,
): boolean => {
  const opKind = payload && typeof payload.op_kind === "string" ? payload.op_kind : "";
  if (opKind === "meta" && kind !== "tool_call_rejected") return true;
  if (kind === "info") {
    const message = payload && typeof payload.message === "string" ? payload.message : "";
    if (!message) return true;
  }
  return false;
};
