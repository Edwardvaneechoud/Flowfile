// Pinia store for the settings-autocomplete surface (join-key suggestions).
//
// Distinct from the chat store because cancellation semantics differ —
// chat cancels per-message (long-running stream); a join-key request is a
// short fast JSON call. Sharing one AbortController across surfaces would
// mean a chat send aborts an in-flight join-key suggestion fetch.
//
// The store doesn't cache results — suggestions are fire-and-forget with the
// requesting panel owning the rendered list. We only track the single
// in-flight controller so a fresh request can cancel its predecessor.

import { defineStore } from "pinia";
import { ref } from "vue";

import {
  fetchJoinKeySuggestions,
  AiDisabledError,
  JoinKeyAutocompleteRequest,
  JoinKeySuggestionsResponse,
} from "../api/ai.api";
import { useAiSettingsStore } from "./ai-settings-store";

const isAbortError = (err: unknown): boolean => {
  if (err instanceof DOMException && err.name === "AbortError") return true;
  if (err && typeof err === "object" && (err as { name?: string }).name === "CanceledError")
    return true;
  return false;
};

export const useAiAutocompleteStore = defineStore("aiAutocomplete", () => {
  // The most recent in-flight controller for the join-keys request.
  // Replacing it cancels the prior request.
  const inflight = ref<AbortController | null>(null);
  // Last error that wasn't a cancellation. Surfaced for debug; callers
  // treat these as "no AI suggestions this round" and fall back silently.
  const lastError = ref<unknown>(null);
  // A 503 turns AI off for every surface; callers read the settings store's flag.
  const aiSettings = useAiSettingsStore();

  const cancel = (): void => {
    if (inflight.value !== null) {
      inflight.value.abort();
      inflight.value = null;
    }
  };

  const _replaceController = (): AbortController => {
    cancel();
    const c = new AbortController();
    inflight.value = c;
    return c;
  };

  // Inject the user's provider + simple-tier model when the caller didn't
  // pin one. Join-key suggestions are a simple surface, so resolveSurface
  // routes them to the simple tier when split models is on (else the main
  // selection). ``Join.vue`` omits both, so this fills them.
  const _withDefaults = <
    T extends { provider?: string; model?: string | null; sendValues?: boolean },
  >(
    body: T,
  ): T => {
    const resolved = aiSettings.resolveSurface("settings_autocomplete");
    return {
      ...body,
      provider: body.provider ?? resolved.provider ?? undefined,
      model: body.model ?? resolved.model ?? undefined,
      sendValues: aiSettings.sendsData,
    };
  };

  const getJoinKeySuggestions = async (
    body: JoinKeyAutocompleteRequest,
  ): Promise<JoinKeySuggestionsResponse | null> => {
    const controller = _replaceController();
    try {
      const result = await fetchJoinKeySuggestions(_withDefaults(body), controller.signal);
      lastError.value = null;
      aiSettings.aiDisabled = false;
      return result;
    } catch (error) {
      if (isAbortError(error)) return null;
      if (error instanceof AiDisabledError) {
        aiSettings.aiDisabled = true;
        lastError.value = null;
        return null;
      }
      lastError.value = error;
      return null;
    } finally {
      if (inflight.value === controller) inflight.value = null;
    }
  };

  return {
    inflight,
    lastError,
    cancel,
    getJoinKeySuggestions,
  };
});
