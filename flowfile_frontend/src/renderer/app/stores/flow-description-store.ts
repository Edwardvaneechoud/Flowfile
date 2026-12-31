/**
 * The descriptions of the open flows, and the text a person is still writing.
 *
 * The designer reads a flow's settings on load, tab switch, undo, redo, a foreign change and save.
 * Each of those reads notes what it found here, so the About panel and the Flow Settings dialog
 * follow without a request of their own. Text being written is kept per flow, not per component:
 * a tab switch or a closed panel loses nothing, and both places show the same text.
 */
import { defineStore } from "pinia";
import { computed, ref, watch } from "vue";
import {
  AiDisabledError,
  FLOW_DESCRIPTION_SURFACE,
  draftFlowDescription,
  type DraftSource,
} from "../api/ai.api";
import { FlowApi } from "../api/flow.api";
import { isAbortError } from "../features/ai/frame/aiError";
import { mutationGeneration } from "../services/axios.config";
import type { FlowSettings } from "../types";
import { detailOf } from "../utils/apiDetail";
import { useAiSettingsStore } from "./ai-settings-store";
import { useFlowStore } from "./flow-store";

/** Core's limit and its sentence (`schemas/flow_description.py`). */
export const MAX_DESCRIPTION_LENGTH = 10_000;
export const DESCRIPTION_TOO_LONG = "A flow description can hold at most 10,000 characters.";

export const PANEL_OPEN_KEY = "flowfile.aboutFlow.open.v1";

/** What is known of an open flow: its description and its catalog registration, if any. */
export interface FlowAbout {
  description: string;
  registrationId: number | null;
  /** What the catalog a working copy came from said of its last save; null for a flow kept here. */
  workingCopyNote: string | null;
}

/** Text being written for one flow. */
export interface DescriptionEdit {
  text: string;
  /** The stored text when the writing began, to tell a change made elsewhere. */
  base: string;
  /** The person's own texts AI drafts took the place of, the newest last. */
  replaced: string[];
  /** The last AI draft; text that still equals it is not the person's own. */
  drafted: string | null;
  drafting: boolean;
  saving: boolean;
  /** A failed save or draft, or a sentence. */
  error: object | string | null;
}

/** The key of an edit: one per open flow, one per catalog registration. */
export const flowKey = (flowId: number): string => `flow:${flowId}`;
export const registrationKey = (registrationId: number): string => `registration:${registrationId}`;

const readPanelOpen = (): boolean => {
  try {
    return globalThis.localStorage?.getItem(PANEL_OPEN_KEY) === "true";
  } catch {
    return false;
  }
};

export const useFlowDescriptionStore = defineStore("flow-description", () => {
  const flowStore = useFlowStore();

  const panelOpen = ref(readPanelOpen());
  watch(
    panelOpen,
    (open) => {
      try {
        localStorage.setItem(PANEL_OPEN_KEY, String(open));
      } catch {
        // Blocked storage: the panel just isn't remembered.
      }
    },
    { flush: "sync" },
  );

  // ----- what is stored -----
  const flows = ref<Record<number, FlowAbout>>({});
  const current = computed<FlowAbout | null>(() => flows.value[flowStore.flowId] ?? null);

  // Reads are numbered when they start, so a slow one never puts back an older text.
  let reads = 0;
  const newest = new Map<number, number>();
  const startRead = (): number => ++reads;

  /** Take what a settings answer says of its flow, unless a read that started later already did. */
  function note(settings: FlowSettings | null | undefined, read: number = startRead()): void {
    if (!settings || read < (newest.get(settings.flow_id) ?? 0)) return;
    newest.set(settings.flow_id, read);
    flows.value[settings.flow_id] = {
      description: settings.description ?? "",
      registrationId: settings.source_registration_id ?? null,
      workingCopyNote: settings.working_copy ? (settings.save_note ?? "") : null,
    };
  }

  async function refresh(flowId: number): Promise<void> {
    if (!(flowId > 0)) return;
    const read = startRead();
    note(await FlowApi.getFlowSettings(flowId), read);
  }

  /** Set the open flow's description, then show the undo step it made. */
  async function saveToFlow(flowId: number, text: string): Promise<void> {
    const settings = await FlowApi.setFlowDescription(flowId, text);
    note(settings);
    const generation = mutationGeneration();
    const history = await FlowApi.getHistoryStatus(flowId).catch(() => null);
    // A change sent meanwhile brings its own, newer history.
    if (history && generation === mutationGeneration()) flowStore.updateHistoryState(history);
  }

  /** The catalog changed a registration's description; its open flow took it too. */
  function noteRegistration(registrationId: number, description: string | null): void {
    for (const [id, about] of Object.entries(flows.value)) {
      if (about.registrationId !== registrationId) continue;
      newest.set(Number(id), startRead());
      about.description = description ?? "";
    }
  }

  // ----- what is being written -----
  const edits = ref<Record<string, DescriptionEdit>>({});
  const drafts = new Map<string, AbortController>();

  function startEdit(key: string, stored: string): DescriptionEdit {
    edits.value[key] ??= {
      text: stored,
      base: stored,
      replaced: [],
      drafted: null,
      drafting: false,
      saving: false,
      error: null,
    };
    return edits.value[key];
  }

  /** Whether text is being written for an open flow that a save or a close of it leaves out. */
  function unapplied(flowId: number): boolean {
    const edit = edits.value[flowKey(flowId)];
    return edit !== undefined && edit.text.trim() !== edit.base.trim();
  }

  /** Apply what is being written for an open flow; the reason when it could not be. */
  async function applyToFlow(flowId: number): Promise<string | null> {
    const key = flowKey(flowId);
    if (await applyEdit(key, (text) => saveToFlow(flowId, text))) return null;
    const reason = edits.value[key]?.error;
    return typeof reason === "string" ? reason : "Could not save the description. Try again.";
  }

  function stopDraft(key: string): void {
    drafts.get(key)?.abort();
    drafts.delete(key);
    const edit = edits.value[key];
    if (edit) edit.drafting = false;
  }

  /** Back to the stored text. */
  function cancelEdit(key: string): void {
    stopDraft(key);
    delete edits.value[key];
  }

  /** Store the text through `save`; a refusal keeps it, with the reason. */
  async function applyEdit(key: string, save: (text: string) => Promise<void>): Promise<boolean> {
    const edit = edits.value[key];
    if (!edit || edit.saving) return false;
    stopDraft(key);
    edit.saving = true;
    edit.error = null;
    try {
      await save(edit.text.trim());
      delete edits.value[key];
      return true;
    } catch (error) {
      edit.error = detailOf(error, "Could not save the description. Try again.");
      return false;
    } finally {
      edit.saving = false;
    }
  }

  /** Fill the text with a draft from the flow's steps. What the person had typed is kept in `replaced`. */
  async function draftWithAi(key: string, from: DraftSource, stored: string): Promise<void> {
    const aiSettings = useAiSettingsStore();
    const edit = startEdit(key, stored);
    stopDraft(key);
    const flight = new AbortController();
    drafts.set(key, flight);
    edit.drafting = true;
    edit.error = null;
    try {
      const { provider, model } = aiSettings.requestFor(FLOW_DESCRIPTION_SURFACE);
      const text = await draftFlowDescription({ from, provider, model }, flight.signal);
      if (drafts.get(key) !== flight) return;
      if (!text?.trim()) {
        edit.error = "The AI gave no text. Try again.";
        return;
      }
      const typed = edit.text.trim();
      if (typed && typed !== edit.base.trim() && edit.text !== edit.drafted) {
        edit.replaced.push(edit.text);
      }
      edit.text = text.trim();
      edit.drafted = edit.text;
    } catch (error) {
      if (drafts.get(key) !== flight || isAbortError(error)) return;
      if (error instanceof AiDisabledError) aiSettings.aiDisabled = true;
      edit.error = error as object;
    } finally {
      if (drafts.get(key) === flight) stopDraft(key);
    }
  }

  function putBack(key: string): void {
    const edit = edits.value[key];
    const text = edit?.replaced.pop();
    if (edit && text !== undefined) edit.text = text;
  }

  /** A Save As moved the flow to a new id: the text being written goes along. */
  function rekey(from: number, to: number): void {
    const edit = edits.value[flowKey(from)];
    if (from === to || !edit) return;
    stopDraft(flowKey(from));
    delete edits.value[flowKey(from)];
    edits.value[flowKey(to)] ??= edit;
  }

  return {
    panelOpen,
    flows,
    current,
    startRead,
    note,
    refresh,
    saveToFlow,
    noteRegistration,
    edits,
    startEdit,
    unapplied,
    applyToFlow,
    stopDraft,
    cancelEdit,
    applyEdit,
    draftWithAi,
    putBack,
    rekey,
  };
});
