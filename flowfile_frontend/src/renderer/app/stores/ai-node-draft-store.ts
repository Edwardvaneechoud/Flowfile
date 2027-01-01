/**
 * What AI node building does to the Node Designer's draft, in the window that holds the designer:
 * it reads the draft a turn sends, writes an applied proposal into it in place (same draft object,
 * id, file, hash and saved baseline), takes that back for Undo and lights what changed. The chat
 * and its cards may be in another window, so everything in and out is plain JSON, reached only
 * through the assistant host's `nodeDraft`. Saving stays the designer's own Save.
 */
import { defineStore } from "pinia";
import { computed, nextTick, ref, shallowRef, watch } from "vue";
import type {
  NodeDraftChange,
  NodeDraftStamp,
  NodeDraftTurnInput,
} from "../features/assistant/host/types";
import {
  applyInPlace,
  draftJson,
  handEdits,
  nodeJson,
  onTestSetupOf,
  selectionOf,
} from "../features/ai/nodeDesigner/nodeDesign";
import { useDryRunTest } from "../pages/nodeDesigner/composables/useDryRunTest";
import type {
  ComponentState,
  DesignerState,
  ExampleInput,
} from "../pages/nodeDesigner/designerState";
import type { DryRunResponse } from "../api/nodeDesigner";
import { hasSampleData } from "../pages/nodeDesigner/inputPorts";
import {
  columnDataToTable,
  tableToColumnData,
  type SampleTable,
} from "../pages/nodeDesigner/sampleData";
import { useNodeDesignerStore } from "./node-designer-store";

export const HIGHLIGHT_MS = 4000;
// The longest test error a turn may carry (core's `test_error`).
export const TEST_ERROR_MAX = 4000;

interface Applied {
  entryId: number;
  before: DesignerState;
  appliedJson: string;
  /** The draft's form and code with the Test dock's tables as Apply left them: a test run that writes the test
   * setup into the draft (Save test setup with node) is no hand edit, so Undo compares this. */
  undoKey: string;
  /** The Test dock's tables before a change that brought sample data, to put back on Undo. */
  tables: SampleTable[] | null;
  aiTables: Record<number, string>;
  /** The test values the change set (`section.control` → value as JSON) and what each held before. */
  settings: { section: string; control: string; value: string; before: unknown }[];
  aiSettings: Record<string, string>;
  /** Every control's test value before the change, for the controls Undo brings back. */
  preview: Record<string, Record<string, unknown>>;
}

export interface Highlight {
  controls: { section: string; control: string }[];
  lines: number[];
}

type PreviewValues = Record<string, Record<string, unknown>>;

/** What a failed Run test said, its traceback's end included; null for a passed or unfinished test. */
const failureOf = (run: {
  running: boolean;
  result: DryRunResponse | null;
  error: string | null;
}): string | null => {
  if (run.running) return null;
  if (run.error) return run.error.slice(0, TEST_ERROR_MAX);
  if (!run.result || run.result.success) return null;
  const said = (run.result.error ?? "The test failed.").slice(0, TEST_ERROR_MAX);
  const room = TEST_ERROR_MAX - said.length - 1;
  const trace = run.result.traceback?.trim();
  return trace && room > 0 ? `${said}\n${trace.slice(-room)}` : said;
};

const clone = <T>(value: T): T => JSON.parse(JSON.stringify(value)) as T;

const holdsRows = (example: ExampleInput | null | undefined): boolean =>
  !!example && Object.values(example.data).some((values) => values.length > 0);

export const useAiNodeDraftStore = defineStore("ai-node-draft", () => {
  const applied = shallowRef<Applied | null>(null);
  const highlight = ref<Highlight | null>(null);
  // The Test dock's tables the AI wrote and the person left as they are, by input, as JSON.
  let aiTables: Record<number, string> = {};
  // The test values the AI set, by `section.control`, as JSON.
  let aiSettings: Record<string, string> = {};
  let highlightTimer: ReturnType<typeof setTimeout> | null = null;

  const designer = () => useNodeDesignerStore();

  // The form and code the last test ran on, so its error counts only while the draft is still that.
  let testedKey: string | null = null;
  watch(
    () => [designer().dryRun, designer().dryRun.running] as const,
    ([run, running], before) => {
      const seenLate = before === undefined && failureOf(run) !== null;
      if (running || seenLate) testedKey = nodeJson(designer().designerState);
    },
    { immediate: true, flush: "sync" },
  );

  /** The last Run test's error, while it is about the draft as it is now; else null. */
  function testError(): string | null {
    const failed = failureOf(designer().dryRun);
    return failed !== null && testedKey === nodeJson(designer().designerState) ? failed : null;
  }

  function forget() {
    applied.value = null;
    aiTables = {};
    aiSettings = {};
  }

  // Another draft: nothing kept for the old one applies to it.
  watch(() => designer().draftId, forget, { flush: "sync" });

  /** What the person changed by hand since the draft `sinceJson` held, else since the last applied change. */
  function editsSince(sinceJson: string | null): string[] {
    const since = sinceJson ?? applied.value?.appliedJson ?? null;
    if (!since) return [];
    return handEdits(JSON.parse(since) as DesignerState, designer().designerState);
  }

  /** The inputs whose Test table is still the starter grid, empty, or the AI's untouched sample. */
  function replaceableInputs(): number[] {
    const tables = useDryRunTest().tables.value;
    const count = Math.max(0, designer().designerState.number_of_inputs);
    const out: number[] = [];
    for (let i = 0; i < count; i++) {
      const table = tables[i];
      if (!hasSampleData(table) || aiTables[i] === JSON.stringify(table)) out.push(i);
    }
    return out;
  }

  /** Whether a control's test value is still the default, or the AI's own untouched one. */
  function settingReplaceable(comp: ComponentState, value: unknown, key: string): boolean {
    if (value === undefined) return true;
    const shown = JSON.stringify(value);
    return (
      shown === JSON.stringify(designer().defaultPreviewValue(comp)) || aiSettings[key] === shown
    );
  }

  /** The controls (`section.control`) whose test value a proposal may set. */
  function replaceableSettings(): string[] {
    const values = designer().previewValues;
    const out: string[] = [];
    for (const section of designer().designerState.sections) {
      for (const comp of section.components) {
        const key = `${section.name}.${comp.name}`;
        if (settingReplaceable(comp, values[section.name]?.[comp.name], key)) out.push(key);
      }
    }
    return out;
  }

  /** The draft as a turn gets it: with the Test dock's tables where the person filled one the draft does not
   * keep (Save test setup with node is off), so core keeps their rows and checks test settings against them. */
  function draftForTurn(): DesignerState {
    const state = JSON.parse(draftJson(designer().designerState)) as DesignerState;
    const count = Math.max(0, state.number_of_inputs);
    if (state.example_inputs !== null || replaceableInputs().length >= count) return state;
    const tables = useDryRunTest().tables.value;
    state.example_inputs = Array.from({ length: count }, (_, i) => ({
      data: hasSampleData(tables[i]) ? tableToColumnData(tables[i]) : {},
    }));
    return state;
  }

  /** The form, the code and the Test dock's tables, leaving out the test setup a test run writes into the draft. */
  function undoKey(): string {
    return JSON.stringify([nodeJson(designer().designerState), useDryRunTest().tables.value]);
  }

  /** The draft as one node turn sends it; null in code-only mode, which has no draft to build. */
  function turnInput(handEditsSince: string | null): NodeDraftTurnInput | null {
    const store = designer();
    if (store.codeOnly) return null;
    return {
      draftId: store.draftId,
      revision: store.revision,
      design: draftForTurn(),
      key: nodeJson(store.designerState),
      fileName: store.sourceFile,
      unsaved: store.isDirty,
      selection: selectionOf(
        store.sections,
        store.selectedSectionIndex,
        store.selectedComponentIndex,
      ),
      handEdits: editsSince(handEditsSince),
      replaceableInputs: replaceableInputs(),
      replaceableSettings: replaceableSettings(),
      testError: testError(),
    };
  }

  function stamp(): NodeDraftStamp | null {
    const store = designer();
    if (store.codeOnly) return null;
    return { draftId: store.draftId, key: nodeJson(store.designerState) };
  }

  /** Shows the candidate's sample data in the Test dock, for the inputs the person left to the AI, and
   * keeps the person's own tables in the draft. Runs after the input count's watcher settled. */
  function takeSamples(candidate: DesignerState, replaceable: Set<number>, oldCount: number) {
    const store = designer();
    const tables = useDryRunTest().tables.value;
    const examples = candidate.example_inputs ?? [];
    const kept: ExampleInput[] = [];
    for (let i = 0; i < tables.length; i++) {
      const example = examples[i];
      const own = i < oldCount && !replaceable.has(i);
      if (!own && holdsRows(example)) {
        tables[i] = columnDataToTable(example.data);
        aiTables[i] = JSON.stringify(tables[i]);
        kept.push({ data: clone(example.data) });
      } else {
        kept.push({ data: tableToColumnData(tables[i]) });
      }
    }
    if (candidate.example_inputs !== null) store.designerState.example_inputs = kept;
  }

  /** Shows the test values the candidate sets in the Test dock's settings, for controls the person left to
   * the AI, and answers what each held before. */
  function takeSettings(candidate: DesignerState, before: DesignerState, previous: PreviewValues) {
    const store = designer();
    const taken: Applied["settings"] = [];
    const earlier = before.example_settings ?? {};
    for (const [section, values] of Object.entries(candidate.example_settings ?? {})) {
      const comps = store.designerState.sections.find((s) => s.name === section)?.components ?? [];
      for (const [control, value] of Object.entries(values)) {
        const shown = JSON.stringify(value);
        if (JSON.stringify(earlier[section]?.[control]) === shown) continue;
        const comp = comps.find((c) => c.name === control);
        const bucket = store.previewValues[section];
        const key = `${section}.${control}`;
        if (!comp || !bucket || !settingReplaceable(comp, previous[section]?.[control], key))
          continue;
        taken.push({ section, control, value: shown, before: bucket[control] });
        bucket[control] = JSON.parse(shown);
        aiSettings[key] = shown;
      }
    }
    // The draft keeps the person's own test values and the AI's ones taken, as the Test dock now holds them.
    if (JSON.stringify(candidate.example_settings) !== JSON.stringify(before.example_settings)) {
      const kept = clone(earlier);
      for (const t of taken) (kept[t.section] ??= {})[t.control] = JSON.parse(t.value);
      store.designerState.example_settings = kept;
    }
    return taken;
  }

  /** Writes a proposal into the draft in place; false when the draft is no longer the one it was made for. */
  async function apply(change: NodeDraftChange): Promise<boolean> {
    const store = designer();
    const sent = JSON.parse(change.sentJson) as DesignerState;
    if (store.draftId !== change.draftId) return false;
    if (nodeJson(store.designerState) !== nodeJson(sent)) return false;
    const before = JSON.parse(draftJson(store.designerState)) as DesignerState;
    // A test run since the send may have written the test setup; the proposal's own tables and values go over it.
    const candidate = onTestSetupOf(change.candidate, sent, before);
    const samples =
      JSON.stringify(candidate.example_inputs ?? null) !==
      JSON.stringify(before.example_inputs ?? null);
    const test = samples ? useDryRunTest() : null;
    const tablesBefore = test ? clone(test.tables.value) : null;
    const aiTablesBefore = { ...aiTables };
    const replaceable = new Set(samples ? replaceableInputs() : []);
    const previewBefore = clone(store.previewValues);
    const aiSettingsBefore = { ...aiSettings };
    applyInPlace(store.designerState, candidate);
    store.syncPreviewValues();
    const settings = takeSettings(candidate, before, previewBefore);
    store.dryRun = { running: false, result: null, error: null };
    await nextTick();
    if (tablesBefore) takeSamples(candidate, replaceable, tablesBefore.length);
    applied.value = {
      entryId: change.entryId,
      before,
      appliedJson: draftJson(store.designerState),
      undoKey: undoKey(),
      tables: tablesBefore,
      aiTables: aiTablesBefore,
      settings,
      aiSettings: aiSettingsBefore,
      preview: previewBefore,
    };
    const review = change.review;
    if (review) {
      show(review);
      // A change to the code only is seen where the code is.
      if (!review.controls.length && review.lines.length) store.activeTab = "code";
    }
    return true;
  }

  /** Puts the draft back as it was before the change applied for `entryId`; false once it was edited since. */
  async function undo(entryId: number): Promise<boolean> {
    const last = applied.value;
    if (!last || last.entryId !== entryId) return false;
    const store = designer();
    if (undoKey() !== last.undoKey) return false;
    const after = JSON.parse(last.appliedJson) as DesignerState;
    const stayed = new Set(
      after.sections.flatMap((s) => s.components.map((c) => `${s.name}.${c.name}`)),
    );
    applyInPlace(store.designerState, last.before);
    store.syncPreviewValues();
    for (const [section, values] of Object.entries(last.preview)) {
      const bucket = store.previewValues[section];
      if (!bucket) continue;
      for (const [control, value] of Object.entries(values)) {
        // a control the change took away comes back with the test value it had
        if (control in bucket && !stayed.has(`${section}.${control}`)) bucket[control] = value;
      }
    }
    for (const set of last.settings) {
      const bucket = store.previewValues[set.section];
      // A test value the person changed since stays; a control the change added is gone already.
      if (bucket && JSON.stringify(bucket[set.control]) === set.value) {
        bucket[set.control] = set.before;
      }
    }
    store.dryRun = { running: false, result: null, error: null };
    await nextTick();
    if (last.tables) {
      useDryRunTest().tables.value = clone(last.tables);
      // The input count's watcher may have written the tables back meanwhile.
      applyInPlace(store.designerState, last.before);
    }
    aiTables = { ...last.aiTables };
    aiSettings = { ...last.aiSettings };
    applied.value = null;
    return true;
  }

  /** Whether Undo would still put back exactly what the last change replaced. */
  const undoable = computed(() => applied.value !== null && undoKey() === applied.value.undoKey);

  function show(next: Highlight) {
    highlight.value = next;
    if (highlightTimer) clearTimeout(highlightTimer);
    highlightTimer = setTimeout(() => {
      highlight.value = null;
      highlightTimer = null;
    }, HIGHLIGHT_MS);
  }

  return { highlight, undoable, turnInput, stamp, apply, undo, forget, show };
});
