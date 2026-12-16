// One test session for the Node Designer: the header, the graph and the Test dock share it.
import { computed, effectScope, ref, watch } from "vue";
import { useNodeDesignerStore } from "@/stores/node-designer-store";
import type { FileColumn } from "../../../components/nodes/baseNode/nodeInterfaces";
import {
  columnDataToTable,
  emptyTable,
  sampleColumnsToFileColumns,
  tableToColumnData,
  tableToRawData,
  type SampleTable,
} from "../sampleData";
import { dryRunCustomNode, type DryRunBody } from "../../../api/nodeDesigner";
import type { ExampleInput } from "../designerState";
import { inputPorts } from "../inputPorts";
import { KernelApi } from "@/api/kernel.api";
import type { KernelInfo } from "@/types";
import { useKernelMatch } from "@/composables/useKernelMatch";
import { pickAutoSelect, sortKernelsByMatch } from "@/components/kernel/kernelMatch";
import type { UpgradePhase } from "@/components/kernel/kernelActions";

type DryRunTest = ReturnType<typeof create>;

let singleton: DryRunTest | null = null;

const MATCH_DEBOUNCE_MS = 500;

function create() {
  const store = useNodeDesignerStore();

  // One SampleTable per input port, seeded from example_inputs when present.
  const tables = ref<SampleTable[]>([]);
  const activeInput = ref(0);
  // Only an explicit toggle or edit should write examples. Opening a node must
  // never write the previous draft's test settings back into the new one.
  const saveWithNode = computed({
    get: () => store.designerState.example_inputs !== null,
    set: (enabled: boolean) => {
      if (enabled) persistExampleInputs();
      else {
        store.designerState.example_inputs = null;
        store.designerState.example_settings = null;
      }
    },
  });

  const inputCount = computed(() => Math.max(0, store.designerState.number_of_inputs));
  const ports = computed(() =>
    inputPorts(inputCount.value, store.designerState.input_labels, tables.value),
  );
  const hasParameters = computed(() => store.sections.some((s) => s.components.length > 0));

  // Kernel-environment nodes run the test in a Docker kernel (which has their pip
  // deps), not the worker. The chosen kernel is session-local to the designer —
  // seeded from the node's legacy kernel_id, never written back onto the candidate.
  const isKernelEnv = computed(() => store.environment.kind === "kernel");
  const kernels = ref<KernelInfo[]>([]);
  const kernelsLoading = ref(false);
  const dockerError = ref(false);
  const kernelsAvailable = computed(() => !dockerError.value);
  const selectedKernelId = ref<string | null>(store.environment.default_kernel_id ?? null);

  // Live-designer dependency matching: ranks kernels against the pip deps the
  // author is editing right now (not a saved snapshot of the node).
  const { matches, suggestion, matchLoading, matchUnavailable, matchFor, refreshMatch } =
    useKernelMatch();
  const upgradePhase = ref<UpgradePhase | null>(null);
  const deps = computed(() => (isKernelEnv.value ? store.environment.dependencies : []));
  const hasDeps = computed(() => deps.value.length > 0);
  const nodeDisplayName = computed(() => store.designerState.node_name.trim() || "custom-node");
  const sortedKernels = computed(() => sortKernelsByMatch(kernels.value, matches.value));
  const selectedMatch = computed(() => matchFor(selectedKernelId.value));
  const hasFullMatch = computed(() => matches.value.some((m) => m.level === "full"));

  async function loadKernels() {
    kernelsLoading.value = true;
    try {
      kernels.value = await KernelApi.getAll();
      dockerError.value = false;
      // Drop a stale selection so ensureSelection can re-pick a valid kernel.
      if (selectedKernelId.value && !kernels.value.some((k) => k.id === selectedKernelId.value)) {
        selectedKernelId.value = null;
      }
    } catch {
      kernels.value = [];
      dockerError.value = true;
    } finally {
      kernelsLoading.value = false;
    }
  }

  // Prefer a full dependency match when nothing is selected; first kernel otherwise.
  function ensureSelection() {
    if (selectedKernelId.value || !kernels.value.length) return;
    selectedKernelId.value = pickAutoSelect(matches.value, kernels.value) ?? kernels.value[0].id;
  }

  async function refreshKernels() {
    await Promise.all([loadKernels(), refreshMatch(deps.value, nodeDisplayName.value)]);
    ensureSelection();
  }

  // Column-driven controls (ColumnSelector, IncomingColumns selects) preview against
  // the first sample input's columns, mirroring the Form-tab live preview.
  const paramColumnTypes = computed<FileColumn[]>(() =>
    sampleColumnsToFileColumns(tables.value[0]?.columns ?? []),
  );
  const paramColumns = computed<string[]>(() => paramColumnTypes.value.map((c) => c.name));

  function seedTables() {
    const count = inputCount.value;
    const examples = store.designerState.example_inputs;
    const next: SampleTable[] = [];
    for (let i = 0; i < count; i++) {
      const example = examples?.[i];
      next.push(example ? columnDataToTable(example.data) : emptyTable());
    }
    tables.value = next;
    selectInput(activeInput.value);
  }

  function snapshotSettings(): Record<string, Record<string, unknown>> {
    return JSON.parse(JSON.stringify(store.previewValues));
  }

  function persistExampleInputs() {
    const examples: ExampleInput[] = tables.value.map((t) => ({ data: tableToColumnData(t) }));
    store.designerState.example_inputs = examples;
    store.designerState.example_settings = snapshotSettings();
  }

  /** Stores a port's table; an edit from another draft or a removed port is dropped. */
  function setTable(index: number, table: SampleTable, draftId = store.draftId) {
    if (draftId !== store.draftId || index < 0 || index >= tables.value.length) return;
    tables.value[index] = table;
    if (saveWithNode.value) persistExampleInputs();
  }

  function selectInput(index: number) {
    activeInput.value = Math.min(Math.max(0, index), Math.max(0, inputCount.value - 1));
  }

  // A kernel node cannot run in the worker, so it waits for a kernel to be chosen.
  const canRun = computed(
    () => !store.dryRun.running && !(isKernelEnv.value && !selectedKernelId.value),
  );

  async function run() {
    // Switching drafts replaces this object. Late responses belong only to the old draft.
    const runState = store.dryRun;
    if (runState.running) return;
    store.resultOpen = true;
    // Typed RawData (not bare {col: values}) so the grid's dtypes survive the wire —
    // JSON can't distinguish 21 from 21.0, so a float column would otherwise arrive mixed.
    const sampleInputs = tables.value.map((t) => tableToRawData(t));
    const body: DryRunBody = {
      settings_values: snapshotSettings(),
      sample_inputs: sampleInputs.length ? sampleInputs : null,
      row_limit: 100,
      timeout_seconds: 30,
    };
    if (store.codeOnly) body.code = store.codeText;
    else body.designer_state = store.designerState;
    if (isKernelEnv.value) body.kernel_id = selectedKernelId.value;

    runState.running = true;
    runState.error = null;
    try {
      const result = await dryRunCustomNode(body);
      if (store.dryRun !== runState) return;
      runState.result = result;
      if (saveWithNode.value) persistExampleInputs();
    } catch (err: unknown) {
      const e = err as { response?: { data?: { detail?: string } }; message?: string };
      runState.error = e.response?.data?.detail || e.message || "Dry run failed";
      runState.result = null;
    } finally {
      runState.running = false;
      // The run may have started/warmed the kernel, so refresh the list — otherwise
      // the picker keeps showing the stale state from the initial load.
      if (store.dryRun === runState && isKernelEnv.value) void refreshKernels();
    }
  }

  // Detached scope so these watchers live for the app, not the first mounting component.
  const scope = effectScope(true);
  scope.run(() => {
    seedTables();
    // Re-seed only on a new definition. Resizing keeps existing ports intact.
    watch([() => store.designerState, () => store.draftId], () => {
      activeInput.value = 0;
      selectedKernelId.value = store.environment.default_kernel_id ?? null;
      seedTables();
      if (isKernelEnv.value) {
        void refreshKernels();
      }
    });
    watch(inputCount, (count) => {
      if (count === tables.value.length) return;
      tables.value = Array.from(
        { length: count },
        (_, index) => tables.value[index] ?? emptyTable(),
      );
      selectInput(activeInput.value);
      if (saveWithNode.value) persistExampleInputs();
    });
    // Load kernels + match once a node needs one; re-seed the selection from the node's id.
    watch(
      isKernelEnv,
      (needsKernel) => {
        if (needsKernel) {
          const seed = store.environment.default_kernel_id;
          if (seed) selectedKernelId.value = seed;
          void refreshKernels();
        }
      },
      { immediate: true },
    );
    // Re-match while the author edits the dependency chips; debounced so
    // mid-typing keystrokes don't spam the endpoint. Stale replies are dropped
    // by useKernelMatch's own sequence guard.
    let matchDebounce: ReturnType<typeof setTimeout> | null = null;
    watch(
      () => deps.value.join("\n"),
      () => {
        if (matchDebounce) clearTimeout(matchDebounce);
        matchDebounce = setTimeout(() => {
          void refreshMatch(deps.value, nodeDisplayName.value);
        }, MATCH_DEBOUNCE_MS);
      },
    );
  });

  return {
    tables,
    ports,
    activeInput,
    selectInput,
    saveWithNode,
    inputCount,
    hasParameters,
    paramColumns,
    paramColumnTypes,
    setTable,
    run,
    canRun,
    isKernelEnv,
    kernels,
    kernelsLoading,
    kernelsAvailable,
    selectedKernelId,
    refreshKernels,
    deps,
    hasDeps,
    nodeDisplayName,
    suggestion,
    matchLoading,
    matchUnavailable,
    matchFor,
    sortedKernels,
    selectedMatch,
    hasFullMatch,
    upgradePhase,
  };
}

export function useDryRunTest(): DryRunTest {
  if (!singleton) singleton = create();
  return singleton;
}
