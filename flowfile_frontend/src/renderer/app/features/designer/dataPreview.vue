<template>
  <!-- Loading Spinner -->
  <div v-if="isLoading" class="spinner-overlay">
    <div class="spinner"></div>
  </div>

  <!-- Table Container -->
  <div v-show="!isLoading" class="table-container" :data-node-id="currentNodeId">
    <FailureCard
      v-if="failedRow"
      :row="failedRow"
      compact
      class="dp-failure"
      :class="{ 'dp-failure--fill': failureFills }"
    />
    <div v-if="previewFailed" class="dp-empty" role="status">
      <span class="material-icons dp-empty-icon" aria-hidden="true">cloud_off</span>
      <p class="dp-empty-title">Couldn't load this data</p>
      <p>Something went wrong while reading the preview.</p>
      <el-button
        size="small"
        data-testid="retry-preview"
        @click="currentNodeId != null && downloadData(currentNodeId)"
      >
        Retry preview
      </el-button>
    </div>
    <div v-else-if="currentNodeId == null" class="dp-empty">
      <span class="material-icons dp-empty-icon" aria-hidden="true">ads_click</span>
      <p class="dp-empty-title">No node selected</p>
      <p>Click a node on the canvas to see its data here.</p>
    </div>
    <template v-else>
      <!-- Tab Bar (only when artifacts exist for the node) -->
      <div v-if="nodeArtifacts" class="preview-tabs">
        <button
          class="preview-tab"
          :class="{ active: activeTab === 'data' }"
          @click="activeTab = 'data'"
        >
          Data
        </button>
        <button
          class="preview-tab"
          :class="{ active: activeTab === 'artifacts' }"
          @click="activeTab = 'artifacts'"
        >
          Artifacts
          <span class="dp-tab-badge">{{
            nodeArtifacts.published_count +
            nodeArtifacts.consumed_count +
            nodeArtifacts.deleted_count
          }}</span>
        </button>
      </div>

      <!-- Data Tab Content -->
      <div
        v-show="activeTab === 'data'"
        class="dp-tab-content"
        :class="{ 'dp-tab-content--fit': failureFills }"
      >
        <!-- Output selector for multi-output nodes -->
        <div v-if="hasMultipleOutputs" class="output-selector">
          <span class="output-selector__label">Output:</span>
          <button
            v-for="output in nodeOutputs"
            :key="output.id"
            class="output-selector__button"
            :class="{ active: output.id === selectedOutputHandle }"
            :title="output.title"
            @click="selectOutput(output.id)"
          >
            <span
              v-if="output.title && output.label && output.title !== output.label"
              class="output-selector__letter"
              >{{ output.label }}</span
            >
            <span class="output-selector__name">{{
              output.title || output.label || output.id
            }}</span>
          </button>
        </div>

        <!-- Table or map, for a result with a geometry column -->
        <div v-if="canShowMap" class="output-selector" data-testid="preview-view-selector">
          <span class="output-selector__label">View:</span>
          <button
            v-for="view in PREVIEW_VIEWS"
            :key="view.id"
            class="output-selector__button"
            :class="{ active: activeView === view.id }"
            :data-testid="`preview-view-${view.id}`"
            @click="viewMode = view.id"
          >
            <span class="material-icons output-selector__icon" aria-hidden="true">{{
              view.icon
            }}</span>
            <span class="output-selector__name">{{ view.label }}</span>
          </button>
        </div>

        <div v-if="hiddenColumnCount > 0" class="dp-column-limit-warning" role="status">
          <span class="material-icons dp-column-limit-warning__icon">warning_amber</span>
          <span>
            This table has more columns than the preview supports. Showing the first
            {{ formatCount(MAX_PREVIEW_COLUMNS) }} of
            {{ formatCount(MAX_PREVIEW_COLUMNS + hiddenColumnCount) }} columns to keep the app
            responsive. With this many columns you may run into performance issues.
          </span>
        </div>

        <!-- AG Grid -->
        <ag-grid-vue
          v-show="!failureFills && activeView === 'table'"
          ref="gridComponentRef"
          :default-col-def="defaultColDef"
          :column-defs="columnDefs"
          :suppress-field-dot-notation="true"
          class="ag-theme-balham dp-grid"
          :class="{ 'dp-grid--collapsed': showFetchButton }"
          :row-data="rowData"
          :overlay-no-rows-template="overlayNoRowsTemplate"
          row-selection="multiple"
          :rows-multi-select-with-click="true"
          :context="gridContext"
          @grid-ready="onGridReady"
          @body-scroll="onBodyScroll"
          @column-resized="closeStatsPanel"
          @column-moved="closeStatsPanel"
          @selection-changed="selectedCount = gridApi?.getSelectedNodes().length ?? 0"
        />

        <PreviewMap
          v-if="activeView === 'map' && currentNodeId != null"
          :flow-id="props.flowId || nodeStore.flow_id"
          :node-id="currentNodeId"
          :output-handle="selectedOutputHandle"
          :refresh-key="mapRefreshKey"
        />

        <div v-if="showFetchButton" class="dp-empty dp-empty--row" data-testid="fetch-data-section">
          <span class="material-icons dp-empty-icon" aria-hidden="true">table_view</span>
          <p v-if="failureFills">Fix the error, then fetch the data again.</p>
          <p v-else>
            <span class="dp-empty-title">No data to show yet.</span>
            Fetch runs this node and the nodes before it.
          </p>
          <el-button
            :type="failureFills ? undefined : 'primary'"
            size="small"
            data-testid="fetch-data"
            :loading="nodeStore.isRunning || isFetching"
            :disabled="nodeStore.isRunning || isFetching"
            @click="handleFetchData"
          >
            {{ nodeStore.isRunning || isFetching ? "Fetching…" : "Fetch data" }}
          </el-button>
        </div>
        <div v-if="dataAvailable && activeView === 'table'" class="dp-status-bar">
          <span class="dp-status-text">
            <span v-if="staleNote" class="dp-stale" :title="staleNote.title">
              <span class="material-icons" aria-hidden="true">{{ staleNote.icon }}</span>
              {{ staleNote.text }}
            </span>
            <span class="dp-counts">
              Showing {{ formatCount(sampleRowCount) }} of {{ formatCount(dataLength) }} rows ·
              {{ formatCount(columnLength) }} columns
            </span>
          </span>
          <TableExportMenu
            :selected-count="selectedCount"
            :row-count="dataLength"
            :column-count="columnLength"
            :table-disabled="
              dataPreview?.has_run_with_current_setup
                ? null
                : 'Run the flow to export this node\'s current result.'
            "
            :busy="exportBusy"
            @copy="onExportCopy"
            @download="onExportDownload"
          />
        </div>
      </div>

      <!-- Artifacts Tab Content -->
      <ArtifactsPanel
        v-if="activeTab === 'artifacts' && nodeArtifacts"
        :summary="nodeArtifacts"
        :flow-id="props.flowId || nodeStore.flow_id"
      />
    </template>
  </div>

  <!-- Column stats popover: teleported so AG Grid header virtualization can't
       tear it down; anchored to the rect captured at ⓘ-click time. Mounting
       waits out a grace window so a fast reply opens it in its final state. -->
  <Teleport to="body">
    <ColumnStatsPanel
      v-if="statsPanelOpen && activeStatsColumn && statsAnchorRect"
      :column-name="activeStatsColumn"
      :data-type="activeStatsSchema?.data_type"
      :semantic-type="activeStatsSchema?.semantic_type"
      :stats="statsData"
      :loading="statsLoading"
      :error-kind="statsErrorKind"
      :error-detail="statsErrorDetail"
      :anchor-rect="statsAnchorRect"
      @close="closeStatsPanel"
      @retry="onStatsRetry"
    />
  </Teleport>
</template>

<script setup lang="ts">
// TODO(refactor): large component. Plan to extract:
//   - DataTabs.vue, OutputSelector.vue
//   - useTableData composable: AG Grid setup + refresh
import { ref, onMounted, onUnmounted, computed, watch } from "vue";
import ArtifactsPanel from "./ArtifactsPanel.vue";
import FailureCard from "./editor/FailureCard.vue";
import debounce from "lodash/debounce";
import { ElMessage } from "element-plus";
import { TableExample, FileColumn } from "../../components/nodes/baseNode/nodeInterfaces";
import TableExportMenu from "../../components/common/TableExportMenu/TableExportMenu.vue";
import { NodeApi, blobErrorDetail } from "../../api/node.api";
import { cellValueFormatter } from "../../utils/cellFormat";
import { copyTextEverywhere, parseCsvText } from "../../utils/clipboardUtils";
import {
  DOWNLOAD_DEFAULT_ROWS,
  buildDelimited,
  copyRows,
  rowsForCellCap,
  saveCsv,
} from "../../utils/tableExport";
import { geometryCellFormatter, isGeometryColumn } from "../../utils/geometry";
import { useNodeStore } from "../../stores/column-store";
import { useFlowStore } from "../../stores/flow-store";
import { useResultsStore } from "../../stores/results-store";
import { useDrawerStore } from "../../stores/drawer-store";
import { useFlowExecution } from "./composables/useFlowExecution";
import ColumnStatsHeader from "./dataPreview/ColumnStatsHeader.vue";
import GeometryCellRenderer from "./dataPreview/GeometryCellRenderer.vue";
import ColumnStatsPanel from "./dataPreview/ColumnStatsPanel.vue";
import PreviewMap from "./dataPreview/PreviewMap.vue";
import { formatCount, totalRowCount } from "./dataPreview/columnQuality";
import { MAX_PREVIEW_COLUMNS, limitPreviewColumns } from "./dataPreview/columnLimit";
import { classifyStatsError, statsCacheKey, type StatsVerdict } from "./dataPreview/statsRequest";
import { AgGridVue } from "@ag-grid-community/vue3";
import { GridApi, BodyScrollEvent } from "@ag-grid-community/core";
import { ModuleRegistry } from "@ag-grid-community/core";
import { ClientSideRowModelModule } from "@ag-grid-community/client-side-row-model";
import { DEFAULT_OUTPUT_HANDLE } from "../../utils/outputHandle";
import type { NodeHandle } from "../../types/flow.types";
import "@ag-grid-community/styles/ag-grid.css";
import "@ag-grid-community/styles/ag-theme-balham.css";

ModuleRegistry.registerModules([ClientSideRowModelModule]);

const isLoading = ref(false);
// Same-node reload: the old rows stay on screen, marked as possibly outdated.
const refreshing = ref(false);
const previewFailed = ref(false);
let requestVersion = 0;
let disposed = false;
const activeTab = ref<"data" | "artifacts">("data");
const flowStore = useFlowStore();
const rowData = ref<Record<string, any>[] | Record<string, never>>([]);
const showTable = ref(false);
const nodeStore = useNodeStore();
const dataPreview = ref<TableExample>();
const dataAvailable = ref(false);
// null ⇒ the backend doesn't know the total row count (shown as "? rows").
const dataLength = ref<number | null>(null);
const columnLength = ref(0);
const hiddenColumnCount = ref(0);
const gridApi = ref<GridApi | null>(null);
// Component ref on <ag-grid-vue> — `.value.$el` gives us this grid's root DOM
// node so the window-level Cmd+C/A handler can scope itself to *this* grid
// instead of any element matching `.ag-theme-balham`.
const gridComponentRef = ref<{ $el?: HTMLElement } | null>(null);
const columnDefs = ref([{}]);
const showFetchButton = ref(false);
// True from the moment Fetch Data is clicked until the grid is reloaded, so the
// button can't be clicked again in the gap between run-complete and data landing.
const isFetching = ref(false);
const currentNodeId = ref<number | null>(null);
const selectedOutputHandle = ref<string>(DEFAULT_OUTPUT_HANDLE);

const PREVIEW_VIEWS = [
  { id: "table", label: "Table", icon: "table_rows" },
  { id: "map", label: "Map", icon: "map" },
] as const;
// The view the person picked; it is kept across nodes and falls back to the table where there is no geometry.
const viewMode = ref<"table" | "map">("table");
const mapRefreshKey = ref(0);
const canShowMap = computed(
  () => dataAvailable.value && (dataPreview.value?.table_schema ?? []).some(isGeometryColumn),
);
const activeView = computed(() => (canShowMap.value ? viewMode.value : "table"));

// Available output handles for the currently previewed node: the host's `outputs` when it has no
// canvas (the Data window), else the VueFlow node's data.outputs (useDragAndDrop's buildOutputHandles).
const nodeOutputs = computed((): Array<{ id: string; label?: string; title?: string }> => {
  if (currentNodeId.value == null) return [];
  if (props.outputs) return props.outputs;
  const vfInstance = flowStore.vueFlowInstance;
  if (!vfInstance) return [];
  const vfNode = vfInstance.findNode(String(currentNodeId.value));
  return (vfNode?.data?.outputs as Array<{ id: string; label?: string; title?: string }>) ?? [];
});

const hasMultipleOutputs = computed(() => nodeOutputs.value.length > 1);

async function selectOutput(handle: string) {
  if (handle === selectedOutputHandle.value) return;
  isLoading.value = true;
  selectedOutputHandle.value = handle;
  if (currentNodeId.value != null) {
    await downloadData(currentNodeId.value);
  }
}

interface Props {
  hideTitle?: boolean;
  flowId?: number;
  // The node to preview (null ⇒ "select a step" placeholder). Reactive: the
  // dock just binds this; no imperative downloadData() call from the host.
  nodeId?: number | null;
  // Bump to force a re-fetch of the same node (e.g. re-clicking an empty node).
  refreshToken?: number;
  requestedHandle?: string;
  graphVersion?: number;
  // Only fetch while the Data tab is actually shown (the host gates this).
  active?: boolean;
  // The node's output handles when there is no canvas to read them from (the Data window).
  outputs?: NodeHandle[];
}

const props = withDefaults(defineProps<Props>(), {
  hideTitle: true,
  flowId: undefined,
  nodeId: null,
  refreshToken: 0,
  requestedHandle: undefined,
  graphVersion: 0,
  active: true,
  outputs: undefined,
});

// Use the flow execution composable with persistent polling for node fetches.
// Getter form so Save As re-keying nodeStore.flow_id doesn't leave us polling
// the old (template) id.
const { triggerNodeFetch, isPollingActive } = useFlowExecution(
  () => props.flowId || nodeStore.flow_id,
  { interval: 2000, enabled: true },
  {
    persistPolling: true, // Keep polling even when component unmounts
    pollingKey: `table_flow_${props.flowId || nodeStore.flow_id}`,
  },
);

const overlayNoRowsTemplate = computed(() => {
  if (showFetchButton.value) {
    return "<span></span>";
  }
  // Return undefined to use AG-Grid's default "No Rows To Show" message
  return undefined;
});

const resultsStore = useResultsStore();
const drawerStore = useDrawerStore();

// Why the data is missing: this node failed, or its data was opened from a failure with no room beside.
const failedRow = computed(() => {
  const nodeId = props.nodeId;
  if (nodeId == null) return null;
  const fromFailure = props.flowId ? undefined : drawerStore.previewFromFailure;
  // The dock already shows that failure beside the data.
  if (fromFailure != null && drawerStore.failureBesideActive) return null;
  const row = resultsStore.getNodeResult(props.flowId || nodeStore.flow_id, fromFailure ?? nodeId);
  if (!row || row.success !== false || row.is_running || row.skipped || row.cancelled) return null;
  return row;
});
// The failure explains the missing data: it takes the room, and a fetch is no longer the next step.
const failureFills = computed(
  () => failedRow.value?.node_id === props.nodeId && showFetchButton.value,
);

const staleNote = computed(() => {
  if (nodeStore.isRunning)
    return {
      icon: "history",
      text: "Showing data from the last run while the flow runs",
      title: "This is the data the node made last time. It updates when the run finishes.",
    };
  if (refreshing.value)
    return {
      icon: "sync",
      text: "Updating · this data may be outdated",
      title: "Loading the latest data for this node.",
    };
  if (dataPreview.value && !dataPreview.value.has_run_with_current_setup)
    return {
      icon: "history",
      text: "Settings changed since this data was made",
      title: "Run the flow or fetch this node again to see data for the current settings.",
    };
  return null;
});

const nodeArtifacts = computed(() => {
  if (currentNodeId.value == null) return null;
  return flowStore.getNodeArtifactSummary(currentNodeId.value);
});

watch(
  () => currentNodeId.value,
  () => {
    activeTab.value = "data";
  },
);

// If the current node's output set shrinks (e.g. user removed a split) and the
// previously selected handle no longer exists, fall back to the default so the
// next preview fetch isn't sent with a stale handle.
watch(
  () => nodeOutputs.value.map((o) => o.id).join(","),
  () => {
    if (
      selectedOutputHandle.value !== DEFAULT_OUTPUT_HANDLE &&
      !nodeOutputs.value.some((o) => o.id === selectedOutputHandle.value)
    ) {
      selectedOutputHandle.value = DEFAULT_OUTPUT_HANDLE;
      if (props.active && props.nodeId != null) {
        isLoading.value = true;
        debouncedDownload(props.nodeId);
      }
    }
  },
);

// No `filter`: the header menu (and its column filter) was deliberately dropped.
const defaultColDef = {
  editable: true,
  sortable: true,
  resizable: true,
  headerComponent: ColumnStatsHeader,
};

const exportColumns = () =>
  (columnDefs.value as Array<{ field?: string }>).flatMap((c) => (c?.field ? [c.field] : []));

const selectedCount = ref(0);
const exportBusy = ref(false);
const copyRowCap = computed(() => rowsForCellCap(columnLength.value));

async function fetchExport(format: "csv" | "tsv", limit: number): Promise<Blob | null> {
  const nodeId = currentNodeId.value;
  if (nodeId == null) return null;
  exportBusy.value = true;
  try {
    return await NodeApi.exportNodeData(props.flowId || nodeStore.flow_id, nodeId, {
      outputHandle: selectedOutputHandle.value,
      format,
      limit,
    });
  } catch (error) {
    ElMessage.error((await blobErrorDetail(error)) ?? "Could not export the data.");
    return null;
  } finally {
    exportBusy.value = false;
  }
}

async function onExportCopy(scope: "selection" | "table") {
  if (scope === "selection")
    return copyRows(exportColumns(), gridApi.value?.getSelectedRows() ?? []);
  const total = dataLength.value;
  const blob = await fetchExport("tsv", copyRowCap.value);
  if (!blob) return;
  // Re-quote the worker's always-quoted TSV the way selection copy does.
  const [header = [], ...cells] = parseCsvText((await blob.text()).replace(/\n$/, ""), "tab");
  const rows = cells.map((r) => Object.fromEntries(header.map((h, i) => [h, r[i]])));
  await copyRows(header, rows, total ?? rows.length);
}

async function onExportDownload() {
  const nodeId = currentNodeId.value;
  const total = dataLength.value;
  const blob = await fetchExport("csv", DOWNLOAD_DEFAULT_ROWS);
  if (!blob) return;
  const partial = total == null || total > DOWNLOAD_DEFAULT_ROWS;
  await saveCsv(blob, `node_${nodeId}${partial ? `_first_${DOWNLOAD_DEFAULT_ROWS}` : ""}.csv`);
}

const onGridReady = (params: { api: GridApi }) => {
  gridApi.value = params.api;

  if (showFetchButton.value) {
    gridApi.value.hideOverlay();
  }
};

// --- Column statistics popover state.
// The panel is owned here (not by the header cells — AG Grid virtualizes and
// destroys those); the anchor rect is captured at ⓘ-click time. statsCache is
// cleared whenever the preview reloads, since that's exactly when stats go stale.
const statsCache = new Map<string, StatsVerdict>();
const activeStatsColumn = ref<string | null>(null);
const statsAnchorRect = ref<DOMRect | null>(null);
const statsData = ref<FileColumn | null>(null);
const statsLoading = ref(false);
const statsErrorKind = ref<"not-run" | "error" | null>(null);
const statsErrorDetail = ref<string | null>(null);
let statsRequestSeq = 0;

// Grace window before the popover appears: a reply that beats it opens the panel
// straight into its final body, so a fast 409 never flashes a skeleton.
const STATS_OPEN_DELAY_MS = 120;
// activeStatsColumn means "the user asked for this column" (set synchronously,
// so toggle-off and outside-click still work); this means "the panel is mounted".
const statsPanelOpen = ref(false);
let statsOpenTimer: ReturnType<typeof setTimeout> | null = null;

function clearStatsOpenTimer() {
  if (statsOpenTimer !== null) {
    clearTimeout(statsOpenTimer);
    statsOpenTimer = null;
  }
}

function scheduleStatsPanelOpen() {
  clearStatsOpenTimer();
  statsOpenTimer = setTimeout(() => {
    statsOpenTimer = null;
    statsPanelOpen.value = true;
  }, STATS_OPEN_DELAY_MS);
}

function openStatsPanelNow() {
  clearStatsOpenTimer();
  statsPanelOpen.value = true;
}

const activeStatsSchema = computed(() =>
  dataPreview.value?.table_schema?.find((c) => c.name === activeStatsColumn.value),
);

const sampleRowCount = computed(() => (Array.isArray(rowData.value) ? rowData.value.length : 0));

function onRequestColumnStats(columnName: string, anchorRect: DOMRect) {
  const wasActive = activeStatsColumn.value === columnName;
  // Switching columns re-runs the open sequence, so the panel never shows one
  // column's body under another's title.
  closeStatsPanel();
  if (wasActive) return;
  activeStatsColumn.value = columnName;
  statsAnchorRect.value = anchorRect;
  void fetchColumnStats(columnName);
}

function applyStatsVerdict(verdict: StatsVerdict) {
  if (verdict.kind === "ok") {
    statsData.value = verdict.stats;
    statsErrorKind.value = null;
    statsErrorDetail.value = null;
    // The stats pass counted the whole table — fill in an unknown footer count.
    if (dataLength.value == null) dataLength.value = totalRowCount(verdict.stats);
  } else {
    statsData.value = null;
    statsErrorKind.value = "not-run";
    statsErrorDetail.value = verdict.detail;
  }
  statsLoading.value = false;
}

async function fetchColumnStats(columnName: string) {
  const nodeId = currentNodeId.value;
  if (nodeId == null) return;
  const seq = ++statsRequestSeq;
  const cacheKey = statsCacheKey(nodeId, selectedOutputHandle.value, columnName);
  const cached = statsCache.get(cacheKey);
  if (cached) {
    applyStatsVerdict(cached);
    openStatsPanelNow();
    return;
  }
  statsLoading.value = true;
  statsErrorKind.value = null;
  statsErrorDetail.value = null;
  statsData.value = null;
  scheduleStatsPanelOpen();
  try {
    const stats = await NodeApi.getColumnStats(
      props.flowId || nodeStore.flow_id,
      nodeId,
      columnName,
      selectedOutputHandle.value,
    );
    if (seq !== statsRequestSeq) return;
    const verdict: StatsVerdict = { kind: "ok", stats };
    statsCache.set(cacheKey, verdict);
    applyStatsVerdict(verdict);
  } catch (error) {
    if (seq !== statsRequestSeq) return;
    const failure = classifyStatsError(error);
    if (failure.kind === "not-run") {
      const verdict: StatsVerdict = { kind: "not-run", detail: failure.detail };
      statsCache.set(cacheKey, verdict);
      applyStatsVerdict(verdict);
    } else {
      // Transient: not cached, so Retry stays meaningful.
      statsErrorKind.value = "error";
      statsErrorDetail.value = null;
    }
  } finally {
    if (seq === statsRequestSeq) {
      statsLoading.value = false;
      openStatsPanelNow();
    }
  }
}

function onStatsRetry() {
  if (activeStatsColumn.value) void fetchColumnStats(activeStatsColumn.value);
}

function closeStatsPanel() {
  statsRequestSeq += 1;
  clearStatsOpenTimer();
  statsPanelOpen.value = false;
  activeStatsColumn.value = null;
  statsAnchorRect.value = null;
  statsData.value = null;
  statsLoading.value = false;
  statsErrorKind.value = null;
  statsErrorDetail.value = null;
}

function clearColumnStats() {
  statsCache.clear();
  closeStatsPanel();
}

// Header cells reach the panel through grid context (see ColumnStatsHeader.vue).
const gridContext = { onRequestColumnStats };

function onBodyScroll(event: BodyScrollEvent) {
  // Horizontal scroll moves the header cells away from the captured anchor.
  if (event.direction === "horizontal") closeStatsPanel();
}

async function downloadData(nodeId: number) {
  if (disposed || nodeId !== props.nodeId || !props.active) return;
  const version = ++requestVersion;
  const flowId = nodeStore.flow_id;
  const handle = selectedOutputHandle.value;
  clearColumnStats();
  // Spinner only when the node actually changes; a same-node refresh updates in
  // place so it doesn't blank-and-reappear (flicker).
  const isNodeSwitch = nodeId !== currentNodeId.value;
  try {
    if (isNodeSwitch) {
      isLoading.value = true;
      refreshing.value = false;
    }
    showFetchButton.value = false;
    currentNodeId.value = nodeId;

    const resp = await nodeStore.getTableExample(flowId, nodeId, handle);
    if (
      version !== requestVersion ||
      flowId !== nodeStore.flow_id ||
      nodeId !== props.nodeId ||
      handle !== selectedOutputHandle.value
    )
      return;
    previewFailed.value = !resp;
    if (!resp) {
      rowData.value = [];
      dataPreview.value = undefined;
      dataAvailable.value = false;
      showTable.value = false;
      return;
    }

    dataPreview.value = resp;
    const limited = limitPreviewColumns(resp.table_schema ?? [], resp.data ?? []);
    hiddenColumnCount.value = limited.hiddenColumnCount;
    columnDefs.value = limited.columns.map((item) => {
      const isGeometry = isGeometryColumn(item);
      return {
        field: item.name,
        headerName: item.name,
        resizable: true,
        headerComponentParams: { dataType: item.data_type, semanticType: item.semantic_type },
        valueFormatter: isGeometry ? geometryCellFormatter : cellValueFormatter,
        cellRenderer: isGeometry ? GeometryCellRenderer : undefined,
      };
    });

    if (resp.has_example_data === false) {
      showFetchButton.value = true;
      rowData.value = [];
      showTable.value = true;
      dataAvailable.value = false;
    } else {
      rowData.value = limited.rows;
      mapRefreshKey.value += 1;
      dataLength.value = resp.number_of_records;
      columnLength.value = resp.number_of_columns;
      showTable.value = true;
      dataAvailable.value = true;
      showFetchButton.value = false;
    }
  } finally {
    if (version === requestVersion) {
      isLoading.value = false;
      refreshing.value = false;
    }
  }
}

async function handleFetchData() {
  const nodeId = currentNodeId.value;
  if (nodeId == null || isFetching.value || isPollingActive(`node_${nodeId}`)) return;

  // The fetch's own completion settles this, also after a status retry.
  isFetching.value = true;
  let reloading = false;
  try {
    await triggerNodeFetch(nodeId, {
      focusResultPanels: false,
      onComplete: async () => {
        reloading = true;
        try {
          if (props.nodeId != null) await downloadData(props.nodeId);
        } finally {
          isFetching.value = false;
        }
      },
    });
  } catch (error) {
    console.error("Error fetching data:", error);
  } finally {
    // The settings save or start request may have been refused.
    if (!reloading && !isPollingActive(`node_${nodeId}`)) isFetching.value = false;
  }
}

function removeData() {
  previewFailed.value = false;
  refreshing.value = false;
  dataPreview.value = undefined;
  clearColumnStats();
  isLoading.value = false;
  rowData.value = [];
  showTable.value = false;
  dataAvailable.value = false;
  dataLength.value = null;
  hiddenColumnCount.value = 0;
  columnDefs.value = [{}];
  showFetchButton.value = false;
  currentNodeId.value = null;
}

// Reactive entry point: the host binds :node-id / :refresh-token / :active and we
// load (or clear) accordingly. Debounced so rapid node clicks coalesce into one
// fetch; gated on `active` so we don't fetch while another tab (e.g. Logs) is shown.
const debouncedDownload = debounce((id: number) => downloadData(id), 150);
function markReloading() {
  if (dataAvailable.value && !previewFailed.value) refreshing.value = true;
  else isLoading.value = true;
}
watch(
  () =>
    [
      props.nodeId,
      props.refreshToken,
      props.active,
      props.requestedHandle,
      props.graphVersion,
    ] as const,
  ([id, token, , handle], previous) => {
    requestVersion++;
    if (id !== previous?.[0] || handle !== previous?.[3] || (handle && token !== previous?.[1])) {
      selectedOutputHandle.value = handle ?? DEFAULT_OUTPUT_HANDLE;
      isLoading.value = true;
    }
    if (props.nodeId == null) {
      debouncedDownload.cancel();
      removeData();
      return;
    }
    if (props.active) {
      // Raise the spinner up-front on a node switch so the debounce window never
      // flashes the previous node's data (or the placeholder) before loading.
      const reload = !previous?.[2] || props.graphVersion !== previous?.[4];
      if (props.nodeId !== currentNodeId.value) isLoading.value = true;
      else if (reload) markReloading();
      debouncedDownload(props.nodeId);
    } else {
      debouncedDownload.cancel();
    }
  },
  { immediate: true },
);

const windowKeyHandler = async (e: KeyboardEvent) => {
  const mod = e.ctrlKey || e.metaKey;
  if (!mod) return;

  const key = e.key.toLowerCase();
  if (key !== "c" && key !== "a") return;

  const target = e.target as HTMLElement | null;
  // Don't fight the browser when the user is in a text input or editor.
  if (
    target &&
    (target.tagName === "INPUT" || target.tagName === "TEXTAREA" || target.isContentEditable)
  ) {
    return;
  }
  // Only act when focus is inside *this* grid — scope by component-rooted DOM
  // node, not by theme class, so a second AG Grid mounted elsewhere doesn't
  // co-fire. If the API isn't ready yet, the grid isn't usable; bail rather
  // than swallow the user's keystroke.
  if (!gridApi.value) return;
  const gridRoot = gridComponentRef.value?.$el;
  if (!gridRoot || !target || !gridRoot.contains(target)) return;

  if (key === "a") {
    gridApi.value.selectAll();
    e.preventDefault();
    return;
  }

  // Cmd/Ctrl+C → copy selected rows as TSV.
  const selected = gridApi.value.getSelectedRows();
  if (!selected.length) return;

  const tsv = buildDelimited(exportColumns(), selected, "\t");
  if (!tsv) return;

  // preventDefault must run before the await (post-await it's a no-op and the
  // copy event would fall through to the canvas's document-level handler).
  e.preventDefault();
  await copyTextEverywhere(tsv);
};

// Dismiss the stats panel on Escape or any press outside it. Capture-phase
// mousedown so a click that AG Grid swallows still closes the panel; clicks on
// an ⓘ button are left to onRequestColumnStats (which toggles).
const statsOutsideHandler = (e: MouseEvent) => {
  if (!activeStatsColumn.value) return;
  const target = e.target as HTMLElement | null;
  if (target?.closest(".column-stats-panel") || target?.closest(".dp-col-header__info")) return;
  closeStatsPanel();
};

const statsKeyHandler = (e: KeyboardEvent) => {
  if (e.key === "Escape" && activeStatsColumn.value) closeStatsPanel();
};

// A window resize reflows the grid, so the click-captured anchor rect is stale.
const statsResizeHandler = () => {
  if (activeStatsColumn.value) closeStatsPanel();
};

// The table endpoint describes the current node, never a historical report.
watch(
  () => nodeStore.isRunning,
  (running, wasRunning) => {
    if (wasRunning && !running) {
      clearColumnStats();
      if (props.active && props.nodeId != null && !isFetching.value && !props.flowId) {
        requestVersion++;
        markReloading();
        debouncedDownload(props.nodeId);
      }
    }
  },
);

onMounted(() => {
  window.addEventListener("keydown", windowKeyHandler);
  window.addEventListener("keydown", statsKeyHandler);
  window.addEventListener("mousedown", statsOutsideHandler, true);
  window.addEventListener("resize", statsResizeHandler);
});

onUnmounted(() => {
  disposed = true;
  requestVersion++;
  window.removeEventListener("keydown", windowKeyHandler);
  window.removeEventListener("keydown", statsKeyHandler);
  window.removeEventListener("mousedown", statsOutsideHandler, true);
  window.removeEventListener("resize", statsResizeHandler);
  clearStatsOpenTimer();
  debouncedDownload.cancel();
});
</script>

<style>
.spinner-overlay {
  position: absolute;
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  background-color: var(--color-background-primary);
  opacity: 0.9;
  display: flex;
  justify-content: center;
  align-items: center;
  z-index: 1000;
}

.spinner {
  width: 50px;
  height: 50px;
  border: 5px solid var(--color-border-primary);
  border-top: 5px solid var(--color-accent);
  border-radius: 50%;
  animation: spin 1s linear infinite;
}

@keyframes spin {
  0% {
    transform: rotate(0deg);
  }
  100% {
    transform: rotate(360deg);
  }
}

.table-container {
  display: flex;
  flex-direction: column;
  height: 100%;
  width: 100%;
  position: relative;
}

/* Friendly empty states: no node, no data yet, preview unreadable. */
.dp-empty {
  flex: 1;
  min-height: 0;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  gap: 6px;
  padding: 16px;
  text-align: center;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm, 13px);
}

.dp-empty-icon {
  font-size: 32px;
  color: var(--color-text-tertiary, var(--color-text-secondary));
  opacity: 0.7;
}

.dp-empty p {
  margin: 0;
  max-width: 360px;
  line-height: 1.45;
}

.dp-empty .dp-empty-title {
  color: var(--color-text-primary);
  font-weight: 600;
}

.dp-empty .el-button {
  margin-top: 6px;
}

/* Beside the column headers: one line, so a short dock still shows the button. */
.dp-empty--row {
  flex-direction: row;
  flex-wrap: wrap;
  align-content: flex-start;
  padding: 10px 16px;
  gap: 8px;
}

.dp-empty--row .dp-empty-icon {
  font-size: 20px;
}

.dp-empty--row p {
  max-width: none;
  text-align: left;
}

.dp-empty--row .el-button {
  margin-top: 0;
}

.dp-failure {
  flex-shrink: 0;
  max-height: 45%;
  overflow: auto;
  border-bottom: 1px solid var(--color-border-primary);
}

.dp-failure--fill {
  flex: 1 1 auto;
  max-height: none;
}

/* The grid fills the dock via flex (not an absolute px height), so it tracks
   dock resizes and leaves room for the status bar / fetch section below. */
.dp-grid {
  width: 100%;
  flex: 1 1 0;
  min-height: 0;
}

/* Before a fetch the header row still shows the node's columns. */
.dp-grid--collapsed {
  flex: 0 0 40px;
}

.dp-column-limit-warning {
  flex-shrink: 0;
  display: flex;
  align-items: flex-start;
  gap: 6px;
  padding: 6px 10px;
  border-bottom: 1px solid var(--color-warning);
  background: var(--color-warning-light);
  color: var(--color-text-primary);
  font-size: 12px;
  line-height: 1.4;
}

.dp-column-limit-warning__icon {
  font-size: 16px;
  color: var(--color-warning);
}

.dp-status-bar {
  flex-shrink: 0;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 3px 10px;
  border-top: 1px solid var(--color-border-primary);
  background: var(--color-background-secondary);
  color: var(--color-text-secondary);
  font-size: 11px;
}

.dp-status-text {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
}

.dp-counts {
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
}

.dp-stale {
  display: inline-flex;
  align-items: center;
  gap: 3px;
  padding: 0 6px;
  border-radius: 8px;
  background: var(--color-warning-light);
  color: var(--color-warning-dark);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.dp-stale .material-icons {
  font-size: 13px;
}

/* AG Grid Theme Customization */
.ag-theme-balham {
  max-width: 100%;
  position: relative;
  --ag-background-color: var(--color-background-primary);
  --ag-odd-row-background-color: var(--color-background-primary);
  --ag-row-background-color: var(--color-background-primary);
  --ag-header-background-color: var(--color-background-secondary);
  --ag-header-foreground-color: var(--color-text-primary);
  --ag-foreground-color: var(--color-text-primary);
  --ag-border-color: var(--color-border-primary);
  --ag-secondary-foreground-color: var(--color-text-secondary);
  --ag-row-hover-color: var(--color-background-hover);
  --ag-selected-row-background-color: var(--color-background-selected);
}

/* ============================================================
   Tab Bar
   ============================================================ */

.preview-tabs {
  display: flex;
  gap: 0;
  border-bottom: 1px solid var(--color-border-primary);
  background: var(--color-background-secondary);
  flex-shrink: 0;
}

.preview-tab {
  padding: 6px 14px;
  border: none;
  background: transparent;
  cursor: pointer;
  font-size: 12px;
  font-weight: 500;
  color: var(--color-text-secondary);
  border-bottom: 2px solid transparent;
  transition: all 0.15s ease;
  display: flex;
  align-items: center;
  gap: 5px;
}

.preview-tab:hover {
  color: var(--color-text-primary);
  background: var(--color-background-hover);
}

.preview-tab.active {
  color: var(--color-text-primary);
  border-bottom-color: var(--color-accent, #6366f1);
}

.dp-tab-badge {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  min-width: 16px;
  height: 16px;
  padding: 0 4px;
  border-radius: 8px;
  font-size: 10px;
  font-weight: 600;
  background: rgba(99, 102, 241, 0.15);
  color: #6366f1;
}

.dp-tab-content {
  flex: 1;
  min-height: 0;
  display: flex;
  flex-direction: column;
  position: relative;
}

.dp-tab-content--fit {
  flex: none;
}

/* ============================================================
   Output Selector (multi-output nodes)
   ============================================================ */

.output-selector {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 6px 10px;
  border-bottom: 1px solid var(--color-border-primary);
  background: var(--color-background-secondary);
  flex-shrink: 0;
  flex-wrap: wrap;
}

.output-selector__label {
  font-size: 11px;
  font-weight: 600;
  color: var(--color-text-secondary);
  text-transform: uppercase;
  letter-spacing: 0.05em;
  margin-right: 2px;
}

.output-selector__button {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 3px 8px;
  border: 1px solid var(--color-border-primary);
  border-radius: 4px;
  background: var(--color-background-primary);
  color: var(--color-text-secondary);
  font-size: 12px;
  cursor: pointer;
  transition: all 0.12s ease;
}

.output-selector__button:hover {
  background: var(--color-background-hover);
  color: var(--color-text-primary);
}

.output-selector__button.active {
  background: var(--color-accent, #6366f1);
  border-color: var(--color-accent, #6366f1);
  color: var(--color-text-inverse, #fff);
}

.output-selector__letter {
  display: inline-flex;
  justify-content: center;
  align-items: center;
  width: 18px;
  height: 18px;
  background: rgba(0, 0, 0, 0.08);
  border-radius: 3px;
  font-weight: 600;
  font-size: 11px;
}

.output-selector__button.active .output-selector__letter {
  background: rgba(255, 255, 255, 0.2);
}

.output-selector__name {
  font-weight: 500;
}

.output-selector__icon {
  font-size: 14px;
}
</style>
