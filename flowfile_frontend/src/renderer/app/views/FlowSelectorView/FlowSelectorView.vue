<template>
  <div class="flow-tabs-container">
    <div class="tab-strip">
      <button
        v-if="canScrollLeft"
        type="button"
        class="tab-scroll-btn left"
        aria-label="Scroll tabs left"
        title="More tabs"
        @click="scrollStrip(-1)"
      >
        <span class="material-icons">chevron_left</span>
      </button>
      <div
        ref="tabStrip"
        class="flow-tabs"
        @wheel="onTabStripWheel"
        @scroll.passive="updateOverflow"
      >
        <!-- trigger-keys=[] : the trigger's default keys include Space, and its keydown
             handler preventDefaults it — swallowing spaces typed in the rename input. -->
        <el-tooltip
          v-for="flow in flows"
          :key="flow.flow_id"
          placement="bottom"
          :show-after="400"
          :hide-after="0"
          :trigger-keys="[]"
        >
          <template #content>
            <div>{{ flow.display_name || flow.name }}</div>
            <div v-if="isDirty(flow.flow_id)" class="tooltip-dirty-line">● Unsaved changes</div>
            <div v-if="flow.save_note" class="tooltip-dirty-line">{{ flow.save_note }}</div>
          </template>
          <div
            class="flow-tab"
            :class="{ active: selectedFlowId === flow.flow_id, dirty: isDirty(flow.flow_id) }"
            @click="selectFlow(flow.flow_id)"
            @dblclick="startRename(flow.flow_id)"
            @contextmenu.prevent="openTabMenu($event, flow.flow_id)"
          >
            <div class="tab-content">
              <span
                v-if="nodeStore.isRunning && selectedFlowId === flow.flow_id"
                class="tab-spinner"
                aria-label="Running"
              ></span>
              <span v-else class="material-icons tab-icon" aria-hidden="true">account_tree</span>
              <!-- keydown.stop: typing must not reach the tooltip trigger or the
                   canvas/undo global shortcut handlers. -->
              <input
                v-if="renamingFlowId === flow.flow_id"
                :ref="setRenameInput"
                v-model="renameValue"
                class="tab-rename-input"
                @keydown.stop
                @keydown.enter.prevent="commitRename"
                @keydown.escape="cancelRename"
                @blur="commitRename"
                @click.stop
                @dblclick.stop
              />
              <span v-else class="tab-name">{{ flow.display_name || flow.name }}</span>
              <span
                v-if="flow.save_note"
                class="material-icons note-mark"
                data-testid="flow-tab-note"
                :aria-label="flow.save_note"
                >cloud_upload</span
              >
            </div>
            <span class="tab-indicator" @dblclick.stop>
              <span
                v-if="isDirty(flow.flow_id)"
                class="dirty-dot"
                aria-label="Unsaved changes"
              ></span>
              <span class="material-icons close-icon" @click.stop="confirmCloseTab(flow.flow_id)">
                close
              </span>
            </span>
          </div>
        </el-tooltip>
      </div>
      <button
        v-if="canScrollRight"
        type="button"
        class="tab-scroll-btn right"
        aria-label="Scroll tabs right"
        title="More tabs"
        @click="scrollStrip(1)"
      >
        <span class="material-icons">chevron_right</span>
      </button>
    </div>
    <el-dropdown
      class="new-flow-menu"
      trigger="click"
      placement="bottom-start"
      :hide-on-click="true"
      @command="onNewMenuCommand"
    >
      <button
        type="button"
        class="new-flow-tab"
        aria-label="New or open a flow"
        title="New or open a flow"
        data-tutorial="quick-create-btn"
      >
        <span class="material-icons" aria-hidden="true">add</span>
      </button>
      <template #dropdown>
        <el-dropdown-menu>
          <el-dropdown-item command="new" data-testid="new-flow-item">
            <span class="material-icons new-menu-icon">add</span>
            <span class="new-menu-label">New flow</span>
            <span class="new-menu-shortcut">{{ shortcutKeys("N") }}</span>
          </el-dropdown-item>
          <el-dropdown-item command="open" data-testid="open-flow-item">
            <span class="material-icons new-menu-icon">folder_open</span>
            <span class="new-menu-label">Open flow…</span>
            <span class="new-menu-shortcut">{{ shortcutKeys("O") }}</span>
          </el-dropdown-item>
          <el-dropdown-item command="location" divided data-tutorial="create-at-location-btn">
            <span class="material-icons new-menu-icon">create_new_folder</span>
            <span class="new-menu-label">Create at a location…</span>
          </el-dropdown-item>
          <el-dropdown-item command="alteryx">
            <span class="material-icons new-menu-icon">upload_file</span>
            <span class="new-menu-label">Import Alteryx workflow…</span>
            <span class="beta-badge">Beta</span>
          </el-dropdown-item>
        </el-dropdown-menu>
      </template>
    </el-dropdown>
  </div>

  <!-- Save Confirmation Modal -->
  <save-confirmation-modal
    ref="saveConfirmationModal"
    @save="handleSaveAndClose"
    @dont-save="handleCloseWithoutSaving"
    @cancelled="handleCloseCancelled"
  />

  <!-- Save Dialog -->
  <save-dialog
    ref="saveDialog"
    v-model:visible="saveDialogVisible"
    :flow-id="pendingCloseFlowId || 0"
    @save-complete="handleSaveComplete"
    @save-cancelled="handleSaveCancelled"
    @publish="handlePublishInstead"
  />

  <!-- Publish to hub, offered by the save dialog where the catalog is the hub's -->
  <hub-publish-dialog
    v-if="publishClose"
    v-model:visible="publishDialogVisible"
    :flow-id="publishClose.flowId"
    :hub-origin="publishClose.hubOrigin"
    :flow-name="publishClose.flowName"
    @published="handleClosePublished"
    @merged="handleCloseMerged"
    @open-flow="handleCloseOpenedFromHub"
    @update:visible="handlePublishDialogVisible"
  />

  <!-- Right-click context menu for flow tabs -->
  <Teleport to="body">
    <ContextMenu
      v-if="tabMenu"
      :position="{ x: tabMenu.x, y: tabMenu.y }"
      :options="tabMenuOptionsComputed"
      @select="onTabMenuSelect"
      @close="tabMenu = null"
    />
  </Teleport>
</template>

<script setup lang="ts">
import { ref, watch, onMounted, onBeforeUnmount, computed, nextTick } from "vue";
import { ElMessage } from "element-plus";
import { useNodeStore } from "../../stores/column-store";
import { useEditorStore } from "../../stores/editor-store";
import { useFlowSyncStore } from "../../stores/flow-sync-store";
import { useCatalogStore } from "../../stores/catalog-store";
import { flowKey, useFlowDescriptionStore } from "../../stores/flow-description-store";
import { useRecentFlows } from "../../composables/useRecentFlows";
import { FlowApi } from "../../api";
import type { FlowSettings } from "../../types";
import SaveDialog from "../../features/designer/components/SaveDialog.vue";
import HubPublishDialog from "../../features/designer/components/HubPublishDialog.vue";
import type { HubPublishResult } from "../../api/hubFlows.api";
import type { HubOrigin } from "../../types/flow.types";
import SaveConfirmationModal from "../DesignerView/SaveConfirmationModal.vue";
import ContextMenu from "../../components/common/ContextMenu/ContextMenu.vue";
import {
  computeCloseTargets,
  tabMenuOptions,
  withSettings,
  type TabCloseAction,
} from "./flowTabActions";
import { overflowState, stripMetrics, wheelScrollDelta } from "./flowTabScroll";
import { IS_MAC, MODIFIER_LABEL } from "../../utils/shortcuts";

const getAllFlows = FlowApi.getAllFlows;

const props = defineProps({
  onFlowChange: {
    type: Function,
    required: false,
    default: null,
  },
});

const emit = defineEmits([
  "flow-changed",
  "close-tab",
  "close-tabs",
  "flow-renamed",
  "create-flow",
  "open-dialog",
  "create-at-location",
  "import-alteryx",
  "refresh-flow",
]);

const NEW_MENU_EVENTS = {
  new: "create-flow",
  open: "open-dialog",
  location: "create-at-location",
  alteryx: "import-alteryx",
} as const;

const shortcutKeys = (key: string) =>
  IS_MAC ? `${MODIFIER_LABEL}${key}` : `${MODIFIER_LABEL}+${key}`;

const onNewMenuCommand = (command: keyof typeof NEW_MENU_EVENTS) => {
  emit(NEW_MENU_EVENTS[command]);
};

// State
const flows = ref<FlowSettings[]>([]);
const selectedFlowId = ref<number | null>(null);
const nodeStore = useNodeStore();
const editorStore = useEditorStore();
const catalogStore = useCatalogStore();
const descriptions = useFlowDescriptionStore();
const { renameFlow: renameRecentFlow, reconcileWithCatalog } = useRecentFlows();
const saveDialogVisible = ref(false);
const pendingCloseFlowId = ref<number | null>(null);
const isLoading = ref(false);

// Inline rename
const renamingFlowId = ref<number | null>(null);
const renameValue = ref("");
const renameSeed = ref("");
const renameInput = ref<HTMLInputElement | null>(null);
// Function ref: template refs inside v-for collect into arrays; only one rename
// input exists at a time, so capture it directly.
const setRenameInput = (el: unknown) => {
  renameInput.value = (el as HTMLInputElement) ?? null;
};

// Tab context menu
const tabMenu = ref<{ flowId: number; x: number; y: number } | null>(null);

// Overflow scrolling: the strip hides its scrollbar, so translate vertical
// wheel deltas into horizontal scroll, keep the active tab in view, and show
// edge arrows whenever tabs are clipped on that side.
const tabStrip = ref<HTMLElement | null>(null);
const canScrollLeft = ref(false);
const canScrollRight = ref(false);
let stripObserver: ResizeObserver | null = null;

const updateOverflow = () => {
  const strip = tabStrip.value;
  if (!strip) return;
  const state = overflowState(stripMetrics(strip));
  canScrollLeft.value = state.left;
  canScrollRight.value = state.right;
};

const scrollStrip = (direction: -1 | 1) => {
  const strip = tabStrip.value;
  if (!strip) return;
  strip.scrollBy({ left: direction * strip.clientWidth * 0.6, behavior: "smooth" });
};

const onTabStripWheel = (event: WheelEvent) => {
  const strip = tabStrip.value;
  if (!strip) return;
  const delta = wheelScrollDelta(event, stripMetrics(strip));
  if (delta === null) return;
  event.preventDefault();
  strip.scrollLeft += delta;
};

const scrollActiveTabIntoView = () => {
  nextTick(() => {
    const active = tabStrip.value?.querySelector<HTMLElement>(".flow-tab.active");
    active?.scrollIntoView({ block: "nearest", inline: "nearest" });
  });
};

// Bulk close (Close Others / All / Left / Right)
const bulkQueue = ref<number[]>([]);
const decidedCloseIds = ref<number[]>([]);
const bulkActive = ref(false);

const isDirty = (flowId: number): boolean => {
  const flow = flows.value.find((f) => f.flow_id === flowId);
  return flow?.has_unsaved_changes === true;
};

// Refresh dirty state for a single flow from the backend, mutating the local
// flows[] entry in place so the tab bar re-renders.
const refreshDirtyState = async (flowId: number | null) => {
  if (flowId === null || flowId < 0) return;
  try {
    const read = descriptions.startRead();
    const settings = await FlowApi.getFlowSettings(flowId);
    if (!settings) return;
    descriptions.note(settings, read);
    const idx = flows.value.findIndex((f) => f.flow_id === flowId);
    if (idx !== -1) {
      flows.value[idx] = withSettings(flows.value[idx], settings);
    }
  } catch (err) {
    // Non-critical: tab dot may be stale until the next refresh
    console.debug("refreshDirtyState failed for flow", flowId, err);
  }
};

// Debounce helper — coalesces rapid mutation events into a single refresh.
// Captures the flow id at schedule time so a tab-switch mid-debounce doesn't
// refresh the wrong flow.
let dirtyRefreshTimer: ReturnType<typeof setTimeout> | null = null;
const scheduleDirtyRefresh = () => {
  const flowId = selectedFlowId.value;
  if (dirtyRefreshTimer) clearTimeout(dirtyRefreshTimer);
  dirtyRefreshTimer = setTimeout(() => {
    refreshDirtyState(flowId);
  }, 400);
};

const saveConfirmationModal = ref<InstanceType<typeof SaveConfirmationModal> | null>(null);
const saveDialog = ref<InstanceType<typeof SaveDialog> | null>(null);

const selectedFlow = computed(
  () => flows.value.find((flow) => flow.flow_id === selectedFlowId.value) || null,
);

let flowsLoad: Promise<void> | null = null;
let flowsReload = false;

// A load asked for during a load runs once more after it: a `closed` mid-load needs the newer list.
const loadFlows = (): Promise<void> => {
  if (flowsLoad) {
    flowsReload = true;
    return flowsLoad;
  }
  flowsLoad = (async () => {
    do {
      flowsReload = false;
      await fetchFlows();
    } while (flowsReload);
  })().finally(() => {
    flowsLoad = null;
  });
  return flowsLoad;
};

const fetchFlows = async () => {
  try {
    isLoading.value = true;
    const read = descriptions.startRead();
    const flowsData = await getAllFlows();
    flows.value = flowsData;
    for (const flow of flowsData) descriptions.note(flow, read);

    if (nodeStore.flow_id && nodeStore.flow_id !== -1) {
      const flowExists = flowsData.some((flow) => flow.flow_id === nodeStore.flow_id);
      if (flowExists) {
        selectedFlowId.value = nodeStore.flow_id;
      } else if (flowsData.length > 0) {
        selectedFlowId.value = flowsData[0].flow_id;
        nodeStore.setFlowId(flowsData[0].flow_id);
      }
    } else if (flowsData.length > 0) {
      selectedFlowId.value = flowsData[0].flow_id;
      nodeStore.setFlowId(flowsData[0].flow_id);
    }
  } catch (error) {
    console.error("Failed to load flows for selector:", error);
  } finally {
    isLoading.value = false;
  }
};

const selectFlow = (flowId: number) => {
  if (flowId === selectedFlowId.value) return;

  selectedFlowId.value = flowId;
  nodeStore.setFlowId(flowId);
  emit("flow-changed", flowId);

  if (props.onFlowChange) {
    props.onFlowChange(flowId);
  }
  // Refresh the newly-selected tab's dirty state immediately so the dot
  // reflects reality as soon as the user switches.
  refreshDirtyState(flowId);
};

const tabLabelFor = (flowId: number): string | null => {
  const flow = flows.value.find((f) => f.flow_id === flowId);
  return flow ? flow.display_name || flow.name : null;
};

// ---- Inline rename ----

const startRename = (flowId: number) => {
  const label = tabLabelFor(flowId);
  if (label === null) return;
  renameSeed.value = label;
  renameValue.value = renameSeed.value;
  renamingFlowId.value = flowId;
  nextTick(() => {
    renameInput.value?.focus();
    renameInput.value?.select();
  });
};

const commitRename = async () => {
  // Cleared first: Enter unmounts the input, whose blur re-enters this handler.
  if (renamingFlowId.value === null) return;
  const flowId = renamingFlowId.value;
  renamingFlowId.value = null;
  const trimmed = renameValue.value.trim();
  if (!trimmed || trimmed === renameSeed.value) return;
  try {
    const settings = await FlowApi.renameFlow(flowId, trimmed);
    await loadFlows();
    emit("flow-renamed", flowId);
    // The rename never moves the file, so the path-keyed recents entry only needs
    // its label updated.
    if (settings?.path) renameRecentFlow(settings.path, trimmed);
    void reconcileWithCatalog();
    // Keep the catalog views in sync, but don't force-load the catalog from here.
    if (catalogStore.tree.length) catalogStore.loadTree();
    if (catalogStore.allFlows.length) catalogStore.loadAllFlows();
  } catch (error: any) {
    ElMessage.error(error?.response?.data?.detail ?? "Failed to rename flow");
  }
};

const cancelRename = () => {
  renamingFlowId.value = null;
};

// ---- Tab context menu ----

const openTabMenu = (event: MouseEvent, flowId: number) => {
  tabMenu.value = {
    flowId,
    // The menu doesn't self-clamp; keep it on-screen for right-edge tabs.
    x: Math.min(event.clientX, window.innerWidth - 200),
    y: event.clientY,
  };
};

const tabMenuOptionsComputed = computed(() =>
  tabMenu.value
    ? tabMenuOptions(
        flows.value.map((f) => f.flow_id),
        tabMenu.value.flowId,
      )
    : [],
);

const onTabMenuSelect = (action: string) => {
  const target = tabMenu.value?.flowId;
  if (target === undefined) return;
  if (action === "rename") {
    startRename(target);
  } else if (action === "close") {
    confirmCloseTab(target);
  } else {
    startBulkClose(
      computeCloseTargets(
        flows.value.map((f) => f.flow_id),
        target,
        action as TabCloseAction,
      ),
    );
  }
};

const unappliedNote = (flowId: number): string | null =>
  descriptions.unapplied(flowId)
    ? "The description you are writing is not applied yet. Yes applies it too."
    : null;

// ---- Bulk close queue ----
// Walks the targets sequentially: clean flows are marked for closing, dirty ones
// get the save-confirmation modal. Cancel (dialog X or backing out of the save
// dialog) aborts the rest; decisions already made still close (VS Code semantics).

const startBulkClose = (targets: number[]) => {
  if (bulkActive.value || targets.length === 0) return;
  bulkActive.value = true;
  bulkQueue.value = [...targets];
  decidedCloseIds.value = [];
  processNextBulkClose();
};

const processNextBulkClose = async () => {
  const next = bulkQueue.value.shift();
  if (next === undefined) {
    flushBulkClose();
    return;
  }
  const settings = await FlowApi.getFlowSettings(next);
  // Gone sessions (null) close as a no-op — close_flow is idempotent.
  if (
    settings === null ||
    (settings.has_unsaved_changes === false && !descriptions.unapplied(next))
  ) {
    decidedCloseIds.value.push(next);
    processNextBulkClose();
    return;
  }
  pendingCloseFlowId.value = next;
  if (saveConfirmationModal.value) {
    saveConfirmationModal.value.open(next, tabLabelFor(next), unappliedNote(next));
  } else {
    // Modal unavailable — leave the flow open rather than dropping unsaved work.
    pendingCloseFlowId.value = null;
    processNextBulkClose();
  }
};

const flushBulkClose = () => {
  const ids = decidedCloseIds.value;
  bulkActive.value = false;
  bulkQueue.value = [];
  decidedCloseIds.value = [];
  pendingCloseFlowId.value = null;
  if (ids.length === 1) {
    emit("close-tab", ids[0]);
  } else if (ids.length > 1) {
    emit("close-tabs", ids);
  }
};

// Show confirmation dialog before closing tab — only if the flow has unsaved changes
const confirmCloseTab = async (flowId: number) => {
  try {
    const settings = await FlowApi.getFlowSettings(flowId);
    if (settings?.has_unsaved_changes === false && !descriptions.unapplied(flowId)) {
      emit("close-tab", flowId);
      return;
    }
  } catch (error) {
    console.warn("Could not check flow dirty state; showing save prompt", error);
  }

  pendingCloseFlowId.value = flowId;

  if (saveConfirmationModal.value) {
    saveConfirmationModal.value.open(flowId, tabLabelFor(flowId), unappliedNote(flowId));
  } else {
    console.error("Save confirmation modal reference not available");
  }
};

const handleSaveAndClose = async (flowId: number) => {
  if (descriptions.unapplied(flowId)) {
    const refused = await descriptions.applyToFlow(flowId);
    if (refused) {
      ElMessage.error({ message: refused, duration: 8000 });
      handleCloseCancelled();
      return;
    }
  }
  if (saveDialog.value) {
    saveDialog.value.open();
  } else {
    saveDialogVisible.value = true;
  }
};

const handleSaveComplete = (flowId: number) => {
  saveDialogVisible.value = false;
  if (bulkActive.value) {
    // Save-As during a close can rekey the flow — flowId is the current id.
    decidedCloseIds.value.push(flowId);
    pendingCloseFlowId.value = null;
    processNextBulkClose();
    return;
  }
  emit("close-tab", flowId);
  pendingCloseFlowId.value = null;
  // The saved flow is now clean; refresh its dirty state so the dot clears.
  refreshDirtyState(flowId);
};

// The flow a close publishes instead of saving; set while the publish dialog is open.
const publishClose = ref<{
  flowId: number;
  hubOrigin: HubOrigin | null;
  flowName: string;
  closeAs: number | null;
  discarded: boolean;
} | null>(null);
const publishDialogVisible = ref(false);

// The save dialog emits `publish` before its own `save-cancelled`, so the close is still pending here.
const handlePublishInstead = async () => {
  const flowId = pendingCloseFlowId.value;
  if (flowId === null) return;
  publishClose.value = {
    flowId,
    hubOrigin: null,
    flowName: tabLabelFor(flowId) ?? "",
    closeAs: null,
    discarded: false,
  };
  try {
    const settings = await FlowApi.getFlowSettings(flowId);
    if (settings && publishClose.value?.flowId === flowId) {
      publishClose.value.hubOrigin = settings.hub_origin ?? null;
      publishClose.value.flowName = settings.display_name?.trim() || settings.name || "";
    }
  } catch (error) {
    console.warn("Could not read the flow's hub origin; publishing as a new flow", error);
  }
  publishDialogVisible.value = true;
};

const handleClosePublished = (result: HubPublishResult) => {
  if (publishClose.value) publishClose.value.closeAs = result.flow_id ?? publishClose.value.flowId;
};

// A merge changed the flow in place and leaves it open: the canvas shows it again if it is the open one.
const handleCloseMerged = () => {
  if (publishClose.value?.flowId === nodeStore.flow_id) emit("refresh-flow");
};

// Opening the hub's version replaced this flow's file and dropped its edits, so the close goes on.
const handleCloseOpenedFromHub = () => {
  if (publishClose.value) publishClose.value.discarded = true;
};

// The tab closes when the dialog does, so its answer stays on screen until then.
const handlePublishDialogVisible = (visible: boolean) => {
  if (visible || !publishClose.value) return;
  const { flowId, closeAs, discarded } = publishClose.value;
  publishClose.value = null;
  if (closeAs !== null) {
    handleSaveComplete(closeAs);
  } else if (discarded) {
    handleCloseWithoutSaving(flowId);
  } else {
    pendingCloseFlowId.value = null;
    if (bulkActive.value) flushBulkClose();
  }
};

const handleSaveCancelled = () => {
  if (publishClose.value) return;
  pendingCloseFlowId.value = null;
  // Backing out of the save dialog aborts the rest; the undecided flow stays open.
  if (bulkActive.value) flushBulkClose();
};

const handleCloseWithoutSaving = (flowId: number) => {
  descriptions.cancelEdit(flowKey(flowId));
  if (bulkActive.value) {
    decidedCloseIds.value.push(flowId);
    pendingCloseFlowId.value = null;
    processNextBulkClose();
    return;
  }
  emit("close-tab", flowId);
  pendingCloseFlowId.value = null;
};

const handleCloseCancelled = () => {
  pendingCloseFlowId.value = null;
  if (bulkActive.value) flushBulkClose();
};

watch(
  () => nodeStore.flow_id,
  async (newFlowId) => {
    if (!newFlowId || newFlowId === -1 || newFlowId === selectedFlowId.value) return;
    // A flow opened from outside the tab strip (the assistant's new flows) is listed after a load.
    if (!flows.value.some((flow) => flow.flow_id === newFlowId)) await loadFlows();
    if (nodeStore.flow_id !== newFlowId) return;
    if (flows.value.some((flow) => flow.flow_id === newFlowId)) {
      selectedFlowId.value = newFlowId;
    }
  },
);

// Any graph mutation bumps editorStore.graphVersion; refresh the active tab's
// dirty state (debounced) so the dot lights up live as the user edits.
watch(
  () => editorStore.graphVersion,
  () => {
    scheduleDirtyRefresh();
  },
);

watch(selectedFlowId, scrollActiveTabIntoView);
watch(flows, () => nextTick(updateOverflow), { deep: true });

watch(
  () => flows.value,
  (newFlows) => {
    if (
      selectedFlowId.value !== null &&
      !newFlows.some((flow) => flow.flow_id === selectedFlowId.value)
    ) {
      if (newFlows.length > 0) {
        selectFlow(newFlows[0].flow_id);
      } else {
        selectedFlowId.value = null;
        nodeStore.setFlowId(-1);
      }
    }
  },
);

// A flow closed in another window (the change feed) leaves the tab bar; with none left, the canvas empties.
const flowSync = useFlowSyncStore();
watch(
  () => flowSync.closeCount,
  async () => {
    const closedId = flowSync.closedFlowId;
    if (closedId == null || !flows.value.some((flow) => flow.flow_id === closedId)) return;
    await loadFlows();
    if (!flows.value.length) {
      selectedFlowId.value = null;
      nodeStore.setFlowId(-1);
    }
  },
);

// A Save As made in another window moved the flow to a new id: its tab follows it there.
watch(
  () => flowSync.rekeyedTo,
  async (moved) => {
    if (!moved || !flows.value.some((flow) => flow.flow_id === moved.from)) return;
    descriptions.rekey(moved.from, moved.to);
    // Switch first, so the reload keeps this tab instead of falling back to the first flow.
    if (selectedFlowId.value === moved.from) selectFlow(moved.to);
    await loadFlows();
  },
);

onMounted(() => {
  loadFlows();
  if (tabStrip.value && typeof ResizeObserver !== "undefined") {
    stripObserver = new ResizeObserver(updateOverflow);
    stripObserver.observe(tabStrip.value);
  }
});

onBeforeUnmount(() => {
  stripObserver?.disconnect();
});

defineExpose({
  loadFlows,
  selectedFlowId,
  selectedFlow,
  selectFlow,
  refreshDirtyState,
});
</script>

<style scoped>
.flow-tabs-container {
  display: flex;
  width: 100%;
  min-width: 0;
  height: 100%;
  font-family: var(--font-family-base);
}

/* Shrinks and scrolls inside itself, so the + after it is always in view. */
.tab-strip {
  position: relative;
  flex: 0 1 auto;
  min-width: 0;
}

/* Overlaid on the strip's edges so toggling them never shifts the tabs. */
.tab-scroll-btn {
  position: absolute;
  top: 0;
  bottom: 0;
  width: 30px;
  display: flex;
  align-items: center;
  padding: 0;
  border: none;
  cursor: pointer;
  color: var(--color-text-secondary);
  z-index: 2;
}

.tab-scroll-btn.left {
  left: 0;
  justify-content: flex-start;
  background: linear-gradient(to right, var(--color-background-primary) 55%, transparent);
}

.tab-scroll-btn.right {
  right: 0;
  justify-content: flex-end;
  background: linear-gradient(to left, var(--color-background-primary) 55%, transparent);
}

.tab-scroll-btn .material-icons {
  font-size: 20px;
}

.tab-scroll-btn:hover {
  color: var(--color-text-primary);
}

/* Scrollbar hidden: a visible one steals height from the strip and forces a
   second (vertical) scrollbar. Wheel + active-tab tracking cover it. */
.flow-tabs {
  display: flex;
  align-items: stretch;
  gap: 2px;
  height: 100%;
  overflow-x: auto;
  overflow-y: hidden;
  scrollbar-width: none;
}

.flow-tabs::-webkit-scrollbar {
  display: none;
}

.flow-tab {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  box-sizing: border-box;
  height: 100%;
  min-width: 120px;
  max-width: 220px;
  padding: 2px 6px 0 12px;
  border-bottom: 2px solid transparent;
  color: var(--color-text-secondary);
  cursor: pointer;
  user-select: none;
  transition:
    color var(--transition-fast),
    border-color var(--transition-fast);
}

.flow-tab.active {
  border-bottom-color: var(--color-accent);
}

.tab-content {
  flex: 1 1 auto;
  min-width: 0;
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  overflow: hidden;
}

.tab-icon {
  flex-shrink: 0;
  font-size: 13px;
  color: var(--color-text-tertiary);
}

.active .tab-icon {
  color: var(--color-accent-dark);
}

.tab-spinner {
  flex-shrink: 0;
  width: 12px;
  height: 12px;
  box-sizing: border-box;
  border: 2px solid var(--color-accent-subtle);
  border-top-color: var(--color-accent-dark);
  border-radius: 50%;
  animation: tab-spin 0.8s linear infinite;
}

@keyframes tab-spin {
  to {
    transform: rotate(360deg);
  }
}

.tab-name {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  font-size: var(--font-size-sm);
  color: inherit;
}

.flow-tab:hover,
.flow-tab.dirty,
.flow-tab.active {
  color: var(--color-text-primary);
}

.flow-tab.active .tab-name {
  font-weight: var(--font-weight-medium);
}

.tab-rename-input {
  width: 100%;
  min-width: 0;
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
  background-color: var(--color-background-primary);
  border: 1px solid var(--color-accent);
  border-radius: var(--border-radius-sm);
  padding: 1px 4px;
  outline: none;
}

/* TODO(ux): announce dirty-state changes via aria-live so screen readers
   are notified when a flow becomes dirty, instead of relying on the static
   aria-label on the dot. */
.tab-indicator {
  flex-shrink: 0;
  display: grid;
  place-items: center;
  width: 20px;
  height: 20px;
}

.tab-indicator > .dirty-dot,
.tab-indicator > .close-icon {
  grid-area: 1 / 1;
}

.dirty-dot {
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background-color: var(--color-accent);
  transition: opacity var(--transition-fast);
  pointer-events: none;
}

.note-mark {
  flex-shrink: 0;
  font-size: 13px;
  color: var(--color-text-tertiary);
}

.close-icon {
  font-size: 16px;
  color: var(--color-text-tertiary);
  opacity: 0;
  border-radius: var(--border-radius-sm);
  padding: 2px;
  cursor: pointer;
  transition:
    opacity var(--transition-fast),
    background-color var(--transition-fast),
    color var(--transition-fast);
}

.flow-tab:hover .close-icon,
.flow-tab.active:not(.dirty) .close-icon {
  opacity: 1;
}

.flow-tab.dirty:hover .dirty-dot {
  opacity: 0;
}

.close-icon:hover {
  background-color: var(--color-background-soft);
  color: var(--color-text-primary);
}

.tooltip-dirty-line {
  margin-top: 4px;
  font-size: 11px;
  opacity: 0.9;
}

.new-flow-menu {
  flex-shrink: 0;
  align-self: center;
  margin-left: var(--spacing-1);
}

.new-flow-tab {
  width: 28px;
  height: 28px;
  display: flex;
  justify-content: center;
  align-items: center;
  padding: 0;
  border: none;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-secondary);
  cursor: pointer;
  transition:
    background-color var(--transition-fast),
    color var(--transition-fast);
}

.new-flow-tab .material-icons {
  font-size: 18px;
}

.new-flow-tab:hover,
.new-flow-menu.el-dropdown--active .new-flow-tab {
  background-color: var(--color-background-soft);
  color: var(--color-text-primary);
}

.new-flow-tab:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: -2px;
}

.new-menu-icon {
  font-size: 16px;
  margin-right: var(--spacing-2);
  color: var(--color-text-secondary);
}

.new-menu-label {
  flex: 1;
}

.new-menu-shortcut {
  margin-left: var(--spacing-6);
  font-size: var(--font-size-sm);
  color: var(--color-text-tertiary);
}

.beta-badge {
  margin-left: var(--spacing-2);
}
</style>
