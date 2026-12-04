<template>
  <div ref="designerRoot" class="designer-view">
    <div v-if="initialLoadComplete" class="header">
      <div class="header-top">
        <div class="left-section">
          <header-buttons
            ref="headerButtons"
            @open-flow="openFlow"
            @refresh-flow="refreshFlow"
            @flow-saved="handleFlowSaved"
          />
          <undo-redo-controls v-if="hasOpenFlow" ref="undoRedoControls" />
        </div>
      </div>
      <div class="header-bottom">
        <div class="middle-section">
          <flow-selector
            ref="flowSelector"
            @flow-changed="handleFlowChange"
            @close-tab="handleCloseFlow"
            @close-tabs="handleCloseFlows"
            @flow-renamed="handleFlowRenamed"
            @create-flow="headerButtons?.handleQuickCreate()"
          />
        </div>
        <div v-if="hasOpenFlow" class="right-section">
          <right-action-cluster ref="rightCluster" @open-settings="headerButtons?.openSettings()" />
        </div>
        <div class="identity-section">
          <hub-identity />
        </div>
      </div>
    </div>
    <!-- Initial-boot loading state: shown only until the first setup completes.
         After that the canvas stays mounted across all flow switches. -->
    <div v-if="!initialLoadComplete" class="loading-state">
      <div class="loading-state-content">
        <p>Loading flows...</p>
      </div>
    </div>
    <div
      v-else
      class="canvas-wrap"
      :style="{ '--code-dock-offset': dockOpen ? `${codeDockWidth}px` : '0px' }"
    >
      <canvas-flow
        ref="canvasFlow"
        class="canvas"
        @undo="undoRedoControls?.handleUndo()"
        @redo="undoRedoControls?.handleRedo()"
        @save="headerButtons?.openSaveModal()"
        @run="rightCluster?.runFlow()"
        @new="headerButtons?.handleQuickCreate()"
        @open="headerButtons?.openOpenDialog()"
        @open-settings="headerButtons?.openSettings()"
      />
      <designer-empty-state
        v-if="!hasOpenFlow"
        @new-flow="headerButtons?.handleQuickCreate()"
        @open-flow="headerButtons?.openOpenDialog()"
        @import-flow="headerButtons?.openAlteryxDialog()"
        @open-recent="handleOpenRecent"
      />
      <merge-conflicts-bar v-if="hasOpenFlow" />
      <div v-if="showSwitchIndicator" class="switch-indicator" aria-live="polite">
        <span class="switch-spinner" />
        <span>Loading flow…</span>
      </div>
      <transition name="code-dock">
        <aside
          v-if="hasOpenFlow && editorStore.showCodeGenerator"
          :class="['code-dock', 'nokey', { 'is-resizing': isResizing }]"
          data-canvas-overlay
          :style="{ width: `${codeDockWidth}px`, '--code-dock-width': `${codeDockWidth}px` }"
        >
          <div class="code-dock-resizer" @pointerdown="startResize" />
          <div class="code-dock-body">
            <code-generator :key="nodeStore.flow_id" />
          </div>
          <transition name="code-dock-hint">
            <div v-if="closeArmed" class="code-dock-close-hint" aria-live="polite">
              <span class="code-dock-close-pill">
                <span class="material-icons" aria-hidden="true">close</span>
                Release to close
              </span>
            </div>
          </transition>
        </aside>
      </transition>
    </div>
  </div>
</template>

<script setup lang="ts">
import {
  ref,
  computed,
  onMounted,
  onBeforeUnmount,
  nextTick,
  watch,
  defineAsyncComponent,
} from "vue";
import HeaderButtons from "../../components/layout/Header/HeaderButtons.vue";
import RightActionCluster from "../../components/layout/Header/RightActionCluster.vue";
import HubIdentity from "../../components/layout/Header/HubIdentity.vue";
import CanvasFlow from "./Canvas.vue";
import FlowSelector from "../FlowSelectorView/FlowSelectorView.vue";
import UndoRedoControls from "./UndoRedoControls.vue";
import DesignerEmptyState from "./DesignerEmptyState.vue";
import MergeConflictsBar from "../../features/designer/components/MergeConflictsBar.vue";
import { FlowApi } from "../../api";
import { fetchNodes } from "../../features/designer/utils";
import type { NodeTemplate, FlowSettings } from "../../types";
import { useNodeStore } from "../../stores/column-store";
import { useEditorStore } from "../../stores/editor-store";
import { useFlowOpener } from "../../composables/useFlowOpener";
import type { RecentFlow } from "../../composables/useRecentFlows";
import { resolveBootFlowId, resolveNextFlowAfterClose } from "./flowSessionState";
import { clampDockWidth, dragWidth } from "./codeDockResize";
import { useRoute, useRouter } from "vue-router";
import { useFileBrowserStore } from "../../stores/fileBrowserStore";
import {
  OPEN_WORKSPACE_QUERY,
  asksForWorkspace,
  requestWorkspaceOpen,
} from "../../components/common/FileBrowser/workspaceRoots";

const getAllFlows = FlowApi.getAllFlows;
const closeFlow = FlowApi.closeFlow;

const flowsActive = ref<FlowSettings[]>([]);
// isLoading gates only the initial app boot — once the first load completes,
// the canvas stays mounted across flow changes. Use isSwitching for inline
// indicators during subsequent flow operations.
const isLoading = ref(true);
const isSwitching = ref(false);
const canvasFlow = ref<InstanceType<typeof CanvasFlow>>();
const headerButtons = ref<InstanceType<typeof HeaderButtons>>();
const rightCluster = ref<InstanceType<typeof RightActionCluster>>();
const undoRedoControls = ref<InstanceType<typeof UndoRedoControls>>();
const flowSelector = ref<InstanceType<typeof FlowSelector>>();
const nodeOptions = ref<NodeTemplate[]>([]);
const initialLoadComplete = ref(false);

const nodeStore = useNodeStore();
const editorStore = useEditorStore();
const CodeGenerator = defineAsyncComponent(() => import("./CodeGenerator/CodeGenerator.vue"));

const CODE_DOCK_WIDTH_KEY = "flowfile.codeDock.width.v1";
const designerRoot = ref<HTMLElement | null>(null);
// The room the canvas and the dock share: the page beside the side menu, not the window.
const availableWidth = () => designerRoot.value?.clientWidth || window.innerWidth;
const clampWidth = (w: number) => clampDockWidth(w, availableWidth());
const readWidth = () => {
  try {
    return Number(localStorage.getItem(CODE_DOCK_WIDTH_KEY)) || 600;
  } catch {
    return 600;
  }
};
const codeDockWidth = ref(clampWidth(readWidth()));
const isResizing = ref(false);
const closeArmed = ref(false);

let stopResize: (() => void) | null = null;
/**
 * Drag the pane's left edge; the width is saved when the gesture ends.
 * Past the minimum width the pane only gives way a little; dragging
 * CODE_DOCK_CLOSE_DRAG further arms a close, which a release then performs,
 * keeping the pre-drag width for the next open. Released earlier, it springs back.
 */
const startResize = (down: PointerEvent) => {
  if (stopResize) return;
  // Cancelling pointerdown keeps text selection and focus changes out of the drag.
  down.preventDefault();
  const target = down.target as HTMLElement;
  const startX = down.clientX;
  const startWidth = codeDockWidth.value;
  target.setPointerCapture(down.pointerId);
  isResizing.value = true;
  document.body.style.cursor = "col-resize";
  document.body.style.userSelect = "none";
  const move = (e: PointerEvent) => {
    const next = dragWidth(startWidth, startX - e.clientX, availableWidth());
    closeArmed.value = next.closeArmed;
    codeDockWidth.value = next.width;
  };
  // Also runs on lostpointercapture and unmount: any end but a release springs back.
  const end = (e?: PointerEvent) => {
    if (!stopResize) return;
    stopResize = null;
    target.removeEventListener("pointermove", move);
    target.removeEventListener("pointerup", end);
    target.removeEventListener("pointercancel", end);
    target.removeEventListener("lostpointercapture", end);
    document.body.style.cursor = "";
    document.body.style.userSelect = "";
    isResizing.value = false;
    const close = closeArmed.value && e?.type === "pointerup";
    closeArmed.value = false;
    if (close) {
      codeDockWidth.value = startWidth;
      editorStore.setCodeGeneratorVisibility(false);
      return;
    }
    codeDockWidth.value = clampWidth(codeDockWidth.value);
    try {
      localStorage.setItem(CODE_DOCK_WIDTH_KEY, String(codeDockWidth.value));
    } catch {
      // Private mode or blocked storage: the width just isn't remembered.
    }
  };
  stopResize = end;
  target.addEventListener("pointermove", move);
  target.addEventListener("pointerup", end);
  target.addEventListener("pointercancel", end);
  target.addEventListener("lostpointercapture", end);
};
// A resize of the page (the window, or the side menu folding) re-fits a settled width; a drag keeps its own clamp.
const reclampDock = () => {
  if (!stopResize) codeDockWidth.value = clampWidth(codeDockWidth.value);
};
const pageResize = new ResizeObserver(reclampDock);
const { openFlow: openFlowFromPath } = useFlowOpener();

// Hide undo/redo when no flow is loaded — same gating as the Save button.
const hasOpenFlow = computed(() => !!nodeStore.flow_id && nodeStore.flow_id > 0);
const dockOpen = computed(() => hasOpenFlow.value && editorStore.showCodeGenerator);

// Spinner stays visible across the whole switch sequence: from "user clicked"
// (isSwitching) through the Canvas watcher's async loadFlow (isLoadingFlow).
const showSwitchIndicator = computed(
  () => isSwitching.value || canvasFlow.value?.isLoadingFlow === true,
);

const fetchActiveFlows = async () => {
  try {
    const flows = await getAllFlows();
    flowsActive.value = flows;

    if (flowSelector.value) {
      await flowSelector.value.loadFlows();
    }
    return flows;
  } catch (error) {
    console.error("Failed to load active flows:", error);
    return [];
  }
};

const openFlow = (eventData: {
  message: string;
  flowPath: string;
  flowName?: string;
  catalogRef?: string;
}) => {
  reloadCanvas(eventData.flowPath, { name: eventData.flowName, catalogRef: eventData.catalogRef });
};

const reloadCanvas = async (flowPath: string, meta?: { name?: string; catalogRef?: string }) => {
  isSwitching.value = true;
  try {
    // openFlow owns importFlow + setFlowId + the recents record/prune contract.
    const flowId = await openFlowFromPath(flowPath, meta);
    if (flowId === null) return;
    if (headerButtons.value) {
      await headerButtons.value.loadFlowSettings();
    }
    await fetchActiveFlows();
  } finally {
    isSwitching.value = false;
  }
};

const handleOpenRecent = (flow: RecentFlow) => {
  reloadCanvas(flow.path, { name: flow.name, catalogRef: flow.catalogRef });
};

// A run_flow node's "Go to Flow" menu dispatches this; route it through the
// same reloadCanvas the catalog/header use so the tab strip + header refresh.
watch(
  () => editorStore.openFlowRequest.token,
  () => {
    const { flowPath, name } = editorStore.openFlowRequest;
    if (flowPath) reloadCanvas(flowPath, { name });
  },
);

const handleCloseFlow = async (flowId: number) => {
  await handleCloseFlows([flowId]);
};

// Bulk closes route through here with one list refresh + one active-flow switch —
// per-flow close-tab emits would cascade intermediate flow loads through the canvas.
const handleCloseFlows = async (flowIds: number[]) => {
  if (flowIds.length === 0) return;
  try {
    console.log("Closing flows:", flowIds);

    const currentFlowId = nodeStore.flow_id;
    isSwitching.value = true;

    for (const flowId of flowIds) {
      await closeFlow(flowId);
      nodeStore.clearFlowResults(flowId);
      nodeStore.clearFlowDescriptionCache(flowId);
    }

    await fetchActiveFlows();

    const next = resolveNextFlowAfterClose(
      flowsActive.value.map((f) => f.flow_id),
      flowIds,
      currentFlowId,
    );
    if (next !== null) {
      if (next > 0) {
        console.log("Switching to flow:", next);
        await handleFlowChange(next);
      } else {
        // Last flow closed — the empty state takes over (no auto-created flow).
        nodeStore.setFlowId(-1);
      }
    }
  } catch (error) {
    console.error("Error closing flows:", error);
  } finally {
    isSwitching.value = false;
  }
};

// HeaderButtons caches a full FlowSettings and posts it back wholesale from the
// settings modal — refresh it so a stale cached name can't revert the rename.
const handleFlowRenamed = async () => {
  await headerButtons.value?.loadFlowSettings();
};

const handleFlowChange = async (flowId: number) => {
  if (isSwitching.value && flowId === nodeStore.flow_id) {
    console.log("Already loading flow ID:", flowId);
    return;
  }

  isSwitching.value = true;
  try {
    console.log("Handling flow change to:", flowId);
    // setFlowId triggers the Canvas watcher which loads the flow. The watcher
    // is the single source of truth for kicking off loadFlow — no explicit
    // canvasFlow.value.loadFlow() call here.
    nodeStore.setFlowId(flowId);
    if (headerButtons.value) {
      await headerButtons.value.loadFlowSettings();
    }
  } finally {
    isSwitching.value = false;
  }
};

const handleFlowSaved = (flowId: number) => {
  flowSelector.value?.refreshDirtyState(flowId);
};

const refreshFlow = async () => {
  isSwitching.value = true;
  try {
    console.log("refreshFlow");
    await fetchActiveFlows();
    // Same flowId — watcher won't fire, so trigger reload explicitly.
    if (canvasFlow.value && flowsActive.value.length > 0 && nodeStore.flow_id > 0) {
      await canvasFlow.value.reloadCurrentFlow();
    }
    console.log("refreshFlow end");
    if (headerButtons.value) {
      await headerButtons.value.loadFlowSettings();
    }
  } finally {
    isSwitching.value = false;
  }
};

const initialSetup = async () => {
  if (initialLoadComplete.value) {
    console.log("Initial setup already completed");
    return;
  }

  isLoading.value = true;
  console.log("Starting initial setup");

  try {
    const [nodes, flows] = await Promise.all([fetchNodes(), fetchActiveFlows()]);

    nodeOptions.value = nodes;
    // Zero flows parks at -1 (empty state) — also clears a stale persisted id
    // so the Canvas watcher never 404s against a session gone from the backend.
    const bootFlowId = resolveBootFlowId(
      flows.map((f) => f.flow_id),
      nodeStore.flow_id,
    );
    console.log("Setting initial flow ID to:", bootFlowId);
    nodeStore.setFlowId(bootFlowId);

    console.log("Initial setup completed");
  } catch (error) {
    console.error("Error during initial setup:", error);
  } finally {
    // Mark initial load complete even on error so the header still appears
    // and the user can retry via the refresh button.
    initialLoadComplete.value = true;
    isLoading.value = false;
    if (nodeStore.flow_id && nodeStore.flow_id > 0) {
      await nextTick();
      await headerButtons.value?.loadFlowSettings();
    }
  }
};

const route = useRoute();
const router = useRouter();

/** `?open=workspace` (a hub's "Open your workspace"): the Open dialog on its file tab, at the person's own folder. */
async function openWorkspaceIfAsked() {
  if (!asksForWorkspace(route.query)) return;
  useFileBrowserStore().resetContext("flows");
  requestWorkspaceOpen();
  headerButtons.value?.openOpenDialog();
  const query = { ...route.query };
  delete query[OPEN_WORKSPACE_QUERY.key];
  await router.replace({ query });
}

onMounted(async () => {
  console.log("Component mounted, starting initialization");
  if (designerRoot.value) pageResize.observe(designerRoot.value);
  await initialSetup();
  await openWorkspaceIfAsked();
});

onBeforeUnmount(() => {
  pageResize.disconnect();
  stopResize?.();
});
</script>

<style scoped>
.designer-view {
  display: flex;
  flex-direction: column;
  height: 100%;
}

.canvas-wrap {
  position: relative;
  display: flex;
  flex: 1 1 auto;
  min-height: 0;
}

.canvas {
  flex: 1 1 auto;
  min-width: 0;
  height: 100%;
}

.code-dock {
  position: relative;
  flex: 0 0 auto;
  height: 100%;
  border-left: 1px solid var(--color-border-primary);
  background: var(--color-background-primary);
  transition: width var(--transition-normal) var(--transition-timing);
}

.code-dock.is-resizing {
  transition: none;
}

/* Open and close slide the pane from the right edge; outranks .is-resizing on release. */
.code-dock.code-dock-enter-active,
.code-dock.code-dock-leave-active {
  overflow: hidden;
  transition: width var(--transition-normal) var(--transition-timing);
}

.code-dock-enter-from,
.code-dock-leave-to {
  width: 0 !important;
}

.code-dock-enter-active .code-dock-body,
.code-dock-leave-active .code-dock-body {
  width: var(--code-dock-width);
}

.code-dock-close-hint {
  position: absolute;
  inset: 0;
  z-index: 3;
  display: flex;
  align-items: center;
  justify-content: center;
  background: color-mix(in srgb, var(--color-background-primary) 70%, transparent);
  pointer-events: none;
}

.code-dock-close-pill {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-4);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-full);
  background: var(--color-background-primary);
  box-shadow: var(--shadow-md);
  color: var(--color-text-primary);
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-semibold);
}

.code-dock-close-pill .material-icons {
  font-size: 18px;
}

.code-dock-hint-enter-active,
.code-dock-hint-leave-active {
  transition: opacity var(--transition-base) var(--transition-timing);
}

.code-dock-hint-enter-from,
.code-dock-hint-leave-to {
  opacity: 0;
}

.code-dock-body {
  height: 100%;
  overflow: hidden;
}

.code-dock-resizer {
  position: absolute;
  top: 0;
  bottom: 0;
  left: -3px;
  z-index: 2;
  width: 6px;
  cursor: col-resize;
}

.code-dock-resizer:hover,
.code-dock.is-resizing .code-dock-resizer {
  background: var(--color-primary);
  opacity: 0.4;
}

.switch-indicator {
  position: absolute;
  top: 12px;
  /* Stays over the canvas, not the code dock; moves with the dock's slide. */
  right: calc(var(--code-dock-offset, 0px) + 12px);
  transition: right var(--transition-normal) var(--transition-timing);
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 6px 12px;
  border-radius: 6px;
  background-color: var(--color-background-secondary, rgba(255, 255, 255, 0.95));
  border: 1px solid var(--color-border-primary, #d4d7de);
  box-shadow: 0 2px 8px rgba(0, 0, 0, 0.08);
  font-size: 13px;
  pointer-events: none;
  z-index: 10;
}

.switch-spinner {
  width: 12px;
  height: 12px;
  border: 2px solid var(--color-border-primary, #d4d7de);
  border-top-color: var(--color-primary, #409eff);
  border-radius: 50%;
  animation: switch-spin 0.8s linear infinite;
}

@keyframes switch-spin {
  to {
    transform: rotate(360deg);
  }
}

.header {
  background-color: var(--color-background-secondary);
  border-bottom: 1px solid var(--color-border-primary);
}

/* Desktop layout - single row */
@media (min-width: 1025px) {
  .header {
    display: flex;
    justify-content: space-between;
    align-items: stretch;
    height: 50px;
  }

  .header-top {
    display: contents;
  }

  .header-bottom {
    display: contents;
  }

  .left-section {
    min-width: 250px;
    padding: 0 var(--spacing-4);
    display: flex;
    align-items: center;
  }

  .middle-section {
    flex: 1;
    display: flex;
    align-items: center;
    overflow: hidden;
  }

  .right-section {
    padding: 0 var(--spacing-4);
    display: flex;
    align-items: center;
    justify-content: flex-end;
  }
}

.identity-section {
  display: flex;
  align-items: center;
  padding-right: var(--spacing-3);
}

.identity-section:empty {
  display: none;
}

/* Mobile/tablet layout - stacked */
@media (max-width: 1024px) {
  .header {
    height: auto;
    min-height: 80px;
  }

  .header-top {
    display: flex;
    justify-content: space-between;
    align-items: center;
    height: 50px;
    border-bottom: 1px solid var(--color-border-primary);
  }

  .header-bottom {
    display: flex;
    height: 40px;
    padding: 0 var(--spacing-2);
  }

  .left-section {
    padding: 0 var(--spacing-3);
    display: flex;
    align-items: center;
  }

  .middle-section {
    flex: 1;
    display: flex;
    align-items: center;
    overflow: hidden;
    padding: 0 var(--spacing-2);
  }

  .right-section {
    padding: 0 var(--spacing-3);
    display: flex;
    align-items: center;
    justify-content: flex-end;
  }
}

/* Very narrow screens */
@media (max-width: 480px) {
  .left-section {
    padding: 0 var(--spacing-2);
    min-width: auto;
  }

  .right-section {
    padding: 0 var(--spacing-2);
    min-width: auto;
  }

  .middle-section {
    padding: 0 var(--spacing-1);
  }
}

/* Loading state styles */
.loading-state {
  height: 100%;
  display: flex;
  justify-content: center;
  align-items: center;
  background-color: var(--color-background-secondary);
}

.loading-state-content {
  text-align: center;
  padding: var(--spacing-8);
}

.loading-state-content p {
  color: var(--color-text-secondary);
  margin-top: var(--spacing-4);
}
</style>
