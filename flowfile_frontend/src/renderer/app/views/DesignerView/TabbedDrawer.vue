<script setup lang="ts">
import { computed, watch, watchEffect, nextTick, ref, onBeforeUnmount } from "vue";
import { useRunInspection } from "../../features/designer/editor/useRunInspection";
import RunSummary from "../../features/designer/editor/RunSummary.vue";
import DraggableItem from "../../components/common/DraggableItem/DraggableItem.vue";
import { useItemStore } from "../../components/common/DraggableItem/stateStore";
import { useEditorStore } from "../../stores/editor-store";
import { useNodeStore } from "../../stores/column-store";
import { useFlowStore } from "../../stores/flow-store";
import { useDrawerStore } from "../../stores/drawer-store";
import { usePopout } from "../../composables/usePopout";
import {
  FAILURE_BESIDE_MIN_WIDTH,
  HEADER_STATUS_MIN_WIDTH,
  sidePanelAvailable,
  sidePanelView,
  type SideView,
} from "./bottomDockState";
import type { DrawerDef, DrawerCtx } from "../../types/drawer.types";

const props = defineProps<{
  def: DrawerDef;
  heightOverride?: number;
  leftOverride?: number;
}>();

const itemStore = useItemStore();
const ctx: DrawerCtx = {
  editor: useEditorStore(),
  node: useNodeStore(),
  flow: useFlowStore(),
  drawer: useDrawerStore(),
};
const isDock = props.def.id === "bottomDock";

const visibleTabs = computed(() => props.def.tabs.filter((t) => t.visibleWhen(ctx)));
const visible = computed(() =>
  props.def.visibleWhen ? props.def.visibleWhen(ctx) : visibleTabs.value.length > 0,
);
const tabDefs = computed(() => visibleTabs.value.map((t) => ({ id: t.id, label: t.label })));

const activeTabId = computed<string>({
  get: () => ctx.drawer.activeTab[props.def.id] ?? visibleTabs.value[0]?.id ?? "",
  set: (v) => {
    ctx.drawer.setActiveTab(props.def.id, v);
    if (!isDock) return;
    ctx.editor.showFlowResult = true;
    if (v === "data") ctx.drawer.previewFromFailure = undefined;
    // The Logs tab itself opens the plain log, following the end.
    if (v === "logs") ctx.drawer.logTarget = null;
  },
});

// The dock body's measured width decides the beside-logs layout and the header summary.
const body = ref<HTMLElement | null>(null);
const bodyWidth = ref(0);
let observer: ResizeObserver | undefined;
watch(body, (el) => {
  observer?.disconnect();
  observer = undefined;
  if (!el || !isDock || typeof ResizeObserver === "undefined") return;
  observer = new ResizeObserver(([entry]) => {
    bodyWidth.value = Math.round(entry.contentRect.width);
  });
  observer.observe(el);
});
onBeforeUnmount(() => observer?.disconnect());

const inspection = useRunInspection();
const logPanel = computed(() => visibleTabs.value.find((tab) => tab.id === "logs"));
const dataPanel = computed(() => visibleTabs.value.find((tab) => tab.id === "data"));
// Wide on Results: Logs or a node's Data can sit beside it.
const besideAvailable = computed(
  () =>
    isDock &&
    sidePanelAvailable({
      dockOpen: visible.value,
      activeTab: activeTabId.value,
      bodyWidth: bodyWidth.value,
    }),
);
const sideView = computed<SideView | null>(() =>
  sidePanelView({
    available: besideAvailable.value,
    panelOn: ctx.drawer.logsBeside,
    preferred: ctx.drawer.besideView,
    logsVisible: !!logPanel.value,
    dataVisible: !!dataPanel.value,
  }),
);
const logsBeside = computed(() => sideView.value === "logs");
watchEffect(() => {
  if (!isDock) return;
  ctx.drawer.besideAvailable = besideAvailable.value;
  ctx.drawer.logsBesideActive = logsBeside.value;
});
onBeforeUnmount(() => {
  if (!isDock) return;
  ctx.drawer.besideAvailable = false;
  ctx.drawer.logsBesideActive = false;
  ctx.drawer.failureBesideActive = false;
});
const sideChoices = computed(() =>
  besideAvailable.value
    ? [
        { view: "logs" as const, label: "Logs", icon: "article", shown: !!logPanel.value },
        { view: "data" as const, label: "Data", icon: "table_view", shown: !!dataPanel.value },
      ].filter((choice) => choice.shown)
    : [],
);
/** Shows that view beside Results; pressing the one already shown closes the side pane. */
function toggleSide(view: SideView) {
  if (sideView.value === view) {
    ctx.drawer.setLogsBeside(false);
    return;
  }
  ctx.drawer.besideView = view;
  ctx.drawer.setLogsBeside(true);
}
const showStatus = computed(
  () => isDock && (bodyWidth.value === 0 || bodyWidth.value >= HEADER_STATUS_MIN_WIDTH),
);

// Too narrow for two panes, the Data pane stacks the failure above the data instead.
const besideFailure = computed(
  () =>
    isDock &&
    activeTabId.value === "data" &&
    (bodyWidth.value === 0 || bodyWidth.value >= FAILURE_BESIDE_MIN_WIDTH) &&
    ctx.drawer.previewFromFailure != null &&
    ctx.drawer.previewFromFailure === inspection.problem.value?.node_id,
);
watchEffect(() => {
  if (isDock) ctx.drawer.failureBesideActive = besideFailure.value;
});
function paneVisible(id: string) {
  if (id === activeTabId.value) return true;
  if (id === "logs" || id === "data") return sideView.value === id;
  return id === "results" && besideFailure.value;
}
function paneProps(tab: DrawerDef["tabs"][number]) {
  const base = tab.props?.(ctx);
  if (tab.id === "logs" || tab.id === "data") return { ...base, active: paneVisible(tab.id) };
  if (tab.id === "results") return { ...base, compact: besideFailure.value };
  return base ?? {};
}
function paneClass(id: string) {
  return {
    "side-pane": id === "results" && (besideFailure.value || sideView.value !== null),
    "side-pane--compact": id === "results" && besideFailure.value,
  };
}

// The full table: Data alone over the whole canvas, and what the dock showed before it.
interface BeforeFullTable {
  tab: string;
  fullScreen: boolean;
  failure?: number;
}
const beforeFullTable = ref<BeforeFullTable | null>(null);
const dockFullScreen = computed(() => isDock && !!itemStore.items.bottomDock?.fullScreen);
const fullTableOffered = computed(() => {
  if (beforeFullTable.value) return true;
  if (!isDock || !dataPanel.value || ctx.drawer.previewNodeId === null) return false;
  if (sideView.value === "data") return true;
  return activeTabId.value === "data" && (!dockFullScreen.value || besideFailure.value);
});
function openFullTable() {
  beforeFullTable.value = {
    tab: activeTabId.value,
    fullScreen: dockFullScreen.value,
    failure: ctx.drawer.previewFromFailure,
  };
  activeTabId.value = "data";
  itemStore.setFullScreen("bottomDock", true);
}
function closeFullTable() {
  const before = beforeFullTable.value;
  if (!before) return;
  beforeFullTable.value = null;
  ctx.drawer.setActiveTab("bottomDock", before.tab);
  ctx.drawer.previewFromFailure = before.failure;
  itemStore.setFullScreen("bottomDock", before.fullScreen);
}
// The header's own Exit Full Screen goes back too.
watch(dockFullScreen, (full) => {
  if (!full) closeFullTable();
});
// Another tab, the Data window or closing the dock ends it without going back.
watch([visible, activeTabId], ([open, tab]) => {
  const before = beforeFullTable.value;
  if (!before || (open && tab === "data")) return;
  beforeFullTable.value = null;
  itemStore.setFullScreen("bottomDock", before.fullScreen);
});

// The active tab's pop-out; with a pane beside Results, that pane's.
const popoutTab = computed(() => {
  const active = visibleTabs.value.find((t) => t.id === activeTabId.value);
  if (active?.popout) return active;
  if (sideView.value === "logs") return logPanel.value;
  if (sideView.value === "data") return dataPanel.value;
  return undefined;
});
const popoutKind = computed(() => {
  const popout = popoutTab.value?.popout;
  if (!popout || popout.enabled?.(ctx) === false) return null;
  return popout.kind;
});

const popOutTab = () => {
  if (!popoutKind.value) return;
  // The pane beside Results moves out; Results keeps the dock open.
  if (isDock && sideView.value) ctx.editor.showFlowResult = true;
  void usePopout(popoutKind.value).popOut(ctx.flow.flowId);
};

// Auto-focus a tab the moment it appears (and front the drawer); when the active
// tab closes (or moves to its own window), fall back to the first remaining one.
watch(
  () => visibleTabs.value.map((t) => t.id).join(","),
  (now, prev) => {
    const nowIds = now ? now.split(",") : [];
    const prevIds = prev ? prev.split(",") : [];
    const appeared = nowIds.find((id) => !prevIds.includes(id));
    if (appeared && !isDock) {
      ctx.drawer.setActiveTab(props.def.id, appeared);
      nextTick(() => itemStore.bringToFront(props.def.id));
    } else if (nowIds.length && !nowIds.includes(activeTabId.value)) {
      ctx.drawer.setActiveTab(props.def.id, nowIds[0]);
    }
  },
);

// A run can open the dock. It never takes an already open tab away.
watch(
  visible,
  (open) => {
    if (!isDock || !open) return;
    if (!visibleTabs.value.some((t) => t.id === activeTabId.value))
      ctx.drawer.setActiveTab("bottomDock", "results");
    nextTick(() => itemStore.bringToFront("bottomDock"));
  },
  { immediate: true },
);

const onMinimize = () => props.def.onMinimize?.(ctx);
</script>

<template>
  <draggable-item
    v-if="visible"
    :id="def.id"
    :show-right="def.side === 'right'"
    :show-bottom="def.side === 'bottom'"
    :initial-position="def.side"
    :initial-width="def.initialWidth"
    :initial-height="heightOverride"
    :initial-left="leftOverride"
    :width-behaviour="def.widthBehaviour"
    :height-behaviour="def.heightBehaviour"
    :allow-full-screen="def.allowFullScreen ?? true"
    :tabs="tabDefs"
    :active-tab="activeTabId"
    :on-minimize="onMinimize"
    @update:active-tab="activeTabId = $event"
  >
    <template v-if="isDock" #header-status>
      <span v-if="showStatus" class="dock-status" @mousedown.stop @dblclick.stop>
        <RunSummary variant="inline" />
      </span>
    </template>
    <template v-if="sideChoices.length || fullTableOffered || popoutKind" #header-actions>
      <span
        v-if="sideChoices.length"
        class="side-choice"
        role="group"
        aria-label="Show beside the results"
      >
        <button
          v-for="choice in sideChoices"
          :key="choice.view"
          type="button"
          class="dock-action"
          :class="{ 'is-on': sideView === choice.view }"
          :aria-pressed="sideView === choice.view"
          :aria-controls="choice.view === 'logs' ? 'dock-log-pane' : 'dock-data-pane'"
          :title="
            sideView === choice.view
              ? `Hide ${choice.label.toLowerCase()} beside the results`
              : `Show ${choice.label.toLowerCase()} beside the results`
          "
          :data-testid="`dock-beside-${choice.view}`"
          @click="toggleSide(choice.view)"
        >
          <span class="material-icons" aria-hidden="true">{{ choice.icon }}</span>
          <span class="dock-action__label">{{ choice.label }}</span>
        </button>
      </span>
      <button
        v-if="fullTableOffered"
        class="dock-action"
        type="button"
        :title="
          beforeFullTable ? 'Go back to the smaller table' : 'Show this table over the canvas'
        "
        data-testid="dock-full-table"
        @click="beforeFullTable ? closeFullTable() : openFullTable()"
      >
        <span class="material-icons" aria-hidden="true">{{
          beforeFullTable ? "close_fullscreen" : "open_in_full"
        }}</span>
        <span class="dock-action__label">{{
          beforeFullTable ? "Exit full table" : "Full table"
        }}</span>
      </button>
      <button
        v-if="popoutKind && popoutTab"
        class="dock-action dock-action--icon"
        type="button"
        :title="`Open ${popoutTab.label} in its own window`"
        :aria-label="`Open ${popoutTab.label} in its own window`"
        :data-testid="`dock-popout-${popoutTab.id}`"
        @click="popOutTab"
      >
        <span class="material-icons" aria-hidden="true">open_in_new</span>
      </button>
    </template>
    <div
      ref="body"
      class="tabbed-drawer-body"
      :class="{
        'execution-body': isDock,
        'logs-beside': logsBeside,
        'data-beside': sideView === 'data',
      }"
    >
      <div
        v-for="tab in visibleTabs"
        v-show="paneVisible(tab.id)"
        :id="tab.id === 'logs' ? 'dock-log-pane' : tab.id === 'data' ? 'dock-data-pane' : undefined"
        :key="tab.id"
        class="tabbed-drawer-pane"
        :class="paneClass(tab.id)"
      >
        <component
          :is="tab.component"
          :key="tab.remountKey ? tab.remountKey(ctx) : tab.id"
          v-bind="paneProps(tab)"
        />
      </div>
    </div>
  </draggable-item>
</template>

<style scoped>
.dock-status {
  display: flex;
  min-width: 0;
  max-width: 100%;
  padding-left: 8px;
  border-left: 1px solid var(--color-border-primary);
}
.dock-status:empty {
  display: none;
}
.dock-action {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  height: 25px;
  padding: 0 8px;
  white-space: nowrap;
  font: inherit;
  font-size: var(--font-size-sm);
  font-weight: 500;
  background: transparent;
  border: 0;
  border-radius: 4px;
  color: var(--color-text-secondary);
  cursor: pointer;
}
.dock-action:hover {
  background: var(--color-background-hover);
  color: var(--color-text-primary);
}
.dock-action.is-on {
  color: var(--color-accent-dark);
  background: var(--color-accent-subtle);
}
.side-choice {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  padding-right: 4px;
}
.dock-action .material-icons {
  font-size: 16px;
}
.dock-action--icon {
  width: 25px;
  padding: 0;
  justify-content: center;
}
.tabbed-drawer-body {
  display: flex;
  flex-direction: column;
  height: 100%;
  width: 100%;
}
.tabbed-drawer-pane {
  flex: 1;
  min-height: 0;
  display: flex;
  flex-direction: column;
}
.execution-body {
  cursor: default;
  flex-direction: row;
}
.execution-body .tabbed-drawer-pane {
  position: relative;
  min-width: 0;
  overflow: auto;
}
.tabbed-drawer-pane > * {
  flex: 1;
  min-height: 0;
}
.execution-body .side-pane {
  flex: 0 0 clamp(360px, 42%, 600px);
  border-right: 1px solid var(--color-border-primary);
}
.execution-body .side-pane--compact {
  flex-basis: clamp(300px, 40%, 520px);
}
</style>
