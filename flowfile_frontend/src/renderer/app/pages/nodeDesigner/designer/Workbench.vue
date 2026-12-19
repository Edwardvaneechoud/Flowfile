<template>
  <div ref="workbench" class="workbench" :class="{ split }">
    <div ref="center" class="center" :inert="sheet">
      <div
        v-show="store.expanded !== 'result'"
        class="authoring"
        :class="{ one: !split || store.expanded !== null || store.codeOnly }"
      >
        <section
          v-if="!store.codeOnly"
          v-show="showForm"
          class="pane form-pane"
          data-testid="pane-form"
          aria-label="Form"
        >
          <header class="pane-head">
            <h2 v-if="split">Form</h2>
            <PaneSwitch v-else v-model="store.activeTab" />
            <span class="pane-actions">
              <el-radio-group v-model="store.formMode" size="small" aria-label="Form mode">
                <el-radio-button value="edit">Edit</el-radio-button>
                <el-radio-button value="preview">Preview</el-radio-button>
              </el-radio-group>
              <ExpandButton v-if="split" part="form" label="form" />
            </span>
          </header>
          <FormCanvas />
        </section>

        <section v-show="showCode" class="pane code-pane" data-testid="pane-code" aria-label="Code">
          <header class="pane-head">
            <h2 v-if="split || store.codeOnly">Code</h2>
            <PaneSwitch v-else v-model="store.activeTab" />
            <span class="pane-actions">
              <button
                type="button"
                class="btn btn-sm btn-secondary"
                title="Show help"
                @click="showHelp = true"
              >
                <i class="fa-solid fa-circle-question" aria-hidden="true" /> Help
              </button>
              <ExpandButton v-if="split && !store.codeOnly" part="code" label="code" />
            </span>
          </header>
          <div class="code-body">
            <div v-if="store.codeOnly" class="code-only-banner">
              <div class="code-only-head">
                <i class="fa-solid fa-triangle-exclamation"></i>
                <span>Written outside the visual subset — showing the full file.</span>
                <button
                  class="btn btn-sm btn-secondary recheck-btn"
                  type="button"
                  :disabled="rechecking"
                  @click="recheck"
                >
                  <i v-if="rechecking" class="fa-solid fa-spinner fa-spin"></i>
                  Re-check
                </button>
              </div>
              <ul v-if="store.parseIssues.length" class="issue-list">
                <li v-for="(issue, i) in store.parseIssues" :key="i" :class="issue.severity">
                  {{ issue.message }}<span v-if="issue.line"> (line {{ issue.line }})</span>
                </li>
              </ul>
            </div>
            <div ref="editor" class="code-editor-wrap nd-card">
              <ProcessCodeEditor
                v-model="processCode"
                :extensions="editorExtensions"
                :signature="store.codeOnly ? undefined : store.processSignature"
                :output-names="store.codeOnly ? undefined : store.nodeMetadata.output_names"
                height="100%"
                bare
                @insert="handleInsertVariable"
              />
            </div>
            <CollapsibleSection
              v-if="!store.codeOnly"
              title="Schema prediction (optional)"
              icon="fa-solid fa-table-columns"
              persist-key="nd-code-predict-schema"
              :default-open="store.predictSchemaEnabled || store.predictionRequiresRun"
              class="code-predict-dock nd-card"
            >
              <label class="predict-requires-data">
                <input v-model="store.requiresDataForPrediction" type="checkbox" />
                <span>Schema depends on data values</span>
              </label>
              <p v-if="requiresDataHint" class="predict-schema-hint predict-requires-data-hint">
                {{ requiresDataHint }}
              </p>
              <div v-if="store.predictionRequiresRun" class="mode-banner predict-warning">
                <i class="fa-solid fa-triangle-exclamation"></i>
                <div>
                  <p class="mode-banner-title">
                    Users must run this node to see its output columns
                  </p>
                  <p class="mode-banner-body">
                    Without schema prediction, Flowfile won't guess this node's schema — downstream
                    nodes show "run this node to resolve columns" until it has run. If the output
                    columns can be derived without data, add schema prediction below so they resolve
                    instantly.
                  </p>
                </div>
              </div>
              <div v-if="!store.predictSchemaEnabled" class="predict-schema-empty">
                <p class="predict-schema-hint">
                  Declare the output schema so Flowfile can predict columns instantly, without
                  running the node (or starting a kernel). Mirrors <code>process</code> on
                  schema-only inputs — pure-polars nodes can just
                  <code>return self.process(*inputs)</code>.
                </p>
                <button
                  class="btn btn-sm btn-secondary"
                  type="button"
                  @click="store.predictSchemaEnabled = true"
                >
                  <i class="fa-solid fa-plus"></i>
                  Add schema prediction
                </button>
              </div>
              <div v-else class="predict-schema-editor">
                <ProcessCodeEditor
                  v-model="predictSchemaBody"
                  :extensions="extensions"
                  :signature="store.predictSchemaSignature"
                  title="Schema Prediction"
                  hint="Inputs mirror process: real upstream data once it has run, schema-only before. Return a frame with the output schema, or None to fall back to running the node."
                  hide-help
                  height="100%"
                  @insert="handleInsertPredictVariable"
                />
                <button
                  class="btn btn-sm btn-secondary predict-schema-remove"
                  type="button"
                  @click="store.predictSchemaEnabled = false"
                >
                  Remove schema prediction
                </button>
              </div>
            </CollapsibleSection>
          </div>
        </section>
      </div>

      <section
        ref="dock"
        class="result-dock"
        :class="{ open: resultShown, filling: store.expanded === 'result', resizing: dockResizing }"
        :style="dockStyle"
        data-testid="result-dock"
        aria-label="Test"
      >
        <div
          v-if="store.expanded !== 'result'"
          class="dock-resizer"
          role="separator"
          aria-orientation="horizontal"
          aria-label="Test area height"
          :aria-valuenow="resultShown && dockHeight !== null ? dockHeight : undefined"
          tabindex="0"
          title="Drag to resize, double-click to reset"
          data-testid="result-resizer"
          @pointerdown="startDockResize"
          @dblclick="resetDockHeight"
          @keydown.up.prevent="stepDock(1)"
          @keydown.down.prevent="stepDock(-1)"
        ></div>
        <header class="dock-head">
          <h2>
            <button
              ref="resultToggle"
              type="button"
              class="dock-toggle"
              data-testid="result-toggle"
              :aria-expanded="resultShown"
              aria-controls="nd-result-body"
              :disabled="store.expanded === 'result'"
              @click="store.resultOpen = !store.resultOpen"
            >
              <i
                class="fa-solid"
                :class="resultShown ? 'fa-chevron-down' : 'fa-chevron-up'"
                aria-hidden="true"
              />
              Test
            </button>
          </h2>
          <span class="dock-status" :class="`tone-${summary.tone}`" data-testid="result-status">
            {{ summary.text }}
          </span>
          <button
            type="button"
            class="btn btn-sm btn-secondary"
            data-testid="result-run"
            :disabled="!canRun"
            :title="
              isKernelEnv && !selectedKernelId
                ? 'Select a kernel below to run the test'
                : 'Run the node on your test data'
            "
            @click="run"
          >
            <i v-if="store.dryRun.running" class="fa-solid fa-spinner fa-spin" aria-hidden="true" />
            <i v-else class="fa-solid fa-play" aria-hidden="true" />
            {{ store.dryRun.running ? "Running…" : "Run test" }}
          </button>
          <span class="pane-actions">
            <label class="save-toggle">
              <input v-model="saveWithNode" type="checkbox" />
              Save test setup with node
            </label>
            <el-tooltip placement="top" :show-after="150" :trigger="['hover', 'focus']">
              <template #content>
                <div style="max-width: 15rem; line-height: 1.5">
                  Keeps the test data and the form's preview values
                  <strong>inside the node</strong>, so they're ready the next time you open it — and
                  travel with the node when you share or export it.
                </div>
              </template>
              <span class="help-icon" tabindex="0" aria-label="About saving the test setup">
                <i class="fa-solid fa-circle-info" aria-hidden="true"></i>
              </span>
            </el-tooltip>
            <ExpandButton part="result" label="result" />
          </span>
        </header>
        <div class="flow-canvas">
          <NodePreview
            v-if="!store.codeOnly"
            :node-active="nodeFormShown"
            @open-input="openInput"
            @open-node="nodeFormOpen = !nodeFormOpen"
            @open-result="openResult"
          />
          <div v-show="resultShown" id="nd-result-body" class="dock-body">
            <section
              v-if="inputCount > 0"
              class="dock-col nd-card input-data"
              data-testid="input-data-panel"
              aria-labelledby="nd-input-data-title"
            >
              <h3 id="nd-input-data-title" class="data-head" data-testid="input-data-title">
                <NodeIcon icon="manual_input.svg" :size="18" />
                <span class="data-name">{{ activeInputName ?? "Test data" }}</span>
                <span v-if="activeInputName" class="data-kind">Test data</span>
              </h3>
              <InputTables ref="dataTables" />
            </section>
            <section
              class="dock-col nd-card output-data"
              :class="`tone-${summary.tone}`"
              data-testid="output-panel"
              aria-labelledby="nd-output-data-title"
            >
              <h3 id="nd-output-data-title" class="data-head">
                <i class="fa-solid fa-table-list" aria-hidden="true" />
                <span class="data-name">Output</span>
                <span class="data-kind">{{ summary.text }}</span>
              </h3>
              <TestPanel />
            </section>
          </div>
        </div>
      </section>
    </div>

    <button
      v-if="split && !showSettings"
      type="button"
      class="panel-rail"
      data-testid="settings-rail"
      title="Show node settings"
      aria-label="Show node settings"
      aria-controls="node-designer-inspector"
      :aria-expanded="false"
      @click="openSettings('node-name')"
    >
      <i class="fa-solid fa-angles-left" aria-hidden="true" />
      <span class="rail-label" aria-hidden="true">Node settings</span>
    </button>
    <div v-if="sheet" class="sheet-backdrop" @click="closeInspector" />
    <aside
      v-show="showSettings"
      id="node-designer-inspector"
      ref="inspector"
      class="inspector"
      :class="{ sheet }"
      aria-labelledby="node-designer-inspector-title"
    >
      <header class="inspector-head">
        <h2 id="node-designer-inspector-title">Node settings</h2>
        <button
          type="button"
          class="btn btn-icon close-inspector"
          aria-label="Close node settings"
          :title="sheet ? 'Close (Esc)' : 'Hide (Esc)'"
          @click="closeInspector"
        >
          <i class="fa-solid" :class="sheet ? 'fa-xmark' : 'fa-angles-right'" />
        </button>
      </header>
      <MetadataPanel ref="metadata" />
    </aside>

    <div
      v-if="propsShown"
      ref="popover"
      class="props-popover control-popover"
      :style="{ left: `${place.left}px`, top: `${place.top}px`, maxHeight: `${place.maxHeight}px` }"
      role="dialog"
      aria-labelledby="nd-props-title"
      data-testid="props-popover"
    >
      <span
        v-if="place.arrow !== null"
        class="props-arrow"
        :style="{ top: `${place.arrow}px` }"
        aria-hidden="true"
      />
      <header class="inspector-head">
        <h2 id="nd-props-title">{{ propsTitle }}</h2>
        <button
          type="button"
          class="btn btn-icon close-inspector"
          :aria-label="`Close ${propsTitle.toLowerCase()}`"
          title="Close (Esc)"
          @click="closeProps"
        >
          <i class="fa-solid fa-xmark" />
        </button>
      </header>
      <ControlInspector v-if="store.selectedComponent" @insert-variable="handleInsertVariable" />
      <SectionInspector v-else />
    </div>

    <div
      v-if="nodeFormShown"
      ref="nodeForm"
      class="props-popover node-form-popover"
      :class="{ below: nodePlace.below }"
      :style="{
        left: `${nodePlace.left}px`,
        top: nodePlace.below ? `${nodePlace.offset}px` : 'auto',
        bottom: nodePlace.below ? 'auto' : `${nodePlace.offset}px`,
        maxHeight: `${nodePlace.maxHeight}px`,
      }"
      role="dialog"
      aria-labelledby="nd-node-form-title"
      data-testid="node-form-popover"
    >
      <span class="node-form-arrow" :style="{ left: `${nodePlace.arrow}px` }" aria-hidden="true" />
      <header class="inspector-head">
        <h2 id="nd-node-form-title">Settings preview</h2>
        <button
          type="button"
          class="btn btn-sm btn-secondary"
          data-testid="node-form-settings"
          @click="openSettings('node-name')"
        >
          <i class="fa-solid fa-sliders" aria-hidden="true" />
          Node settings
        </button>
        <button
          type="button"
          class="btn btn-icon close-inspector"
          aria-label="Close settings preview"
          title="Close (Esc)"
          @click="nodeFormOpen = false"
        >
          <i class="fa-solid fa-xmark" />
        </button>
      </header>
      <div class="node-form-body">
        <p class="node-form-note">
          {{
            hasParameters
              ? "What people see when they open this node. Run test uses these values."
              : "This node has no settings; it runs as it is."
          }}
        </p>
        <CustomNodeForm
          v-if="hasParameters"
          :schema="store.frontendSchema"
          :form-data="store.previewValues"
          :incoming-columns="paramColumns"
          :column-types="paramColumnTypes"
          @update:form-data="store.setPreviewValues"
        />
      </div>
    </div>

    <ProcessCodeHelpModal :show="showHelp" @close="showHelp = false" />
  </div>
</template>

<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, reactive, ref, watch } from "vue";
import { ElMessage } from "element-plus";
import { Prec, type Extension } from "@codemirror/state";
import { keymap } from "@codemirror/view";
import { useNodeDesignerStore } from "@/stores/node-designer-store";
import { useAiNodeDesignerStore } from "@/stores/ai-node-designer-store";
import { changedLines } from "../../../features/ai/nodeDesigner/changedLines";
import ProcessCodeEditor from "../ProcessCodeEditor.vue";
import ProcessCodeHelpModal from "../ProcessCodeHelpModal.vue";
import MetadataPanel from "./MetadataPanel.vue";
import NodePreview from "./NodePreview.vue";
import NodeIcon from "./NodeIcon.vue";
import CustomNodeForm from "../../../components/nodes/node-types/elements/customNode/CustomNodeForm.vue";
import FormCanvas from "./FormCanvas.vue";
import ControlInspector from "./ControlInspector.vue";
import SectionInspector from "./SectionInspector.vue";
import PaneSwitch from "./PaneSwitch.vue";
import ExpandButton from "./ExpandButton.vue";
import TestPanel from "./testPanel/TestPanel.vue";
import InputTables from "./testPanel/InputTables.vue";
import { useDryRunTest } from "../composables/useDryRunTest";
import { runSummary } from "../runSummary";
import { AUTHORING_MIN_HEIGHT, DOCK_MIN_HEIGHT, dockDrag, dockKeyStep } from "../dockResize";
import { recheckCode } from "../loadSave";
import CollapsibleSection from "../../../components/common/CollapsibleSection/CollapsibleSection.vue";

const props = defineProps<{ extensions: Extension[] }>();

const store = useNodeDesignerStore();
const {
  ports,
  activeInput,
  selectInput,
  inputCount,
  saveWithNode,
  run,
  canRun,
  isKernelEnv,
  selectedKernelId,
  hasParameters,
  paramColumns,
  paramColumnTypes,
} = useDryRunTest();
// Named as the selected source on the graph is, so the table reads as that node's data.
const activeInputName = computed(() => {
  const port = ports.value[activeInput.value];
  return !port || (ports.value.length === 1 && !port.label) ? null : port.name;
});
const workbench = ref<HTMLElement>();
const inspector = ref<HTMLElement>();
const popover = ref<HTMLElement>();
const metadata = ref<InstanceType<typeof MetadataPanel>>();
const dataTables = ref<InstanceType<typeof InputTables>>();
const editor = ref<HTMLElement>();
const resultToggle = ref<HTMLButtonElement>();
const showHelp = ref(false);
const rechecking = ref(false);

// Form and Code sit side by side from the first width; a requested panel docks above the second.
const SPLIT_MIN_WIDTH = 860;
const DOCK_MIN_CENTER = 760;
const PANEL_WIDTH = 288;
const width = ref(1280);
const split = computed(() => !store.codeOnly && width.value >= SPLIT_MIN_WIDTH);
const roomy = computed(() => width.value - PANEL_WIDTH >= SPLIT_MIN_WIDTH);

const showForm = computed(
  () =>
    !store.codeOnly &&
    (split.value
      ? store.expanded === null || store.expanded === "form"
      : store.activeTab === "form"),
);
const showCode = computed(
  () =>
    store.codeOnly ||
    (split.value
      ? store.expanded === null || store.expanded === "code"
      : store.activeTab === "code"),
);
const resultShown = computed(() => store.resultOpen || store.expanded === "result");

const DOCK_HEIGHT_KEY = "flowfile-node-designer-test-height";
function storedDockHeight(): number | null {
  try {
    return Number(window.localStorage.getItem(DOCK_HEIGHT_KEY)) || null;
  } catch {
    return null;
  }
}
const center = ref<HTMLElement>();
const dock = ref<HTMLElement>();
/** The open Test dock's height as the person set it; null leaves it to the stylesheet. */
const dockHeight = ref<number | null>(storedDockHeight());
const dockResizing = ref(false);
const dockStyle = computed(() => ({
  "--dock-min": `${DOCK_MIN_HEIGHT}px`,
  "--dock-leaves": `${AUTHORING_MIN_HEIGHT}px`,
  ...(dockHeight.value === null ? {} : { "--dock-height": `${dockHeight.value}px` }),
}));

function saveDockHeight() {
  try {
    if (dockHeight.value === null) window.localStorage.removeItem(DOCK_HEIGHT_KEY);
    else window.localStorage.setItem(DOCK_HEIGHT_KEY, String(dockHeight.value));
  } catch {
    // storage that refuses only loses the preference
  }
}

let stopDockResize: (() => void) | null = null;
/** Drag the dock's top edge: it follows the pointer and folds when dragged far down; a release keeps it. */
function startDockResize(down: PointerEvent) {
  if (stopDockResize || !center.value) return;
  // Cancelling pointerdown keeps text selection and focus changes out of the drag.
  down.preventDefault();
  const target = down.currentTarget as HTMLElement;
  const start = { open: store.resultOpen, height: dockHeight.value };
  let moved = false;
  target.setPointerCapture(down.pointerId);
  dockResizing.value = true;
  document.body.style.cursor = "row-resize";
  document.body.style.userSelect = "none";
  const move = (e: PointerEvent) => {
    // a press that barely moves is a click, not a drag
    if (!moved && Math.abs(e.clientY - down.clientY) < 3) return;
    moved = true;
    const box = center.value?.getBoundingClientRect();
    if (!box) return;
    const next = dockDrag(box.bottom - e.clientY, box.height);
    store.resultOpen = next.open;
    if (next.open) dockHeight.value = next.height;
  };
  // Also runs on lostpointercapture and unmount: any end but a release puts the dock back.
  const end = (e?: PointerEvent) => {
    if (!stopDockResize) return;
    stopDockResize = null;
    target.removeEventListener("pointermove", move);
    target.removeEventListener("pointerup", end);
    target.removeEventListener("pointercancel", end);
    target.removeEventListener("lostpointercapture", end);
    document.body.style.cursor = "";
    document.body.style.userSelect = "";
    dockResizing.value = false;
    // a dock folded by the drag opens again at the height it had
    if (e?.type !== "pointerup" || !store.resultOpen) dockHeight.value = start.height;
    if (e?.type === "pointerup") {
      if (moved) saveDockHeight();
      return;
    }
    store.resultOpen = start.open;
  };
  stopDockResize = end;
  target.addEventListener("pointermove", move);
  target.addEventListener("pointerup", end);
  target.addEventListener("pointercancel", end);
  target.addEventListener("lostpointercapture", end);
}

function resetDockHeight() {
  dockHeight.value = null;
  saveDockHeight();
}

/** An arrow key on the edge: up opens a folded dock, then each key moves the height one step. */
function stepDock(direction: -1 | 1) {
  if (!store.resultOpen) {
    if (direction === 1) store.resultOpen = true;
    return;
  }
  if (!center.value || !dock.value) return;
  dockHeight.value = dockKeyStep(
    dock.value.getBoundingClientRect().height,
    direction,
    center.value.getBoundingClientRect().height,
  );
  saveDockHeight();
}
const summary = computed(() => runSummary(store.dryRun));

// Node settings: asked for, or open by themselves while there is room and nobody closed them.
const showSettings = computed(
  () => !store.codeOnly && (store.settingsOpen || (roomy.value && store.inspector === "auto")),
);
const sheet = computed(() => showSettings.value && width.value - PANEL_WIDTH < DOCK_MIN_CENTER);

// A control's or group's properties show beside it, in the form being edited.
const propsShown = computed(
  () =>
    showForm.value &&
    store.expanded !== "result" &&
    store.formMode === "edit" &&
    store.propsOpen &&
    store.selectedSectionIndex !== null &&
    !sheet.value,
);
const propsTitle = computed(() => (store.selectedComponent ? "Control" : "Group"));

// The node on the canvas opens its form the way a node in a flow does.
const nodeFormOpen = ref(false);
const nodeForm = ref<HTMLElement>();
const nodeFormShown = computed(() => nodeFormOpen.value && !store.codeOnly && !sheet.value);
const nodePlace = reactive({ left: 0, offset: 0, maxHeight: 0, arrow: 0, below: false });
const NODE_FORM_WIDTH = 380;
const NODE_FORM_MIN_HEIGHT = 220;

/** Puts the settings preview above the node it belongs to; under it where there is no room. */
function placeNodeForm() {
  const bench = workbench.value?.getBoundingClientRect();
  const card = workbench.value
    ?.querySelector<HTMLElement>("[data-testid=preview-node]")
    ?.getBoundingClientRect();
  if (!bench || !card) return;
  const centre = card.left + card.width / 2 - bench.left;
  const left = Math.max(
    PROPS_MARGIN,
    Math.min(centre - NODE_FORM_WIDTH / 2, bench.width - NODE_FORM_WIDTH - PROPS_MARGIN),
  );
  const reach = PROPS_GAP / 2 + PROPS_MARGIN;
  const above = card.top - bench.top - reach;
  const under = bench.bottom - card.bottom - reach;
  const below = above < NODE_FORM_MIN_HEIGHT && under > above;
  nodePlace.left = left;
  nodePlace.below = below;
  nodePlace.offset = (below ? card.bottom - bench.top : bench.bottom - card.top) + PROPS_GAP / 2;
  nodePlace.maxHeight = Math.max(0, below ? under : above);
  nodePlace.arrow = centre - left;
}

let opener: HTMLElement | null = null;
let observer: ResizeObserver;
onMounted(() => {
  observer = new ResizeObserver(([entry]) => {
    width.value = entry.contentRect.width;
    schedulePlace();
    if (nodeFormShown.value) placeNodeForm();
  });
  if (workbench.value) observer.observe(workbench.value);
  workbench.value?.addEventListener("scroll", schedulePlace, { capture: true, passive: true });
  window.addEventListener("keydown", onKeydown);
  document.addEventListener("pointerdown", onPointerDown, true);
});
onBeforeUnmount(() => {
  stopDockResize?.();
  observer.disconnect();
  workbench.value?.removeEventListener("scroll", schedulePlace, true);
  window.removeEventListener("keydown", onKeydown);
  document.removeEventListener("pointerdown", onPointerDown, true);
  if (placing) cancelAnimationFrame(placing);
});
watch(
  () => store.draftId,
  () => (opener = null),
);

function rememberOpener() {
  const active = document.activeElement;
  if (
    active instanceof HTMLElement &&
    active !== document.body &&
    !inspector.value?.contains(active)
  ) {
    opener = active;
  }
}

const PROPS_WIDTH = 320;
const PROPS_GAP = 16;
const PROPS_MARGIN = 8;
const place = reactive<{ left: number; top: number; maxHeight: number; arrow: number | null }>({
  left: 0,
  top: 0,
  maxHeight: 0,
  arrow: null,
});

/** Puts the popover beside the selected control or group; under it where there is no room. */
function placeProps() {
  placing = 0;
  const bench = workbench.value?.getBoundingClientRect();
  const target = workbench.value?.querySelector<HTMLElement>(
    ".control-chrome.selected, .section-header-edit.selected",
  );
  if (!bench || !target || !popover.value) return;
  const anchor = target.getBoundingClientRect();
  const maxHeight = bench.height - 2 * PROPS_MARGIN;
  popover.value.style.maxHeight = `${maxHeight}px`;
  const height = popover.value.offsetHeight;
  let left = anchor.right - bench.left + PROPS_GAP;
  let top = anchor.top - bench.top;
  const beside = left + PROPS_WIDTH <= bench.width - PROPS_MARGIN;
  if (!beside) {
    left = Math.min(anchor.left - bench.left, bench.width - PROPS_WIDTH - PROPS_MARGIN);
    top = anchor.bottom - bench.top + PROPS_GAP / 2;
  }
  left = Math.max(PROPS_MARGIN, left);
  top = Math.max(PROPS_MARGIN, Math.min(top, bench.height - height - PROPS_MARGIN));
  const pointer = anchor.top + Math.min(anchor.height, 56) / 2 - bench.top - top;
  place.left = left;
  place.top = top;
  place.maxHeight = maxHeight;
  place.arrow = beside && pointer >= 16 && pointer <= height - 16 ? pointer : null;
}

let placing = 0;
let keyboardLast = false;
function schedulePlace() {
  if (propsShown.value && !placing) placing = requestAnimationFrame(placePropsWhenMounted);
}
async function placePropsWhenMounted() {
  await nextTick();
  placeProps();
}

// A selection made with the keyboard takes the focus along; a click leaves it where it is.
watch(propsShown, async (shown) => {
  if (!shown) return;
  const viaKeyboard = keyboardLast;
  await nextTick();
  placeProps();
  if (viaKeyboard) popover.value?.querySelector<HTMLElement>("input, select, textarea")?.focus();
});
watch(
  [
    () => store.selectedSectionIndex,
    () => store.selectedComponentIndex,
    () => store.revision,
    width,
    () => store.resultOpen,
    dockHeight,
  ],
  schedulePlace,
  { flush: "post" },
);
watch(
  [nodeFormShown, width, () => store.resultOpen, () => store.expanded, inputCount, dockHeight],
  async () => {
    if (!nodeFormShown.value) return;
    await nextTick();
    placeNodeForm();
  },
  { flush: "post" },
);
watch(
  () => store.draftId,
  () => (nodeFormOpen.value = false),
);

function closeProps() {
  store.propsOpen = false;
}

// A press outside a popover puts it away; lists and dialogs opened from inside it do not count.
function onPointerDown(event: PointerEvent) {
  keyboardLast = false;
  const target = event.target;
  if (!(target instanceof Element) || target.closest(".el-popper, .el-overlay, .modal-overlay"))
    return;
  if (propsShown.value && !target.closest(".control-popover")) store.propsOpen = false;
  if (nodeFormOpen.value && !target.closest(".node-form-popover, [data-testid=preview-node]"))
    nodeFormOpen.value = false;
}

/** Shows node settings beside whatever is open, and focuses one field. */
function openSettings(field: "node-name" | "node-inputs" = "node-name") {
  if (store.codeOnly) return;
  rememberOpener();
  nodeFormOpen.value = false;
  if (!showSettings.value) store.settingsOpen = true;
  void nextTick(() => metadata.value?.focusField(field));
}

/** Shows one input's test table in the dock, left of the output; nothing runs or saves. */
async function openInput(index: number) {
  selectInput(index);
  store.resultOpen = true;
  await nextTick();
  dataTables.value?.focus();
}

/** Unfolds the dock and brings one output's result into view. */
async function openResult(index = 0) {
  store.resultOpen = true;
  await nextTick();
  resultToggle.value?.focus();
  workbench.value?.querySelectorAll(".output-block")[index]?.scrollIntoView({ block: "nearest" });
}

/** The header's button shows node settings, or hides them when they are showing. */
function toggleSettings() {
  if (showSettings.value) closeInspector();
  else openSettings("node-name");
}

function closeInspector() {
  store.settingsOpen = false;
  if (showSettings.value) store.inspector = "closed";
  void nextTick(() => {
    if (opener?.isConnected && opener.offsetWidth) opener.focus();
    opener = null;
  });
}

// Dialogs, menus and lists close themselves first.
function overlayOpen(): boolean {
  return Array.from(
    document.querySelectorAll<HTMLElement>(
      ".el-overlay, .modal-overlay, .el-popover, .el-dropdown__popper, .el-select__popper, .library-backdrop",
    ),
  ).some(
    (el) =>
      el.style.display !== "none" &&
      el.getClientRects().length > 0 &&
      !/-leave-(active|to)\b/.test(el.className),
  );
}

// Escape steps back once: the properties popover, node settings, an expanded part, the selection.
// A key pressed in another part of the app, such as the assistant, is not this page's.
function elsewhere(target: EventTarget | null): boolean {
  if (!(target instanceof Element) || target === document.body) return false;
  return !target.closest(".node-designer-page") && !target.contains(workbench.value ?? null);
}

function onKeydown(event: KeyboardEvent) {
  keyboardLast = true;
  if (event.defaultPrevented || elsewhere(event.target) || overlayOpen()) return;
  if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
    if (canRun.value) void run();
    event.preventDefault();
    return;
  }
  if (event.key !== "Escape") return;
  if (nodeFormShown.value) nodeFormOpen.value = false;
  else if (propsShown.value) closeProps();
  else if (showSettings.value) closeInspector();
  else if (store.expanded !== null) store.expanded = null;
  else if (store.selectedSectionIndex !== null) store.clearSelection();
  else return;
  event.preventDefault();
}

const nodeDesign = useAiNodeDesignerStore();
const aiLines = computed(() => (store.codeOnly ? [] : (nodeDesign.highlight?.lines ?? [])));

// The editor binds Mod-Enter itself, so the run shortcut is given to it directly.
const editorExtensions = computed<Extension[]>(() => [
  ...(aiLines.value.length ? [changedLines(aiLines.value)] : []),
  Prec.highest(
    keymap.of([
      {
        key: "Mod-Enter",
        run: () => {
          if (canRun.value) void run();
          return true;
        },
      },
    ]),
  ),
  ...props.extensions,
]);

defineExpose({ openSettings, toggleSettings, settingsShown: showSettings });

// The visual designer edits the body under a fixed signature; code-only edits the whole file.
const processCode = computed({
  get: () => (store.codeOnly ? store.processCode : store.processBody),
  set: (value: string) => {
    if (store.codeOnly) store.processCode = value;
    else store.processBody = value;
  },
});

const predictSchemaBody = computed({
  get: () => store.predictSchemaBody,
  set: (value: string) => {
    store.predictSchemaBody = value;
  },
});

const requiresDataHint = computed(() => {
  if (!store.requiresDataForPrediction) {
    return "Off: Flowfile predicts this node's output columns by running process() on empty, schema-only inputs.";
  }
  if (store.predictSchemaEnabled) {
    return "On: predict_output_schema receives real upstream data where available; an un-run kernel upstream shows a warning instead of running implicitly.";
  }
  return "";
});

/** Inserts a line under the leading comments of a function body. */
function insertAfterComments(lines: string[], start: number, code: string) {
  let index = start;
  while (
    index < lines.length &&
    (lines[index].trim().startsWith("#") || lines[index].trim() === "")
  ) {
    index++;
  }
  lines.splice(index, 0, code);
  return lines.join("\n");
}

function handleInsertPredictVariable(code: string) {
  store.predictSchemaBody = insertAfterComments(store.predictSchemaBody.split("\n"), 0, code);
}

async function recheck() {
  rechecking.value = true;
  try {
    const flipped = await recheckCode();
    if (flipped) {
      ElMessage.success("This file now fits the visual editor — the form is back.");
      store.activeTab = "form";
    } else {
      ElMessage.info("Still outside the visual subset. See the listed issues.");
    }
  } catch {
    ElMessage.error("Re-check failed.");
  } finally {
    rechecking.value = false;
  }
}

function handleInsertVariable(code: string) {
  store.propsOpen = false;
  store.activeTab = "code";
  if (store.expanded !== "code") store.expanded = null;
  void nextTick(() => editor.value?.querySelector<HTMLElement>(".cm-content")?.focus());
  if (store.codeOnly) {
    const lines = store.processCode.split("\n");
    const def = lines.findIndex((line) => line.trim().startsWith("def process"));
    store.processCode = insertAfterComments(lines, def === -1 ? 1 : def + 1, code);
    return;
  }
  store.processBody = insertAfterComments(store.processBody.split("\n"), 0, code);
}
</script>

<style scoped>
.workbench {
  position: relative;
  display: flex;
  flex: 1;
  min-width: 0;
  min-height: 0;
}
.center {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-width: 0;
  min-height: 0;
}
.authoring {
  display: grid;
  flex: 1;
  grid-template-columns: clamp(340px, 40%, 520px) minmax(0, 1fr);
  min-height: 0;
}
.authoring.one {
  grid-template-columns: minmax(0, 1fr);
}
.pane {
  display: flex;
  flex-direction: column;
  min-width: 0;
  min-height: 0;
}
.authoring:not(.one) .form-pane {
  border-right: 1px solid var(--color-border-primary);
}
.pane-head,
.dock-head {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
  flex-shrink: 0;
  min-height: 32px;
  padding: var(--spacing-3) var(--nd-gutter) var(--spacing-2);
}
.pane-head h2,
.dock-head h2 {
  margin: 0;
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}
.pane-actions {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  margin-left: auto;
  min-width: 0;
}
.form-pane :deep(.form-canvas) {
  padding-inline: var(--nd-gutter);
}
.code-body {
  display: flex;
  flex: 1;
  flex-direction: column;
  gap: var(--spacing-3);
  min-height: 0;
  padding: 0 var(--nd-gutter) var(--spacing-3);
  overflow-y: auto;
}
.code-editor-wrap {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-height: 220px;
  padding: var(--spacing-3);
}
.code-predict-dock {
  flex-shrink: 0;
  margin-bottom: 0;
  padding: var(--spacing-2) var(--spacing-3);
}
.code-predict-dock :deep(.cs-body) {
  margin-top: var(--spacing-2);
}

.result-dock {
  position: relative;
  display: flex;
  flex-direction: column;
  flex-shrink: 0;
  min-height: 0;
  background: var(--color-background-primary);
  border-top: 1px solid var(--color-border-primary);
}
.result-dock.open {
  height: var(--dock-height, clamp(360px, 55%, 560px));
  max-height: max(var(--dock-min), calc(100% - var(--dock-leaves)));
}
.result-dock.filling {
  flex: 1;
  height: auto;
  max-height: none;
}
.dock-resizer {
  position: absolute;
  top: -4px;
  right: 0;
  left: 0;
  z-index: 2;
  height: 7px;
  cursor: row-resize;
  touch-action: none;
}
.dock-resizer:hover,
.dock-resizer:focus-visible,
.result-dock.resizing .dock-resizer {
  background: var(--color-primary);
  opacity: 0.4;
  outline: none;
}
.dock-head {
  flex-wrap: wrap;
  row-gap: var(--spacing-1);
  padding-block: var(--spacing-1-5);
}
.dock-toggle {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-2);
  height: 28px;
  margin-left: calc(-1 * var(--spacing-2));
  padding: 0 var(--spacing-2);
  border: none;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: inherit;
  font: inherit;
  cursor: pointer;
}
.dock-toggle i {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}
.dock-toggle:hover:not(:disabled) {
  background: var(--color-background-tertiary);
}
.dock-toggle:disabled {
  cursor: default;
}
.dock-toggle:focus-visible,
.help-icon:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: 2px;
}
.dock-status {
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  white-space: nowrap;
}
.dock-status.tone-ok {
  color: var(--color-success);
}
.dock-status.tone-error {
  color: var(--color-danger);
}
.save-toggle {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1-5);
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  white-space: nowrap;
}
.help-icon {
  border-radius: 50%;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  cursor: help;
}
/* One canvas: the graph, and under each end of it the data that node holds. */
.flow-canvas {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-height: 0;
  border-top: 1px solid var(--color-border-light);
  background:
    radial-gradient(var(--color-border-primary) 1px, transparent 1px) center / 14px 14px,
    var(--color-background-secondary);
}
.dock-body {
  container: nd-dock / inline-size;
  display: flex;
  flex: 1;
  gap: var(--nd-gutter);
  min-height: 0;
  padding: 0 var(--nd-gutter) var(--spacing-3);
  overflow: hidden;
}
.dock-col {
  display: flex;
  flex: 1 1 0;
  flex-direction: column;
  min-width: 0;
  min-height: 0;
  padding: var(--spacing-3);
  overflow-y: auto;
}
/* The card wears its node's name and accent: the table belongs to the marked source. */
.data-head {
  display: flex;
  align-items: center;
  flex-shrink: 0;
  gap: var(--spacing-2);
  min-width: 0;
  margin: 0 0 var(--spacing-3);
  color: var(--color-text-primary);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-semibold);
}
.data-head i {
  color: var(--color-text-tertiary);
}
.data-name {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.data-kind {
  flex-shrink: 0;
  color: var(--color-text-tertiary);
  font-weight: var(--font-weight-normal, 400);
}
.dock-col.input-data {
  border-color: var(--color-accent);
}
.dock-col.output-data.tone-ok {
  border-color: var(--color-success);
}
.dock-col.output-data.tone-ok .data-head i,
.dock-col.output-data.tone-ok .data-kind {
  color: var(--color-success);
}
.dock-col.output-data.tone-error {
  border-color: var(--color-danger);
}
.dock-col.output-data.tone-error .data-head i,
.dock-col.output-data.tone-error .data-kind {
  color: var(--color-danger);
}
@container nd-dock (max-width: 699px) {
  .dock-body {
    display: block;
    overflow-y: auto;
  }
  .dock-col {
    overflow: visible;
  }
  .dock-col + .dock-col {
    margin-top: var(--spacing-3);
  }
}

.inspector {
  display: flex;
  flex: none;
  flex-direction: column;
  width: 288px;
  min-height: 0;
  box-sizing: border-box;
  background: var(--color-background-primary);
  border-left: 1px solid var(--color-border-primary);
}
.inspector.sheet {
  position: absolute;
  inset: 0 0 0 auto;
  width: min(320px, 100%);
  z-index: 3;
  box-shadow: var(--shadow-lg, 0 8px 24px rgb(0 0 0 / 16%));
}
.inspector-head {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  min-height: 44px;
  padding: var(--spacing-1) var(--nd-inset);
  border-bottom: 1px solid var(--color-border-primary);
  flex-shrink: 0;
}
.inspector-head h2 {
  flex: 1;
  min-width: 0;
  margin: 0;
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}
.close-inspector {
  width: 28px;
  height: 28px;
  border-color: transparent;
  box-shadow: none;
  background: transparent;
  color: var(--color-text-secondary);
}
.inspector :deep(.panel) {
  flex: 1;
  min-height: 0;
  border: none;
  border-radius: 0;
  background: transparent;
}
.inspector :deep(.panel-content) {
  padding: var(--nd-inset);
}
/* The selection's properties, floating beside the control they belong to. */
.props-popover {
  position: absolute;
  z-index: 4;
  display: flex;
  flex-direction: column;
  width: 320px;
  max-width: calc(100% - 16px);
  box-sizing: border-box;
  border: 1px solid var(--color-accent);
  border-radius: var(--border-radius-lg);
  background: var(--color-background-primary);
  box-shadow: var(--shadow-lg, 0 8px 24px rgb(0 0 0 / 16%));
}
.props-popover :deep(.panel) {
  flex: 1;
  min-height: 0;
  border: none;
  border-radius: 0;
  background: transparent;
  overflow-y: auto;
}
.props-popover :deep(.panel-content) {
  padding: var(--nd-inset);
}
.props-arrow {
  position: absolute;
  left: -6px;
  width: 10px;
  height: 10px;
  margin-top: -5px;
  border-bottom: 1px solid var(--color-accent);
  border-left: 1px solid var(--color-accent);
  background: var(--color-background-primary);
  transform: rotate(45deg);
}
.node-form-popover {
  width: 380px;
}
.node-form-popover.below .node-form-arrow {
  top: -6px;
  bottom: auto;
  transform: rotate(225deg);
}
.node-form-arrow {
  position: absolute;
  bottom: -6px;
  width: 10px;
  height: 10px;
  margin-left: -5px;
  border-right: 1px solid var(--color-accent);
  border-bottom: 1px solid var(--color-accent);
  background: var(--color-background-primary);
  transform: rotate(45deg);
}
.node-form-body {
  flex: 1;
  min-height: 0;
  padding: var(--nd-inset);
  overflow-y: auto;
}
.node-form-note {
  margin: 0 0 var(--spacing-3);
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}
.node-form-body :deep(.listbox-wrapper) {
  margin: 0 0 var(--spacing-3);
  padding: 0;
  background: none;
  box-shadow: none;
}
/* The folded panel, mirroring the node list's rail on the other side. */
.panel-rail {
  display: flex;
  flex: none;
  flex-direction: column;
  align-items: center;
  gap: var(--spacing-3);
  width: 40px;
  padding: var(--spacing-4) 0;
  border: none;
  border-left: 1px solid var(--color-border-primary);
  background: var(--color-background-primary);
  color: var(--color-text-tertiary);
  font: inherit;
  cursor: pointer;
  transition:
    background-color var(--transition-fast),
    color var(--transition-fast);
}
.panel-rail:hover {
  background: var(--color-background-hover);
  color: var(--color-text-primary);
}
.panel-rail:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: -2px;
}
.rail-label {
  writing-mode: vertical-rl;
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  letter-spacing: 0.06em;
  text-transform: uppercase;
}
.sheet-backdrop {
  position: absolute;
  inset: 0;
  background: rgb(0 0 0 / 15%);
  z-index: 2;
}

.predict-schema-empty {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: var(--spacing-2);
}
.predict-schema-hint {
  margin: 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}
.predict-schema-editor {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}
.predict-schema-editor :deep(.cm-editor) {
  max-height: 220px;
}
.predict-schema-remove {
  align-self: flex-end;
}
.predict-requires-data {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  font-size: var(--font-size-sm);
  cursor: pointer;
  margin-bottom: var(--spacing-1);
}
.predict-requires-data-hint {
  margin: 0 0 var(--spacing-2);
}
.predict-warning {
  margin-bottom: var(--spacing-2);
}
.mode-banner,
.code-only-banner {
  display: flex;
  gap: var(--spacing-2-5);
  padding: var(--spacing-3);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  border: 1px solid var(--color-border-primary);
}
.mode-banner {
  align-items: flex-start;
}
.code-only-banner {
  flex-direction: column;
  flex-shrink: 0;
}
.mode-banner i,
.code-only-head i {
  color: var(--color-warning);
}
.mode-banner-title {
  margin: 0;
  font-weight: var(--font-weight-semibold);
  font-size: var(--font-size-sm);
}
.mode-banner-body {
  margin: var(--spacing-1) 0 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}
.code-only-head {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  font-size: var(--font-size-sm);
}
.recheck-btn {
  margin-left: auto;
}
.issue-list {
  margin: var(--spacing-1) 0 0;
  padding-left: 1.25rem;
  font-size: var(--font-size-xs);
}
.issue-list li.error {
  color: var(--color-danger);
}
.issue-list li.warning {
  color: var(--color-warning);
}
</style>
