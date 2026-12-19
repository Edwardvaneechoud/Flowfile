<template>
  <div class="node-preview" :class="`layout-${layout}`">
    <div ref="graph" class="graph" :style="{ '--handles': Math.max(1, ports.length, outputs) }">
      <ul
        v-if="ports.length"
        ref="sourceList"
        class="sources"
        :class="{ 'fade-top': fade.top, 'fade-bottom': fade.bottom }"
        aria-label="Test inputs"
        @scroll.passive="schedule"
      >
        <li v-for="port in ports" :key="port.index">
          <button
            type="button"
            class="node source"
            :class="{ active: isActive(port.index) }"
            :data-testid="`manual-input-${port.index}`"
            :data-port="port.index"
            :title="port.fullName"
            :aria-current="isActive(port.index) ? 'true' : undefined"
            @click="emit('open-input', port.index)"
          >
            <NodeIcon icon="manual_input.svg" :size="20" />
            <span class="node-text">
              <span class="node-name">
                <span v-if="port.label" class="visually-hidden">Input {{ port.index }}:</span>
                {{ ports.length === 1 && !port.label ? "Test data" : port.name }}
              </span>
              <small :class="{ empty: !port.hasData }">{{ portSummary(port) }}</small>
            </span>
          </button>
        </li>
      </ul>
      <button
        ref="card"
        type="button"
        class="node current"
        :class="{ active: nodeActive }"
        title="Preview this node's settings"
        data-testid="preview-node"
        :aria-expanded="nodeActive"
        @click="emit('open-node')"
      >
        <NodeIcon :icon="store.nodeMetadata.node_icon" :size="28" />
        <span class="node-text">
          <span class="node-name">{{ store.nodeMetadata.node_name || "Untitled node" }}</span>
          <small>{{ store.nodeMetadata.node_category || "Custom" }}</small>
        </span>
      </button>
      <ul v-if="outputs > 0" ref="outputList" class="outputs" aria-label="Outputs">
        <li v-for="(out, index) in outputNodes" :key="index">
          <button
            type="button"
            class="node output"
            :class="`tone-${out.tone}`"
            :data-testid="`preview-output-${index}`"
            :data-output="index"
            :title="`Show the test result of ${out.name}`"
            @click="emit('open-result', index)"
          >
            <i class="fa-solid fa-table-list output-icon" aria-hidden="true" />
            <span class="node-text">
              <span class="node-name">{{ out.name }}</span>
              <small>{{ out.text }}</small>
            </span>
          </button>
        </li>
      </ul>
      <svg v-if="edges.length || handles.length" class="edges" aria-hidden="true">
        <path
          v-for="edge in edges"
          :key="edge.key"
          class="edge"
          :class="{
            active: edge.port !== null && isActive(edge.port),
            dashed:
              edge.port !== null
                ? !ports[edge.port]?.hasData
                : outputNodes[edge.output ?? 0]?.tone !== 'ok',
            failed: edge.port === null && outputNodes[edge.output ?? 0]?.tone === 'error',
          }"
          :d="edge.d"
        />
        <circle
          v-for="handle in handles"
          :key="handle.key"
          class="handle"
          :class="{
            active: handle.port !== null && isActive(handle.port),
            hidden: handle.hidden,
          }"
          :cx="handle.x"
          :cy="handle.y"
          r="4"
        />
      </svg>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, reactive, ref, watch } from "vue";
import { useNodeDesignerStore } from "@/stores/node-designer-store";
import { useDryRunTest } from "../composables/useDryRunTest";
import { portSummary } from "../inputPorts";
import { outputSummaries } from "../runSummary";
import NodeIcon from "./NodeIcon.vue";

/** The node's settings preview is open on it. */
defineProps<{ nodeActive?: boolean }>();
const emit = defineEmits<{
  (e: "open-input" | "open-result", index: number): void;
  (e: "open-node"): void;
}>();
const store = useNodeDesignerStore();
const { activeInput, ports } = useDryRunTest();
const graph = ref<HTMLElement>();
const sourceList = ref<HTMLElement>();
const card = ref<HTMLElement>();
const outputList = ref<HTMLElement>();
const dockOpen = computed(() => store.resultOpen || store.expanded === "result");

// Handles sit this far apart on the card, as they do on the canvas.
const HANDLE_SPACING = 16;

const outputs = computed(() => Math.max(0, store.nodeMetadata.number_of_outputs ?? 1));
const outputNodes = computed(() =>
  outputSummaries(store.dryRun, store.nodeMetadata.output_names ?? [], outputs.value),
);

// The input whose table the dock shows under the graph.
const isActive = (index: number) => dockOpen.value && index === activeInput.value;

const layout = computed(() => {
  const count = ports.value.length;
  if (count === 0) return "none";
  if (count === 1) return "single";
  return count <= 3 ? "stack" : "list";
});

interface Edge {
  key: string;
  port: number | null;
  output?: number;
  d: string;
}
interface HandleDot {
  key: string;
  port: number | null;
  x: number;
  y: number;
  hidden: boolean;
}
const edges = ref<Edge[]>([]);
const handles = ref<HandleDot[]>([]);
const fade = reactive({ top: false, bottom: false });

function handleY(top: number, height: number, index: number, count: number) {
  return top + height / 2 + (index - (count - 1) / 2) * HANDLE_SPACING;
}

/** Draws each visible source's edge into its own handle; a scrolled-away source's handle dims. */
function measure() {
  frame = 0;
  const box = graph.value?.getBoundingClientRect();
  const node = card.value?.getBoundingClientRect();
  if (!box || !node || !box.width) {
    edges.value = [];
    handles.value = [];
    return;
  }
  const count = ports.value.length;
  const left = node.left - box.left;
  const right = node.right - box.left;
  const top = node.top - box.top;
  const dots: HandleDot[] = [];
  for (let i = 0; i < outputs.value; i++)
    dots.push({
      key: `out-${i}`,
      port: null,
      x: right,
      y: handleY(top, node.height, i, outputs.value),
      hidden: false,
    });

  const list = sourceList.value;
  const next: Edge[] = [];
  if (list) {
    const view = list.getBoundingClientRect();
    fade.top = list.scrollTop > 1;
    fade.bottom = list.scrollTop + list.clientHeight < list.scrollHeight - 1;
    for (const source of Array.from(list.querySelectorAll<HTMLElement>("[data-port]"))) {
      const index = Number(source.dataset.port);
      if (index >= count) continue;
      const rect = source.getBoundingClientRect();
      const middle = rect.top + rect.height / 2;
      const y2 = handleY(top, node.height, index, count);
      const hidden = middle < view.top || middle > view.bottom;
      dots.push({ key: `in-${index}`, port: index, x: left, y: y2, hidden });
      if (hidden) continue;
      const x1 = rect.right - box.left;
      const y1 = middle - box.top;
      const bend = Math.max(12, (left - x1) / 2);
      next.push({
        key: `in-${index}`,
        port: index,
        d: `M ${x1} ${y1} C ${x1 + bend} ${y1}, ${left - bend} ${y2}, ${left} ${y2}`,
      });
    }
  } else {
    fade.top = fade.bottom = false;
  }
  const targets = outputList.value?.querySelectorAll<HTMLElement>("[data-output]") ?? [];
  for (const target of Array.from(targets)) {
    const index = Number(target.dataset.output);
    if (index >= outputs.value) continue;
    const rect = target.getBoundingClientRect();
    const x2 = rect.left - box.left;
    const y2 = rect.top + rect.height / 2 - box.top;
    const y1 = handleY(top, node.height, index, outputs.value);
    const bend = Math.max(12, (x2 - right) / 2);
    next.push({
      key: `out-${index}`,
      port: null,
      output: index,
      d: `M ${right} ${y1} C ${right + bend} ${y1}, ${x2 - bend} ${y2}, ${x2} ${y2}`,
    });
  }
  edges.value = next;
  handles.value = dots;
}

let frame = 0;
function schedule() {
  if (!frame) frame = requestAnimationFrame(measure);
}

let observer: ResizeObserver | undefined;
function observe() {
  observer?.disconnect();
  for (const el of [graph.value, sourceList.value, card.value, outputList.value])
    if (el) observer?.observe(el);
}
onMounted(() => {
  observer = new ResizeObserver(schedule);
  observe();
  schedule();
});
onBeforeUnmount(() => {
  observer?.disconnect();
  if (frame) cancelAnimationFrame(frame);
});

watch(
  () => [
    ports.value.map((port) => `${port.name}:${port.hasData}`).join("|"),
    outputNodes.value.map((out) => out.name).join("|"),
  ],
  async () => {
    await nextTick();
    observe();
    schedule();
  },
);

// Only the list scrolls, so the page and the editor below keep their place.
watch(
  [activeInput, () => ports.value.length, dockOpen],
  async () => {
    await nextTick();
    const list = sourceList.value;
    const source = list?.querySelector<HTMLElement>(`[data-port="${activeInput.value}"]`);
    if (!list || !source || list.scrollHeight <= list.clientHeight) return;
    const offset = source.getBoundingClientRect().top - list.getBoundingClientRect().top;
    if (offset < 0) list.scrollTop += offset - 8;
    else if (offset + source.offsetHeight > list.clientHeight)
      list.scrollTop += offset + source.offsetHeight - list.clientHeight + 8;
    schedule();
  },
  { immediate: true },
);
</script>

<style scoped>
.node-preview {
  flex-shrink: 0;
  padding: var(--spacing-5) var(--nd-gutter, var(--spacing-4)) var(--spacing-6);
}
.graph {
  position: relative;
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 48px;
  max-width: 920px;
  margin-inline: auto;
}
.sources {
  display: flex;
  flex: 0 1 220px;
  flex-direction: column;
  gap: var(--spacing-2);
  min-width: 0;
  max-height: 168px;
  margin: 0;
  padding: 0;
  list-style: none;
  overflow-y: auto;
  overscroll-behavior: contain;
  scrollbar-width: thin;
}
.sources.fade-top {
  --fade: linear-gradient(to bottom, transparent, #000 16px);
}
.sources.fade-bottom {
  --fade: linear-gradient(to top, transparent, #000 16px);
}
.sources.fade-top.fade-bottom {
  --fade: linear-gradient(to bottom, transparent, #000 16px, #000 calc(100% - 16px), transparent);
}
.sources.fade-top,
.sources.fade-bottom {
  -webkit-mask-image: var(--fade);
  mask-image: var(--fade);
}
.node {
  display: flex;
  align-items: center;
  width: 100%;
  min-width: 0;
  gap: var(--spacing-2);
  box-sizing: border-box;
  text-align: left;
  background: var(--color-background-primary);
  border-radius: var(--border-radius-lg);
  border: 1px solid var(--color-border-primary);
  box-shadow: var(--shadow-xs, var(--shadow-sm));
  color: var(--color-text-primary);
  font: inherit;
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-semibold);
  cursor: pointer;
  transition:
    border-color var(--transition-fast),
    background-color var(--transition-fast);
}
.node:hover {
  border-color: var(--color-accent);
}
.node:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: 2px;
}
.source {
  min-height: 40px;
  padding: var(--spacing-1) var(--spacing-2-5);
  line-height: 1.3;
}
.source.active {
  border-color: var(--color-accent);
  background: var(--color-accent-subtle);
}
/* As tall as its handles need, never a tall empty box. */
.current {
  flex: 0 1 240px;
  min-height: max(56px, calc(var(--handles) * 16px + 16px));
  padding: var(--spacing-2) var(--spacing-3) var(--spacing-2) var(--spacing-4);
  font-size: var(--font-size-base);
  border-color: var(--color-accent);
}
.current.active {
  background: var(--color-accent-subtle);
}
.outputs {
  display: flex;
  flex: 0 1 190px;
  flex-direction: column;
  gap: var(--spacing-2);
  min-width: 0;
  margin: 0;
  padding: 0;
  list-style: none;
}
.output {
  min-height: 40px;
  padding: var(--spacing-1) var(--spacing-3);
  line-height: 1.3;
}
.output-icon {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-md);
}
.output.tone-ok {
  border-color: var(--color-success);
}
.output.tone-ok .output-icon {
  color: var(--color-success);
}
.output.tone-error {
  border-color: var(--color-danger);
}
.output.tone-error .output-icon,
.output.tone-error small {
  color: var(--color-danger);
}
.node-text {
  display: block;
  min-width: 0;
}
.node-name,
small {
  display: block;
  white-space: nowrap;
  text-overflow: ellipsis;
  overflow: hidden;
}
small {
  margin-top: 1px;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
}
small.empty {
  color: var(--color-text-tertiary);
}
.edges {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
  overflow: visible;
  pointer-events: none;
}
.edge {
  fill: none;
  stroke: var(--color-text-tertiary);
  stroke-width: 1.5;
  opacity: 0.7;
}
.edge.dashed {
  stroke-dasharray: 4 4;
}
.edge.failed {
  stroke: var(--color-danger);
}
.edge.active {
  stroke: var(--color-accent);
  stroke-width: 2;
  opacity: 1;
}
.handle {
  fill: var(--color-background-primary);
  stroke: var(--color-text-tertiary);
  stroke-width: 1.5;
}
.handle.hidden {
  opacity: 0.35;
}
.handle.active {
  fill: var(--color-accent);
  stroke: var(--color-accent);
}
.visually-hidden {
  position: absolute;
  width: 1px;
  height: 1px;
  overflow: hidden;
  clip-path: inset(50%);
  white-space: nowrap;
}
@media (max-height: 650px) {
  .node-preview {
    padding-block: var(--spacing-2);
  }
  .sources {
    max-height: 112px;
    gap: var(--spacing-1);
  }
  .source {
    min-height: 32px;
  }
  .layout-stack small,
  .layout-single small {
    display: none;
  }
}
@media (prefers-reduced-motion: reduce) {
  .node {
    transition: none;
  }
}
</style>
