<script setup lang="ts">
// The assistant, docked beside every page (mounted once in AppLayout). Hosts the
// AI assistant body and the "Ask your data" mode, and shows what it takes from the
// page as removable chips. A file dropped on the dock becomes a source of the question.

import { computed, nextTick, onBeforeUnmount, reactive, ref, watch } from "vue";
import { useRoute } from "vue-router";
import AiAssistant from "../ai/AiAssistant.vue";
import { railPhone } from "../../components/layout/Sidebar/rail";
import { DRAG_WATCHDOG_MS, hasFiles } from "../../composables/useFileDropImport";
import authService from "../../services/auth.service";
import { useAiStore } from "../../stores/ai-store";
import { useAssistantAskStore, type AskTable } from "../../stores/assistant-ask-store";
import { useEditorStore } from "../../stores/editor-store";
import { useFlowStore } from "../../stores/flow-store";
import { useNodeStore } from "../../stores/node-store";
import AskPanel from "./AskPanel.vue";
import ContextChip from "./ContextChip.vue";
import FixRunCard from "./FixRunCard.vue";
import PasteCard from "./PasteCard.vue";
import { canvasNode, readCanvasSelection } from "./canvasSelection";
import { applyChecks, checkReference, droppedText, type ReferenceCheck } from "./contextCheck";
import { pageContext } from "./pageContext";
import {
  DOCK_DEFAULT_WIDTH,
  DOCK_MIN_WIDTH,
  PAGE_MIN_WIDTH,
  PLACEMENT_KEY,
  defaultFloatRect,
  dockedWidth,
  dragDockWidth,
  fitFloatRect,
  moveFloatRect,
  nearestDockSide,
  readPlacement,
  resizeFloatRect,
  snapDockSide,
  stepDockWidth,
  type AssistantPlacement,
  type DockSide,
  type RenderRect,
  type ResizeEdges,
} from "./assistantPlacement";

const props = defineProps<{
  /** The page area beside the panel (AppLayout's), which it narrows when docked and floats over otherwise. */
  page: HTMLElement | null;
}>();

const route = useRoute();
const aiStore = useAiStore();
const askStore = useAssistantAskStore();
const editorStore = useEditorStore();
const flowStore = useFlowStore();
const nodeStore = useNodeStore();

const open = computed(() => editorStore.isAiOpen);

// Core answers the /ai/assistant routes on a desktop only (404 wherever sharing is on), so Ask,
// Paste and Explain and fix show only there.
const assistantRoutes = computed(() => authService.isInDesktopMode());

const canvasNodes = computed(() => {
  if (route.name !== "designer") return [];
  const instance = flowStore.vueFlowInstance;
  const selected = readCanvasSelection(instance);
  if (editorStore.isDrawerOpen && nodeStore.nodeId > 0) {
    selected.push(canvasNode(instance, nodeStore.nodeId));
  }
  return selected;
});

const items = computed(() =>
  pageContext({
    routeName: typeof route.name === "string" ? route.name : null,
    query: route.query,
    params: route.params,
    flowId: flowStore.flowId,
    nodes: canvasNodes.value,
  }),
);

// Chips removed by hand stay removed until the page changes.
const removed = ref(new Set<string>());
watch(
  () => route.fullPath,
  () => {
    removed.value = new Set();
  },
);

const checks = reactive(new Map<string, ReferenceCheck>());

// References are checked while the dock is open, through the routes their pages use.
watch(
  [open, () => items.value.filter((i) => i.kind === "ref").map((i) => i.key)],
  ([isOpen, keys]) => {
    for (const key of Array.from(checks.keys())) if (!keys.includes(key)) checks.delete(key);
    if (!isOpen) return;
    for (const item of items.value) {
      if (item.kind !== "ref" || checks.has(item.key)) continue;
      const key = item.key;
      checks.set(key, { status: "ok", name: null });
      void checkReference(item.refKind, item.id).then((result) => {
        if (checks.has(key)) checks.set(key, result);
      });
    }
  },
  { immediate: true },
);

const shown = computed(() => applyChecks(items.value, checks, removed.value));
const chips = computed(() => shown.value.chips);
const dropped = computed(() => shown.value.dropped);

// The store reads these when Send is pressed.
watch(chips, (current) => aiStore.setPageContext(current), { immediate: true });

const removeChip = (key: string): void => {
  removed.value = new Set([...removed.value, key]);
};

// The catalog tables in context are what an ask reads, with the files dropped here.
const askTables = computed<AskTable[]>(() =>
  chips.value.flatMap((chip) =>
    chip.kind === "ref" && chip.refKind === "table"
      ? [{ key: chip.key, id: Number(chip.id), label: chip.label }]
      : [],
  ),
);

type DockMode = "ask" | "chat";
const chosenMode = ref<DockMode | null>(null);
watch(
  () => route.fullPath,
  () => {
    chosenMode.value = null;
  },
);
// "Ask your data" unless chosen otherwise, while a table or a file is there to ask about.
const mode = computed<DockMode>(() => {
  if (!assistantRoutes.value) return "chat";
  const sources = askTables.value.length + askStore.pickedTables.length + askStore.files.length;
  return chosenMode.value ?? (sources > 0 ? "ask" : "chat");
});

// The answer stays in view on the page its flow opened on.
const keepAsking = (): void => {
  void nextTick(() => {
    chosenMode.value = "ask";
  });
};

// A staged paste is reviewed in the Assistant body, where the diff preview is.
const showStaged = (): void => {
  void nextTick(() => {
    chosenMode.value = "chat";
  });
};

const dropping = ref(false);
// WKWebView can swallow the closing dragleave, so the outline clears itself.
let dragWatchdog: ReturnType<typeof setTimeout> | null = null;

const stopDropping = (): void => {
  dropping.value = false;
  if (dragWatchdog) clearTimeout(dragWatchdog);
  dragWatchdog = null;
};
onBeforeUnmount(stopDropping);

const carriesFiles = (event: DragEvent): boolean => assistantRoutes.value && hasFiles(event);

const onDragOver = (event: DragEvent): void => {
  if (!carriesFiles(event)) return;
  event.preventDefault();
  dropping.value = true;
  if (dragWatchdog) clearTimeout(dragWatchdog);
  dragWatchdog = setTimeout(stopDropping, DRAG_WATCHDOG_MS);
};

const onDragLeave = (event: DragEvent): void => {
  const dock = event.currentTarget as HTMLElement;
  if (!dock.contains(event.relatedTarget as Node | null)) stopDropping();
};

const onDrop = async (event: DragEvent): Promise<void> => {
  if (!carriesFiles(event)) return;
  event.preventDefault();
  stopDropping();
  chosenMode.value = "ask";
  for (const file of Array.from(event.dataTransfer?.files ?? [])) await askStore.upload(file);
};

const close = (): void => {
  editorStore.closeAiDrawer();
};

const loadPlacement = (): AssistantPlacement => {
  try {
    return readPlacement(window.localStorage.getItem(PLACEMENT_KEY));
  } catch {
    return readPlacement(null);
  }
};
const placement = ref<AssistantPlacement>(loadPlacement());
const savePlacement = (): void => {
  try {
    window.localStorage.setItem(PLACEMENT_KEY, JSON.stringify(placement.value));
  } catch {
    // A browser that keeps nothing still shows the panel as set for this visit.
  }
};

const dockEl = ref<HTMLElement | null>(null);
// The page area relative to AppLayout's content row; `room` is its width with nothing docked.
const pageBox = ref({ left: 0, top: 0, height: 0 });
const room = ref(0);
const floating = computed(() => placement.value.floating && !railPhone.value);
const docked = computed(() => !placement.value.floating && !railPhone.value);

const measure = (): void => {
  const page = props.page;
  if (!page) return;
  pageBox.value = { left: page.offsetLeft, top: page.offsetTop, height: page.offsetHeight };
  const inRow = open.value && docked.value && dockEl.value ? dockEl.value.offsetWidth : 0;
  room.value = page.offsetWidth + inRow;
};

// A frame later, so a width the measure changes is not reported back within the same frame.
let frame = 0;
const measureSoon = (): void => {
  if (frame) return;
  frame = requestAnimationFrame(() => {
    frame = 0;
    measure();
  });
};
const observer = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(measureSoon);
watch(
  [() => props.page, dockEl],
  ([page, dock], [oldPage, oldDock]) => {
    if (oldPage) observer?.unobserve(oldPage);
    if (oldDock) observer?.unobserve(oldDock);
    if (page) observer?.observe(page);
    if (dock) observer?.observe(dock);
    measure();
  },
  { flush: "post", immediate: true },
);
watch([open, floating, railPhone], measure, { flush: "post" });
onBeforeUnmount(() => {
  observer?.disconnect();
  cancelAnimationFrame(frame);
});

const bounds = computed(() => ({ width: room.value, height: pageBox.value.height }));
const measured = computed(() => bounds.value.width > 0 && bounds.value.height > 0);

const shownWidth = computed(() =>
  measured.value ? dockedWidth(placement.value.width, room.value) : placement.value.width,
);
const maxWidth = computed(() => Math.max(DOCK_MIN_WIDTH, room.value - PAGE_MIN_WIDTH));

const shownRect = computed<RenderRect | null>(() => {
  const rect = placement.value.rect;
  if (!rect) return null;
  return measured.value ? fitFloatRect(rect, bounds.value) : rect;
});

const dockStyle = computed(() => {
  if (railPhone.value) return undefined;
  if (!floating.value) return { width: `${shownWidth.value}px` };
  const rect = shownRect.value;
  if (!rect) return undefined;
  return {
    left: `${pageBox.value.left + rect.left}px`,
    top: `${pageBox.value.top + rect.top}px`,
    width: `${rect.width}px`,
    height: `${rect.height}px`,
  };
});

const resizing = ref(false);
const dragging = ref(false);
const snapSide = ref<DockSide | null>(null);

const snapStyle = computed(() => {
  if (!snapSide.value) return undefined;
  const width = dockedWidth(placement.value.width, room.value);
  const left = snapSide.value === "left" ? 0 : room.value - width;
  return {
    left: `${pageBox.value.left + left}px`,
    top: `${pageBox.value.top}px`,
    width: `${width}px`,
    height: `${pageBox.value.height}px`,
  };
});

let endGesture: (() => void) | null = null;
/** One pointer drag from `down`: `onMove` gets the distance moved, `onEnd` whether it was released. */
const gesture = (
  down: PointerEvent,
  cursor: string,
  onMove: (dx: number, dy: number) => void,
  onEnd: (released: boolean, moved: boolean) => void,
): boolean => {
  if (endGesture || down.button !== 0) return false;
  // Cancelling pointerdown keeps text selection and focus changes out of the drag.
  down.preventDefault();
  const target = down.currentTarget as HTMLElement;
  target.setPointerCapture(down.pointerId);
  document.body.style.cursor = cursor;
  document.body.style.userSelect = "none";
  let moved = false;
  const move = (e: PointerEvent) => {
    const dx = e.clientX - down.clientX;
    const dy = e.clientY - down.clientY;
    moved = moved || Math.abs(dx) + Math.abs(dy) >= 4;
    if (moved) onMove(dx, dy);
  };
  // Also runs on lostpointercapture and unmount: any end but a release puts things back.
  const end = (e?: Event) => {
    if (!endGesture) return;
    endGesture = null;
    target.removeEventListener("pointermove", move);
    target.removeEventListener("pointerup", end);
    target.removeEventListener("pointercancel", end);
    target.removeEventListener("lostpointercapture", end);
    document.body.style.cursor = "";
    document.body.style.userSelect = "";
    onEnd(e?.type === "pointerup", moved);
  };
  endGesture = end;
  target.addEventListener("pointermove", move);
  target.addEventListener("pointerup", end);
  target.addEventListener("pointercancel", end);
  target.addEventListener("lostpointercapture", end);
  return true;
};
onBeforeUnmount(() => endGesture?.());

/** Drag the docked panel's page-facing edge: the page narrows or widens beside it. */
const startEdgeDrag = (down: PointerEvent): void => {
  const start = { width: shownWidth.value, saved: placement.value.width, room: room.value };
  const started = gesture(
    down,
    "col-resize",
    (dx) => {
      placement.value.width = dragDockWidth(start.width, dx, placement.value.side, start.room);
    },
    (released) => {
      resizing.value = false;
      if (!released) placement.value.width = start.saved;
      else savePlacement();
    },
  );
  if (started) resizing.value = true;
};

const resetWidth = (): void => {
  placement.value.width = DOCK_DEFAULT_WIDTH;
  savePlacement();
};

const stepWidth = (direction: -1 | 1): void => {
  placement.value.width = stepDockWidth(
    shownWidth.value,
    direction,
    placement.value.side,
    room.value,
  );
  savePlacement();
};

/** Move the floating window by its header; released near a page edge, it docks there. */
const startMove = (down: PointerEvent): void => {
  const start = shownRect.value;
  if (!floating.value || !start || (down.target as HTMLElement).closest("button")) return;
  const saved = placement.value.rect;
  const area = { ...bounds.value };
  const started = gesture(
    down,
    "move",
    (dx, dy) => {
      const rect = moveFloatRect(start, dx, dy, area);
      placement.value.rect = rect;
      snapSide.value = snapDockSide(rect, area);
    },
    (released, moved) => {
      dragging.value = false;
      const side = snapSide.value;
      snapSide.value = null;
      if (!released || !moved) {
        placement.value.rect = saved;
        return;
      }
      if (side) {
        // The window keeps the place it had, for the next time it floats.
        placement.value.rect = saved;
        placement.value.side = side;
        placement.value.floating = false;
      }
      savePlacement();
    },
  );
  if (started) dragging.value = true;
};

interface Grip {
  key: string;
  cursor: string;
  edges: ResizeEdges;
}
const GRIPS: Grip[] = [
  { key: "left", cursor: "ew-resize", edges: { left: true } },
  { key: "right", cursor: "ew-resize", edges: { right: true } },
  { key: "bottom", cursor: "ns-resize", edges: { bottom: true } },
  { key: "bottom-left", cursor: "nesw-resize", edges: { bottom: true, left: true } },
  { key: "bottom-right", cursor: "nwse-resize", edges: { bottom: true, right: true } },
];

/** Resize the floating window from one of its grips. */
const startFloatResize = (down: PointerEvent, grip: Grip): void => {
  const start = shownRect.value;
  if (!start) return;
  const saved = placement.value.rect;
  const area = { ...bounds.value };
  const started = gesture(
    down,
    grip.cursor,
    (dx, dy) => {
      placement.value.rect = resizeFloatRect(start, dx, dy, grip.edges, area);
    },
    (released) => {
      resizing.value = false;
      if (!released) placement.value.rect = saved;
      else savePlacement();
    },
  );
  if (started) resizing.value = true;
};

const toggleFloat = (): void => {
  measure();
  const p = placement.value;
  if (p.floating) {
    if (shownRect.value) p.side = nearestDockSide(shownRect.value, bounds.value);
    p.floating = false;
  } else {
    if (!p.rect) p.rect = defaultFloatRect(bounds.value, shownWidth.value, p.side);
    p.floating = true;
  }
  savePlacement();
};

const switchSide = (): void => {
  placement.value.side = placement.value.side === "right" ? "left" : "right";
  savePlacement();
};

const floatLabel = computed(() => (placement.value.floating ? "Dock" : "Float"));
const sideLabel = computed(() =>
  placement.value.side === "right" ? "Move to the left" : "Move to the right",
);
</script>

<template>
  <template v-if="open">
    <aside
      ref="dockEl"
      class="assistant-dock"
      :class="{
        'is-dropping': dropping,
        'is-floating': floating,
        'is-left': docked && placement.side === 'left',
        'is-phone': railPhone,
        'is-resizing': resizing,
        'is-dragging': dragging,
      }"
      :style="dockStyle"
      data-testid="assistant-dock"
      :data-placement="railPhone ? 'full' : floating ? 'floating' : placement.side"
      aria-label="Assistant"
      @dragover="onDragOver"
      @dragleave="onDragLeave"
      @dragend="stopDropping"
      @drop="onDrop"
    >
      <header
        class="assistant-dock__header"
        data-testid="assistant-dock-header"
        @pointerdown="startMove"
      >
        <span class="material-icons assistant-dock__icon" aria-hidden="true">auto_awesome</span>
        <h2 class="assistant-dock__title">Assistant</h2>
        <template v-if="!railPhone">
          <el-tooltip v-if="docked" :content="sideLabel" placement="bottom" :hide-after="0">
            <button
              type="button"
              class="btn btn-ghost btn-icon btn-sm assistant-dock__action"
              :aria-label="sideLabel"
              data-testid="assistant-dock-side"
              @click="switchSide"
            >
              <i
                :class="[
                  'fa-solid',
                  placement.side === 'right' ? 'fa-arrow-left' : 'fa-arrow-right',
                ]"
                aria-hidden="true"
              ></i>
            </button>
          </el-tooltip>
          <el-tooltip :content="floatLabel" placement="bottom" :hide-after="0">
            <button
              type="button"
              class="btn btn-ghost btn-icon btn-sm assistant-dock__action"
              :aria-label="floatLabel"
              data-testid="assistant-dock-float"
              @click="toggleFloat"
            >
              <i
                :class="floating ? 'fa-solid fa-thumbtack' : 'fa-regular fa-window-restore'"
                aria-hidden="true"
              ></i>
            </button>
          </el-tooltip>
        </template>
        <el-tooltip content="Close" placement="bottom" :hide-after="0">
          <button
            type="button"
            class="btn btn-ghost btn-icon btn-sm assistant-dock__action"
            aria-label="Close the assistant"
            data-testid="assistant-dock-close"
            @click="close"
          >
            <i class="fa-solid fa-xmark" aria-hidden="true"></i>
          </button>
        </el-tooltip>
      </header>
      <div
        v-if="assistantRoutes"
        class="assistant-dock__modes"
        role="group"
        aria-label="Assistant mode"
      >
        <button
          type="button"
          class="assistant-dock__mode"
          :class="{ 'is-on': mode === 'ask' }"
          :aria-pressed="mode === 'ask'"
          data-testid="assistant-mode-ask"
          @click="chosenMode = 'ask'"
        >
          Ask your data
        </button>
        <button
          type="button"
          class="assistant-dock__mode"
          :class="{ 'is-on': mode === 'chat' }"
          :aria-pressed="mode === 'chat'"
          data-testid="assistant-mode-chat"
          @click="chosenMode = 'chat'"
        >
          Assistant
        </button>
      </div>
      <!-- Cards and actions for the page in view go here. -->
      <div v-if="assistantRoutes" class="assistant-dock__cards" data-testid="assistant-dock-cards">
        <FixRunCard
          v-if="route.name === 'designer' && flowStore.flowId > 0"
          :flow-id="flowStore.flowId"
          @started="chosenMode = 'chat'"
        />
        <PasteCard @staged="showStaged" />
      </div>
      <AskPanel
        v-if="mode === 'ask'"
        class="assistant-dock__body"
        :tables="askTables"
        :dropped="dropped"
        @remove-table="removeChip"
        @opened="keepAsking"
      />
      <AiAssistant v-show="mode === 'chat'" class="assistant-dock__body">
        <template #context>
          <div
            v-if="chips.length > 0 || dropped.length > 0"
            class="assistant-dock__context"
            data-testid="assistant-context"
          >
            <ContextChip
              v-for="chip in chips"
              :key="chip.key"
              :label="chip.label"
              data-testid="assistant-chip"
              @remove="removeChip(chip.key)"
            />
            <p
              v-if="dropped.length > 0"
              class="assistant-dock__dropped"
              data-testid="assistant-context-dropped"
            >
              {{ droppedText(dropped) }}
            </p>
          </div>
        </template>
      </AiAssistant>
      <div
        v-if="docked"
        class="assistant-dock__edge"
        role="separator"
        aria-orientation="vertical"
        aria-label="Assistant width"
        :aria-valuenow="shownWidth"
        :aria-valuemin="DOCK_MIN_WIDTH"
        :aria-valuemax="maxWidth"
        tabindex="0"
        data-testid="assistant-dock-edge"
        @pointerdown="startEdgeDrag"
        @dblclick="resetWidth"
        @keydown.left.prevent="stepWidth(-1)"
        @keydown.right.prevent="stepWidth(1)"
      ></div>
      <template v-if="floating">
        <div
          v-for="grip in GRIPS"
          :key="grip.key"
          :class="['assistant-dock__grip', `assistant-dock__grip--${grip.key}`]"
          aria-hidden="true"
          :data-testid="`assistant-dock-grip-${grip.key}`"
          @pointerdown="startFloatResize($event, grip)"
        ></div>
      </template>
    </aside>
    <div
      v-if="snapSide"
      class="assistant-dock__snap"
      :style="snapStyle"
      data-testid="assistant-dock-snap"
    >
      Release to dock
    </div>
  </template>
</template>

<style scoped>
.assistant-dock {
  position: relative;
  order: 2;
  display: flex;
  flex-direction: column;
  flex-shrink: 0;
  width: 420px;
  height: 100%;
  min-height: 0;
  border-left: 1px solid var(--color-border-light);
  background: var(--color-background-primary);
}

/* AppLayout's page has order 1, so a left dock sits between the side menu and the page. */
.assistant-dock.is-left {
  order: 0;
  border-right: 1px solid var(--color-border-light);
  border-left: none;
}

.assistant-dock.is-floating {
  position: absolute;
  z-index: 1100;
  overflow: hidden;
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-lg);
  box-shadow: var(--shadow-lg);
}

.assistant-dock.is-floating .assistant-dock__header {
  cursor: move;
  user-select: none;
  touch-action: none;
}

.assistant-dock.is-phone {
  position: fixed;
  inset: var(--topbar-height) 0 0;
  z-index: 900;
  width: auto;
  height: auto;
}

.assistant-dock__edge {
  position: absolute;
  top: 0;
  bottom: 0;
  left: -3px;
  z-index: 2;
  width: 6px;
  cursor: col-resize;
  touch-action: none;
}

.assistant-dock.is-left .assistant-dock__edge {
  right: -3px;
  left: auto;
}

.assistant-dock__edge:hover,
.assistant-dock__edge:focus-visible,
.assistant-dock.is-resizing .assistant-dock__edge {
  background: var(--color-primary);
  opacity: 0.4;
  outline: none;
}

.assistant-dock__grip {
  position: absolute;
  z-index: 2;
  touch-action: none;
}

.assistant-dock__grip--left,
.assistant-dock__grip--right {
  top: 0;
  bottom: 0;
  width: 6px;
  cursor: ew-resize;
}

.assistant-dock__grip--left {
  left: 0;
}

.assistant-dock__grip--right {
  right: 0;
}

.assistant-dock__grip--bottom {
  right: 0;
  bottom: 0;
  left: 0;
  height: 6px;
  cursor: ns-resize;
}

.assistant-dock__grip--bottom-left,
.assistant-dock__grip--bottom-right {
  bottom: 0;
  width: 14px;
  height: 14px;
  z-index: 3;
}

.assistant-dock__grip--bottom-left {
  left: 0;
  cursor: nesw-resize;
}

.assistant-dock__grip--bottom-right {
  right: 0;
  cursor: nwse-resize;
}

/* Over the window being dragged, so the place it will dock and the label both show. */
.assistant-dock__snap {
  position: absolute;
  z-index: 1101;
  display: flex;
  align-items: center;
  justify-content: center;
  border: 2px dashed var(--color-accent);
  background: color-mix(in srgb, var(--color-accent) 12%, transparent);
  color: var(--color-text-primary);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  pointer-events: none;
}

.assistant-dock__header {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-3);
  border-bottom: 1px solid var(--color-border-light);
}

.assistant-dock__icon {
  font-size: var(--font-size-xl);
  color: var(--color-accent);
}

.assistant-dock__title {
  flex: 1;
  margin: 0;
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.assistant-dock__action {
  font-size: var(--font-size-base);
}

.assistant-dock.is-dropping {
  outline: 2px dashed var(--color-accent);
  outline-offset: -4px;
}

.assistant-dock__modes {
  display: flex;
  gap: var(--spacing-1);
  padding: var(--spacing-1) var(--spacing-3);
  border-bottom: 1px solid var(--color-border-light);
}

.assistant-dock__mode {
  padding: var(--spacing-1) var(--spacing-2);
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  cursor: pointer;
}

.assistant-dock__mode:hover,
.assistant-dock__mode:focus-visible {
  background: var(--color-background-soft);
  color: var(--color-text-primary);
  outline: none;
}

.assistant-dock__mode.is-on {
  border-color: var(--color-border-primary);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
}

.assistant-dock__cards:empty {
  display: none;
}

.assistant-dock__body {
  flex: 1;
  min-height: 0;
}

.assistant-dock__context {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: var(--spacing-1);
}

.assistant-dock__dropped {
  flex-basis: 100%;
  margin: 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}
</style>
