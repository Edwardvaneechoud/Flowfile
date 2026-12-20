<script setup lang="ts">
// The assistant panel beside every page: its header over the assistant's body; a dropped file is a source.

import { computed, onBeforeUnmount, ref, watch } from "vue";
import { railPhone } from "../../components/layout/Sidebar/rail";
import { useAssistantPopout } from "../../composables/usePopout";
import { useAiNodeDesignerStore } from "../../stores/ai-node-designer-store";
import { useEditorStore } from "../../stores/editor-store";
import { MOVE_WHILE_BUSY, useAssistantBusy } from "./assistantBusy";
import AssistantBody from "./AssistantBody.vue";
import AssistantHeader from "./AssistantHeader.vue";
import { useAssistantFileDrop } from "./useAssistantFileDrop";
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

const editorStore = useEditorStore();
const popout = useAssistantPopout();
const assistantBusy = useAssistantBusy();
const nodeDesign = useAiNodeDesignerStore();
// A node turn writes into this window's chat, so the panel stays here until it lands.
const busy = computed(() => assistantBusy.value || nodeDesign.busy);

const open = computed(() => editorStore.isAiOpen && !popout.isPoppedOut.value);

const body = ref<InstanceType<typeof AssistantBody> | null>(null);
const { dropping, stopDropping, onDragOver, onDragLeave, onDrop } = useAssistantFileDrop((files) =>
  body.value?.addFiles(files),
);

// A failed open (a blocked pop-up) says so and leaves the panel where it is.
const popOut = (): void => {
  if (!busy.value) void popout.popOut();
};

const close = (): void => {
  editorStore.closeAiDrawer();
};

const menuOpen = ref(false);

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
  const target = down.target as HTMLElement;
  if (!floating.value || !start || target.closest("button, [role='dialog']")) return;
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

const floatLabel = computed(() => (placement.value.floating ? "Dock" : "Float in screen"));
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
      <AssistantHeader
        class="assistant-dock__header"
        data-testid="assistant-dock-header"
        @pointerdown="startMove"
      >
        <template #actions>
          <el-tooltip
            v-if="!railPhone"
            :content="busy ? MOVE_WHILE_BUSY : 'Open in its own window'"
            placement="bottom"
            :hide-after="0"
          >
            <span class="assistant-dock__menu-wrap">
              <button
                type="button"
                class="btn btn-ghost btn-icon btn-sm assistant-dock__action"
                aria-label="Open in its own window"
                data-testid="assistant-dock-popout"
                :disabled="busy"
                @click="popOut"
              >
                <span class="material-icons assistant-dock__icon" aria-hidden="true"
                  >open_in_new</span
                >
              </button>
            </span>
          </el-tooltip>
          <el-tooltip
            v-if="!railPhone"
            content="Panel options"
            placement="bottom"
            :hide-after="0"
            :disabled="menuOpen"
          >
            <span class="assistant-dock__menu-wrap">
              <el-dropdown
                trigger="click"
                placement="bottom-end"
                popper-class="assistant-dock-menu-popper"
                @visible-change="menuOpen = $event"
              >
                <button
                  type="button"
                  class="btn btn-ghost btn-icon btn-sm assistant-dock__action"
                  aria-label="Panel options"
                  data-testid="assistant-dock-more"
                >
                  <i class="fa-solid fa-ellipsis" aria-hidden="true"></i>
                </button>
                <template #dropdown>
                  <el-dropdown-menu>
                    <el-dropdown-item
                      v-if="docked"
                      data-testid="assistant-dock-side"
                      @click="switchSide"
                    >
                      <i
                        :class="[
                          'fa-solid',
                          'assistant-dock-menu__icon',
                          placement.side === 'right' ? 'fa-arrow-left' : 'fa-arrow-right',
                        ]"
                        aria-hidden="true"
                      ></i>
                      {{ sideLabel }}
                    </el-dropdown-item>
                    <el-dropdown-item data-testid="assistant-dock-float" @click="toggleFloat">
                      <i
                        :class="[
                          'assistant-dock-menu__icon',
                          floating ? 'fa-solid fa-thumbtack' : 'fa-regular fa-window-restore',
                        ]"
                        aria-hidden="true"
                      ></i>
                      {{ floatLabel }}
                    </el-dropdown-item>
                  </el-dropdown-menu>
                </template>
              </el-dropdown>
            </span>
          </el-tooltip>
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
        </template>
      </AssistantHeader>
      <AssistantBody ref="body" :open="open" />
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
      <span class="assistant-dock__snap-label">Release to dock</span>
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

/* Opaque, so the label never mixes with the chat text under it. */
.assistant-dock__snap-label {
  padding: var(--spacing-1) var(--spacing-3);
  border: 1px solid var(--color-accent);
  border-radius: var(--border-radius-full);
  background: var(--color-background-primary);
  box-shadow: var(--shadow-md);
}

.assistant-dock__menu-wrap {
  display: inline-flex;
}

.assistant-dock__action {
  font-size: var(--font-size-base);
}

.assistant-dock.is-dropping {
  outline: 2px dashed var(--color-accent);
  outline-offset: -4px;
}

.assistant-dock__icon {
  font-size: 16px;
  line-height: 1;
}
</style>

<!-- Not scoped: the menu is teleported to <body>; every rule is namespaced under the popper class. -->
<style>
.assistant-dock-menu-popper .el-dropdown-menu .el-dropdown-menu__item {
  gap: 8px;
  padding: 6px 10px;
  font-size: var(--font-size-sm);
}

.assistant-dock-menu-popper .assistant-dock-menu__icon {
  width: 16px;
  margin-right: 0;
  color: var(--color-text-tertiary);
  text-align: center;
}
</style>
