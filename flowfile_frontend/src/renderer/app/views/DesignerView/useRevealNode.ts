// Slides the canvas so the node whose Settings or Data just opened is not left under the panel.
import { onMounted, onUnmounted, type Ref } from "vue";
import type { ViewportTransform, VueFlowStore } from "@vue-flow/core";
import { useItemStore } from "../../components/common/DraggableItem/stateStore";
import {
  REVEAL_DURATION_MS,
  createRevealScheduler,
  revealShift,
  type DockedPanel,
  type ScreenRect,
} from "./revealNode";

// The docked panels that can cover a node: Settings, the Data dock and the palette.
const PANEL_IDS = ["rightDrawer", "bottomDock", "dataActions"] as const;

interface RevealTarget {
  nodeId: number;
  flowId: number;
  viewport: ViewportTransform;
}

const toRect = ({ left, top, right, bottom }: DOMRect): ScreenRect => ({
  left,
  top,
  right,
  bottom,
});

const sameViewport = (a: ViewportTransform, b: ViewportTransform): boolean =>
  a.x === b.x && a.y === b.y && a.zoom === b.zoom;

/** Returns `reveal(nodeId)`: once the click that opened the node's panel is over, slide it into view. */
export function useRevealNode(
  container: Ref<HTMLElement | null>,
  flow: Pick<VueFlowStore, "getViewport" | "setViewport">,
  currentFlowId: () => number,
) {
  const itemStore = useItemStore();

  /** The docked panels on screen; null while one is fullscreen, which leaves no room to reveal. */
  const dockedPanels = (root: HTMLElement): DockedPanel[] | null => {
    const panels: DockedPanel[] = [];
    for (const id of PANEL_IDS) {
      const el = root.querySelector<HTMLElement>(`#${id}`);
      const intent = itemStore.items[id];
      if (!el || !intent || el.classList.contains("minimized")) continue;
      if (intent.fullScreen) return null;
      if (intent.dock === "free") continue;
      panels.push({ side: intent.dock, rect: toRect(el.getBoundingClientRect()) });
    }
    return panels;
  };

  const reveal = ({ nodeId, flowId, viewport }: RevealTarget) => {
    const root = container.value;
    // Someone moved the canvas or switched flows meanwhile: leave the view as it is.
    if (!root || currentFlowId() !== flowId || !sameViewport(flow.getViewport(), viewport)) return;
    const nodeEl = root.querySelector<HTMLElement>(`.vue-flow__node[data-id="${nodeId}"]`);
    const panels = dockedPanels(root);
    if (!nodeEl || !panels) return;
    const shift = revealShift(
      toRect(nodeEl.getBoundingClientRect()),
      toRect(root.getBoundingClientRect()),
      panels,
    );
    if (!shift) return;
    const reduceMotion = window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
    void flow.setViewport(
      { x: viewport.x + shift.dx, y: viewport.y + shift.dy, zoom: viewport.zoom },
      { duration: reduceMotion ? 0 : REVEAL_DURATION_MS },
    );
  };

  const scheduler = createRevealScheduler(reveal);
  const onPointerDown = () => scheduler.pointerDown();
  const onPointerUp = () => scheduler.pointerUp();

  onMounted(() => {
    // Capture phase: panels that stop propagation still count as a press.
    document.addEventListener("pointerdown", onPointerDown, true);
    document.addEventListener("pointerup", onPointerUp, true);
    document.addEventListener("pointercancel", onPointerUp, true);
  });
  onUnmounted(() => {
    scheduler.cancel();
    document.removeEventListener("pointerdown", onPointerDown, true);
    document.removeEventListener("pointerup", onPointerUp, true);
    document.removeEventListener("pointercancel", onPointerUp, true);
  });

  return (nodeId: number) =>
    scheduler.request({ nodeId, flowId: currentFlowId(), viewport: flow.getViewport() });
}
