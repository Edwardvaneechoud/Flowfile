// Slides the canvas so the node whose Settings or Data just opened is not left under the panel.
import { onMounted, onUnmounted, unref, type Ref } from "vue";
import type { ViewportTransform, VueFlowStore } from "@vue-flow/core";
import { useItemStore } from "../../components/common/DraggableItem/stateStore";
import {
  REVEAL_DURATION_MS,
  createRevealScheduler,
  revealShift,
  showAllView,
  type DockedPanel,
  type ScreenRect,
} from "./revealNode";

// The docked panels that can cover a node: Settings, the Data dock, the palette and About this flow.
const PANEL_IDS = ["rightDrawer", "bottomDock", "dataActions", "aboutFlow"] as const;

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

/**
 * `revealNode(nodeId)`: once the click that opened the node's panel is over, slide it into view.
 * `showNodes(ids)`: bring nodes that were just added into view, unless they all show already.
 */
export function useRevealNode(
  container: Ref<HTMLElement | null>,
  flow: Pick<VueFlowStore, "getViewport" | "setViewport" | "minZoom">,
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

  const move = (view: ViewportTransform): void => {
    const reduceMotion = window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
    void flow.setViewport(view, { duration: reduceMotion ? 0 : REVEAL_DURATION_MS });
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
    move({ x: viewport.x + shift.dx, y: viewport.y + shift.dy, zoom: viewport.zoom });
  };

  const showNodes = async (ids: string[]): Promise<void> => {
    const flowId = currentFlowId();
    const before = flow.getViewport();
    // The nodes are placed and measured a frame after they mount.
    await new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)));
    const viewport = flow.getViewport();
    const root = container.value;
    if (!root || currentFlowId() !== flowId || !sameViewport(before, viewport)) return;
    const pane = root.querySelector<HTMLElement>(".vue-flow") ?? root;
    const rects = ids.flatMap((id) => {
      const el = root.querySelector<HTMLElement>(`.vue-flow__node[data-id="${id}"]`);
      return el ? [toRect(el.getBoundingClientRect())] : [];
    });
    const panels = dockedPanels(root);
    if (!panels) return;
    const view = showAllView(
      rects,
      toRect(pane.getBoundingClientRect()),
      panels,
      viewport,
      unref(flow.minZoom),
    );
    if (view) move(view);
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

  const revealNode = (nodeId: number) =>
    scheduler.request({ nodeId, flowId: currentFlowId(), viewport: flow.getViewport() });

  return { revealNode, showNodes };
}
