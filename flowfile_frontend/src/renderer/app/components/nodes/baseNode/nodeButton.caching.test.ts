// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { createApp, nextTick, reactive } from "vue";
import NodeButton from "./nodeButton.vue";
import type { PlacementPreview } from "../../../types";

const state = reactive({
  cached: false,
  status: "success",
  placements: {} as Record<number, PlacementPreview>,
  locateRequest: { nodeId: -1, token: 0 },
});
vi.mock("../../../stores/editor-store", () => ({ useEditorStore: () => state }));
vi.mock("../../../stores/flow-store", () => ({
  useFlowStore: () => ({ flowId: 83, isNodeCached: () => state.cached }),
}));
vi.mock("../../../stores/results-store", () => ({
  useResultsStore: () => ({ placements: state.placements }),
}));
vi.mock("../../../stores/column-store", () => ({
  useNodeStore: () => ({
    node_id: -1,
    getNodeResult: () => ({
      node_id: 1,
      is_running: state.status === "running",
      success: state.status !== "failure",
      skipped: state.status === "skipped",
      error: state.status === "failure" ? "failed" : "",
      start_timestamp: 1,
    }),
    getNodeValidation: () =>
      state.status === "warning"
        ? { isValid: false, validationTime: 2, error: "Missing column" }
        : undefined,
  }),
}));
vi.mock("../../../composables/useCustomNodeIcon", () => ({ useNodeIconUrl: () => "icon.svg" }));

let app: ReturnType<typeof createApp>;
afterEach(() => app?.unmount());

function mountNode() {
  const host = document.createElement("div");
  app = createApp(NodeButton, {
    nodeId: 1,
    imageSrc: "icon.svg",
    title: "Input",
    nodeTitleInfo: { nodeId: 1, title: "Input" } as any,
  });
  app.mount(host);
  return host;
}

beforeEach(() => {
  state.cached = false;
  state.status = "success";
  state.placements = {};
  state.locateRequest = { nodeId: -1, token: 0 };
});
it("pulses on every request to show this node, and never on mount", async () => {
  state.locateRequest = { nodeId: 1, token: 4 };
  const host = mountNode();
  const ring = () => host.querySelector(".locate-ring");
  expect(ring()).toBeNull();
  state.locateRequest = { nodeId: 1, token: 5 };
  await nextTick();
  const first = ring();
  expect(first).not.toBeNull();
  state.locateRequest = { nodeId: 1, token: 6 };
  await nextTick();
  expect(ring()).not.toBeNull();
  expect(ring()).not.toBe(first);
  ring()!.dispatchEvent(new Event("animationend"));
  await nextTick();
  expect(ring()).toBeNull();
  state.locateRequest = { nodeId: 2, token: 7 };
  await nextTick();
  expect(ring()).toBeNull();
});
it.each(["success", "running", "failure", "warning", "skipped"])(
  "preserves %s status and shows the cache marker only beside success",
  (status) => {
    state.cached = true;
    state.status = status;
    const host = mountNode();
    expect(host.querySelector('[aria-label="Cached result"]') !== null).toBe(status === "success");
    expect(host.querySelector(`.status-indicator.${status}`)).not.toBeNull();
    expect(host.querySelector("button.cached-node") !== null).toBe(status === "success");
    expect(host.querySelector("button.failed-node") !== null).toBe(status === "failure");
  },
);
it("uses the cache border, icon and status tooltip alongside the placement badge", () => {
  state.cached = true;
  state.placements[83] = {
    available: true,
    assignment: { 1: "worker" },
    boundaries: [],
    refusals: [],
    fallbacks: [
      { node_id: 1, backend_id: "custom", fallback_id: "worker", reason: "not supported" },
    ],
  };
  const host = mountNode();
  const button = host.querySelector("button.node-button");
  expect(button).not.toBeNull();
  expect(button?.classList.contains("cached-node")).toBe(true);
  expect(host.querySelector(".cache-indicator.material-icons")?.textContent?.trim()).toBe("cached");
  expect(button?.hasAttribute("title")).toBe(false);
  expect(host.querySelector(".cache-indicator")?.hasAttribute("title")).toBe(false);
  expect(host.querySelector(`#${button?.getAttribute("aria-describedby")}`)?.textContent).toContain(
    "Cache validity",
  );
  expect(host.querySelector('[data-testid="placement-badge"]')?.textContent).toContain(
    "default worker",
  );
  expect(host.querySelector('[data-testid="placement-badge-tooltip"]')?.textContent).toContain(
    "doesn't support",
  );
});
it("does not mark an uncached result", () => {
  const host = mountNode();
  expect(host.querySelector('[aria-label="Cached result"]')).toBeNull();
  expect(host.querySelector("button.cached-node")).toBeNull();
});
it("reactively clears the badge when cache knowledge is invalidated", async () => {
  state.cached = true;
  const host = mountNode();
  expect(host.querySelector('[aria-label="Cached result"]')).not.toBeNull();
  state.cached = false;
  await nextTick();
  expect(host.querySelector('[aria-label="Cached result"]')).toBeNull();
  expect(host.querySelector("button.cached-node")).toBeNull();
  expect(host.querySelector(".status-indicator.success")).not.toBeNull();
});
