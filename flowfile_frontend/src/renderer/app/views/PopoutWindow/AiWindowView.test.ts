// @vitest-environment happy-dom
// The AI window: its host is installed before the assistant mounts, mirrors the main window over the
// bridge, sends its commands there, and offers Follow/Lock, Pin on top and Dock back.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { defineComponent, h } from "vue";
import { mount, settle, type Mounted } from "../../__fixtures__/mount";
import { aiWindowMessage } from "../../features/assistant/host/bridge";
import { emptyAssistantContext } from "../../features/assistant/host/emptyContext";

const h0 = vi.hoisted(() => ({
  log: [] as string[],
  onMessage: null as ((message: unknown) => void) | null,
  stopTracking: vi.fn(),
  stopSignedOut: vi.fn(),
  signedOut: null as (() => void) | null,
  pinned: false,
  storeCalls: [] as string[],
  store(name: string) {
    return {
      [name]: () => {
        h0.storeCalls.push(name);
        return {};
      },
    };
  },
}));

const desktop = vi.hoisted(() => ({
  onPopoutMessage: vi.fn(),
  reportPopoutReady: vi.fn(),
  onMainWindowAnnounced: vi.fn(async () => () => undefined),
  postToMainWindow: vi.fn(async () => undefined),
  canPinPopoutWindow: vi.fn(() => true),
  setPopoutAlwaysOnTop: vi.fn(async () => undefined),
  trackPopoutGeometry: vi.fn(),
  returnPopoutToDesigner: vi.fn(async () => undefined),
  closeCurrentWindow: vi.fn(async () => undefined),
  setWindowTitle: vi.fn(async () => undefined),
}));

vi.mock("../../../lib/desktop", () => ({ desktop, isDesktop: true }));
vi.mock("../../../lib/popoutGeometry", () => ({
  readPinned: () => h0.pinned,
  writePinned: vi.fn((_kind: string, pinned: boolean) => (h0.pinned = pinned)),
}));
vi.mock("../../services/auth.service", () => ({
  default: {
    onSignedOut: (handler: () => void) => {
      h0.signedOut = handler;
      return h0.stopSignedOut;
    },
  },
}));
vi.mock("../../features/assistant/assistantBusy", async () => {
  const { ref } = await import("vue");
  const busy = ref(false);
  return {
    MOVE_WHILE_BUSY: "Wait for the current response to finish before moving the window",
    useAssistantBusy: () => busy,
    testBusy: busy,
  };
});
// The main window's stores: the AI window must make none of them.
vi.mock("../../stores/flow-store", () => h0.store("useFlowStore"));
vi.mock("../../stores/flow-sync-store", () => h0.store("useFlowSyncStore"));
vi.mock("../../stores/node-store", () => h0.store("useNodeStore"));
vi.mock("../../stores/results-store", () => h0.store("useResultsStore"));
vi.mock("../../stores/editor-store", () => h0.store("useEditorStore"));

// The session over stand-in stores: what it does with them is the session's own test.
vi.mock("../../features/assistant/host/aiWindowSession", async (original) => ({
  ...(await original<typeof import("../../features/assistant/host/aiWindowSession")>()),
  assistantWindowParts: (busy: { value: boolean }) => ({
    busy,
    busyKind: () => null,
    setMoving: () => undefined,
    exportState: () => ({ version: 1 }),
    importState: () => true,
    changes: () => null,
    rehydrateSettings: () => undefined,
    onSettingsSaved: () => () => undefined,
    runEntry: async () => true,
  }),
}));
vi.mock("../../features/assistant/AssistantHeader.vue", async () => {
  const { assistantHost } = await import("../../features/assistant/host");
  return {
    default: defineComponent({
      setup(_, { slots }) {
        const host = assistantHost();
        h0.log.push(`header:${host.context.routeName ?? "none"}`);
        return () =>
          h("header", [
            h(
              "button",
              {
                "data-testid": "open-flow",
                onClick: () =>
                  void host.run({ type: "openFlow", flowId: 3 }).catch(() => undefined),
              },
              "open",
            ),
            slots.actions?.(),
          ]);
      },
    }),
  };
});
vi.mock("../../features/assistant/AssistantBody.vue", async () => {
  const { assistantHost } = await import("../../features/assistant/host");
  return {
    default: defineComponent({
      props: { open: Boolean },
      setup() {
        const { context } = assistantHost();
        return () => h("main", { "data-testid": "body" }, context.routeName ?? "no page");
      },
    }),
  };
});

import * as busyModule from "../../features/assistant/assistantBusy";
import AiWindowView from "./AiWindowView.vue";

const busy = (busyModule as unknown as { testBusy: { value: boolean } }).testBusy;

let view: Mounted;
const q = (id: string) => view.el.querySelector<HTMLButtonElement>(`[data-testid="${id}"]`);
const body = () => q("body")?.textContent;
const send = (message: Parameters<typeof aiWindowMessage>[0]) => {
  h0.onMessage?.(aiWindowMessage(message));
};
const snapshot = (routeName: string) =>
  send({
    kind: "context",
    full: true,
    patch: { ...emptyAssistantContext(), routeName, flowId: 3, designerFlowId: 3 },
    handoff: false,
  });

beforeEach(async () => {
  vi.useFakeTimers();
  h0.log.length = 0;
  h0.storeCalls.length = 0;
  busy.value = false;
  h0.pinned = false;
  h0.onMessage = null;
  vi.clearAllMocks();
  desktop.onPopoutMessage.mockImplementation(async (handler) => {
    h0.log.push("listen");
    h0.onMessage = handler;
    return () => (h0.onMessage = null);
  });
  desktop.reportPopoutReady.mockImplementation(async (kind, flowId) => {
    h0.log.push(`ready:${kind}:${flowId}`);
  });
  desktop.trackPopoutGeometry.mockReturnValue(h0.stopTracking);
});

afterEach(() => {
  view?.unmount();
  vi.useRealTimers();
});

const open = async () => {
  view = mount(AiWindowView);
  await settle();
};

describe("the AI window", () => {
  it("installs its host before the assistant mounts, then listens and reports ready", async () => {
    await open();
    expect(h0.log).toEqual(["header:none", "listen", "ready:ai:0"]);
    expect(body()).toBeUndefined();
    expect(q("ai-window-waiting")).not.toBeNull();
    snapshot("designer");
    await settle();
    expect(q("ai-window-waiting")).toBeNull();
    expect(body()).toBe("designer");
    expect(desktop.setWindowTitle).toHaveBeenCalledWith("AI Assistant");
    expect(desktop.trackPopoutGeometry).toHaveBeenCalledWith("ai");
  });

  it("starts nothing of the main window's", async () => {
    await open();
    snapshot("designer");
    await settle();
    expect(h0.storeCalls).toEqual([]);
  });

  it("shows what the main window shows", async () => {
    await open();
    snapshot("designer");
    await settle();
    expect(body()).toBe("designer");
    send({ kind: "context", full: false, patch: { routeName: "catalog" } });
    await settle();
    expect(body()).toBe("catalog");
  });

  it("waits for the conversation the main window hands over before it takes input", async () => {
    await open();
    send({
      kind: "context",
      full: true,
      patch: { ...emptyAssistantContext(), routeName: "designer" },
      handoff: true,
    });
    await settle();
    expect(body()).toBeUndefined();
    send({ kind: "handoff", state: { version: 1 } });
    await settle();
    expect(body()).toBe("designer");
  });

  it("sends a command to the main window and brings it forward for a navigation", async () => {
    await open();
    q("open-flow")?.click();
    await settle();
    expect(desktop.postToMainWindow).toHaveBeenCalledExactlyOnceWith(
      {
        type: "assistant.command",
        id: expect.any(String),
        command: { type: "openFlow", flowId: 3 },
      },
      { focus: true },
    );
  });

  it("stays on its page while locked and follows the app again when unlocked", async () => {
    await open();
    snapshot("designer");
    await settle();
    const follow = q("ai-window-follow")!;
    expect(follow.getAttribute("aria-pressed")).toBe("false");
    follow.click();
    await settle();
    expect(follow.getAttribute("aria-pressed")).toBe("true");
    send({ kind: "context", full: false, patch: { routeName: "catalog" } });
    await settle();
    expect(body()).toBe("designer");
    follow.click();
    await settle();
    expect(body()).toBe("catalog");
  });

  it("keeps itself on top as last chosen, and remembers a change", async () => {
    h0.pinned = true;
    await open();
    expect(desktop.setPopoutAlwaysOnTop).toHaveBeenCalledWith(true);
    const pin = q("ai-window-pin")!;
    expect(pin.getAttribute("aria-pressed")).toBe("true");
    pin.click();
    await settle();
    expect(desktop.setPopoutAlwaysOnTop).toHaveBeenLastCalledWith(false);
    expect(h0.pinned).toBe(false);
    expect(pin.getAttribute("aria-pressed")).toBe("false");
  });

  it("offers no pin where the window cannot be kept on top", async () => {
    desktop.canPinPopoutWindow.mockReturnValue(false);
    await open();
    expect(q("ai-window-pin")).toBeNull();
    expect(desktop.setPopoutAlwaysOnTop).not.toHaveBeenCalled();
  });

  it("docks back into the app, but not while a response is under way", async () => {
    busy.value = true;
    await open();
    const dockBack = q("ai-window-dock-back")!;
    expect(dockBack.disabled).toBe(true);
    dockBack.click();
    await settle();
    expect(desktop.returnPopoutToDesigner).not.toHaveBeenCalled();
    busy.value = false;
    await settle();
    expect(dockBack.disabled).toBe(false);
    dockBack.click();
    await settle();
    expect(desktop.returnPopoutToDesigner).toHaveBeenCalledExactlyOnceWith("ai", 0);
  });

  it("says the app window is not open when it never answers, and tries again", async () => {
    await open();
    vi.advanceTimersByTime(5000);
    await settle();
    expect(q("ai-window-missing")).not.toBeNull();
    expect(q("body")).toBeNull();
    q("ai-window-retry")?.click();
    await settle();
    expect(h0.log.filter((line) => line.startsWith("ready"))).toHaveLength(2);
    expect(q("ai-window-missing")).toBeNull();
    snapshot("home");
    vi.advanceTimersByTime(5000);
    await settle();
    expect(body()).toBe("home");
  });

  it("closes itself when the session ends, and stops what it started on unmount", async () => {
    await open();
    h0.signedOut?.();
    expect(desktop.closeCurrentWindow).toHaveBeenCalledOnce();
    view.unmount();
    expect(h0.stopTracking).toHaveBeenCalledOnce();
    expect(h0.stopSignedOut).toHaveBeenCalledOnce();
  });
});
