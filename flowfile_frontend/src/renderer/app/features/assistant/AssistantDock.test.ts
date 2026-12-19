// @vitest-environment happy-dom
// The dock's Pop out: off while a response is under way, hidden on a phone, and the dock stays
// closed while the assistant has its own window.
import { beforeEach, describe, expect, it, vi } from "vitest";
import { defineComponent, h } from "vue";
import { mount, settle, type Mounted } from "../../__fixtures__/mount";

const h0 = vi.hoisted(() => {
  const map = new Map<string, string>();
  const storage = {
    getItem: (key: string) => map.get(key) ?? null,
    setItem: (key: string, value: string) => void map.set(key, value),
    removeItem: (key: string) => void map.delete(key),
    clear: () => map.clear(),
  };
  Object.defineProperty(globalThis, "localStorage", { value: storage, configurable: true });
  Object.defineProperty(globalThis, "sessionStorage", { value: storage, configurable: true });
  return { popOut: vi.fn(async () => true) };
});

vi.mock("../../composables/usePopout", async () => {
  const { ref } = await import("vue");
  const isPoppedOut = ref(false);
  return {
    useAssistantPopout: () => ({ isPoppedOut, popOut: h0.popOut }),
    testPoppedOut: isPoppedOut,
  };
});
vi.mock("../../stores/editor-store", async () => {
  const { reactive } = await import("vue");
  const store = reactive({ isAiOpen: true, closeAiDrawer: () => (store.isAiOpen = false) });
  return { useEditorStore: () => store };
});
vi.mock("./assistantBusy", async () => {
  const { ref } = await import("vue");
  const busy = ref(false);
  return { MOVE_WHILE_BUSY: "wait", useAssistantBusy: () => busy, testBusy: busy };
});
vi.mock("../../components/layout/Sidebar/rail", async () => {
  const { ref } = await import("vue");
  const railPhone = ref(false);
  return { railPhone, testPhone: railPhone };
});
vi.mock("./AssistantHeader.vue", () => ({
  default: defineComponent({
    setup:
      (_, { slots }) =>
      () =>
        h("header", slots.actions?.()),
  }),
}));
vi.mock("./AssistantBody.vue", () => ({
  default: defineComponent({ props: { open: Boolean }, setup: () => () => h("main") }),
}));

import * as popoutModule from "../../composables/usePopout";
import * as busyModule from "./assistantBusy";
import * as railModule from "../../components/layout/Sidebar/rail";
import AssistantDock from "./AssistantDock.vue";

type Flag = { value: boolean };
const busy = (busyModule as unknown as { testBusy: Flag }).testBusy;
const poppedOut = (popoutModule as unknown as { testPoppedOut: Flag }).testPoppedOut;
const phone = (railModule as unknown as { testPhone: Flag }).testPhone;

let view: Mounted;
const popOutButton = () =>
  view.el.querySelector<HTMLButtonElement>('[data-testid="assistant-dock-popout"]');

beforeEach(() => {
  view?.unmount();
  busy.value = false;
  poppedOut.value = false;
  phone.value = false;
  h0.popOut.mockClear();
});

describe("the dock's Pop out", () => {
  it("pops the assistant out", async () => {
    view = mount(AssistantDock, { page: null });
    await settle();
    popOutButton()?.click();
    expect(h0.popOut).toHaveBeenCalledOnce();
  });

  it("is off while a response is under way", async () => {
    busy.value = true;
    view = mount(AssistantDock, { page: null });
    await settle();
    expect(popOutButton()?.disabled).toBe(true);
    popOutButton()?.click();
    expect(h0.popOut).not.toHaveBeenCalled();
  });

  it("is not offered on a phone", async () => {
    phone.value = true;
    view = mount(AssistantDock, { page: null });
    await settle();
    expect(popOutButton()).toBeNull();
  });

  it("shows no dock while the assistant has its own window", async () => {
    poppedOut.value = true;
    view = mount(AssistantDock, { page: null });
    await settle();
    expect(view.el.querySelector('[data-testid="assistant-dock"]')).toBeNull();
  });
});
