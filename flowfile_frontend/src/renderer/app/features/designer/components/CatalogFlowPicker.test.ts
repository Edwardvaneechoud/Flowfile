// @vitest-environment happy-dom
// The Save dialog's catalog picker: the tree shows without waiting for the places, and ready() waits for both.
import { createPinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ns } from "../../../__fixtures__/catalogTree";
import { mountIn, settle, text } from "../../../__fixtures__/mount";
import { deferred } from "../../../__fixtures__/promises";

const api = vi.hoisted(() => {
  vi.stubGlobal("localStorage", {
    getItem: () => null,
    setItem: () => undefined,
    removeItem: () => undefined,
  });
  return {
    getNamespaceTree: vi.fn(),
    getSavePlaces: vi.fn(),
    getFlows: vi.fn(),
  };
});
vi.mock("../../../api", () => ({ CatalogApi: api }));
vi.mock("../../../services/axios.config", () => ({ default: {} }));

import CatalogFlowPicker from "./CatalogFlowPicker.vue";

const tree = [
  ns({
    id: 1,
    name: "General",
    children: [ns({ id: 11, name: "default", level: 1, parent_id: 1 })],
  }),
  ns({
    id: 2,
    name: "ledger",
    children: [ns({ id: 22, name: "ledger_flows", level: 1, parent_id: 2 })],
  }),
];

type Handle = {
  ready: () => Promise<void>;
  startAt: (own: number | null) => number | null;
  placeOf: (id: number | null) => unknown;
};

const mountPicker = async (props: Record<string, unknown>) => {
  const selected: (number | null)[] = [];
  let handle: Handle | null = null;
  const { defineComponent, h, ref, onMounted } = await import("vue");
  const Host = defineComponent({
    setup() {
      const picker = ref<Handle | null>(null);
      onMounted(() => (handle = picker.value));
      return () =>
        h(CatalogFlowPicker, {
          ref: picker,
          modelValue: null,
          ...props,
          onSelectNamespace: (payload: { namespaceId: number | null }) =>
            selected.push(payload.namespaceId),
        });
    },
  });
  const host = await mountIn(Host, { pinia: createPinia() });
  return { host, selected, handle: () => handle! };
};

beforeEach(() => {
  api.getNamespaceTree.mockReset().mockResolvedValue(tree);
  api.getSavePlaces.mockReset().mockResolvedValue([]);
  api.getFlows.mockReset().mockResolvedValue([]);
});

describe("CatalogFlowPicker with save places", () => {
  it("draws the tree while the places are still on their way, and is ready after both", async () => {
    const late = deferred<{ namespace_id: number; preferred: boolean }[]>();
    api.getSavePlaces.mockReturnValue(late.promise);
    const { host, handle, selected } = await mountPicker({ savePlaces: true });

    expect(text(host)).toContain("ledger_flows");
    expect(selected).toEqual([]);
    let ready = false;
    void handle()
      .ready()
      .then(() => (ready = true));
    await settle();
    expect(ready).toBe(false);

    late.resolve([{ namespace_id: 22, preferred: true }]);
    await settle();
    expect(ready).toBe(true);
    expect(handle().startAt(null)).toBe(22);
    expect(selected).toEqual([22]);
  });

  it("still loads the tree when the places cannot be read", async () => {
    api.getSavePlaces.mockRejectedValue(new Error("down"));
    const { host, handle } = await mountPicker({ savePlaces: true });
    await handle().ready();

    expect(text(host)).toContain("ledger_flows");
    expect(handle().startAt(null)).toBe(11);
  });

  it("keeps a schema the person picked over the dialog's start", async () => {
    api.getSavePlaces.mockResolvedValue([{ namespace_id: 22, preferred: true }]);
    const { host, handle, selected } = await mountPicker({ savePlaces: true });
    await handle().ready();

    const general = Array.from(host.querySelectorAll(".ns-row")).find(
      (el) => text(el) === "default",
    ) as HTMLElement;
    general.click();
    await settle();
    expect(handle().startAt(null)).toBe(11);
    expect(selected).toEqual([11]);
  });

  it("never asks for the places without the prop, and picks its default itself", async () => {
    const { selected } = await mountPicker({});
    await settle();

    expect(api.getSavePlaces).not.toHaveBeenCalled();
    expect(selected).toEqual([11]);
  });
});
