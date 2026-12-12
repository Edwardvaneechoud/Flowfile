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
import { lastSchema, rememberSchema } from "../savePlaces";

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
  refresh: () => Promise<void>;
  startAt: (own: number | null) => number | null;
  selectNamespace: (id: number) => boolean;
  placeOf: (id: number | null) => unknown;
};

type Picked = { namespaceId: number | null; canWrite?: boolean };

const mountPicker = async (props: Record<string, unknown>) => {
  const selected: (number | null)[] = [];
  const payloads: Picked[] = [];
  const placesSeen: Map<number, { refusal?: string }>[] = [];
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
          onSelectNamespace: (payload: Picked) => {
            selected.push(payload.namespaceId);
            payloads.push(payload);
          },
          onPlacesLoaded: (places: Map<number, { refusal?: string }>) => placesSeen.push(places),
        });
    },
  });
  const host = await mountIn(Host, { pinia: createPinia() });
  return { host, selected, payloads, placesSeen, handle: () => handle! };
};

beforeEach(() => {
  rememberSchema(null);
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

  it("lets only the latest load write the places, so a late failure does not drop a refusal", async () => {
    const { handle, placesSeen } = await mountPicker({ savePlaces: true });
    await handle().ready();
    let failFirst!: (reason: unknown) => void;
    const firstCall = new Promise<never>((_, reject) => (failFirst = reject));
    api.getSavePlaces
      .mockReturnValueOnce(firstCall)
      .mockResolvedValueOnce([{ namespace_id: 22, refusal: "Not here." }]);

    void handle().refresh();
    void handle().refresh();
    await handle().ready();
    failFirst(new Error("timed out"));
    await settle();

    expect((handle().placeOf(22) as { refusal?: string } | null)?.refusal).toBe("Not here.");
    expect(placesSeen.at(-1)?.get(22)?.refusal).toBe("Not here.");
  });

  it("remembers a person's pick and starts on the last schema used", async () => {
    const { host, handle } = await mountPicker({ savePlaces: true });
    await handle().ready();
    const ledger = Array.from(host.querySelectorAll(".ns-row")).find(
      (el) => text(el) === "ledger_flows",
    ) as HTMLElement;
    ledger.click();
    await settle();
    expect(lastSchema()).toBe(22);

    await handle().refresh();
    await handle().ready();
    expect(handle().startAt(null)).toBe(22);
  });

  it("says with each schema it selects whether the person may write it", async () => {
    api.getNamespaceTree.mockResolvedValue([
      ns({
        id: 1,
        name: "General",
        children: [ns({ id: 11, name: "default", level: 1, parent_id: 1, can_write: true })],
      }),
      ns({
        id: 2,
        name: "ledger",
        children: [ns({ id: 22, name: "ledger_flows", level: 1, parent_id: 2, can_write: false })],
      }),
    ]);
    const { host, handle, payloads } = await mountPicker({ savePlaces: true });
    await handle().ready();

    expect(handle().startAt(22)).toBe(22);
    expect(payloads.at(-1)).toMatchObject({ namespaceId: 22, canWrite: false });
    expect(handle().selectNamespace(11)).toBe(true);
    expect(payloads.at(-1)).toMatchObject({ namespaceId: 11, canWrite: true });

    const ledger = Array.from(host.querySelectorAll(".ns-row")).find((el) =>
      text(el).startsWith("ledger_flows"),
    ) as HTMLElement;
    ledger.click();
    await settle();
    expect(payloads.at(-1)).toMatchObject({ namespaceId: 22, canWrite: false });
  });

  it("never asks for the places without the prop, and picks its default itself", async () => {
    const { selected } = await mountPicker({});
    await settle();

    expect(api.getSavePlaces).not.toHaveBeenCalled();
    expect(selected).toEqual([11]);
  });
});
