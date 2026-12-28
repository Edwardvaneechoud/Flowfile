// @vitest-environment happy-dom
// The picker with Element Plus' own cascader: what a person typed or picked survives the catalog tree being read
// again while the dialog is open.
import { h, reactive, ref, type FunctionalComponent } from "vue";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ElCascader } from "element-plus";
import { ns, table } from "../../__fixtures__/catalogTree";
import { element, mountIn, settle, text } from "../../__fixtures__/mount";
import type { NamespaceTree } from "../../types";

const catalog = vi.hoisted(() => ({ store: null as any }));
vi.mock("../../stores/catalog-store", () => ({ useCatalogStore: () => catalog.store }));

import VisualizationSourcePicker from "./VisualizationSourcePicker.vue";

// A new object every time, as each answer of the server is.
const treeWith = (...names: string[]): NamespaceTree[] => [
  ns({
    id: 1,
    name: "General",
    children: [
      ns({
        id: 2,
        name: "default",
        parent_id: 1,
        level: 1,
        tables: names.map((name, i) => table({ id: 7 + i, name, namespace_id: 2 })),
      }),
    ],
  }),
];

const dialog: FunctionalComponent = (_, { slots }) => [slots.default?.(), slots.footer?.()];
dialog.inheritAttrs = false;

const stubs: Record<string, FunctionalComponent> = {
  "el-dialog": dialog,
  "el-radio-group": element("div"),
  "el-radio-button": element("span"),
  "el-button": element("button"),
  "el-input": element("input"),
  "el-cascader": ElCascader as unknown as FunctionalComponent,
};

const openPicker = async () => {
  const onPicked = vi.fn();
  const open = ref(false);
  const parent = {
    render: () => h(VisualizationSourcePicker, { modelValue: open.value, onPicked }),
  };
  const host = await mountIn(parent, { stubs });
  open.value = true;
  await settle();
  const field = host.querySelector(".picker-cascader input") as HTMLInputElement;
  const proceed = Array.from(host.querySelectorAll("button")).find((b) => text(b) === "Continue")!;
  return { host, field, proceed, onPicked };
};

const search = async (field: HTMLInputElement, value: string) => {
  field.value = value;
  field.dispatchEvent(new Event("input"));
  // The cascader searches 300 ms after the last key.
  await new Promise((resolve) => setTimeout(resolve, 350));
  await settle();
};
const suggestions = () =>
  Array.from(document.querySelectorAll(".el-cascader__suggestion-item"), text);
const pickSuggestion = async () => {
  document.querySelector<HTMLElement>(".el-cascader__suggestion-item")!.click();
  await settle();
};

describe("VisualizationSourcePicker while the catalog tree is read again", () => {
  beforeEach(() => {
    catalog.store = reactive({
      tree: treeWith("orders"),
      loadTree: vi.fn(),
      findTableInTree: () => null,
    });
  });

  it("keeps a table picked from a search that began before the tree was read again", async () => {
    const { field, proceed, onPicked } = await openPicker();
    await search(field, "orders");
    expect(suggestions()).toEqual(["General / default / orders"]);

    catalog.store.tree = treeWith("orders");
    await settle();
    await pickSuggestion();

    expect(field.value).toBe("General / default / orders");
    expect(proceed.disabled).toBe(false);
    proceed.click();
    expect(onPicked).toHaveBeenCalledWith({ source_type: "table", table_id: 7 });
  });

  it("lists what the newer tree holds once the dropdown has closed, and keeps the pick", async () => {
    const { field, proceed } = await openPicker();
    await search(field, "orders");
    catalog.store.tree = treeWith("orders", "refunds");
    await settle();
    await pickSuggestion();
    expect(proceed.disabled).toBe(false);

    await search(field, "refunds");
    expect(suggestions()).toEqual(["General / default / refunds"]);
  });

  it("takes no search before the tree is there, then finds the table", async () => {
    let arrive!: () => void;
    catalog.store.tree = [];
    catalog.store.loadTree = () =>
      new Promise<void>((resolve) => {
        arrive = () => {
          catalog.store.tree = treeWith("orders");
          resolve();
        };
      });
    const { field } = await openPicker();
    expect(field.disabled).toBe(true);

    arrive();
    await settle();
    expect(field.disabled).toBe(false);
    await search(field, "orders");
    expect(suggestions()).toEqual(["General / default / orders"]);
  });
});
