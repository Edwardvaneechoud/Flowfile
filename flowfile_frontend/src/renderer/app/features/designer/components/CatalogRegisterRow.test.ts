// @vitest-environment happy-dom
// The File tab's "Also register in catalog" chip: it starts on the last schema used and remembers a person's pick.
import { createPinia } from "pinia";
import { defineComponent, h } from "vue";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ns } from "../../../__fixtures__/catalogTree";
import { mountIn, settle, text } from "../../../__fixtures__/mount";

vi.hoisted(() =>
  vi.stubGlobal("localStorage", {
    getItem: () => null,
    setItem: () => undefined,
    removeItem: () => undefined,
  }),
);
vi.mock("../../../api", () => ({
  CatalogApi: {
    getNamespaceTree: async () => [
      ns({
        id: 1,
        name: "General",
        children: [ns({ id: 11, name: "default", level: 1, parent_id: 1 })],
      }),
      ns({
        id: 2,
        name: "Sales",
        children: [ns({ id: 22, name: "main", level: 1, parent_id: 2 })],
      }),
    ],
  },
}));
vi.mock("../../../services/axios.config", () => ({ default: {} }));

import CatalogRegisterRow from "./CatalogRegisterRow.vue";
import { lastSchema, rememberSchema } from "../savePlaces";

const passthrough = defineComponent({
  inheritAttrs: false,
  setup: (_, { slots, expose }) => {
    expose({ hide: () => undefined });
    return () =>
      h(
        "div",
        Object.values(slots).flatMap((s) => s?.() ?? []),
      );
  },
});

const mountRow = async () => {
  const chosen: (number | null)[] = [];
  const picked: number[] = [];
  const host = await mountIn(CatalogRegisterRow, {
    props: {
      modelValue: true,
      namespaceId: null,
      "onUpdate:namespaceId": (id: number | null) => chosen.push(id),
      onPicked: (id: number) => picked.push(id),
    },
    pinia: createPinia(),
    stubs: { "el-checkbox": passthrough, "el-popover": passthrough } as never,
  });
  await settle();
  return { host, chosen, picked };
};

beforeEach(() => rememberSchema(null));

describe("CatalogRegisterRow", () => {
  it("starts on General's default before any schema was used", async () => {
    const { chosen } = await mountRow();
    expect(chosen).toEqual([11]);
  });

  it("starts on the last schema used in the session", async () => {
    rememberSchema(22);
    const { chosen } = await mountRow();
    expect(chosen).toEqual([22]);
  });

  it("remembers a person's pick and says it was theirs", async () => {
    const { host, chosen, picked } = await mountRow();
    const main = Array.from(host.querySelectorAll(".ns-row")).find(
      (el) => text(el) === "main",
    ) as HTMLElement;
    main.click();
    await settle();

    expect(chosen.at(-1)).toBe(22);
    expect(picked).toEqual([22]);
    expect(lastSchema()).toBe(22);
  });
});
