// @vitest-environment happy-dom
import { createPinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ns } from "../../../__fixtures__/catalogTree";
import { mountIn, settle, text } from "../../../__fixtures__/mount";

const tree = vi.hoisted(() => {
  // A module the picker imports reads localStorage as it loads.
  vi.stubGlobal("localStorage", {
    getItem: () => null,
    setItem: () => undefined,
    removeItem: () => undefined,
  });
  return { rows: [] as unknown[], places: [] as unknown[], placeCalls: 0 };
});
vi.mock("../../../api", () => ({
  CatalogApi: {
    getNamespaceTree: async () => tree.rows,
    getSavePlaces: async () => {
      tree.placeCalls += 1;
      return tree.places;
    },
  },
}));
vi.mock("../../../services/axios.config", () => ({ default: {} }));

import { defineComponent, h, onMounted, ref } from "vue";
import CatalogNamespacePicker from "./CatalogNamespacePicker.vue";
import { CANNOT_WRITE, lastSchema, rememberSchema } from "../savePlaces";

beforeEach(() => rememberSchema(null));

describe("CatalogNamespacePicker", () => {
  it("browses only the catalogs core offers: a joined server's own is left out", async () => {
    tree.rows = [
      ns({ id: 1, name: "General", offered: false }),
      ns({ id: -3, name: "main", source: "hub", place: "Acme" }),
    ];

    const host = await mountIn(CatalogNamespacePicker, {
      props: { modelValue: null },
      pinia: createPinia(),
    });

    expect(text(host)).toContain("main");
    expect(text(host)).not.toContain("General");
  });

  it("greys out a hub schema the hub refuses, so it cannot be picked", async () => {
    tree.rows = [
      ns({ id: 5, name: "General" }),
      ns({
        id: -1,
        name: "main",
        source: "hub",
        place: "Acme",
        children: [
          ns({ id: -2, name: "open", level: 1, parent_id: -1, source: "hub", can_write: true }),
          ns({ id: -3, name: "closed", level: 1, parent_id: -1, source: "hub", can_write: false }),
        ],
      }),
    ];
    const picked: number[] = [];

    const host = await mountIn(CatalogNamespacePicker, {
      props: {
        modelValue: null,
        hub: true,
        writableOnly: true,
        onSelect: (id: number) => picked.push(id),
      },
      pinia: createPinia(),
    });

    const row = (name: string) =>
      Array.from(host.querySelectorAll<HTMLElement>(".ns-row")).find(
        (r) => text(r).trim() === name,
      )!;
    expect(text(host)).not.toContain("General");
    expect(row("closed").classList.contains("disabled")).toBe(true);
    expect(row("open").classList.contains("disabled")).toBe(false);
    row("closed").click();
    row("open").click();
    expect(picked).toEqual([-2]);
  });

  it("says why a greyed schema cannot be picked: a use grant needs manage, a closed one is closed to all", async () => {
    const manage = { is_owner: false, access_level: "manage" as const };
    const use = { is_owner: false, access_level: "use" as const };
    tree.rows = [
      ns({
        id: -1,
        name: "main",
        source: "hub",
        place: "Acme",
        children: [
          ns({
            id: -2,
            name: "closed",
            level: 1,
            parent_id: -1,
            source: "hub",
            access: manage,
            can_write: false,
          }),
          ns({ id: -3, name: "shared", level: 1, parent_id: -1, source: "hub", access: use }),
          ns({ id: -4, name: "open", level: 1, parent_id: -1, source: "hub", access: manage }),
        ],
      }),
    ];

    const host = await mountIn(CatalogNamespacePicker, {
      props: { modelValue: null, hub: true, writableOnly: true },
      pinia: createPinia(),
    });

    const title = (name: string) =>
      Array.from(host.querySelectorAll<HTMLElement>(".ns-row"))
        .find((r) => text(r).trim() === name)!
        .getAttribute("title");
    expect(title("closed")).toBe("You cannot save in this schema. Pick another one.");
    expect(title("shared")).toBe("Read-only — you need edit (manage) access to save here");
    expect(title("open")).toBeNull();
  });
});

describe("CatalogNamespacePicker with save places", () => {
  const localTree = () => [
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

  const mountWith = async (props: Record<string, unknown>) => {
    const picked: (number | null)[] = [];
    const host = await mountIn(CatalogNamespacePicker, {
      props: {
        modelValue: null,
        "onUpdate:modelValue": (id: number | null) => picked.push(id),
        ...props,
      },
      pinia: createPinia(),
    });
    await settle();
    return { host, picked };
  };

  it("starts a save target on the preferred schema and labels it", async () => {
    tree.rows = localTree();
    tree.places = [{ namespace_id: 22, label: "Project home", preferred: true }];
    const { host, picked } = await mountWith({ writableOnly: true, savePlaces: true });

    expect(picked).toEqual([22]);
    expect(text(host.querySelector('[data-testid="ns-place-label"]'))).toBe("Project home");
  });

  it("starts on the first schema not refused when General's default is refused", async () => {
    tree.rows = localTree();
    tree.places = [{ namespace_id: 11, refusal: "Not in General." }];
    const { picked } = await mountWith({ writableOnly: true, savePlaces: true });

    expect(picked).toEqual([22]);
  });

  it("starts on the refused default when every schema is refused, so its refusal shows", async () => {
    tree.rows = localTree();
    tree.places = [
      { namespace_id: 11, refusal: "Not in General." },
      { namespace_id: 22, refusal: "Not here either." },
    ];
    const { host, picked } = await mountWith({ writableOnly: true, savePlaces: true });

    expect(picked).toEqual([11]);
    const selected = host.querySelector(".ns-row.selected .ns-label");
    expect(selected?.getAttribute("title")).toBe("Not in General.");
  });

  it("starts on the last schema used in the session, and remembers a person's pick", async () => {
    tree.rows = localTree();
    tree.places = [];
    rememberSchema(22);
    const { host, picked } = await mountWith({ writableOnly: true, savePlaces: true });
    expect(picked).toEqual([22]);

    const general = Array.from(host.querySelectorAll(".ns-row")).find((el) =>
      text(el).startsWith("default"),
    ) as HTMLElement;
    general.click();
    await settle();
    expect(lastSchema()).toBe(11);
  });

  const mountHandle = async (props: Record<string, unknown>) => {
    type Handle = { ready: () => Promise<void>; refusalOf: (id: number | null) => string | null };
    let handle: Handle | null = null;
    const Host = defineComponent({
      setup() {
        const picker = ref<Handle | null>(null);
        onMounted(() => (handle = picker.value));
        return () => h(CatalogNamespacePicker, { ref: picker, modelValue: null, ...props });
      },
    });
    await mountIn(Host, { pinia: createPinia() });
    await handle!.ready();
    return handle!;
  };

  it("refuses a schema the person may not write, and refuses nothing outside a save target", async () => {
    tree.rows = [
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
    ];
    tree.places = [{ namespace_id: 11, refusal: "Not in General." }];

    const saving = await mountHandle({ writableOnly: true, savePlaces: true });
    expect(saving.refusalOf(22)).toBe(CANNOT_WRITE);
    expect(saving.refusalOf(11)).toBe("Not in General.");
    expect(saving.refusalOf(null)).toBeNull();

    const browsing = await mountHandle({ writableOnly: true });
    expect(browsing.refusalOf(22)).toBeNull();
    expect(browsing.refusalOf(11)).toBeNull();
  });

  it("asks for no places outside a save target or for a hub's tree", async () => {
    tree.rows = localTree();
    tree.placeCalls = 0;
    await mountWith({ savePlaces: true });
    await mountWith({ writableOnly: true, savePlaces: true, hub: true });

    expect(tree.placeCalls).toBe(0);
  });
});
