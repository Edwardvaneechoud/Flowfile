// @vitest-environment happy-dom
import { createPinia } from "pinia";
import { describe, expect, it, vi } from "vitest";
import { ns } from "../../../__fixtures__/catalogTree";
import { mountIn, text } from "../../../__fixtures__/mount";

const tree = vi.hoisted(() => {
  // A module the picker imports reads localStorage as it loads.
  vi.stubGlobal("localStorage", {
    getItem: () => null,
    setItem: () => undefined,
    removeItem: () => undefined,
  });
  return { rows: [] as unknown[] };
});
vi.mock("../../../api", () => ({ CatalogApi: { getNamespaceTree: async () => tree.rows } }));
vi.mock("../../../services/axios.config", () => ({ default: {} }));

import CatalogNamespacePicker from "./CatalogNamespacePicker.vue";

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
});
