// @vitest-environment happy-dom
// A schema row in a save dialog's tree: its label, and a refused schema drawn muted with a lock but still picked.
import { createPinia } from "pinia";
import { describe, expect, it, vi } from "vitest";
import { ns } from "../../../__fixtures__/catalogTree";
import { mountIn, settle, text } from "../../../__fixtures__/mount";
import type { SavePlace } from "../../../types";

vi.hoisted(() => {
  vi.stubGlobal("localStorage", {
    getItem: () => null,
    setItem: () => undefined,
    removeItem: () => undefined,
  });
});
vi.mock("../../../services/axios.config", () => ({ default: {} }));

import NamespaceTreeItem from "./NamespaceTreeItem.vue";

const schema = ns({ id: 22, name: "ledger_flows", level: 1, parent_id: 2 });

const row = async (savePlaces?: Map<number, SavePlace>) => {
  const picked: number[] = [];
  const host = await mountIn(NamespaceTreeItem, {
    props: {
      node: schema,
      selectedId: null,
      savePlaces,
      onSelect: (id: number) => picked.push(id),
    },
    pinia: createPinia(),
  });
  return {
    host,
    picked,
    el: host.querySelector(".ns-row") as HTMLElement,
    label: host.querySelector(".ns-label") as HTMLElement,
  };
};

describe("NamespaceTreeItem with save places", () => {
  it("shows a schema's label beside its name", async () => {
    const { host } = await row(new Map([[22, { namespace_id: 22, label: "Project home" }]]));
    expect(text(host.querySelector('[data-testid="ns-place-label"]'))).toBe("Project home");
  });

  it("draws a refused schema muted with a lock and its refusal as title, and still picks it", async () => {
    const refusal =
      "A flow saved here is not published, because ledger.scratch does not exist on the hub.";
    const { el, label, picked } = await row(new Map([[22, { namespace_id: 22, refusal }]]));

    expect(label.classList.contains("refused")).toBe(true);
    expect(label.getAttribute("title")).toBe(refusal);
    expect(el.querySelector(".ns-lock")).not.toBeNull();
    el.click();
    await settle();
    expect(picked).toEqual([22]);
  });

  it("changes nothing without places", async () => {
    const { host, el, label } = await row();
    expect(label.classList.contains("refused")).toBe(false);
    expect(label.getAttribute("title")).toBeNull();
    expect(el.getAttribute("title")).toBeNull();
    expect(host.querySelector('[data-testid="ns-place-label"]')).toBeNull();
    expect(el.querySelector(".ns-lock")).toBeNull();
  });
});
