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

const row = async (savePlaces?: Map<number, SavePlace>, node = schema) => {
  const picked: number[] = [];
  const host = await mountIn(NamespaceTreeItem, {
    props: {
      node,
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

  it("draws a schema the person may not write muted with a lock and the sentence, and still picks it", async () => {
    const closed = { ...schema, can_write: false };
    const { el, label, picked } = await row(new Map(), closed);

    expect(label.classList.contains("refused")).toBe(true);
    expect(label.getAttribute("title")).toBe("You cannot save in this schema. Pick another one.");
    expect(el.querySelector(".ns-lock")).not.toBeNull();
    el.click();
    await settle();
    expect(picked).toEqual([22]);
  });

  it("titles a schema the person may not write with its place's own refusal when it has one", async () => {
    const closed = { ...schema, can_write: false };
    const { label } = await row(
      new Map([[22, { namespace_id: 22, refusal: "Not on the hub." }]]),
      closed,
    );
    expect(label.getAttribute("title")).toBe("Not on the hub.");
  });

  it("never refuses a schema without can_write, as a desktop's own are", async () => {
    const { label, el } = await row(new Map(), { ...schema, can_write: undefined });
    expect(label.classList.contains("refused")).toBe(false);
    expect(el.querySelector(".ns-lock")).toBeNull();
  });

  it("does not mark a schema the person may not write outside a save dialog", async () => {
    const { label, el } = await row(undefined, { ...schema, can_write: false });
    expect(label.classList.contains("refused")).toBe(false);
    expect(el.querySelector(".ns-lock")).toBeNull();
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
