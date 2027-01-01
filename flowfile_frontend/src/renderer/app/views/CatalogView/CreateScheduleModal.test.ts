// @vitest-environment happy-dom
// The create dialog says where the schedule will run when the server has said so, and nothing more when it has not.
import { h, nextTick, type FunctionalComponent } from "vue";
import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ns } from "../../__fixtures__/catalogTree";
import { element, mountIn, text } from "../../__fixtures__/mount";
import { useCatalogStore } from "../../stores/catalog-store";
import type { FlowRegistration, SchedulerStatus } from "../../types";

vi.mock("../../services/axios.config", () => ({ default: {} }));
vi.mock("../../api/catalog.api", () => ({ CatalogApi: {} }));
vi.mock("../../services/auth.service", () => ({ authService: {} }));
vi.mock("../../api/ai.api", () => ({}));
vi.mock("../../features/ai/frame/AiNotSetUp.vue", () => ({ default: { render: () => null } }));
vi.mock("../../features/ai/frame/AiResultFrame.vue", () => ({ default: { render: () => null } }));
vi.mock("./components/ScheduleBackendSelect.vue", () => ({ default: { render: () => null } }));

import CreateScheduleModal from "./CreateScheduleModal.vue";

const NOTE = "Schedules made here run on team-1 after a publish.";
const DEFAULT_WORKER = "The default worker must be reachable from this server.";

const slots: FunctionalComponent = (_, { slots }) =>
  h("div", [slots.header?.({ titleId: "t" }), slots.default?.(), slots.footer?.()]);
slots.inheritAttrs = false;
const tags = "form form-item select option divider input checkbox button input-number time-picker";
const stubs: Record<string, FunctionalComponent> = {
  "el-dialog": slots,
  ...Object.fromEntries(tags.split(" ").map((tag) => [`el-${tag}`, element("div")])),
};

const flows = [
  { id: 3, name: "sales", file_exists: true, source: "local" },
  { id: -7, name: "orders", file_exists: true, source: "hub" },
] as FlowRegistration[];

let pinia: ReturnType<typeof createPinia>;

const mount = async (scheduler: SchedulerStatus, props: Record<string, unknown> = {}) => {
  const store = useCatalogStore(pinia);
  store.schedulers = [scheduler];
  store.tree = [ns({ id: 1 })];
  return mountIn(CreateScheduleModal, {
    pinia,
    stubs,
    props: { visible: true, flows, tables: [], ...props },
  });
};

const note = (host: HTMLElement) => host.querySelector('[data-testid="schedules-note"]');

describe("CreateScheduleModal", () => {
  beforeEach(() => {
    pinia = createPinia();
    setActivePinia(pinia);
  });

  it("says where the schedule will run, in the server's words", async () => {
    const host = await mount({ active: false, note: NOTE }, { preselectedFlowId: 3 });

    expect(text(note(host))).toBe(NOTE);
    expect(text(host)).not.toContain(DEFAULT_WORKER);
  });

  it("is as it was on a server that says nothing, and while its own scheduler runs", async () => {
    for (const status of [{ active: false }, { active: false, note: null }, { active: true }]) {
      const host = await mount(status);

      expect(note(host)).toBeNull();
      expect(text(host)).toContain(`Where each run computes. ${DEFAULT_WORKER}`);
    }
  });

  it("says it of every kind but one that waits for a single table, which its write here starts here", async () => {
    const host = await mount({ active: false, note: NOTE }, { preselectedFlowId: 3 });
    const kinds = Array.from(host.querySelectorAll<HTMLElement>(".type-card"));
    const table = kinds.find((kind) => text(kind).includes("When a table updates"));

    table?.click();
    await nextTick();
    expect(note(host)).toBeNull();
    expect(text(host)).toContain(DEFAULT_WORKER);

    for (const kind of kinds.filter((kind) => kind !== table)) {
      kind.click();
      await nextTick();
      expect(text(note(host)), text(kind)).toBe(NOTE);
      expect(text(host)).not.toContain(DEFAULT_WORKER);
    }
    expect(kinds).toHaveLength(3);
  });

  it("says nothing of a flow another catalog keeps, nor when a schedule is edited", async () => {
    const status = { active: false, note: NOTE };

    expect(note(await mount(status, { preselectedFlowId: -7 }))).toBeNull();
    expect(note(await mount(status, { mode: "edit" }))).toBeNull();
  });
});
