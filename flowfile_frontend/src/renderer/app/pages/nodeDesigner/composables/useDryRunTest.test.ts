import { createPinia, setActivePinia } from "pinia";
import { nextTick } from "vue";
import { beforeEach, expect, it, vi } from "vitest";
import { dryRunCustomNode, type DryRunResponse } from "@/api/nodeDesigner";
import { useNodeDesignerStore } from "@/stores/node-designer-store";
import { useDryRunTest } from "./useDryRunTest";

vi.mock("@/api/nodeDesigner", () => ({ dryRunCustomNode: vi.fn() }));
vi.mock("@/api/kernel.api", () => ({ KernelApi: {} }));

// The header, the graph and the Test dock use the same session.
setActivePinia(createPinia());
const store = useNodeDesignerStore();
const session = useDryRunTest();

beforeEach(async () => {
  vi.clearAllMocks();
  store.newNode();
  await nextTick();
});

it("keeps live sample columns when example saving is off and when adding an input", async () => {
  session.setTable(0, { columns: [{ name: "city", dtype: "str" }], rows: [{ city: " Delft " }] });
  expect(session.paramColumns.value).toEqual(["city"]);
  expect(store.isDirty).toBe(false);
  session.saveWithNode.value = true;
  expect(store.designerState.example_inputs).toHaveLength(1);
  session.saveWithNode.value = false;
  expect(store.designerState.example_inputs).toBeNull();
  expect(store.designerState.example_settings).toBeNull();
  store.nodeMetadata.number_of_inputs = 2;
  await nextTick();
  expect(session.tables.value).toHaveLength(2);
  expect(session.tables.value[0].rows[0].city).toBe(" Delft ");
});

it("keeps the chosen kernel while the node is edited and drops it for another node", async () => {
  session.selectedKernelId.value = "picked";
  store.nodeMetadata.node_name = "Renamed";
  store.nodeMetadata.number_of_inputs = 2;
  store.addComponent(0, "TextInput");
  store.processBody = "return inputs[0]";
  await nextTick();
  expect(session.selectedKernelId.value).toBe("picked");
  store.newNode();
  await nextTick();
  expect(session.selectedKernelId.value).toBeNull();
});

it.each(["success", "failure"])("ignores a previous draft's late %s", async (outcome) => {
  let resolve!: (response: DryRunResponse) => void;
  let reject!: (error: Error) => void;
  vi.mocked(dryRunCustomNode).mockReturnValueOnce(
    new Promise((done, fail) => {
      resolve = done;
      reject = fail;
    }),
  );
  const pending = session.run();
  await session.run();
  expect(dryRunCustomNode).toHaveBeenCalledTimes(1);

  store.newNode();
  await nextTick();
  store.dryRun.running = true;
  if (outcome === "failure") reject(new Error("old error"));
  else
    resolve({
      success: true,
      outputs: [],
      logs: [],
      error: null,
      error_kind: null,
      traceback: null,
      duration_ms: 10,
      executed_in: "worker",
    });
  await pending;
  expect(store.dryRun).toEqual({ running: true, error: null, result: null });
  expect(store.isDirty).toBe(false);
});

it("keeps each port's table and selects the nearest port left after a reduction", async () => {
  store.nodeMetadata.number_of_inputs = 3;
  await nextTick();
  const customers = { columns: [{ name: "name", dtype: "str" as const }], rows: [{ name: "Ada" }] };
  session.setTable(1, customers);
  session.setTable(1, { columns: [], rows: [] }, store.draftId - 1);
  session.setTable(5, { columns: [], rows: [] });
  expect(session.tables.value[1]).toEqual(customers);
  expect(session.ports.value.map((p) => p.hasData)).toEqual([false, true, false]);

  session.selectInput(2);
  store.nodeMetadata.number_of_inputs = 2;
  await nextTick();
  expect(session.activeInput.value).toBe(1);
  expect(session.tables.value[1]).toEqual(customers);
  store.nodeMetadata.number_of_inputs = 0;
  await nextTick();
  expect(session.activeInput.value).toBe(0);
});
