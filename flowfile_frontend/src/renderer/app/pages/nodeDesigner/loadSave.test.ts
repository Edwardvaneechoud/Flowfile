// Unit test for duplicateNode: a duplicate is fresh unsaved work, so it must be
// left dirty AND must not wipe the shared "__new__" localStorage draft slot
// (regression — markSaved's discardDraft used to clear an unrelated pending
// new-node draft because sourceFile was already null).

import { setActivePinia, createPinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("element-plus", () => ({
  ElMessage: Object.assign(vi.fn(), {
    success: vi.fn(),
    error: vi.fn(),
    warning: vi.fn(),
    info: vi.fn(),
  }),
  ElMessageBox: { confirm: vi.fn(), prompt: vi.fn() },
}));

vi.mock("../../api/nodeDesigner", () => ({
  SaveConflictError: class SaveConflictError extends Error {},
  NodeNameTakenError: class NodeNameTakenError extends Error {
    constructor(
      public code: string,
      public detail: unknown,
      message: string,
    ) {
      super(message);
    }
  },
  getCustomNode: vi.fn(),
  previewCustomNode: vi.fn(),
  saveCustomNode: vi.fn(),
}));

import { ElMessageBox } from "element-plus";
import {
  NodeNameTakenError,
  getCustomNode,
  saveCustomNode,
  type GetCustomNodeResponse,
} from "../../api/nodeDesigner";
import { duplicateNode, loadNodeForEdit, saveNode } from "./loadSave";
import { newDesignerState } from "./designerState";
import {
  DRAFT_KEY_PREFIX,
  NEW_NODE_DRAFT_KEY,
  useNodeDesignerStore,
} from "@/stores/node-designer-store";

const NEW_DRAFT_KEY = DRAFT_KEY_PREFIX + NEW_NODE_DRAFT_KEY;

class MemoryStorage {
  data = new Map<string, string>();
  getItem(key: string): string | null {
    return this.data.has(key) ? (this.data.get(key) as string) : null;
  }
  setItem(key: string, value: string): void {
    this.data.set(key, value);
  }
  removeItem(key: string): void {
    this.data.delete(key);
  }
}

let localStorageMock: MemoryStorage;
const g = globalThis as { localStorage?: unknown };

beforeEach(() => {
  setActivePinia(createPinia());
  vi.useFakeTimers();
  localStorageMock = new MemoryStorage();
  g.localStorage = localStorageMock;
  vi.mocked(getCustomNode).mockReset();
});

afterEach(() => {
  vi.useRealTimers();
  delete g.localStorage;
});

function mockNode(nodeName: string): void {
  const ds = newDesignerState();
  ds.node_name = nodeName;
  ds.process_code =
    "def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:\n    return inputs[0].head(3)";
  const response: GetCustomNodeResponse = {
    file_name: "original.py",
    file_hash: "hash-abc",
    code: "",
    parse_result: { mode: "designer", designer_state: ds, issues: [] },
  };
  vi.mocked(getCustomNode).mockResolvedValue(response);
}

describe("duplicateNode", () => {
  it("loads a copy with no source file, cleared name, and dirty state", async () => {
    mockNode("Original");
    const store = useNodeDesignerStore();

    await duplicateNode("original.py");

    expect(store.sourceFile).toBeNull();
    expect(store.fileHash).toBeNull();
    expect(store.designerState.node_name).toBe("");
    expect(store.isDirty).toBe(true);
  });

  it("does not wipe an unrelated pending new-node draft", async () => {
    localStorageMock.setItem(NEW_DRAFT_KEY, "unrelated-pending-draft");
    mockNode("Original");
    const store = useNodeDesignerStore();

    await duplicateNode("original.py");

    // The shared "__new__" slot must survive: duplicateNode must not discardDraft() it.
    expect(store.sourceFile).toBeNull();
    expect(localStorageMock.getItem(NEW_DRAFT_KEY)).toBe("unrelated-pending-draft");
  });
});

it("changes draft identity only on successful file switches and duplication", async () => {
  const store = useNodeDesignerStore();
  const initial = store.draftId;
  store.activeTab = "code";
  vi.mocked(getCustomNode).mockRejectedValueOnce(new Error("Missing file"));
  await expect(loadNodeForEdit("missing.py")).rejects.toThrow("Missing file");
  expect(store.draftId).toBe(initial);
  expect(store.activeTab).toBe("code");

  mockNode("Original");
  await loadNodeForEdit("original.py");
  const opened = store.draftId;
  expect(opened).not.toBe(initial);
  expect(store.activeTab).toBe("form");
  expect(store.isDirty).toBe(false);
  mockNode("Original");
  await duplicateNode("original.py");
  expect(store.draftId).not.toBe(opened);
  expect(store.isDirty).toBe(true);
});

describe("saveNode", () => {
  const saved = (fileName: string) => ({
    success: true,
    file_name: fileName,
    node: {} as never,
    file_hash: "h",
    load_error: null,
  });

  it("creates a new node's file only, never replacing one", async () => {
    const store = useNodeDesignerStore();
    store.designerState.node_name = "Clean codes";
    vi.mocked(saveCustomNode).mockReset().mockResolvedValue(saved("clean_codes.py"));

    await saveNode();

    expect(vi.mocked(saveCustomNode).mock.calls[0][0]).toMatchObject({
      file_name: "clean_codes.py",
      create_only: true,
    });
  });

  it("saves an opened file in place under its hash", async () => {
    const store = useNodeDesignerStore();
    store.designerState.node_name = "Clean codes";
    store.markSaved("clean_codes.py", "abc");
    vi.mocked(saveCustomNode).mockReset().mockResolvedValue(saved("clean_codes.py"));

    await saveNode();

    expect(vi.mocked(saveCustomNode).mock.calls[0][0]).toMatchObject({
      expected_hash: "abc",
      create_only: false,
    });
  });

  it("asks for another name when the name is taken, and never offers to overwrite", async () => {
    const store = useNodeDesignerStore();
    store.designerState.node_name = "Trim text";
    vi.mocked(saveCustomNode)
      .mockReset()
      .mockRejectedValueOnce(
        new NodeNameTakenError(
          "NODE_FILE_EXISTS",
          {},
          "A node file named trim_text.py exists already.",
        ),
      )
      .mockResolvedValueOnce(saved("clean_codes.py"));
    vi.mocked(ElMessageBox.prompt).mockResolvedValue({
      value: "Clean codes",
      action: "confirm",
    } as never);

    expect(await saveNode()).toBe(true);

    expect(ElMessageBox.confirm).not.toHaveBeenCalled();
    expect(store.designerState.node_name).toBe("Clean codes");
    expect(vi.mocked(saveCustomNode).mock.calls[1][0]).toMatchObject({
      file_name: "clean_codes.py",
      create_only: true,
    });
  });
});
