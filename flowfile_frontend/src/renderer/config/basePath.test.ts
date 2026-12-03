// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { importUnderBasePath } from "../app/__fixtures__/basePath";
import { fakeStorage } from "../app/__fixtures__/mount";

const setTag = (content: string | null) => {
  document.head.querySelector('meta[name="flowfile-base-path"]')?.remove();
  if (content === null) return;
  const meta = document.createElement("meta");
  meta.name = "flowfile-base-path";
  meta.content = content;
  document.head.appendChild(meta);
};

const load = async () => {
  vi.resetModules();
  return await import("./basePath");
};

afterEach(() => setTag(null));

describe("base path", () => {
  it("is empty without the tag, and names stay as they are", async () => {
    const { basePath, scopedKey } = await load();

    expect(basePath).toBe("");
    expect(scopedKey("auth_token")).toBe("auth_token");
  });

  it.each([
    ["/a/b", "/a/b"],
    ["/a/b/", "/a/b"],
    ["a/b", "/a/b"],
    ["  /proxy//flowfile/ ", "/proxy/flowfile"],
    ["/", ""],
    ["", ""],
    ["/a b", ""],
    ["/a?b", ""],
    ['/a"><script>', ""],
    ["https://elsewhere.example/x", ""],
  ])("reads %j as %j", async (content, expected) => {
    setTag(content);

    expect((await load()).basePath).toBe(expected);
  });

  it("keeps a name apart under a base path", async () => {
    setTag("/proxy/flowfile");

    expect((await load()).scopedKey("auth_token")).toBe("/proxy/flowfile|auth_token");
  });
});

describe("the stored names that name something on one server", () => {
  const P = "/proxy/one|";

  beforeEach(() => {
    vi.stubGlobal("localStorage", fakeStorage());
    vi.stubGlobal("sessionStorage", fakeStorage());
  });
  afterEach(() => vi.unstubAllGlobals());

  const names = async () => ({
    recentFlows: (await import("../app/composables/useRecentFlows")).STORAGE_KEY,
    semanticDismissed: (await import("../app/composables/useSemanticActivity")).DISMISS_KEY,
    notebooks: (await import("../app/stores/notebook-store-persistence")).PERSISTENCE_KEY,
    flowKernels: (await import("../app/stores/notebook-store")).FLOW_KERNELS_KEY,
    sqlEditor: (await import("../app/stores/sql-editor-store-persistence")).PERSISTENCE_KEY,
    chat: (await import("../app/stores/ai-store-persistence")).chatPersistenceKey(3),
    agent: (await import("../app/stores/ai-agent-store-persistence")).agentPersistenceKey(3),
    lastFlow: (await import("../app/stores/flow-store")).FLOW_ID_STORAGE_KEY,
    mergeFlows: (await import("../app/stores/project-store")).MERGE_FLOWS_KEY,
    tableHistory: (await import("../app/stores/catalog-store")).HISTORY_CACHE_KEY,
    treeExpansion: (await import("../app/views/CatalogView/catalogTreeState")).TREE_EXPANSION_KEY,
    historyRows: (await import("../app/views/CatalogView/tableHistoryRows")).HISTORY_ROWS_KEY,
    labelSettings: (await import("../app/views/CatalogView/labelingStorage"))
      .LABEL_SETTINGS_KEY_PREFIX,
    labelingCollapsed: (await import("../app/views/CatalogView/labelingStorage"))
      .LABELING_COLLAPSED_KEY_PREFIX,
    lastLocation: (await import("../app/views/CatalogView/catalogLastLocation")).LAST_LOCATION_KEY,
    lastByTab: (await import("../app/views/CatalogView/catalogLastLocation")).LAST_BY_TAB_KEY,
    vizDraft: (await import("../app/views/CatalogView/vizAutosave")).vizDraftKey(
      { source_type: "table", table_id: 7 },
      "ana",
    ),
    popout: (await import("../lib/popoutWindow")).popoutWindowName("notebook", 3),
    nodeClipboard: (await import("../app/composables/useFlowClipboard")).NODE_CLIPBOARD_KEY,
    nodeDesignerDraft: (await import("../app/stores/node-designer-store")).DRAFT_KEY_PREFIX,
    openDialogNamespace: (await import("../app/features/designer/components/openDialogStorage"))
      .NAMESPACE_STORAGE_KEY,
    viewport: (await import("../app/views/DesignerView/flowSessionState")).viewportStorageKey(3),
    dashboardDraft: (
      await import("../app/views/DashboardsView/dashboardCreation")
    ).newDashboardDraftKey("ana"),
  });

  it("are kept apart under a base path and stay as they were without one", async () => {
    const plain = await load().then(names);
    const scoped = await importUnderBasePath("/proxy/one", names);

    for (const [name, key] of Object.entries(plain)) {
      expect(key, name).not.toContain("|");
      expect(scoped[name as keyof typeof scoped], name).toBe(`${P}${key}`);
    }
    expect(plain.chat).toBe("flowfile.ai.chat.v1.3");
    expect(plain.popout).toBe("flowfile-notebook-3");
    expect(plain.openDialogNamespace).toBe("openDialog_namespaceId");
    expect(plain.viewport).toBe("flowfile_viewport_3");
    expect(plain.dashboardDraft).toBe("dashboards.draft.new.ana");
  }, 30_000);

  it("leave the shared preferences alone", async () => {
    const shared = await importUnderBasePath("/proxy/one", async () => ({
      settings: (await import("../app/stores/ai-store-persistence")).SETTINGS_PERSISTENCE_KEY,
      sqlHistory: (await import("../app/stores/sql-editor-store-persistence")).HISTORY_KEY,
      clientId: (await import("../app/services/clientId")).STORAGE_KEY,
    }));

    expect(shared).toEqual({
      settings: "flowfile.ai.settings.v1",
      sqlHistory: "flowfile_sql_history",
      clientId: "flowfile.client_id.v1",
    });
  });
});
