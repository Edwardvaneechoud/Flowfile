// The assistant reads the window it serves and acts on it only through the assistant host, so it can
// run in a window of its own; this fails when a file of it reaches the router, the canvas or the
// window's stores directly.
import { readdirSync, readFileSync, statSync } from "fs";
import { dirname, join } from "path";
import { fileURLToPath } from "url";
import { describe, expect, it } from "vitest";

const APP = join(dirname(fileURLToPath(import.meta.url)), "../../..");

const TREE_DIRS = ["features/ai", "features/assistant"];
const TREE_STORES = [
  "stores/ai-store.ts",
  "stores/ai-store-persistence.ts",
  "stores/ai-agent-store.ts",
  "stores/ai-agent-store-persistence.ts",
  "stores/ai-agent-handlers.ts",
  "stores/ai-diff-store.ts",
  "stores/ai-node-designer-store.ts",
  "stores/assistant-ask-store.ts",
  "stores/assistant-paste-store.ts",
  "stores/assistant-fix-store.ts",
  "stores/assistant-requests.ts",
];

const FENCED: ReadonlyArray<[string, RegExp]> = [
  ["vue-router", /from\s+["']vue-router["']/],
  ["useRouter(", /\buseRouter\(/],
  ["useRoute(", /\buseRoute\(/],
  ["routerKey", /\brouterKey\b/],
  ["routeLocationKey", /\brouteLocationKey\b/],
  ["$router / $route", /\$route(r)?\b/],
  ["the app's router module", /["'](@\/router|(\.\.\/)+router(\/index)?)["']/],
  ["useFlowStore", /\buseFlowStore\b/],
  ["vueFlowInstance", /\bvueFlowInstance\b/],
  ["useVueFlow", /\buseVueFlow\b/],
  ["useEditorStore", /\buseEditorStore\b/],
  ["useNodeStore", /\buseNodeStore\b/],
  ["useResultsStore", /\buseResultsStore\b/],
  ["useFlowSyncStore", /\buseFlowSyncStore\b/],
  ["useDrawerStore", /\buseDrawerStore\b/],
  ["useFlowExecution", /\buseFlowExecution\b/],
  ["useSemanticModelStore", /\buseSemanticModelStore\b/],
  ["useAiDashboardStore", /\buseAiDashboardStore\b/],
  ["useNodeDesignerStore", /\buseNodeDesignerStore\b/],
  ["useAiNodeDraftStore", /\buseAiNodeDraftStore\b/],
  ["useDryRunTest", /\buseDryRunTest\b/],
];

// Files in the assistant's folders that only ever run in the main window, each with why.
const ALLOWED: Record<string, string> = {
  "features/assistant/AssistantDock.vue":
    "the main window's container of the panel: opens and closes it beside the page",
  "features/ai/AiCommandPalette.vue": "the canvas's Cmd+K palette over the selected nodes",
  "features/ai/AiInlineActions.vue": "the node settings drawer's AI menu",
};

const walk = (dir: string): string[] =>
  readdirSync(join(APP, dir)).flatMap((name) => {
    const path = `${dir}/${name}`;
    if (statSync(join(APP, path)).isDirectory()) return path.endsWith("/host") ? [] : walk(path);
    return /\.(ts|vue)$/.test(name) && !/\.test\.ts$/.test(name) ? [path] : [];
  });

const treeFiles = (): string[] => [...TREE_DIRS.flatMap(walk), ...TREE_STORES];

const reaches = (path: string): string[] => {
  const source = readFileSync(join(APP, path), "utf8");
  return FENCED.filter(([, pattern]) => pattern.test(source)).map(([name]) => name);
};

describe("the assistant host contract", () => {
  it("reads the tree it guards", () => {
    const files = treeFiles();
    expect(files).toContain("features/ai/AiAssistant.vue");
    expect(files).toContain("features/assistant/AssistantHeader.vue");
    expect(files.length).toBeGreaterThan(40);
    for (const store of TREE_STORES) expect(statSync(join(APP, store)).isFile()).toBe(true);
  });

  it("reaches the window only through assistantHost()", () => {
    const offenders = treeFiles()
      .filter((path) => !(path in ALLOWED))
      .flatMap((path) => reaches(path).map((name) => `${path}: ${name}`));
    expect(offenders).toEqual([]);
  });

  it("keeps no allowance a file no longer needs", () => {
    const unused = Object.keys(ALLOWED).filter((path) => reaches(path).length === 0);
    expect(unused).toEqual([]);
  });
});
