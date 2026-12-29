// Assistant work a page of the main window starts must run where the conversation is, so it goes through
// `deliverToAssistant`; this fails when a file that runs only in the main window starts it on the stores.
import { readdirSync, readFileSync, statSync } from "fs";
import { dirname, join } from "path";
import { fileURLToPath } from "url";
import { describe, expect, it } from "vitest";

const APP = join(dirname(fileURLToPath(import.meta.url)), "../..");

// The conversation itself: it runs in whichever window holds the assistant.
const TREE_DIRS = ["features/ai", "features/assistant"];
const TREE_STORES = [
  "stores/ai-store.ts",
  "stores/ai-agent-store.ts",
  "stores/ai-agent-handlers.ts",
  "stores/ai-diff-store.ts",
  "stores/ai-node-designer-store.ts",
  "stores/assistant-ask-store.ts",
  "stores/assistant-paste-store.ts",
  "stores/assistant-fix-store.ts",
];

// Files in the assistant's folders that run only in the main window, each with why.
const MAIN_ONLY: Record<string, string> = {
  "features/assistant/HistoryPanel.vue": "the AI page's History tab",
  "features/assistant/HistoryChange.vue": "a flow change opened in History",
  "features/assistant/AssistantDock.vue": "the main window's container of the panel",
  "features/ai/AiInlineActions.vue": "the node settings drawer's AI menu",
  "features/ai/AiCommandPalette.vue": "the canvas's Cmd+K palette",
};

// The store methods that start assistant work or change what the conversation shows.
const WORK = [
  "explainRunFailure",
  "generateDocumentation",
  "runInlineAction",
  "askLineageQuestion",
  "runBulkAddDescriptions",
  "askFromCard",
  "showAnswer",
  "forgetAsk",
  "setCurrentDiff",
  "rekeyFlow",
  "showChip",
];
const CALL = new RegExp(`\\.\\s*(${WORK.join("|")})\\s*\\(`, "g");

const walk = (dir: string): string[] =>
  readdirSync(join(APP, dir)).flatMap((name) => {
    const path = dir ? `${dir}/${name}` : name;
    if (statSync(join(APP, path)).isDirectory()) {
      return name === "node_modules" || name === "__fixtures__" ? [] : walk(path);
    }
    return /\.(ts|vue)$/.test(name) && !/\.test\.ts$/.test(name) ? [path] : [];
  });

const inTree = (path: string): boolean =>
  TREE_DIRS.some((dir) => path.startsWith(`${dir}/`)) || TREE_STORES.includes(path);

const withoutComments = (source: string): string =>
  source.replace(/\/\*[\s\S]*?\*\//g, "").replace(/(^|[^:"'`])\/\/.*$/gm, "$1");

const calls = (source: string): string[] =>
  [...withoutComments(source).matchAll(CALL)].map((match) => match[1]);

const mainWindowFiles = (): string[] =>
  walk("").filter((path) => !inTree(path) || path in MAIN_ONLY);

describe("the assistant delivery contract", () => {
  it("reads the files it guards", () => {
    const files = mainWindowFiles();
    expect(files).toContain("views/DesignerView/Canvas.vue");
    expect(files).toContain("features/assistant/HistoryPanel.vue");
    expect(files).not.toContain("features/ai/AiAssistant.vue");
    for (const path of [...TREE_STORES, ...Object.keys(MAIN_ONLY)]) {
      expect(statSync(join(APP, path)).isFile()).toBe(true);
    }
  });

  it("finds a direct call, and not one in a comment", () => {
    expect(calls("await aiStore.runBulkAddDescriptions(1, [2]);")).toEqual([
      "runBulkAddDescriptions",
    ]);
    expect(calls("useAiDiffStore()\n  .setCurrentDiff(diff)")).toEqual(["setCurrentDiff"]);
    expect(calls("// calls `useAiDiffStore.setCurrentDiff(...)` once")).toEqual([]);
  });

  it("starts assistant work from the main window only through deliverToAssistant", () => {
    const offenders = mainWindowFiles().flatMap((path) =>
      calls(readFileSync(join(APP, path), "utf8")).map((name) => `${path}: ${name}`),
    );
    expect(offenders).toEqual([]);
    // It reads every source file, which outlasts the default limit on a busy machine.
  }, 60_000);
});
