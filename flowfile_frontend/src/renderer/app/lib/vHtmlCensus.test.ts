// Each v-html or innerHTML binding in the renderer is listed with what renders it; unlisted ones fail.
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative, resolve } from "node:path";
import { describe, expect, it } from "vitest";

const RENDERER_DIR = resolve(process.cwd(), "src/renderer");

/**
 * `<file>|<v-html expression>` → the function whose output it shows, and the file that calls it
 * (the component itself unless `via` says otherwise). `static` sinks show app constants only.
 */
const SINKS: Record<string, { renderer: string; via?: string }> = {
  "app/features/ai/AiAgentEvent.vue|planHtml": { renderer: "renderSafeMarkdown" },
  "app/features/ai/AiAgentEvent.vue|thinkingHtml": { renderer: "renderSafeMarkdown" },
  "app/features/ai/AiDiffPreview.vue|renderedRationale": { renderer: "renderSafeMarkdown" },
  "app/features/ai/AiMessage.vue|renderedHtml": { renderer: "renderSafeMarkdown" },
  "app/components/nodes/node-types/elements/customNode/CustomNode.vue|introHtml": {
    renderer: "renderSafeMarkdown",
  },
  "app/components/notebook/CatalogNotebookCell.vue|cell.renderedHtml || '<em>Empty markdown cell — double-click to edit</em>'":
    { renderer: "renderSafeMarkdown", via: "app/stores/notebook-store.ts" },
  "app/views/CatalogView/CommunityNodeDetailModal.vue|readmeHtml": {
    renderer: "renderSafeMarkdown",
  },
  "app/views/DesignerView/NodeListItem.vue|introHtml": { renderer: "renderSafeMarkdown" },
  "app/views/DashboardsView/DashboardTile.vue|renderedHtml": {
    renderer: "renderDashboardMarkdown",
  },
  "app/views/DashboardsView/TileNoteBody.vue|html": { renderer: "renderDashboardMarkdown" },
  "app/features/designer/editor/PopOver.vue|props.content": { renderer: "static" },
  "app/components/tutorial/TutorialTooltip.vue|step.content": { renderer: "static" },
  "app/views/DesignerView/ContextMenu.vue|ICONS[entry.icon]": { renderer: "static" },
};

const vueFiles = (dir: string): string[] =>
  readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) return vueFiles(path);
    return name.endsWith(".vue") ? [path] : [];
  });

const sinksIn = (path: string): string[] => {
  const text = readFileSync(path, "utf8");
  const file = relative(RENDERER_DIR, path);
  const sink =
    /(?:\bv-html|\s(?:v-bind)?:innerHTML(?:\.prop)?|\s\.innerHTML)=(?:"([^"]*)"|'([^']*)')/g;
  return [...text.matchAll(sink)].map((m) => `${file}|${m[1] ?? m[2]}`);
};

describe("v-html sinks", () => {
  it("are each listed with the renderer that feeds them", () => {
    const found = vueFiles(RENDERER_DIR).flatMap(sinksIn).sort();
    expect(found).toEqual(Object.keys(SINKS).sort());

    for (const [key, { renderer, via }] of Object.entries(SINKS)) {
      if (renderer === "static") continue;
      const caller = via ?? key.split("|")[0];
      expect(readFileSync(join(RENDERER_DIR, caller), "utf8"), key).toContain(`${renderer}(`);
    }
  });
});
