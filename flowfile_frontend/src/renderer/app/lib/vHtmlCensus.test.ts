// Each HTML sink in the renderer (template binding or script write) is listed with what feeds it; unlisted ones fail.
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative, resolve } from "node:path";
import { describe, expect, it } from "vitest";

const RENDERER_DIR = resolve(process.cwd(), "src/renderer");

/**
 * `<file>|<bound expression or script write>` → the function whose output it shows, and the file
 * that calls it (the component itself unless `via` says otherwise). `static` sinks show app
 * constants only; `sandboxed` ones are srcdoc frames with an opaque origin.
 */
const SINKS: Record<string, { renderer: string; via?: string }> = {
  "app/features/ai/AiAgentEvent.vue|closingWordsHtml": { renderer: "renderSafeMarkdown" },
  "app/features/ai/AiAgentEvent.vue|planHtml": { renderer: "renderSafeMarkdown" },
  "app/features/ai/AiAgentEvent.vue|thinkingHtml": { renderer: "renderSafeMarkdown" },
  "app/features/ai/AiDiffPreview.vue|renderedRationale": { renderer: "renderSafeMarkdown" },
  "app/features/ai/AiMessage.vue|renderedHtml": { renderer: "renderSafeMarkdown" },
  "app/features/ai/code/CodeHelpBar.vue|saidHtml": { renderer: "renderSafeMarkdown" },
  "app/components/flowDescription/FlowDescriptionEditor.vue|html": {
    renderer: "renderSafeMarkdown",
  },
  "app/components/nodes/node-types/elements/customNode/CustomNode.vue|introHtml": {
    renderer: "renderSafeMarkdown",
  },
  "app/components/notebook/CatalogNotebookCell.vue|cell.renderedHtml || '<em>Empty markdown cell — double-click to edit</em>'":
    { renderer: "renderPersonMarkdown", via: "app/stores/notebook-store.ts" },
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
  'app/components/tutorial/TutorialTooltip.vue|button.innerHTML = `<span class="material-icons">${icon}</span> ${label}`':
    { renderer: "static" },
  "app/components/tutorial/TutorialTooltip.vue|button.innerHTML = original": { renderer: "static" },
  "app/views/DesignerView/ContextMenu.vue|ICONS[entry.icon]": { renderer: "static" },
  "app/features/designer/ArtifactPreviewModal.vue|payload.data": { renderer: "sandboxed" },
  "app/components/nodes/node-types/elements/pythonScript/CellOutput.vue|disp.data": {
    renderer: "sandboxed",
  },
};

const sources = (dir: string): string[] =>
  readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) return name === "__fixtures__" ? [] : sources(path);
    return /\.(vue|ts)$/.test(name) && !name.endsWith(".test.ts") ? [path] : [];
  });

const TEMPLATE_SINK =
  /(?:\bv-html|\s(?:v-bind)?:(?:innerHTML|srcdoc)(?:\.prop)?|\s\.(?:innerHTML|srcdoc))=(?:"([^"]*)"|'([^']*)')/g;
const SCRIPT_SINK =
  /[\w$.]*\.(?:innerHTML|outerHTML|srcdoc)\s*\+?=(?!=)[^;\n]*|[\w$.]*\.insertAdjacentHTML\([^;\n]*|\bdocument\.write(?:ln)?\([^;\n]*/g;
const SCRIPT_BLOCK = /<script\b[^>]*>([\s\S]*?)<\/script\b[^>]*>/gi;

const outside = (text: string, blocks: RegExpMatchArray[]): string => {
  let rest = "";
  let from = 0;
  for (const m of blocks) {
    rest += text.slice(from, m.index);
    from = (m.index ?? 0) + m[0].length;
  }
  return rest + text.slice(from);
};

const sinksIn = (path: string): string[] => {
  const text = readFileSync(path, "utf8");
  const file = relative(RENDERER_DIR, path);
  const blocks = path.endsWith(".vue") ? [...text.matchAll(SCRIPT_BLOCK)] : [];
  const script = path.endsWith(".vue") ? blocks.map((m) => m[1]).join("\n") : text;
  const template = path.endsWith(".vue") ? outside(text, blocks) : "";
  return [
    ...[...template.matchAll(TEMPLATE_SINK)].map((m) => `${file}|${m[1] ?? m[2]}`),
    ...[...script.matchAll(SCRIPT_SINK)].map((m) => `${file}|${m[0].trim()}`),
  ];
};

describe("HTML sinks", () => {
  it("are each listed with what feeds them", () => {
    const found = sources(RENDERER_DIR).flatMap(sinksIn).sort();
    expect(found).toEqual(Object.keys(SINKS).sort());

    // A hint only: the caller names the renderer (or the frame its sandbox), not proof it feeds the sink.
    for (const [key, { renderer, via }] of Object.entries(SINKS)) {
      if (renderer === "static") continue;
      const caller = readFileSync(join(RENDERER_DIR, via ?? key.split("|")[0]), "utf8");
      expect(caller, key).toContain(
        renderer === "sandboxed" ? 'sandbox="allow-scripts' : `${renderer}(`,
      );
    }
  });
});
