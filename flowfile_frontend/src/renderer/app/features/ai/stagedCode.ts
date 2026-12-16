// The code a staged node runs, as the review panel shows it, and which lines a change touched.
import type { ModificationItem } from "./aiDiffTypes";

export interface NodeCode {
  language: "python" | "sql";
  code: string;
}

/** A change to a code node: the code before and after, and the 1-based lines that differ in each. */
export interface CodeChange {
  before: NodeCode;
  after: NodeCode;
  same: boolean;
  removed: number[];
  added: number[];
}

const record = (value: unknown): Record<string, unknown> | null =>
  value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;

const text = (value: unknown): string | null => (typeof value === "string" ? value : null);

// A script's cells, each under the `# %%` marker the project export writes.
const scriptCode = (input: Record<string, unknown>): string | null => {
  const cells = Array.isArray(input.cells) ? input.cells : [];
  const blocks = cells.flatMap((cell) => {
    const code = text(record(cell)?.code);
    return code && code.trim() ? [`# %%\n${code.trimEnd()}`] : [];
  });
  return blocks.length > 0 ? blocks.join("\n\n") : text(input.code);
};

/** The code a Polars Code, SQL Query or Python Script node's settings hold; null for any other node. */
export function codeOfNode(
  nodeType: string,
  settings: Record<string, unknown> | null | undefined,
): NodeCode | null {
  if (!settings) return null;
  let code: string | null = null;
  if (nodeType === "polars_code") code = text(record(settings.polars_code_input)?.polars_code);
  else if (nodeType === "sql_query") code = text(record(settings.sql_query_input)?.sql_code);
  else if (nodeType === "python_script") {
    const input = record(settings.python_script_input);
    code = input ? scriptCode(input) : null;
  }
  if (code === null) return null;
  return { language: nodeType === "sql_query" ? "sql" : "python", code };
}

// Past this many line pairs every line counts as changed, so a huge script cannot stall the panel.
const MAX_PAIRS = 4_000_000;

/** The lines of `before` that are not in `after` and the lines of `after` that are new, by a longest common run. */
export function changedLines(
  before: string,
  after: string,
): { removed: number[]; added: number[] } {
  const a = before.split("\n");
  const b = after.split("\n");
  const all = (n: number): number[] => Array.from({ length: n }, (_, i) => i + 1);
  if (a.length * b.length > MAX_PAIRS) return { removed: all(a.length), added: all(b.length) };
  const width = b.length + 1;
  const common = new Int32Array((a.length + 1) * width);
  for (let i = a.length - 1; i >= 0; i--) {
    for (let j = b.length - 1; j >= 0; j--) {
      common[i * width + j] =
        a[i] === b[j]
          ? common[(i + 1) * width + j + 1] + 1
          : Math.max(common[(i + 1) * width + j], common[i * width + j + 1]);
    }
  }
  const removed: number[] = [];
  const added: number[] = [];
  let i = 0;
  let j = 0;
  while (i < a.length && j < b.length) {
    if (a[i] === b[j]) {
      i++;
      j++;
    } else if (common[(i + 1) * width + j] >= common[i * width + j + 1]) {
      removed.push(++i);
    } else {
      added.push(++j);
    }
  }
  while (i < a.length) removed.push(++i);
  while (j < b.length) added.push(++j);
  return { removed, added };
}

/** The code before and after a staged change to a code node; null when the node holds no code. */
export function codeChangeOf(mod: ModificationItem): CodeChange | null {
  const before = codeOfNode(mod.node_type, mod.old_settings);
  const after = codeOfNode(mod.node_type, mod.new_settings);
  if (!before && !after) return null;
  const language = (before ?? after)?.language ?? "python";
  const old = before ?? { language, code: "" };
  const fresh = after ?? { language, code: "" };
  if (old.code === fresh.code)
    return { before: old, after: fresh, same: true, removed: [], added: [] };
  return { before: old, after: fresh, same: false, ...changedLines(old.code, fresh.code) };
}
