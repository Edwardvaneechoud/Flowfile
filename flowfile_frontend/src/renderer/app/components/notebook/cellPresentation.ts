// Collapse state and the open AI bar per owner id + cell id, session-local: it is a view preference, so it never
// reaches notebook YAML or python_script_input.
import { reactive } from "vue";
import type { CodeHelpAction } from "../../api/ai.api";

export interface CellPresentation {
  codeCollapsed: boolean;
  outputCollapsed: boolean;
  /** The AI bar under the code is open. */
  aiOpen: boolean;
  /** What the bar was opened to do at once; a new token asks again. */
  aiStart: { action: CodeHelpAction; token: number } | null;
}

let asked = 0;

// Plain Maps, not reactive ones: create-on-demand runs inside render computeds, which must not
// write to a tracked collection.
const presentations = new Map<string, Map<string, CellPresentation>>();

export function cellPresentation(ownerId: string, cellId: string): CellPresentation {
  let owner = presentations.get(ownerId);
  if (!owner) {
    owner = new Map();
    presentations.set(ownerId, owner);
  }
  let presentation = owner.get(cellId);
  if (!presentation) {
    presentation = reactive<CellPresentation>({
      codeCollapsed: false,
      outputCollapsed: false,
      aiOpen: false,
      aiStart: null,
    });
    owner.set(cellId, presentation);
  }
  return presentation;
}

export function toggleCodeCollapsed(ownerId: string, cellId: string): boolean {
  const presentation = cellPresentation(ownerId, cellId);
  presentation.codeCollapsed = !presentation.codeCollapsed;
  return presentation.codeCollapsed;
}

export function toggleOutputCollapsed(ownerId: string, cellId: string): boolean {
  const presentation = cellPresentation(ownerId, cellId);
  presentation.outputCollapsed = !presentation.outputCollapsed;
  return presentation.outputCollapsed;
}

/** Open the cell's AI bar, with `action` asked at once when given; the code shows, since the bar works on it. */
export function openCellAi(ownerId: string, cellId: string, action?: CodeHelpAction): void {
  const presentation = cellPresentation(ownerId, cellId);
  presentation.codeCollapsed = false;
  presentation.aiStart = action ? { action, token: ++asked } : null;
  presentation.aiOpen = true;
}

/** What the bar was opened to do, once: whoever takes it first asks, a second view of the cell or a bar mounted
 * again finds nothing. */
export function takeCellAiStart(ownerId: string, cellId: string): CodeHelpAction | null {
  const presentation = cellPresentation(ownerId, cellId);
  const action = presentation.aiStart?.action ?? null;
  presentation.aiStart = null;
  return action;
}

export function closeCellAi(ownerId: string, cellId: string): void {
  const presentation = cellPresentation(ownerId, cellId);
  presentation.aiOpen = false;
  presentation.aiStart = null;
}

export function disposeCellPresentation(ownerId: string, cellId: string): void {
  presentations.get(ownerId)?.delete(cellId);
}

export function disposeOwnerPresentation(ownerId: string): void {
  presentations.delete(ownerId);
}
