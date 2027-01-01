// AI help in a code editor: what a request carries, what its answer says, and the change as lines.
import type {
  CodeHelpAction,
  CodeHelpAnswer,
  CodeHelpFrame,
  CodeHelpPlace,
} from "../../../api/ai.api";
import { changedLines } from "../stagedCode";

/** The editor a request is for, read when it is sent. */
export interface CodeHelpContext {
  place: CodeHelpPlace;
  code: string;
  flowId?: number;
  nodeId?: number;
  /** The notebook's Python cells in order, the one being written among them. */
  cells?: { id: string; code: string }[];
  cellId?: string;
  /** The cells run on a kernel. */
  kernel?: boolean;
  frames?: CodeHelpFrame[];
  kernelId?: string | null;
  /** The error the code last ended with. */
  error?: string | null;
}

export type ChangeTone = "same" | "removed" | "added";

/** The change as one text: every line of the new code in its place, each line that goes above what replaces it. */
export function changeLines(before: string, after: string): { text: string; tone: ChangeTone }[] {
  const old = before.trimEnd();
  const fresh = after.trimEnd().split("\n");
  if (!old.trim()) return fresh.map((text) => ({ text, tone: "same" }));
  const lines = old.split("\n");
  const { removed, added } = changedLines(old, fresh.join("\n"));
  const gone = new Set(removed);
  const isNew = new Set(added);
  const out: { text: string; tone: ChangeTone }[] = [];
  let i = 0;
  let j = 0;
  while (i < lines.length || j < fresh.length) {
    if (i < lines.length && gone.has(i + 1)) out.push({ text: lines[i++], tone: "removed" });
    else if (j < fresh.length && isNew.has(j + 1)) out.push({ text: fresh[j++], tone: "added" });
    else {
      out.push({ text: fresh[j++], tone: "same" });
      i++;
    }
  }
  return out;
}

const NAMED = 6;

/** What the check found, as one line under the code; null when there is nothing to say. */
export function checkLine(answer: CodeHelpAnswer): { tone: "ok" | "problem"; text: string } | null {
  if (answer.checked === "problem") {
    const where = answer.line ? ` (line ${answer.line})` : "";
    return {
      tone: "problem",
      text: `This will not work yet${where}. ${answer.problem ?? ""}`.trim(),
    };
  }
  if (answer.checked === "ok" && answer.columns.length) {
    const names = answer.columns.map((column) => column.name);
    const more = names.length > NAMED ? ` and ${names.length - NAMED} more` : "";
    return { tone: "ok", text: `Gives ${names.slice(0, NAMED).join(", ")}${more}` };
  }
  return null;
}

const FAILED = "That did not work. Try again, or say it in another way.";

/** Why there is no code to show: the model's own words when it gave them. */
export function reasonText(answer: CodeHelpAnswer): string {
  if (answer.reason === "timeout") return "The model took too long. Try again.";
  if (answer.reason === "provider_error") return "The AI provider gave an error. Try again.";
  if (answer.reason === "cut_off") return "The answer was too long and was cut off. Ask for less.";
  if (answer.explanation) return answer.explanation;
  if (answer.reason === "unchanged") return "The code already does this.";
  return FAILED;
}

/** A text with `code` between backticks, as parts a template can draw. */
export function textParts(text: string): { text: string; code: boolean }[] {
  return text
    .split(/(`[^`\n]+`)/)
    .filter(Boolean)
    .map((part) =>
      part.length > 2 && part.startsWith("`") && part.endsWith("`")
        ? { text: part.slice(1, -1), code: true }
        : { text: part, code: false },
    );
}

export const BUSY_TEXT: Record<CodeHelpAction, string> = {
  write: "Writing the code…",
  fix: "Looking for the error…",
  explain: "Reading the code…",
};
