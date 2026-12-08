import DOMPurify from "dompurify";
import { Marked } from "marked";
import { renderSafeMarkdown } from "../../lib/markdown";

// Its own instance, so options another module sets on the global `marked` never reach it.
const tileMarked = new Marked();

/**
 * A dashboard's Markdown as sanitised HTML: a text block's body and a tile's note both render
 * through here, so a note is never sanitised more weakly than a text block, and both read the
 * same whichever pages were opened before. Blank text is "".
 */
export const renderTileMarkdown = (md: string | null | undefined): string => {
  const text = md ?? "";
  if (!text.trim()) return "";
  const raw = tileMarked.parse(text, { async: false }) as string;
  return DOMPurify.sanitize(raw);
};

/**
 * A tile's text block or note as HTML: text the AI builder wrote (`model_written`) goes through the
 * restricted renderer until a person edits it, text a person wrote through `renderTileMarkdown`.
 */
export const renderDashboardMarkdown = (
  md: string | null | undefined,
  modelWritten = false,
): string => (modelWritten ? renderSafeMarkdown(md) : renderTileMarkdown(md));
