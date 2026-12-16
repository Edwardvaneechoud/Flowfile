import { renderPersonMarkdown, renderSafeMarkdown } from "../../lib/markdown";

/**
 * A dashboard's Markdown as sanitised HTML: a text block's body and a tile's note both render
 * through here, so a note is never sanitised more weakly than a text block, and both read the
 * same whichever pages were opened before. Blank text is "".
 */
export const renderTileMarkdown = (md: string | null | undefined): string => {
  const text = md ?? "";
  if (!text.trim()) return "";
  return renderPersonMarkdown(text, { breaks: false });
};

/**
 * A tile's text block or note as HTML: text the AI builder wrote (`model_written`) goes through the
 * restricted renderer until a person edits it, text a person wrote through `renderTileMarkdown`.
 */
export const renderDashboardMarkdown = (
  md: string | null | undefined,
  modelWritten = false,
): string => (modelWritten ? renderSafeMarkdown(md) : renderTileMarkdown(md));
