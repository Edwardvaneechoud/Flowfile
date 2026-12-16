import DOMPurify from "dompurify";
import { Marked, type Tokens } from "marked";

const escapeHtml = (text: string): string =>
  text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

// Its own instance, so options another module sets on the global `marked` never reach it.
const safeMarked = new Marked({
  gfm: true,
  breaks: true,
  renderer: {
    html(): string {
      return "";
    },
    image(): string {
      return "";
    },
    checkbox(): string {
      return "";
    },
    link(token: Tokens.Link): string {
      const text = this.parser.parseInline(token.tokens);
      const href = (token.href ?? "").trim();
      if (!/^https?:\/\//i.test(href)) return text;
      const url = escapeHtml(href);
      return url === text ? text : `${text} (${url})`;
    },
  },
});

interface DOMPurifyRuntime {
  sanitize?: (input: string, config?: Record<string, unknown>) => string;
}

const ALLOWED_TAGS = [
  "p",
  "br",
  "strong",
  "em",
  "del",
  "code",
  "pre",
  "blockquote",
  "ul",
  "ol",
  "li",
  "hr",
  "h1",
  "h2",
  "h3",
  "h4",
  "h5",
  "h6",
  "table",
  "thead",
  "tbody",
  "tr",
  "th",
  "td",
];

const ALLOWED_ATTR = ["align", "start"];

// DOMPurify has no `sanitize` in Node without a DOM; the renderer above already emits nothing else.
const _safeDOMSanitize = (raw: string): string => {
  const purifier = DOMPurify as unknown as DOMPurifyRuntime;
  if (typeof purifier.sanitize !== "function") return raw;
  return purifier.sanitize(raw, {
    ALLOWED_TAGS,
    ALLOWED_ATTR,
    ALLOW_DATA_ATTR: false,
  });
};

/**
 * The renderer for text a model wrote (chat, agent events, AI-written dashboard text, the diff
 * rationale) and for text from outside this install (node intros, community READMEs), as
 * sanitised HTML for `v-html`. GFM with single newlines as line breaks. No images, no raw HTML, no
 * form and no style; a link is its text with an http(s) URL beside it, never an anchor. Markdown a
 * person wrote here renders through `renderPersonMarkdown`, or `renderTileMarkdown` on a dashboard.
 */
export const renderSafeMarkdown = (text: string | null | undefined): string => {
  if (!text) return "";
  const raw = safeMarked.parse(text, { async: false }) as string;
  return _safeDOMSanitize(raw);
};

// Instances of their own, so options another module sets on the global `marked` never reach them.
const personMarked = new Marked({ gfm: true, breaks: true });
const personMarkedNoBreaks = new Marked({ gfm: true, breaks: false });

/**
 * Markdown a person wrote (a notebook's markdown cell, a dashboard's text block or note), as sanitised
 * HTML for `v-html`: images and links kept, under DOMPurify's default rules. The host opens a link
 * through `openTileLink`. `breaks` turns a single newline into a line break; dashboards keep it off.
 */
export const renderPersonMarkdown = (
  text: string | null | undefined,
  { breaks = true }: { breaks?: boolean } = {},
): string => {
  if (!text) return "";
  const marked = breaks ? personMarked : personMarkedNoBreaks;
  return DOMPurify.sanitize(marked.parse(text, { async: false }) as string);
};
