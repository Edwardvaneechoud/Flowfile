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
 * The one renderer for text a model or another person wrote (chat, agent events, notebook
 * markdown cells, AI-written dashboard text, node intros, community READMEs, the diff rationale),
 * as sanitised HTML for `v-html`. GFM with single newlines as line breaks. No images, no raw
 * HTML, no form and no style; a link is its text with an http(s) URL beside it, never an anchor.
 */
export const renderSafeMarkdown = (text: string | null | undefined): string => {
  if (!text) return "";
  const raw = safeMarked.parse(text, { async: false }) as string;
  return _safeDOMSanitize(raw);
};
