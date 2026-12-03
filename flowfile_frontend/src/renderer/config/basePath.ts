/**
 * The path prefix a reverse proxy serves this page under, read from the
 * `<meta name="flowfile-base-path" content="/a/b">` the server writes into `index.html`.
 * Normalised to `/a/b`, or the empty string when there is none or it holds other characters.
 */
function readBasePath(): string {
  if (typeof document === "undefined") return "";
  const content = document
    .querySelector('meta[name="flowfile-base-path"]')
    ?.getAttribute("content")
    ?.trim();
  if (!content || !/^[A-Za-z0-9._~/-]+$/.test(content)) return "";
  return `/${content}`.replace(/\/+/g, "/").replace(/\/$/, "");
}

export const basePath = readBasePath();

/** A storage or window name kept apart per base path, so two prefixes on one origin never share it. */
export const scopedKey = (name: string): string => (basePath ? `${basePath}|${name}` : name);
