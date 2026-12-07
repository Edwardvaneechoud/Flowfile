import { vi } from "vitest";

/** Imports `load()` afresh as a page served under the base path `path` would, through the tag its server writes. */
export async function importUnderBasePath<T>(path: string, load: () => Promise<T>): Promise<T> {
  vi.resetModules();
  const g = globalThis as { document?: Document };
  const real = g.document;
  const meta = real?.createElement("meta");
  if (meta && real) {
    meta.name = "flowfile-base-path";
    meta.content = path;
    real.head.appendChild(meta);
  } else {
    g.document = { querySelector: () => ({ getAttribute: () => path }) } as unknown as Document;
  }
  try {
    return await load();
  } finally {
    if (meta) meta.remove();
    else delete g.document;
  }
}
