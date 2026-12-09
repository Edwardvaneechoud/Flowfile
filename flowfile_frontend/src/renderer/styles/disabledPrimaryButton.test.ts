// A disabled primary button looks disabled: main.css forces the accent fill on every primary button, so it must fade
// a disabled one and keep its hover and focus from darkening it.
import { readFileSync } from "fs";
import { describe, expect, it } from "vitest";

const css = readFileSync(new URL("./main.css", import.meta.url), "utf8").replace(
  /\/\*[\s\S]*?\*\//g,
  "",
);

const ruleFor = (selector: string): string | null => {
  for (const match of css.matchAll(/([^{}]+)\{([^{}]*)\}/g)) {
    const selectors = match[1].split(",").map((s) => s.trim());
    if (selectors.includes(selector)) return match[2];
  }
  return null;
};

describe("a disabled primary button in main.css", () => {
  const base = ".el-button--primary.is-disabled:not(.is-text):not(.is-link)";

  it.each([base, `${base}:hover`, `${base}:focus`])(
    "%s is faded, keeps its fill and says not allowed",
    (sel) => {
      const body = ruleFor(sel);
      expect(body).not.toBeNull();
      expect(body).toMatch(/opacity:\s*0\.5/);
      expect(body).toMatch(/cursor:\s*not-allowed/);
      expect(body).toMatch(/background-color:\s*var\(--color-accent\)\s*!important/);
      expect(body).toMatch(/border-color:\s*var\(--color-accent\)\s*!important/);
    },
  );

  it("comes after the hover rule it overrides", () => {
    const hover = css.indexOf(".el-button--primary:not(.is-text):not(.is-link):hover");
    expect(hover).toBeGreaterThan(-1);
    expect(css.indexOf(base)).toBeGreaterThan(hover);
  });
});
