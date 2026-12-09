// @vitest-environment happy-dom
// The nodeName fixture makes DOMPurify sanitise under happy-dom as it does in the app.

import { describe, expect, it } from "vitest";

import "../__fixtures__/domPurifyNodeName";
import { renderPersonMarkdown, renderSafeMarkdown } from "./markdown";

describe("renderSafeMarkdown — formatting (AC #6, #8)", () => {
  it("renders bold, inline code, and a link as its text and URL", () => {
    const html = renderSafeMarkdown("**bold** and `code` and [link](https://example.com)");
    expect(html).toContain("<strong>bold</strong>");
    expect(html).toContain("<code>code</code>");
    expect(html).toContain("link (https://example.com)");
    expect(html).not.toContain("<a");
    expect(html).not.toMatch(/\*\*bold\*\*/);
    expect(html).not.toMatch(/`code`/);
    expect(html).not.toMatch(/\[link\]/);
  });

  it("renders ordered lists", () => {
    const html = renderSafeMarkdown("1. one\n2. two");
    expect(html).toContain("<ol>");
    expect(html).toContain("<li>one</li>");
    expect(html).toContain("<li>two</li>");
  });

  it("renders bullet lists", () => {
    const html = renderSafeMarkdown("- alpha\n- beta");
    expect(html).toContain("<ul>");
    expect(html).toContain("<li>alpha</li>");
    expect(html).toContain("<li>beta</li>");
  });

  it("renders horizontal rules + paragraph breaks", () => {
    const html = renderSafeMarkdown("1. one\n2. two\n\n---\n\nfooter");
    expect(html).toContain("<ol>");
    expect(html).toContain("<hr>");
    expect(html).toContain("footer");
  });

  it("renders italic emphasis", () => {
    const html = renderSafeMarkdown("This *matters* a lot.");
    expect(html).toContain("<em>matters</em>");
  });

  it("renders fenced code blocks", () => {
    const html = renderSafeMarkdown("```\nfoo()\n```");
    expect(html).toContain("<pre>");
    expect(html).toContain("<code>");
    expect(html).toContain("foo()");
  });

  it("returns empty string for empty / null-ish input", () => {
    expect(renderSafeMarkdown("")).toBe("");
    expect(renderSafeMarkdown(undefined as unknown as string)).toBe("");
    expect(renderSafeMarkdown(null as unknown as string)).toBe("");
  });
});

describe("renderSafeMarkdown — safety (AC #7)", () => {
  it("strips <script> tags wholesale", () => {
    const html = renderSafeMarkdown("<script>alert(1)</script><img src=x onerror=alert(1)>");
    expect(html).not.toContain("<script>");
    expect(html).not.toContain("alert(1)");
    expect(html).not.toContain("onerror");
    // <img> isn't on the allow-list either; should be removed.
    expect(html).not.toContain("<img");
  });

  it("strips disallowed HTML tags so they cannot execute", () => {
    // marked's `html` renderer returns empty string for any raw HTML
    // token, so disallowed tags never make it into the output. In
    // production DOMPurify additionally preserves text content for
    // disallowed elements; the safety guarantee verified here is that
    // the tag itself never survives.
    const html = renderSafeMarkdown('<iframe src="evil"></iframe>');
    expect(html).not.toContain("<iframe");
    expect(html).not.toContain("evil");
  });

  it("does not allow javascript: URIs to survive", () => {
    const html = renderSafeMarkdown("[click](javascript:alert(1))");
    // dompurify drops the unsafe href; the surviving anchor (if any)
    // must not carry a javascript-scheme target.
    expect(html.toLowerCase()).not.toContain("javascript:");
  });

  it("does not produce raw HTML images even via markdown image syntax", () => {
    const html = renderSafeMarkdown("![alt](https://example.com/x.png)");
    expect(html).not.toContain("<img");
  });
});

describe("renderSafeMarkdown — hostile markdown", () => {
  it("renders no image, link, form or style", () => {
    const hostile = [
      "![x](https://evil.example/a.png?d=secret)",
      "![x][r]\n\n[r]: https://evil.example/b.png",
      '<img src="https://evil.example/c.png">',
      "[open](https://evil.example/d)",
      "<https://evil.example/e>",
      "see https://evil.example/f",
      'a <a href="https://evil.example/g">g</a> b',
      '<form action="https://evil.example/h"><input name="p"><button>Sign in</button></form>',
      'a <span style="position:fixed;inset:0">overlay</span> b',
      "<style>body { display: none }</style>",
      "- [ ] task",
    ].join("\n\n");
    const host = document.createElement("div");
    host.innerHTML = renderSafeMarkdown(hostile);

    expect(
      host.querySelector("img, a, form, input, button, style, [style], [href], [src], [action]"),
    ).toBeNull();
    expect(host.textContent).toContain("open (https://evil.example/d)");
    expect(host.textContent).toContain("see https://evil.example/f");
  });
});

describe("renderPersonMarkdown", () => {
  it("keeps a person's images and links, breaks single lines and strips script", () => {
    const host = document.createElement("div");
    host.innerHTML = renderPersonMarkdown(
      "![chart](https://example.com/c.png)\nsee [docs](https://example.com/d)\n\n<script>alert(1)</script>",
    );

    expect(host.querySelector("img")?.getAttribute("src")).toBe("https://example.com/c.png");
    expect(host.querySelector("a")?.getAttribute("href")).toBe("https://example.com/d");
    expect(host.querySelector("br")).not.toBeNull();
    expect(host.querySelector("script")).toBeNull();
  });
});
