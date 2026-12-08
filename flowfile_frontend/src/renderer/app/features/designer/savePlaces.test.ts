// Where a save dialog starts, and how a schema's place is named.
import { describe, expect, it } from "vitest";
import { ns } from "../../__fixtures__/catalogTree";
import { byNamespace, isRefused, placePath, preferredSchema, startSchema } from "./savePlaces";

const tree = [
  ns({
    id: 1,
    name: "General",
    children: [ns({ id: 11, name: "default", level: 1, parent_id: 1 })],
  }),
  ns({
    id: 2,
    name: "ledger",
    children: [
      ns({ id: 21, name: "scratch", level: 1, parent_id: 2 }),
      ns({ id: 22, name: "ledger_flows", level: 1, parent_id: 2 }),
    ],
  }),
];

describe("byNamespace and placePath", () => {
  it("keys places by schema and writes a schema as catalog.schema", () => {
    const places = byNamespace([{ namespace_id: 22, label: "Project home" }]);
    expect(places.get(22)?.label).toBe("Project home");
    expect(placePath(tree, 22)).toBe("ledger.ledger_flows");
    expect(placePath(tree, 99)).toBeNull();
    expect(placePath(tree, null)).toBeNull();
  });

  it("tells a refused schema", () => {
    const places = byNamespace([
      { namespace_id: 21, refusal: "No." },
      { namespace_id: 22, note: "Yes." },
    ]);
    expect(isRefused(places, 21)).toBe(true);
    expect(isRefused(places, 22)).toBe(false);
    expect(isRefused(places, null)).toBe(false);
  });
});

describe("preferredSchema", () => {
  it("is the first preferred schema in tree order that is not refused", () => {
    const places = byNamespace([
      { namespace_id: 21, preferred: true, refusal: "No." },
      { namespace_id: 22, preferred: true },
    ]);
    expect(preferredSchema(tree, places)).toBe(22);
    expect(preferredSchema(tree, byNamespace([]))).toBeNull();
  });
});

describe("startSchema", () => {
  const places = byNamespace([{ namespace_id: 22, preferred: true }]);

  it("starts on the flow's own schema before the preferred one", () => {
    expect(startSchema({ own: 21, places, tree, touched: false })).toBe(21);
  });

  it("starts on the preferred schema before General's default", () => {
    expect(startSchema({ own: null, places, tree, touched: false })).toBe(22);
    expect(startSchema({ own: 99, places, tree, touched: false })).toBe(22);
  });

  it("starts on General's default without places, and on nothing when it is refused", () => {
    expect(startSchema({ own: null, places: byNamespace([]), tree, touched: false })).toBe(11);
    const refused = byNamespace([{ namespace_id: 11, refusal: "Not in General." }]);
    expect(startSchema({ own: null, places: refused, tree, touched: false })).toBeNull();
  });

  it("starts nowhere once the person picked a schema", () => {
    expect(startSchema({ own: 21, places, tree, touched: true })).toBeNull();
  });

  it("skips what the caller cannot use", () => {
    expect(
      startSchema({ own: null, places, tree, touched: false, usable: (n) => n.id !== 22 }),
    ).toBe(11);
  });
});
