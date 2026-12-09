// Where a save dialog starts, and how a schema's place is named.
import { describe, expect, it } from "vitest";
import { ns } from "../../__fixtures__/catalogTree";
import {
  CANNOT_WRITE,
  byNamespace,
  isRefused,
  lastSchema,
  placePath,
  preferredSchema,
  refusalOf,
  rememberSchema,
  schemaRefusal,
  startSchema,
} from "./savePlaces";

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

  it("starts on General's default without places, and on the first schema not refused when it is refused", () => {
    expect(startSchema({ own: null, places: byNamespace([]), tree, touched: false })).toBe(11);
    const refused = byNamespace([{ namespace_id: 11, refusal: "Not in General." }]);
    expect(startSchema({ own: null, places: refused, tree, touched: false })).toBe(21);
  });

  it("starts on a refused schema when every schema is refused, so its refusal shows", () => {
    const general = [tree[0]];
    const refused = byNamespace([{ namespace_id: 11, refusal: "Not in General." }]);
    expect(startSchema({ own: null, places: refused, tree: general, touched: false })).toBe(11);
    const all = byNamespace([11, 21, 22].map((id) => ({ namespace_id: id, refusal: "No." })));
    expect(startSchema({ own: null, places: all, tree, touched: false })).toBe(11);
    const noGeneral = [tree[1]];
    expect(startSchema({ own: null, places: all, tree: noGeneral, touched: false })).toBe(21);
  });

  it("starts on nothing only when no schema is usable", () => {
    expect(
      startSchema({
        own: null,
        places: byNamespace([]),
        tree,
        touched: false,
        usable: () => false,
      }),
    ).toBeNull();
  });

  it("starts on the last schema used before the preferred one, after the flow's own", () => {
    expect(startSchema({ own: null, places, tree, touched: false, last: 21 })).toBe(21);
    expect(startSchema({ own: 11, places, tree, touched: false, last: 21 })).toBe(11);
  });

  it("skips a last schema that is refused, not in the tree or not usable", () => {
    const refused = byNamespace([
      { namespace_id: 22, preferred: true },
      { namespace_id: 21, refusal: "No." },
    ]);
    expect(startSchema({ own: null, places: refused, tree, touched: false, last: 21 })).toBe(22);
    expect(startSchema({ own: null, places, tree, touched: false, last: 99 })).toBe(22);
    expect(
      startSchema({
        own: null,
        places,
        tree,
        touched: false,
        last: 21,
        usable: (n) => n.id !== 21,
      }),
    ).toBe(22);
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

describe("refusalOf", () => {
  it("refuses a schema the person may not write, in the words a greyed save row uses", () => {
    expect(refusalOf({ can_write: false }, null)).toBe(CANNOT_WRITE);
    expect(CANNOT_WRITE).toBe("You cannot save in this schema. Pick another one.");
  });

  it("lets the place's own refusal win", () => {
    expect(refusalOf({ can_write: false }, { namespace_id: 1, refusal: "Not on the hub." })).toBe(
      "Not on the hub.",
    );
    expect(refusalOf({ can_write: true }, { namespace_id: 1, refusal: "Not on the hub." })).toBe(
      "Not on the hub.",
    );
  });

  it("never refuses a schema without can_write, as a desktop's own are, nor one the person may write", () => {
    expect(refusalOf({}, null)).toBeNull();
    expect(refusalOf({ can_write: undefined }, { namespace_id: 1, note: "A note." })).toBeNull();
    expect(refusalOf({ can_write: true }, null)).toBeNull();
    expect(refusalOf(null, undefined)).toBeNull();
  });

  it("answers a schema of the tree by id", () => {
    const closed = [
      ns({
        id: 1,
        name: "General",
        children: [
          ns({ id: 11, name: "default", level: 1, parent_id: 1 }),
          ns({ id: 12, name: "flows", level: 1, parent_id: 1, can_write: false }),
        ],
      }),
    ];
    expect(schemaRefusal(closed, new Map(), 12)).toBe(CANNOT_WRITE);
    expect(schemaRefusal(closed, new Map(), 11)).toBeNull();
    expect(schemaRefusal(closed, new Map(), 99)).toBeNull();
    expect(schemaRefusal(closed, new Map(), null)).toBeNull();
  });
});

describe("startSchema and a schema the person may not write", () => {
  const closed = [
    ns({
      id: 1,
      name: "General",
      children: [ns({ id: 11, name: "default", level: 1, parent_id: 1, can_write: false })],
    }),
    ns({
      id: 2,
      name: "finance7",
      children: [
        ns({ id: 21, name: "flows", level: 1, parent_id: 2, can_write: false }),
        ns({ id: 22, name: "open", level: 1, parent_id: 2 }),
      ],
    }),
  ];

  it("never starts on it, even when it is the last one used or marked preferred", () => {
    const preferred = byNamespace([{ namespace_id: 21, preferred: true, label: "Project home" }]);
    expect(startSchema({ own: null, places: preferred, tree: closed, touched: false })).toBe(22);
    expect(
      startSchema({ own: null, places: new Map(), tree: closed, touched: false, last: 21 }),
    ).toBe(22);
  });

  it("starts on the flow's own schema all the same, so the flow can be saved in place", () => {
    expect(startSchema({ own: 21, places: new Map(), tree: closed, touched: false })).toBe(21);
  });
});

describe("rememberSchema", () => {
  it("keeps the last schema for the session until another is remembered", () => {
    rememberSchema(22);
    expect(lastSchema()).toBe(22);
    rememberSchema(null);
    expect(lastSchema()).toBeNull();
  });
});
