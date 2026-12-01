import { describe, expect, it } from "vitest";
import type { DeltaShare } from "../../api/deltaSharing.api";
import {
  addFailuresMessage,
  apiBase,
  defaultShareTarget,
  entryRefusal,
  isLoopbackEndpoint,
  keptIn,
  keptInChoices,
  placesOf,
  readerSnippets,
  profileFileText,
  remoteKeyExpiry,
  shareNameError,
  tablesToOffer,
} from "./deltaSharing";

const profile = {
  profile: {
    shareCredentialsVersion: 1,
    endpoint: "https://data.example.com/api/delta-sharing",
    bearerToken: "ffk_abc",
  },
  file_name: "retail.share",
  key_prefix: "ffk_abc",
  table_urls: ["retail.sales.orders"],
};

const eligibleTable = (table_id: number, catalog_name: string, refusal: string | null = null) => {
  const [schema, table] = catalog_name.split(".").slice(-2);
  return {
    table_id,
    catalog_name,
    default_schema_name: schema,
    default_table_name: table,
    refusal,
  };
};

describe("deltaSharing helpers", () => {
  it("checks share names the way core does", () => {
    expect(shareNameError("retail")).toBeNull();
    expect(shareNameError("retail-2024_q1")).toBeNull();
    expect(shareNameError("  ")).toMatch(/name/);
    expect(shareNameError("bad name")).toMatch(/letters/);
    expect(shareNameError("-leading")).toMatch(/letters/);
  });

  it("writes the profile file clients read", () => {
    const parsed = JSON.parse(profileFileText(profile));
    expect(parsed).toEqual(profile.profile);
  });

  it("reads the picked table from the saved file, in Spark, or with the token from the environment", () => {
    const code = readerSnippets(profile, null);
    expect(code.pandas).toContain('profile = "/path/to/retail.share"');
    expect(code.pandas).toContain('load_as_pandas(f"{profile}#retail.sales.orders")');
    expect(code.spark).toContain('load(f"{profile}#retail.sales.orders")');
    expect(code.inline).toContain('"bearerToken": os.environ["FLOWFILE_SHARE_TOKEN"]');
    expect(code.inline).not.toContain("ffk_abc");
    expect(code.inline).toContain('"endpoint": "https://data.example.com/api/delta-sharing"');
    expect(readerSnippets(profile, "retail.sales.returns").pandas).toContain(
      "#retail.sales.returns",
    );
    expect(readerSnippets({ ...profile, table_urls: [] }, null).pandas).toContain(
      "<share>.<schema>.<table>",
    );
  });

  it("strips the trailing slash of the API base", () => {
    expect(apiBase("http://127.0.0.1:63578/")).toBe("http://127.0.0.1:63578");
    expect(apiBase("https://host/api/")).toBe("https://host/api");
  });

  it("tells a loopback endpoint", () => {
    expect(isLoopbackEndpoint("http://127.0.0.1:63578/delta-sharing")).toBe(true);
    expect(isLoopbackEndpoint("http://localhost:8080/api/delta-sharing")).toBe(true);
    expect(isLoopbackEndpoint("https://data.example.com/delta-sharing")).toBe(false);
    expect(isLoopbackEndpoint("not a url")).toBe(false);
  });

  it("offers tables not yet shared, shareable ones first", () => {
    const eligible = [
      eligibleTable(1, "b.t"),
      eligibleTable(2, "a.t", "no"),
      eligibleTable(3, "c.t"),
    ];
    expect(tablesToOffer(eligible, [3]).map((t) => t.table_id)).toEqual([1, 2]);
  });

  it("picks the caller's own share first, else the first one, else none", () => {
    const share = (id: number, owner_id: number) =>
      ({ id, owner_id, tables: [] }) as unknown as DeltaShare;
    const available = [share(1, 9), share(2, 4)];
    expect(defaultShareTarget(available, 4)).toBe(2);
    expect(defaultShareTarget(available, 5)).toBe(1);
    expect(defaultShareTarget(available, undefined)).toBe(1);
    expect(defaultShareTarget([], 4)).toBeNull();
    expect(defaultShareTarget([share(-11, 4), share(2, 4)], 4)).toBe(2);
  });

  it("tags rows with the tree's places only when a remote catalog is listed", () => {
    const tree = [
      { source: "local" as const, place: "On this server" },
      { source: "hub" as const, place: "Acme" },
    ];
    expect(placesOf(tree)).toEqual({ local: "On this server", remote: "Acme" });
    expect(placesOf([{ source: "local", place: null }])).toEqual({ local: null, remote: null });
    expect([keptIn(-11), keptIn(3)]).toEqual(["hub", "local"]);
  });

  it("keeps a new row on this install while its sharing is on, else on the remote catalog", () => {
    const places = { local: "On this server", remote: "Acme" };
    expect(keptInChoices(places, true).map((c) => c.value)).toEqual(["local", "hub"]);
    expect(keptInChoices(places, false)).toEqual([{ value: "hub", label: "Acme" }]);
    expect(keptInChoices({ local: null, remote: null }, true)).toEqual([]);
    expect(keptInChoices(places, false, true).map((c) => c.value)).toEqual(["hub", "local"]);
    expect(remoteKeyExpiry(new Date("2026-12-01T00:00:00Z"))).toBe("2027-03-01T00:00:00.000Z");
  });

  it("says why the added table is not served, and nothing when it is", () => {
    const entry = (table_id: number, served: boolean, refusal: string | null = null) => ({
      id: table_id,
      table_id,
      catalog_name: "c.s.t",
      schema_name: "s",
      table_name: "t",
      share_history: true,
      served,
      refusal,
    });
    const share = {
      tables: [entry(1, true), entry(2, false, "The share's owner no longer manages this table.")],
    } as unknown as DeltaShare;
    expect(entryRefusal(share, 1)).toBeNull();
    expect(entryRefusal(share, 2)).toBe("The share's owner no longer manages this table.");
    expect(entryRefusal(share, 3)).toBeNull();
  });

  it("names each table a multi-add could not add", () => {
    const eligible = [eligibleTable(7, "Demo.market.fx")];
    expect(
      addFailuresMessage([{ tableId: 7, reason: "It uses deletion vectors." }], eligible),
    ).toBe("1 table was not added.\nDemo.market.fx: It uses deletion vectors.");
    expect(
      addFailuresMessage(
        [
          { tableId: 7, reason: "a" },
          { tableId: 9, reason: "b" },
        ],
        eligible,
      ),
    ).toBe("2 tables were not added.\nDemo.market.fx: a\nTable 9: b");
  });
});
