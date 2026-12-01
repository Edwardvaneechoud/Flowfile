// Pure helpers for the Delta Sharing panel: names, the profile file and the reader snippets.
import type {
  DeltaShare,
  DeltaShareAddFailure,
  DeltaShareEligibleTable,
  DeltaShareProfile,
} from "../../api/deltaSharing.api";
import { isLoopbackUrl } from "../../utils/loopback";
import { plural } from "../../utils/text";

export const SHARE_NAME_PATTERN = /^[A-Za-z0-9_][A-Za-z0-9_-]{0,127}$/;

export function shareNameError(name: string): string | null {
  const trimmed = name.trim();
  if (!trimmed) return "Give the share a name.";
  if (!SHARE_NAME_PATTERN.test(trimmed)) {
    return "Use letters, digits, _ and - only (it becomes part of the recipient's URLs).";
  }
  return null;
}

/** The API base core is reached at from this window, which the profile's endpoint is built on. */
export function apiBase(coreBaseUrl: string): string {
  return coreBaseUrl.replace(/\/+$/, "");
}

/** The `.share` file's text, as Delta Sharing clients read it. */
export function profileFileText(profile: DeltaShareProfile): string {
  return JSON.stringify(profile.profile, null, 2) + "\n";
}

export type ReaderKind = "pandas" | "spark" | "inline";

export const READER_KINDS: { key: ReaderKind; label: string }[] = [
  { key: "pandas", label: "pandas" },
  { key: "spark", label: "Spark" },
  { key: "inline", label: "Without a file" },
];

export const TOKEN_ENV_VAR = "FLOWFILE_SHARE_TOKEN";

/** Code that reads *table* with this profile: from the saved file, in Spark, or with the token from the environment. */
export function readerSnippets(
  profile: DeltaShareProfile,
  table: string | null,
): Record<ReaderKind, string> {
  const target = table ?? profile.table_urls[0] ?? "<share>.<schema>.<table>";
  const path = `/path/to/${profile.file_name}`;
  const pandas = [
    "# pip install delta-sharing",
    "import delta_sharing",
    "",
    "# The file you saved from Flowfile, by its full path.",
    `profile = ${JSON.stringify(path)}`,
    "",
    "print(delta_sharing.SharingClient(profile).list_all_tables())",
    `df = delta_sharing.load_as_pandas(f"{profile}#${target}")`,
    "# An earlier version:",
    `# df = delta_sharing.load_as_pandas(f"{profile}#${target}", version=0)`,
  ].join("\n");
  const spark = [
    "# Needs the io.delta:delta-sharing-spark package for your Spark version.",
    `profile = ${JSON.stringify(path)}`,
    "",
    `df = spark.read.format("deltaSharing").load(f"{profile}#${target}")`,
  ].join("\n");
  const fields = [
    `    "shareCredentialsVersion": ${profile.profile.shareCredentialsVersion},`,
    `    "endpoint": ${JSON.stringify(profile.profile.endpoint)},`,
    `    "bearerToken": os.environ[${JSON.stringify(TOKEN_ENV_VAR)}],`,
  ];
  if (profile.profile.expirationTime) {
    fields.push(`    "expirationTime": ${JSON.stringify(profile.profile.expirationTime)},`);
  }
  const inline = [
    "# For notebooks and CI: the key comes from an environment variable, never from the code.",
    "import json, os, tempfile",
    "import delta_sharing",
    "",
    "settings = {",
    ...fields,
    "}",
    'with tempfile.NamedTemporaryFile("w", suffix=".share", delete=False) as f:',
    "    json.dump(settings, f)",
    "profile = f.name",
    "",
    `df = delta_sharing.load_as_pandas(f"{profile}#${target}")`,
  ].join("\n");
  return { pandas, spark, inline };
}

/** Whether an endpoint is reachable only from this machine, which recipients elsewhere cannot use. */
export function isLoopbackEndpoint(endpoint: string): boolean {
  return isLoopbackUrl(endpoint);
}

/** Eligible tables not yet in the share, shareable ones first, each group by name. */
export function tablesToOffer(
  eligible: DeltaShareEligibleTable[],
  sharedTableIds: number[],
): DeltaShareEligibleTable[] {
  const taken = new Set(sharedTableIds);
  return eligible
    .filter((t) => !taken.has(t.table_id))
    .sort((a, b) => {
      if (!a.refusal !== !b.refusal) return a.refusal ? 1 : -1;
      return a.catalog_name.localeCompare(b.catalog_name);
    });
}

/** The share a table is added to by default: the caller's own first, since an admin also sees everyone's. A remote
 * share's owner is a user of that catalog, so only this install's shares are compared. */
export function defaultShareTarget(
  available: DeltaShare[],
  userId: number | null | undefined,
): number | null {
  const own =
    userId == null
      ? undefined
      : available.find((s) => keptIn(s.id) === "local" && s.owner_id === userId);
  return (own ?? available[0])?.id ?? null;
}

/** Why the share's entry for *tableId* is not served, or `null` when it is (or the share has no such entry). */
export function entryRefusal(share: DeltaShare, tableId: number): string | null {
  const entry = share.tables.find((t) => t.table_id === tableId);
  if (!entry || entry.served) return null;
  return entry.refusal ?? "The table is not served.";
}

/** One toast for the tables a multi-add could not add, each named with core's reason. */
export function addFailuresMessage(
  failures: DeltaShareAddFailure[],
  eligible: DeltaShareEligibleTable[],
): string {
  const names = new Map(eligible.map((t) => [t.table_id, t.catalog_name]));
  const lines = failures.map((f) => `${names.get(f.tableId) ?? `Table ${f.tableId}`}: ${f.reason}`);
  const head = `${plural(failures.length, "table")} ${failures.length === 1 ? "was" : "were"} not added.`;
  return [head, ...lines].join("\n");
}

export type KeptIn = "local" | "hub";

/** Days a key for a consumer kept on a remote catalog lasts unless the person clears it. */
export const REMOTE_KEY_DAYS = 90;

/** The catalog that keeps a share, table, consumer or key: a remote catalog's ids are negative here. */
export function keptIn(id: number): KeptIn {
  return id < 0 ? "hub" : "local";
}

/** Where this install's rows and the remote catalog's are kept, in the catalog tree's words; `remote` is null when the
 * tree lists no remote catalog, and then nothing is tagged. */
export function placesOf(tree: { source?: KeptIn; place?: string | null }[]): {
  local: string | null;
  remote: string | null;
} {
  const remote = tree.find((n) => n.source === "hub");
  if (!remote) return { local: null, remote: null };
  return {
    local: tree.find((n) => n.source !== "hub")?.place ?? "Here",
    remote: remote.place ?? "Remote",
  };
}

/** Where a new share or consumer can be kept, the default first: this install while its sharing is on. A consumer
 * (`alwaysLocal`) can be kept here whatever sharing is, so sharing only picks its default. */
export function keptInChoices(
  places: { local: string | null; remote: string | null },
  localOn: boolean,
  alwaysLocal = false,
): { value: KeptIn; label: string }[] {
  if (!places.remote) return [];
  const remote = { value: "hub" as const, label: places.remote };
  const local = { value: "local" as const, label: places.local ?? "Here" };
  if (localOn) return [local, remote];
  return alwaysLocal ? [remote, local] : [remote];
}

/** The pick after the choices change: the new default when the default moved or the pick is no longer offered. */
export function keptPick(
  options: { value: KeptIn }[],
  before: { value: KeptIn }[] | undefined,
  pick: KeptIn,
): KeptIn {
  const defaultMoved = options[0]?.value !== before?.[0]?.value;
  if (defaultMoved || !options.some((o) => o.value === pick)) return options[0]?.value ?? "local";
  return pick;
}

/** When a new key for a remote consumer expires by default, `REMOTE_KEY_DAYS` from *now*. */
export function remoteKeyExpiry(now: Date): string {
  return new Date(now.getTime() + REMOTE_KEY_DAYS * 24 * 3600 * 1000).toISOString();
}
