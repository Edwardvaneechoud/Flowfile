import { describe, expect, it } from "vitest";
import type { NodeResult } from "../../../types";
import {
  appendLine,
  matchesFilter,
  nodeLinkLabel,
  nodeShortLabel,
  severityOf,
  sourceOptions,
  type LogEntry,
  type LogFilter,
  type StreamedLine,
} from "./logLines";

const LINES: StreamedLine[] = [
  { message: "Run started: 2 nodes", level: "INFO", event: "run_started" },
  { message: "Reading the file", level: "INFO", node_id: 1, node_type: "read" },
  { message: "Failed: boom", level: "ERROR", node_id: 3, time: "2026-12-21 14:03:06.010" },
  { message: "Traceback:", continuation: true },
  { message: "  File x", continuation: true },
  { message: "Late", level: "WARNING", node_id: 3 },
];

const read = (lines = LINES) => {
  const entries: LogEntry[] = [];
  lines.forEach((line) => appendLine(entries, line));
  return entries;
};
const filter = (over: Partial<LogFilter> = {}): LogFilter => ({
  sources: new Set(),
  severities: new Set(),
  search: "",
  ...over,
});
const found = (over: Partial<LogFilter>, nameOf?: (entry: LogEntry) => string) =>
  read()
    .filter((entry) => matchesFilter(entry, filter(over), nameOf))
    .map((entry) => entry.index);

describe("appendLine", () => {
  it("keeps a record's further lines with it, indentation and all", () => {
    const entries = read();
    expect(entries.map((entry) => entry.message)).toEqual([
      "Run started: 2 nodes",
      "Reading the file",
      "Failed: boom",
      "Late",
    ]);
    expect(entries[2]).toMatchObject({
      index: 2,
      nodeId: 3,
      time: "14:03:06",
      timestamp: "2026-12-21 14:03:06.010",
      detail: ["Traceback:", "  File x"],
    });
    expect(entries[0]).toMatchObject({ nodeId: null, time: "", event: "run_started" });
  });

  it("a further line with nothing above it stands on its own", () => {
    expect(read([{ message: "half a record", continuation: true }])).toMatchObject([
      { message: "half a record", nodeId: null, detail: [] },
    ]);
  });
});

describe("the filter", () => {
  it("takes nodes, the flow, levels and text, which all have to hold", () => {
    expect(found({})).toEqual([0, 1, 2, 3]);
    expect(found({ sources: new Set([3]) })).toEqual([2, 3]);
    expect(found({ sources: new Set([1, "flow"]) })).toEqual([0, 1]);
    expect(found({ severities: new Set(["error"]) })).toEqual([2]);
    expect(found({ severities: new Set(["error", "warning"]), sources: new Set([1]) })).toEqual([]);
    expect(found({ sources: new Set([3]), search: " LATE " })).toEqual([3]);
  });

  it("searches a record's further lines and its node's name", () => {
    expect(found({ search: "file x" })).toEqual([2]);
    expect(found({ search: "formula" }, (e) => (e.nodeId === 3 ? "Formula (#3)" : ""))).toEqual([
      2, 3,
    ]);
  });

  it("searches the level and the time a row shows", () => {
    expect(found({ search: "error" })).toEqual([2]);
    expect(found({ search: "warning" })).toEqual([3]);
    expect(found({ search: "14:03" })).toEqual([2]);
    expect(found({ search: "14" })).toEqual([]);
  });
});

describe("sourceOptions", () => {
  it("lists who wrote, the flow first, with the worst level and a picked node that wrote nothing", () => {
    const entries = read([...LINES.slice(1), LINES[0]]);
    expect(sourceOptions(entries, new Set([9]))).toEqual([
      { source: "flow", count: 1, severity: null },
      { source: 1, count: 1, severity: null },
      { source: 3, count: 2, severity: "error" },
      { source: 9, count: 0, severity: null },
    ]);
  });
});

describe("severityOf", () => {
  it("is error for ERROR and CRITICAL, warning for WARNING", () => {
    const severity = (level: StreamedLine["level"]) =>
      severityOf(read([{ message: "", level }])[0]);
    expect([severity("ERROR"), severity("CRITICAL"), severity("WARNING")]).toEqual([
      "error",
      "error",
      "warning",
    ]);
    expect([severity("INFO"), severity("DEBUG"), severity(undefined)]).toEqual([null, null, null]);
  });
});

describe("node labels", () => {
  const rows = [{ node_id: 3, node_name: "formula" }] as NodeResult[];

  it("come from the report, else the canvas, else the type core sent, else the number", () => {
    expect(nodeLinkLabel(3, rows)).toBe("Formula (#3)");
    expect(nodeLinkLabel(9, rows, "Write data", "output")).toBe("Write data (#9)");
    expect(nodeLinkLabel(9, rows, "", "group_by")).toBe("Group by (#9)");
    expect(nodeLinkLabel(9, rows)).toBe("Node 9");
    expect(nodeShortLabel(3, rows)).toBe("Formula");
    expect(nodeShortLabel(9)).toBe("Node 9");
  });
});
