import { describe, expect, it } from "vitest";
import type { NodeResult } from "../../../types";
import { isErrorLevel, logLine, nodeLinkLabel, nodeShortLabel, parseLog } from "./logLines";

const row = (node_id: number, extra: Partial<NodeResult> = {}): NodeResult => ({
  node_id,
  start_timestamp: 0,
  end_timestamp: 0,
  error: "",
  run_time_ms: 0,
  is_running: false,
  ...extra,
});

const LOG = [
  "2026-12-21 14:03:05,120 - INFO - Starting to run flowfile flow...",
  "2026-12-21 14:03:05,130 - INFO - execution order:",
  "  Stage 0: [1]",
  "2026-12-21 14:03:05,200 - INFO - Node ID: 1 - Reading the file",
  "2026-12-21 14:03:06,010 - ERROR - Node ID: 3 - Formula failed",
  "Traceback (most recent call last):",
  '  File "x.py", line 1, in <module>',
  "ColumnNotFoundError: price",
  "2026-12-21 14:03:06,500 - WARNING - Node ID: 4 - Not run",
  "2026-12-21 14:03:07,000 - INFO - Flow completed!",
];

describe("logLine", () => {
  it("reads the logger prefix: time, level, node and message", () => {
    const line = logLine("2026-12-21 14:03:06,010 - ERROR - Node ID: 3 - Formula failed", 7);
    expect(line).toMatchObject({
      index: 7,
      nodeId: 3,
      level: "ERROR",
      continuation: false,
      time: "14:03:06",
      timestamp: "2026-12-21 14:03:06,010",
      message: "Formula failed",
      runStart: false,
    });
  });

  it("a flow-level line has no node; a line without a prefix is a continuation", () => {
    expect(logLine("2026-12-21 14:03:07,000 - INFO - Flow completed!")).toMatchObject({
      nodeId: null,
      level: "INFO",
      message: "Flow completed!",
      continuation: false,
    });
    expect(logLine("ColumnNotFoundError: price")).toMatchObject({
      nodeId: null,
      level: undefined,
      continuation: true,
      message: "ColumnNotFoundError: price",
    });
  });

  it("recognises the run's start line", () => {
    expect(logLine(LOG[0]).runStart).toBe(true);
    expect(
      logLine("2026-12-21 14:03:05,200 - INFO - Node ID: 1 - Starting to run flowfile flow")
        .runStart,
    ).toBe(false);
  });
});

describe("parseLog", () => {
  it("carries node and level forward onto traceback lines", () => {
    const lines = parseLog(LOG);
    const traceback = lines.slice(5, 8);
    expect(traceback.map((line) => [line.nodeId, line.level, line.continuation])).toEqual([
      [3, "ERROR", true],
      [3, "ERROR", true],
      [3, "ERROR", true],
    ]);
    expect(lines.map((line) => line.index)).toEqual(LOG.map((_, index) => index));
  });

  it("a filter on the node keeps its traceback", () => {
    const ofNode = parseLog(LOG).filter((line) => line.nodeId === 3);
    expect(ofNode.map((line) => line.text)).toEqual(LOG.slice(4, 8));
    expect(ofNode.every((line) => isErrorLevel(line.level))).toBe(true);
  });

  it("a flow-level message's next lines stay flow-level, and a new prefix ends the carry", () => {
    const lines = parseLog(LOG);
    expect(lines[2]).toMatchObject({ nodeId: null, level: "INFO", continuation: true });
    expect(lines[8]).toMatchObject({ nodeId: 4, level: "WARNING", continuation: false });
    expect(lines[9]).toMatchObject({ nodeId: null, level: "INFO" });
  });

  it("lines before any prefix have no node or level", () => {
    expect(parseLog(["stray", LOG[3]])[0]).toMatchObject({ nodeId: null, level: undefined });
  });
});

describe("node labels", () => {
  const rows = [
    row(3, { node_name: "formula" }),
    row(5, { node_name: "filter", description: "Keep EU" }),
  ];

  it("names the node's type with its id, else falls back to Node <id>", () => {
    expect(nodeLinkLabel(3, rows)).toBe("Formula (#3)");
    expect(nodeLinkLabel(5, rows)).toBe("Filter (#5)");
    expect(nodeLinkLabel(9, rows)).toBe("Node 9");
    expect(nodeLinkLabel(9)).toBe("Node 9");
  });

  it("the short label has no id", () => {
    expect(nodeShortLabel(5, rows)).toBe("Filter");
    expect(nodeShortLabel(9, rows)).toBe("Node 9");
  });
});
