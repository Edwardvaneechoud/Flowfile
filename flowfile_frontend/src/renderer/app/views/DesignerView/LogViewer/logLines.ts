import type { NodeResult } from "../../../types";
import { nodeTitle } from "../../../utils/runDiagnostics";

export type LogLevel = "DEBUG" | "INFO" | "WARNING" | "ERROR" | "CRITICAL";

export interface LogLine {
  /** Position in the whole log, stable while lines are appended. */
  index: number;
  text: string;
  /** The node this line belongs to; continuation lines inherit it from the line above. */
  nodeId: number | null;
  level: LogLevel | undefined;
  /** No logger prefix of its own: a traceback or a multi-line message's next line. */
  continuation: boolean;
  /** "14:03:05" from the logger prefix. */
  time?: string;
  /** The full logger timestamp, for a tooltip. */
  timestamp?: string;
  /** The text after the prefix and the node marker. */
  message: string;
  /** The line core writes when a full run starts. */
  runStart: boolean;
}

const prefix =
  /^((\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d),\d{3}) - (DEBUG|INFO|WARNING|ERROR|CRITICAL) - (?:Node I[Dd]: (-?\d+) - )?/;
const RUN_START = /^Starting to run flowfile flow/;

/** One line on its own; it knows nothing of the lines above it. */
export function logLine(text: string, index = 0): LogLine {
  const match = text.match(prefix);
  if (!match) {
    return {
      index,
      text,
      nodeId: null,
      level: undefined,
      continuation: true,
      message: text,
      runStart: false,
    };
  }
  const id = Number(match[5]);
  const nodeId = match[5] !== undefined && Number.isSafeInteger(id) && id >= 0 ? id : null;
  const message = text.slice(match[0].length);
  return {
    index,
    text,
    nodeId,
    level: match[4] as LogLevel,
    continuation: false,
    time: match[3],
    timestamp: match[1],
    message,
    runStart: nodeId === null && RUN_START.test(message),
  };
}

/** Parses the log; lines without a prefix keep the node and level of the line they continue. */
export function parseLog(lines: string[]): LogLine[] {
  const parsed: LogLine[] = [];
  let owner: LogLine | null = null;
  lines.forEach((text, index) => {
    const line = logLine(text, index);
    if (!line.continuation) owner = line;
    else if (owner) {
      line.nodeId = owner.nodeId;
      line.level = owner.level;
    }
    parsed.push(line);
  });
  return parsed;
}

export const isErrorLevel = (level: LogLevel | undefined) =>
  level === "ERROR" || level === "CRITICAL";

/** "Filter data (#3)"; a node with no report row takes its canvas name, else "Node 3". */
export function nodeLinkLabel(nodeId: number, rows: NodeResult[] = [], canvasName = "") {
  const row = rows.find((candidate) => candidate.node_id === nodeId);
  const label = row ? nodeTitle(row) : canvasName;
  if (!label || label === "Node " + nodeId) return "Node " + nodeId;
  return label + " (#" + nodeId + ")";
}

/** "Filter data", or "Node 3": for sentences that name the node. */
export function nodeShortLabel(nodeId: number, rows: NodeResult[] = [], canvasName = "") {
  const row = rows.find((candidate) => candidate.node_id === nodeId);
  return (row && nodeTitle(row)) || canvasName || "Node " + nodeId;
}
