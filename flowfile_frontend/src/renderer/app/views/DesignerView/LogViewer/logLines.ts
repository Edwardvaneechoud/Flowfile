import type { NodeResult } from "../../../types";
import { nodeTitle } from "../../../utils/runDiagnostics";
import { nodeTypeName } from "../../../utils/nodeTypeNames";

export type LogLevel = "DEBUG" | "INFO" | "WARNING" | "ERROR" | "CRITICAL";
export type RunEvent = "run_started" | "run_finished" | "run_failed" | "run_cancelled";
/** How a run ended, by the event of its last line. */
export const RUN_END = {
  run_finished: "finished",
  run_failed: "failed",
  run_cancelled: "cancelled",
} as const;

/** One line of `GET /logs/{flow_id}`: core's `FlowLogLine`, sent without its unset fields. */
export interface StreamedLine {
  message: string;
  /** The server's clock, "YYYY-MM-DD HH:MM:SS.mmm". */
  time?: string;
  level?: LogLevel;
  node_id?: number;
  node_type?: string;
  continuation?: boolean;
  event?: RunEvent;
}

/** One record of the log: its first line, and the further lines (a traceback, a plan) it holds. */
export interface LogEntry {
  /** Position in the whole log, stable while entries are appended. */
  index: number;
  message: string;
  detail: string[];
  level: LogLevel | undefined;
  /** Null for a record about the flow itself. */
  nodeId: number | null;
  nodeType: string;
  /** "14:03:05". */
  time: string;
  timestamp: string | undefined;
  event: RunEvent | undefined;
}

/** What the node filter picks: a node by its id, or the records about the flow itself. */
export type LogSource = number | "flow";
export type LogSeverity = "error" | "warning";

export interface SourceOption {
  source: LogSource;
  count: number;
  /** The worst thing it logged. */
  severity: LogSeverity | null;
}

/** Adds a streamed line: a continuation goes to the record above it. */
export function appendLine(entries: LogEntry[], line: StreamedLine) {
  const last = entries[entries.length - 1];
  if (line.continuation && last) {
    last.detail.push(line.message);
    return;
  }
  entries.push({
    index: entries.length,
    message: line.message,
    detail: [],
    level: line.level,
    nodeId: line.node_id ?? null,
    nodeType: line.node_type ?? "",
    time: line.time?.slice(11, 19) ?? "",
    timestamp: line.time,
    event: line.event,
  });
}

/** A run's last line repeats a failure logged above it, so it counts as none of its own. */
export const severityOf = (entry: LogEntry): LogSeverity | null => {
  if (entry.event) return null;
  if (entry.level === "ERROR" || entry.level === "CRITICAL") return "error";
  return entry.level === "WARNING" ? "warning" : null;
};

/** What a row shows its level as; empty for an ordinary one. */
export const badgeOf = (entry: LogEntry): string => {
  const severity = severityOf(entry);
  if (severity) return severity === "error" ? "Error" : "Warning";
  return entry.level === "DEBUG" ? "Debug" : "";
};

export const sourceOf = (entry: LogEntry): LogSource => entry.nodeId ?? "flow";

/** Who wrote in the log, the flow first and then nodes in the order they first did; a picked one always stays. */
export function sourceOptions(entries: LogEntry[], picked: ReadonlySet<LogSource>): SourceOption[] {
  const options = new Map<LogSource, SourceOption>();
  for (const entry of entries) {
    const source = sourceOf(entry);
    const option = options.get(source) ?? { source, count: 0, severity: null };
    const severity = severityOf(entry);
    option.count += 1;
    if (severity === "error" || option.severity === null) option.severity = severity;
    options.set(source, option);
  }
  for (const source of picked) {
    if (!options.has(source)) options.set(source, { source, count: 0, severity: null });
  }
  return [...options.values()].sort(
    (a, b) => Number(b.source === "flow") - Number(a.source === "flow"),
  );
}

export interface LogFilter {
  /** Empty: every source. */
  sources: ReadonlySet<LogSource>;
  /** Empty: every level. */
  severities: ReadonlySet<LogSeverity>;
  search: string;
}

export const bySource = (entry: LogEntry, sources: ReadonlySet<LogSource>) =>
  !sources.size || sources.has(sourceOf(entry));

/** `search` in lower case. */
export const detailMatches = (entry: LogEntry, search: string) =>
  !!search && entry.detail.some((line) => line.toLowerCase().includes(search));

export function matchesFilter(
  entry: LogEntry,
  filter: LogFilter,
  nameOf: (entry: LogEntry) => string = () => "",
) {
  if (!bySource(entry, filter.sources)) return false;
  const severity = severityOf(entry);
  if (filter.severities.size && (!severity || !filter.severities.has(severity))) return false;
  const search = filter.search.trim().toLowerCase();
  return (
    !search ||
    entry.message.toLowerCase().includes(search) ||
    nameOf(entry).toLowerCase().includes(search) ||
    badgeOf(entry).toLowerCase().includes(search) ||
    // A plain number is looked for in the messages alone: every row has a time.
    (search.includes(":") && entry.time.includes(search)) ||
    detailMatches(entry, search)
  );
}

function label(nodeId: number, rows: NodeResult[], canvasName: string, nodeType: string) {
  const row = rows.find((candidate) => candidate.node_id === nodeId);
  return (row && nodeTitle(row)) || canvasName || nodeTypeName(nodeType) || "Node " + nodeId;
}

/** "Filter data (#3)": from the run's report, else the canvas, else the type core sent; else "Node 3". */
export function nodeLinkLabel(
  nodeId: number,
  rows: NodeResult[] = [],
  canvasName = "",
  nodeType = "",
) {
  const name = label(nodeId, rows, canvasName, nodeType);
  return name === "Node " + nodeId ? name : name + " (#" + nodeId + ")";
}

/** "Filter data", or "Node 3": for sentences that name the node. */
export function nodeShortLabel(
  nodeId: number,
  rows: NodeResult[] = [],
  canvasName = "",
  nodeType = "",
) {
  return label(nodeId, rows, canvasName, nodeType);
}
