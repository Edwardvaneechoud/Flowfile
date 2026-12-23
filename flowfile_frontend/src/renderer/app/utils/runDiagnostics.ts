import type { NodeResult, RunInformation } from "../types";
import { formatDuration } from "./formatDuration";
import { nodeTypeName } from "./nodeTypeNames";

export type RunTone =
  | "none"
  | "starting"
  | "running"
  | "success"
  | "failed"
  | "cancelled"
  | "unknown";

export type NodeTone = "success" | "failed" | "running" | "cancelled" | "skipped" | "none";

export interface RunSummary {
  tone: RunTone;
  icon: string;
  short: string;
  inline: string;
  headline: string;
  detail: string;
  durationMs: number | null;
  finishedAt: Date | null;
  notRun: number;
  firstFailure: NodeResult | null;
}

export interface RunSummaryOptions {
  now?: number;
  clientStart?: number;
  starting?: boolean;
  statusLost?: boolean;
}

export const RUN_TONE_ICON: Record<RunTone, string> = {
  none: "article",
  starting: "autorenew",
  running: "autorenew",
  success: "check_circle",
  failed: "error",
  cancelled: "block",
  unknown: "help_outline",
};

export const NODE_TONE_ICON: Record<NodeTone, string> = {
  success: "check_circle",
  failed: "error",
  running: "autorenew",
  cancelled: "block",
  skipped: "remove_circle_outline",
  none: "radio_button_unchecked",
};

const COMPUTE_TITLES: Record<string, string> = {
  Refusal: "This flow cannot run on its compute backend",
  ComputeUnavailable: "The compute backend could not be reached",
  VersionMismatch: "The compute backend does not match this server",
};

const plural = (count: number, word: string) => count + " " + word + (count === 1 ? "" : "s");

export function nodeTone(row: NodeResult): NodeTone {
  if (row.skipped) return "skipped";
  if (row.cancelled) return "cancelled";
  if (row.is_running) return "running";
  if (row.success == null) return "none";
  return row.success ? "success" : "failed";
}

const NODE_STATUS: Record<NodeTone, string> = {
  success: "Succeeded",
  failed: "Failed",
  running: "Running",
  cancelled: "Cancelled",
  skipped: "Skipped (gate closed)",
  none: "Not run",
};

export function nodeStatus(row: NodeResult) {
  return NODE_STATUS[nodeTone(row)];
}

const baseLabel = (row: NodeResult) =>
  row.description?.trim() || nodeTypeName(row.node_name) || "Node " + row.node_id;

/** A node's description, else its type; " (#id)" only when another row reads the same. */
export function nodeLabel(row: NodeResult, rows?: NodeResult[]) {
  const label = baseLabel(row);
  const clash = rows?.some((other) => other.node_id !== row.node_id && baseLabel(other) === label);
  return clash ? label + " (#" + row.node_id + ")" : label;
}

const typeLabel = (row: NodeResult) => nodeTypeName(row.node_name) || "Node " + row.node_id;

/** A node's type ("Filter data") for sentences that name it; " (#id)" only when two rows share it. */
export function nodeTitle(row: NodeResult, rows?: NodeResult[]) {
  const label = typeLabel(row);
  const clash = rows?.some((other) => other.node_id !== row.node_id && typeLabel(other) === label);
  return clash ? label + " (#" + row.node_id + ")" : label;
}

/** "12 ms", "4.2 s", "1 min 5 s". */
export function formatElapsed(ms: number) {
  return formatDuration(Math.max(0, ms) / 1000, true);
}

/** A clock time of day: "14:03", or "14:03:05" with seconds. */
export function formatClock(date: Date, seconds = false) {
  return date.toLocaleTimeString([], {
    hour: "2-digit",
    minute: "2-digit",
    ...(seconds ? { second: "2-digit" } : {}),
  });
}

/** A node's duration; a running node's counts up from its start. */
export function elapsed(row: NodeResult, now: number = Date.now()) {
  if (row.is_running) {
    if (!(row.start_timestamp > 0)) return "";
    const ms = now - row.start_timestamp * 1000;
    return ms >= 0 ? formatElapsed(ms) : "";
  }
  const ms = row.run_time_ms;
  return ms > 0 ? formatElapsed(ms) : "";
}

function nodeSpan(rows: NodeResult[], now?: number) {
  const starts = rows.map((row) => row.start_timestamp).filter((t) => t > 0);
  if (!starts.length) return null;
  const start = Math.min(...starts) * 1000;
  if (now != null) return now >= start ? now - start : null;
  const ends = rows.map((row) => row.end_timestamp).filter((t) => t > 0);
  if (!ends.length) return null;
  const span = Math.max(...ends) * 1000 - start;
  return span >= 0 ? span : null;
}

/**
 * How long the run took, or has been running. start_time and end_time are naive server-clock
 * values, so only their difference is used.
 */
export function runDuration(
  report: RunInformation,
  now: number = Date.now(),
  clientStart?: number,
): number | null {
  if (report.is_running) {
    if (clientStart != null) return Math.max(0, now - clientStart);
    return nodeSpan(report.node_step_result, now);
  }
  if (report.start_time && report.end_time) {
    const ms = Date.parse(report.end_time) - Date.parse(report.start_time);
    if (Number.isFinite(ms) && ms >= 0) return ms;
  }
  return nodeSpan(report.node_step_result);
}

function finishedAt(report: RunInformation): Date | null {
  const ends = report.node_step_result.map((row) => row.end_timestamp).filter((t) => t > 0);
  return ends.length ? new Date(Math.max(...ends) * 1000) : null;
}

const failedRows = (rows: NodeResult[]) =>
  rows.filter((row) => row.success === false && !row.skipped && !row.cancelled);

function counts(report: RunInformation) {
  const rows = report.node_step_result;
  const succeeded = rows.filter((r) => r.success === true && !r.skipped).length;
  const failed = failedRows(rows).length;
  const skipped = rows.filter((r) => r.skipped).length;
  const running = report.is_running ? rows.filter((r) => r.is_running && !r.cancelled).length : 0;
  const notRun = Math.max(report.number_of_nodes - succeeded - failed - skipped - running, 0);
  return { succeeded, failed, skipped, notRun };
}

const empty = (tone: RunTone, fields: Partial<RunSummary>): RunSummary => ({
  tone,
  icon: RUN_TONE_ICON[tone],
  short: "",
  inline: "",
  headline: "",
  detail: "",
  durationMs: null,
  finishedAt: null,
  notRun: 0,
  firstFailure: null,
  ...fields,
});

/** One sentence per run for the header chip, the dock header and the Results headline. */
export function runSummary(
  report: RunInformation | null | undefined,
  opts: RunSummaryOptions = {},
): RunSummary {
  const now = opts.now ?? Date.now();
  if (opts.statusLost) {
    return empty("unknown", {
      short: "Status unknown",
      inline: "Lost contact with the run",
      headline: "We lost contact with this run",
      detail: "It may still be running.",
    });
  }
  if (opts.starting && !report?.is_running) {
    const ms = opts.clientStart != null ? Math.max(0, now - opts.clientStart) : null;
    return empty("starting", {
      short: "Starting…",
      inline: "Starting…",
      headline: "Starting your flow…",
      durationMs: ms,
    });
  }
  if (!report || report.run_type === "init") {
    return empty("none", {
      headline: "Your flow hasn't run yet",
      detail:
        "Press Run to process your data. Each node shows up here as it finishes, with how long it took.",
    });
  }

  const rows = report.node_step_result;
  const durationMs = runDuration(report, now, opts.clientStart);
  const took = durationMs != null ? formatElapsed(durationMs) : "";
  const withTook = (text: string) => (took ? text + " · " + took : text);
  const { succeeded, failed, skipped, notRun } = counts(report);
  const total = report.number_of_nodes;

  if (report.is_running) {
    return empty("running", {
      short: withTook("Running"),
      inline: withTook("Running · " + report.nodes_completed + " of " + plural(total, "node")),
      headline: "Running… " + report.nodes_completed + " of " + plural(total, "node") + " done",
      detail: took,
      durationMs,
      notRun,
    });
  }

  const end = finishedAt(report);
  const at = end ? "finished at " + formatClock(end) : "";
  const join = (parts: string[]) => parts.filter(Boolean).join(" · ");
  const base = { durationMs, finishedAt: end, notRun };

  if (report.success) {
    const ran =
      skipped > 0
        ? plural(succeeded, "node") + " succeeded, " + skipped + " skipped (gate closed)"
        : succeeded > 1 && succeeded === total
          ? "All " + plural(succeeded, "node") + " succeeded"
          : plural(succeeded, "node") + " succeeded";
    return empty("success", {
      ...base,
      short: withTook("Succeeded"),
      inline: withTook("Flow finished · " + plural(total, "node")),
      headline: took ? "Flow finished in " + took : "Flow finished",
      detail: join([ran, notRun ? notRun + " did not run" : "", at]),
    });
  }

  if (report.cancelled) {
    return empty("cancelled", {
      ...base,
      short: "Cancelled",
      inline: withTook("Cancelled · " + succeeded + " of " + plural(total, "node") + " finished"),
      headline: took ? "Run cancelled after " + took : "Run cancelled",
      detail: join([
        plural(succeeded, "node") + " finished before you cancelled",
        notRun ? notRun + " did not finish" : "",
      ]),
    });
  }

  if (report.success === false) {
    const failures = failedRows(rows);
    const first = failures[0] ?? null;
    const breakdown = join([
      succeeded ? succeeded + " succeeded" : "",
      skipped ? skipped + " skipped (gate closed)" : "",
      failed ? failed + " failed" : "",
      notRun ? notRun + " did not run" : "",
      at,
    ]);
    if (failures.length > 1) {
      return empty("failed", {
        ...base,
        firstFailure: first,
        short: "Failed",
        inline: withTook(plural(failures.length, "node") + " failed"),
        headline:
          plural(failures.length, "node") +
          " failed" +
          (took ? " · the flow stopped after " + took : ""),
        detail: breakdown,
      });
    }
    if (first) {
      const label = nodeTitle(first, rows);
      return empty("failed", {
        ...base,
        firstFailure: first,
        short: "Failed",
        inline: withTook("Stopped at " + label),
        headline: "Flow stopped at " + label + (took ? " after " + took : ""),
        detail: breakdown,
      });
    }
    return empty("failed", {
      ...base,
      short: "Failed",
      inline: withTook("Failed"),
      headline: "The flow stopped before any node reported an error.",
      detail: breakdown,
    });
  }

  return empty("unknown", {
    ...base,
    short: "Status unknown",
    inline: "Outcome unknown",
    headline: "The outcome of this run is unknown",
    detail: at,
  });
}

const firstLine = (text: string | undefined) =>
  (text ?? "")
    .split(/\r?\n/)
    .map((line) => line.trim())
    .find((line) => line && !/^Traceback /i.test(line)) ?? "";

const clip = (text: string, max: number) =>
  text.length > max ? text.slice(0, max - 1).trimEnd() + "…" : text;

const DNS_FAILURE =
  /NameResolutionError|failed to resolve|name or service not known|temporary failure in name resolution|getaddrinfo failed/i;

function missingColumn(message: string) {
  const missing =
    message.match(/\bcolumn ['"]([^'"]{1,80})['"] not found\b/i) ??
    message.match(/unable to find column ['"` ]*([^'"`;\n]{1,80})['"`]/i);
  if (!missing) return null;
  const suggestion = message.match(/did you mean ['"]([^'"]{1,80})['"]/i);
  return { column: missing[1].trim(), suggestion: suggestion?.[1] };
}

/** A failed node's error in plain words. */
export function diagnosis(row: Pick<NodeResult, "error" | "compute_error">) {
  switch (row.compute_error) {
    case "ComputeUnavailable":
      if (DNS_FAILURE.test(row.error ?? ""))
        return "Flowfile couldn't reach the worker that runs this flow: its address could not be found.";
      return "Flowfile couldn't reach the worker that runs this flow. Check that it's running.";
    case "VersionMismatch":
      return "The worker runs a different Flowfile version than this app. Update one of them so they match.";
    case "Refusal": {
      const reason = firstLine(row.error);
      return reason
        ? "This node can't run where the flow is set to run: " + reason
        : "This node can't run where the flow is set to run.";
    }
    case "ResultMissing":
      return "The saved result for this node is gone. Run the flow again.";
  }
  const message = row.error?.trim() ?? "";
  const missing = missingColumn(message);
  if (missing) {
    return (
      "Column “" +
      missing.column +
      "” is missing from the input." +
      (missing.suggestion ? " Did you mean “" + missing.suggestion + "”?" : "")
    );
  }
  // Keep the reported text visible even for unfamiliar error formats.
  const first = firstLine(message);
  if (!first) return "This node failed without saying why. The logs may have more detail.";
  return clip(first, 220);
}

/** At most 40 characters, for canvas tooltips and chips. */
export function shortDiagnosis(row: Pick<NodeResult, "error" | "compute_error">) {
  switch (row.compute_error) {
    case "ComputeUnavailable":
      return "Couldn't reach the worker";
    case "VersionMismatch":
      return "Worker version doesn't match";
    case "Refusal":
      return "Can't run where the flow is set to run";
    case "ResultMissing":
      return "Saved result is gone; run again";
  }
  const message = row.error?.trim() ?? "";
  const missing = missingColumn(message);
  if (missing) return clip("Column “" + missing.column + "” is missing", 40);
  const first = firstLine(message);
  return first ? clip(first, 40) : "Failed without a message";
}

/** One flow-level banner when every failure shares one typed compute error; null otherwise. */
export function sharedComputeFailure(
  rows: NodeResult[],
): { title: string; messages: string[] } | null {
  const failed = failedRows(rows);
  if (!failed.length) return null;
  const kind = failed[0].compute_error ?? "";
  if (!(kind in COMPUTE_TITLES) || failed.some((row) => row.compute_error !== kind)) return null;
  return {
    title: COMPUTE_TITLES[kind],
    messages: [...new Set(failed.map((row) => row.error).filter(Boolean))],
  };
}

// Group only matching typed reports. A repeated message is evidence, not a causal link.
export function failures(rows: NodeResult[]) {
  const groups = new Map<string, NodeResult[]>();
  for (const row of rows) {
    if (row.success !== false || row.skipped || row.cancelled) continue;
    const key =
      row.compute_error && row.error
        ? JSON.stringify([row.compute_error, row.backend_id, row.error])
        : String(row.node_id);
    const group = groups.get(key);
    if (group) group.push(row);
    else groups.set(key, [row]);
  }
  return [...groups.values()];
}
