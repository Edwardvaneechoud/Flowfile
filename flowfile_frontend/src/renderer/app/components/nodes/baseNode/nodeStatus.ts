// Canvas status-dot derivation for a node, kept pure so it is unit-testable
// without mounting nodeButton.vue.
import type { NodeResult, NodeValidation } from "../../../types/node.types";
import { diagnosis } from "../../../utils/runDiagnostics";

export type NodeStatusIndicator =
  | "success"
  | "failure"
  | "unknown"
  | "warning"
  | "running"
  | "skipped";

export interface NodeStatusOutput {
  success?: boolean;
  statusIndicator: NodeStatusIndicator;
  error?: string;
  compute_error?: string | null;
  hasRun: boolean;
}

/**
 * Derive the canvas status dot from a node's run result and its validation.
 *
 * A deliberately skipped node (a branch behind a closed gate) reports
 * `skipped` with `success === true`, so it is checked before anything that
 * would paint it green. `success` is tri-state — null/undefined means
 * "no verdict yet" (cancelled, or a result written before the node finished)
 * and must never paint red.
 */
export function deriveNodeStatus(
  nodeResult: NodeResult | undefined,
  nodeValidation: NodeValidation | undefined,
): NodeStatusOutput | undefined {
  if (nodeResult && nodeResult.is_running) {
    return {
      success: undefined,
      statusIndicator: "running",
      hasRun: false,
      error: undefined,
    };
  }

  if (nodeResult && !nodeResult.is_running) {
    if (nodeResult.skipped) {
      return {
        success: nodeResult.success ?? undefined,
        statusIndicator: "skipped",
        error: nodeResult.error,
        hasRun: false,
      };
    }
    if (nodeValidation) {
      if (
        nodeResult.success === true &&
        !nodeValidation.isValid &&
        nodeValidation.validationTime > nodeResult.start_timestamp
      ) {
        return {
          success: true,
          statusIndicator: "warning",
          error: nodeValidation.error,
          hasRun: true,
        };
      }
      if (nodeResult.success === true && nodeValidation.isValid) {
        return {
          success: true,
          statusIndicator: "success",
          error: nodeResult.error || nodeValidation.error,
          hasRun: true,
        };
      }
      if (
        nodeResult.success === false &&
        nodeValidation.isValid &&
        nodeValidation.validationTime > nodeResult.start_timestamp
      ) {
        return {
          success: false,
          statusIndicator: "unknown",
          error: nodeResult.error || nodeValidation.error,
          hasRun: true,
        };
      }
      if (
        nodeResult.success === false &&
        (!nodeValidation.isValid || !nodeValidation.validationTime)
      ) {
        return {
          success: false,
          statusIndicator: "failure",
          error: nodeResult.error || nodeValidation.error,
          compute_error: nodeResult.compute_error,
          hasRun: true,
        };
      }
    }
    return {
      success: nodeResult.success ?? undefined,
      statusIndicator:
        nodeResult.success === true
          ? "success"
          : nodeResult.success === false
            ? "failure"
            : "unknown",
      error: nodeResult.error,
      compute_error: nodeResult.compute_error,
      hasRun: true,
    };
  }

  if (nodeValidation) {
    if (!nodeValidation.isValid) {
      return {
        success: false,
        statusIndicator: "warning",
        error: nodeValidation.error,
        hasRun: false,
      };
    }
    if (nodeValidation.isValid) {
      return {
        success: true,
        statusIndicator: "unknown",
        error: nodeValidation.error,
        hasRun: false,
      };
    }
  }

  return undefined;
}

/** The canvas dot's tooltip, in the same words as the run results. */
export function nodeStatusTooltip(status: NodeStatusOutput | undefined): string {
  switch (status?.statusIndicator) {
    case "success":
      return "Succeeded";
    case "failure":
      return (
        "Failed: " +
        diagnosis({ error: status.error ?? "", compute_error: status.compute_error }) +
        "\nClick to see why."
      );
    case "warning":
      return status.error ? "Settings to check: " + status.error : "Settings to check";
    case "running":
      return "Running…";
    case "skipped":
      return "Skipped: a gate was closed";
    case "unknown":
      if (status.hasRun && status.success === false)
        return "Settings changed since this node failed. Run again to check.";
      if (status.hasRun) return "Did not finish in the last run";
      return "Not run yet";
    default:
      return "Not run yet";
  }
}
