// The undo or redo that ran last in this window, which the assistant's own window reads through the host.
import { shallowRef } from "vue";
import type { HistoryAction } from "./historyAction";

export interface HistoryStep {
  flowId: number;
  action: HistoryAction;
  /** The step's description in core; null when it answered none. */
  description: string | null;
  /** Moves with every step, so two alike are told apart. */
  seq: number;
}

export const lastHistoryStep = shallowRef<HistoryStep | null>(null);

export const recordHistoryStep = (step: Omit<HistoryStep, "seq">): void => {
  lastHistoryStep.value = { ...step, seq: (lastHistoryStep.value?.seq ?? 0) + 1 };
};
