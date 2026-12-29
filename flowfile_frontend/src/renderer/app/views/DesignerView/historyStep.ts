// The undo or redo that ran last in this window, which the assistant's own window reads through the host.
import { shallowRef } from "vue";
import type { HistoryAction } from "./historyAction";

export interface HistoryStep {
  flowId: number;
  action: HistoryAction;
  /** The step's description in core; null when it answered none. */
  description: string | null;
  /** Grows with every step, over a reload of the page too, so two alike are told apart and the
   * assistant's chat can say which it holds (`heardStep`). */
  seq: number;
}

export const lastHistoryStep = shallowRef<HistoryStep | null>(null);

export const recordHistoryStep = (step: Omit<HistoryStep, "seq">): void => {
  lastHistoryStep.value = { ...step, seq: (lastHistoryStep.value?.seq ?? Date.now()) + 1 };
};
