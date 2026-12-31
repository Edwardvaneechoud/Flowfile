// The flows whose runs the person lets the assistant start without asking, kept for the browser session.
import { isPositiveInteger } from "../../stores/stateGuards";

export const RUN_PERMISSION_KEY = "flowfile.ai.runAllowed.v1";

const store = (): Storage | null => {
  try {
    return typeof sessionStorage === "undefined" ? null : sessionStorage;
  } catch {
    return null;
  }
};

const read = (): number[] => {
  try {
    const parsed: unknown = JSON.parse(store()?.getItem(RUN_PERMISSION_KEY) ?? "[]");
    return Array.isArray(parsed) ? parsed.filter(isPositiveInteger) : [];
  } catch {
    return [];
  }
};

const write = (flowIds: number[]): void => {
  try {
    store()?.setItem(RUN_PERMISSION_KEY, JSON.stringify(flowIds));
  } catch {
    /* storage refused: the person is asked again next time */
  }
};

/** Whether the person allowed runs of `flowId` for this session. */
export const runsAllowed = (flowId: number): boolean => read().includes(flowId);

export const allowRuns = (flowId: number): void => {
  const flowIds = read();
  if (!flowIds.includes(flowId)) write([...flowIds, flowId]);
};

/** A Save As gave the flow a new id: what was allowed follows it. */
export const rekeyAllowedRuns = (from: number, to: number): void => {
  const flowIds = read();
  if (!flowIds.includes(from)) return;
  write([...flowIds.filter((id) => id !== from && id !== to), to]);
};

/** Another person signed in, or nobody is: nothing stays allowed. */
export const forgetAllowedRuns = (): void => {
  try {
    store()?.removeItem(RUN_PERMISSION_KEY);
  } catch {
    /* nothing was kept */
  }
};
