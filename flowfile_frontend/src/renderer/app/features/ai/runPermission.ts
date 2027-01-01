// The flows whose runs the person lets the assistant start without asking, kept for the browser session
// under that person's name.
import { aiStorageOwner } from "../../stores/aiStorageOwner";
import { isPositiveInteger } from "../../stores/stateGuards";

export const RUN_PERMISSION_KEY = "flowfile.ai.runAllowed.v1";

const store = (): Storage | null => {
  try {
    return typeof sessionStorage === "undefined" ? null : sessionStorage;
  } catch {
    return null;
  }
};

/** What the person here allowed: nothing while no one is signed in, or when another person allowed it. */
const read = (): number[] => {
  const owner = aiStorageOwner();
  if (owner === null) return [];
  try {
    const kept = JSON.parse(store()?.getItem(RUN_PERMISSION_KEY) ?? "null");
    if (!Array.isArray(kept?.flowIds) || kept.owner !== owner) return [];
    return kept.flowIds.filter(isPositiveInteger);
  } catch {
    return [];
  }
};

const write = (flowIds: number[]): void => {
  const owner = aiStorageOwner();
  if (owner === null) return;
  try {
    store()?.setItem(RUN_PERMISSION_KEY, JSON.stringify({ owner, flowIds }));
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
