// Whether this window's assistant is parked: another window holds the conversation and is its only
// writer, so the chat, agent and mode persistence here write nothing until parking ends.

let parked = false;
const listeners = new Set<(parking: boolean) => void>();

/**
 * Parks or unparks this window's assistant stores. Listeners hear a park before it takes effect, so a
 * write a store queued earlier can still go out, and an unpark after, so a write queued while parked
 * can be dropped instead of overwriting what the other window kept.
 */
export const setAssistantParked = (on: boolean): void => {
  if (parked === on) return;
  if (on) for (const listener of listeners) listener(true);
  parked = on;
  if (!on) for (const listener of listeners) listener(false);
};

export const isAssistantParked = (): boolean => parked;

/** Calls `listener` with `true` just before parking and `false` just after unparking; returns its removal. */
export const onAssistantParking = (listener: (parking: boolean) => void): (() => void) => {
  listeners.add(listener);
  return () => listeners.delete(listener);
};
