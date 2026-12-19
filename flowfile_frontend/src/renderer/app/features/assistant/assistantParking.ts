// Parked: another window owns the conversation, so this window's assistant stores write nothing.

let parked = false;
const listeners = new Set<(parking: boolean) => void>();

/**
 * Listeners hear a park before it applies (earlier writes still go out) and an unpark after it
 * (writes queued while parked can be dropped).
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
