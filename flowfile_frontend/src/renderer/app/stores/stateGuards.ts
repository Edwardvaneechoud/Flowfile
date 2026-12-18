// Shape checks for state read back from storage or handed over by another window: one set, used by
// the stores, the assistant's entries and the window bridge alike.
import { isPlainObject } from "../../lib/popoutWindow";

// The strict check (a plain object, not an array or class instance), since this input crosses windows.
export { isPlainObject };

export const isPositiveInteger = (value: unknown): value is number =>
  typeof value === "number" && Number.isInteger(value) && value > 0;

/** A node id: any safe integer. */
export const isNodeId = (value: unknown): value is number => Number.isSafeInteger(value);

export const isNullableString = (value: unknown): value is string | null =>
  value === null || typeof value === "string";

export const isNumberList = (value: unknown): value is number[] =>
  Array.isArray(value) && value.every((v) => typeof v === "number");

export const isStringList = (value: unknown): value is string[] =>
  Array.isArray(value) && value.every((v) => typeof v === "string");

/** Exactly `required`, plus any of `optional`. */
export const hasKeys = (
  value: unknown,
  required: string[],
  optional: string[] = [],
): value is Record<string, unknown> =>
  isPlainObject(value) &&
  required.every((key) => Object.prototype.hasOwnProperty.call(value, key)) &&
  Object.keys(value).every((key) => required.includes(key) || optional.includes(key));
