// The files and tables a person added to the assistant's chat, and how they are read back from storage.
import { isPlainObject } from "./stateGuards";

export interface AskFile {
  name: string;
  path: string;
}

/** A catalog table in the dock's context, as the ask sends it. */
export interface AskTable {
  key: string;
  id: number;
  label: string;
}

/** The files and tables added to the chat, as stored with it: names, paths and ids, never contents. */
export interface Attachments {
  files: AskFile[];
  tables: AskTable[];
}

export const isAskFile = (f: unknown): f is AskFile =>
  isPlainObject(f) && typeof f.name === "string" && typeof f.path === "string";

export const isAskTable = (t: unknown): t is AskTable =>
  isPlainObject(t) &&
  typeof t.key === "string" &&
  typeof t.id === "number" &&
  typeof t.label === "string";

export const plainFile = ({ name, path }: AskFile): AskFile => ({ name, path });
export const plainTable = ({ key, id, label }: AskTable): AskTable => ({ key, id, label });

/** Reads stored attachments, leaving out what is malformed; null when there are none. */
export const parseAttachments = (raw: unknown): Attachments | null => {
  if (!isPlainObject(raw)) return null;
  const files = Array.isArray(raw.files) ? raw.files.filter(isAskFile).map(plainFile) : [];
  const tables = Array.isArray(raw.tables) ? raw.tables.filter(isAskTable).map(plainTable) : [];
  return files.length + tables.length > 0 ? { files, tables } : null;
};
