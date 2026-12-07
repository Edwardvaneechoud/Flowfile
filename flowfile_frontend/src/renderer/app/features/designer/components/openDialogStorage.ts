import { scopedKey } from "../../../../config/basePath";

/** The source (file or catalog) the open dialog used last: a preference every server shares. */
export const OPEN_MODE_STORAGE_KEY = "openDialog_mode";
/** The catalog namespace the open dialog used last, an id on one server. */
export const NAMESPACE_STORAGE_KEY = scopedKey("openDialog_namespaceId");
