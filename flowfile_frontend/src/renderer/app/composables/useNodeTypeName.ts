// Loads the node templates once per session so nodeTypeName() answers palette names.
import { fetchNodeTemplates } from "./useNodes";
import { nodeTypeName, setNodeTypeNames } from "../utils/nodeTypeNames";

let requested = false;

export function useNodeTypeName() {
  if (!requested) {
    requested = true;
    fetchNodeTemplates()
      .then((templates) =>
        setNodeTypeNames(Object.fromEntries(templates.map((t) => [t.item, t.name]))),
      )
      .catch(() => {
        requested = false;
      });
  }
  return nodeTypeName;
}
