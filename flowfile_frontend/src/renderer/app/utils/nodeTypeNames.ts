// A node type's palette name ("Filter data") for its item id ("filter"); filled once templates load.
import { ref } from "vue";

const names = ref<Record<string, string>>({});

/** "manual_input" → "Manual input": the fallback until (or unless) the templates load. */
export function readableItem(item: string) {
  const words = item.split("_").filter(Boolean);
  if (!words.length) return item;
  return [words[0].charAt(0).toUpperCase() + words[0].slice(1), ...words.slice(1)].join(" ");
}

export function nodeTypeName(item?: string | null) {
  if (!item) return "";
  return names.value[item] ?? readableItem(item);
}

export function setNodeTypeNames(entries: Record<string, string>) {
  names.value = entries;
}
