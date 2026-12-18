// What the main window's assistant buttons show: the dock's state, or, while the assistant has its own
// window, a dot and a tooltip saying a click focuses that window (the editor store's toggle does that).
import { computed } from "vue";
import { FLOWLESS_FLOW_ID } from "../../lib/popoutWindow";
import { assistantShortcutLabel } from "../features/search/globalSearchHotkey";
import { useEditorStore } from "../stores/editor-store";
import { IS_MAC } from "../utils/shortcuts";

export function useAssistantEntry(label: string) {
  const editorStore = useEditorStore();
  const shortcut = assistantShortcutLabel(IS_MAC);
  const poppedOut = computed(() => editorStore.isPoppedOut("ai", FLOWLESS_FLOW_ID));
  const isOn = computed(() => editorStore.isAiOpen && !poppedOut.value);
  const tooltip = computed(() =>
    poppedOut.value ? `Focus AI Assistant (${shortcut})` : `${label} (${shortcut})`,
  );
  const activate = (): void => editorStore.toggleAiDrawer();
  return { poppedOut, isOn, tooltip, activate };
}
