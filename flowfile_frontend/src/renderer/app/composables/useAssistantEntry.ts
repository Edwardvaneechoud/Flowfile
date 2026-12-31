// The assistant button's state: the dock's, a dot while the assistant has its own window, and a dot
// while a proposed change waits for review in the open flow.
import { computed } from "vue";
import { FLOWLESS_FLOW_ID } from "../../lib/popoutWindow";
import { assistantHost } from "../features/assistant/host";
import { assistantShortcutLabel } from "../features/search/globalSearchHotkey";
import { useAiDiffStore } from "../stores/ai-diff-store";
import { useEditorStore } from "../stores/editor-store";
import { IS_MAC } from "../utils/shortcuts";

export function useAssistantEntry(label: string) {
  const editorStore = useEditorStore();
  const diffStore = useAiDiffStore();
  const context = assistantHost().context;
  const shortcut = assistantShortcutLabel(IS_MAC);
  const poppedOut = computed(() => editorStore.isPoppedOut("ai", FLOWLESS_FLOW_ID));
  const isOn = computed(() => editorStore.isAiOpen && !poppedOut.value);
  const waiting = computed(
    () =>
      !poppedOut.value &&
      diffStore.currentDiff !== null &&
      diffStore.currentDiff.flow_id === context.designerFlowId,
  );
  const tooltip = computed(() => {
    if (poppedOut.value) return `Focus AI Assistant (${shortcut})`;
    return `${label} (${shortcut})${waiting.value ? ": a change waits for your review" : ""}`;
  });
  const activate = (): void => editorStore.toggleAiDrawer();
  return { poppedOut, isOn, waiting, tooltip, activate };
}
