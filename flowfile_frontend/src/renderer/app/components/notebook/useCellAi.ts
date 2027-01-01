// Whether a notebook cell offers the AI, and its toolbar button.
import { computed } from "vue";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { cellPresentation, closeCellAi, openCellAi } from "./cellPresentation";

export function useCellAi(cell: () => { ownerId: string; cellId: string; offered: boolean }) {
  const aiSettings = useAiSettingsStore();
  const aiOffered = computed(() => cell().offered && aiSettings.aiUsable);

  const toggleAi = () => {
    const { ownerId, cellId } = cell();
    if (cellPresentation(ownerId, cellId).aiOpen) closeCellAi(ownerId, cellId);
    else openCellAi(ownerId, cellId);
  };

  return { aiOffered, toggleAi };
}
