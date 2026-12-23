import { computed } from "vue";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAiStore, type AiMode } from "../../stores/ai-store";

/** One mode of the assistant's box, as its menu, help, shortcut and send guard name it. */
export interface ModeOption {
  value: AiMode;
  label: string;
  hint: string;
  disabled?: boolean;
}

/** The modes the assistant offers now; the chat's box and the header's Info read the same list. */
export function useAssistantModes() {
  const aiStore = useAiStore();
  const aiSettings = useAiSettingsStore();

  const isLocalSelected = computed(() => aiSettings.isLocalSelected);
  const simpleBuild = computed(() => isLocalSelected.value || aiSettings.simpleBuildPreferred);
  const liveBuild = computed(
    () => !simpleBuild.value && aiSettings.selectedAgentSurface === "agent_live",
  );
  const modes = computed<ModeOption[]>(() => {
    const options: ModeOption[] = [];
    if (!isLocalSelected.value) {
      options.push({
        value: "auto",
        label: "Auto",
        hint: "Ask a question or describe a change to review.",
      });
    }
    options.push({
      value: "chat",
      label: "Ask",
      hint: "Get an explanation or a data answer without changing the flow.",
    });
    const disabled = aiStore.contextFlowId === null;
    options.push({
      value: simpleBuild.value ? "simple" : "agent",
      label: disabled ? "Build · open a flow" : liveBuild.value ? "Build · Live" : "Build",
      hint: disabled
        ? "Open a flow in the Designer and include it in the sources to use Build."
        : simpleBuild.value
          ? "Generate a whole flow, then choose whether to add it to the canvas."
          : liveBuild.value
            ? "Live applies changes to the canvas immediately. Steps with code still wait for Accept."
            : "Describe the changes you want to review before applying them.",
      disabled,
    });
    return options;
  });

  return { isLocalSelected, simpleBuild, liveBuild, modes };
}
