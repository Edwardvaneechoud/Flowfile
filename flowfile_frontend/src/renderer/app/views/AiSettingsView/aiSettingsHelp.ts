import type { PageHelpContent } from "../../components/common/PageHelpModal/types";

export const aiSettingsHelp: PageHelpContent = {
  title: "AI",
  icon: "fa-solid fa-wand-magic-sparkles",
  sections: [
    {
      title: "Two tabs, one assistant",
      icon: "fa-solid fa-info-circle",
      description: "Settings for every AI feature in Flowfile.",
      features: [
        {
          icon: "fa-solid fa-plug",
          title: "Providers",
          description:
            "API keys for Anthropic, OpenAI, Google, Groq, OpenRouter or Ollama, or On-device AI: a small model on this computer, no key needed.",
        },
        {
          icon: "fa-solid fa-wand-magic-sparkles",
          title: "Assistant",
          description: "The main model, a model per task, and how the agent works.",
        },
      ],
    },
    {
      title: "Where the model picker in the chat fits in",
      icon: "fa-solid fa-comments",
      description: "The chat's model switcher changes the main model on the Assistant tab.",
      features: [
        {
          icon: "fa-solid fa-layer-group",
          title: "A model per task",
          description: "Any task can have its own model; without one it uses the main model.",
        },
        {
          icon: "fa-solid fa-diagram-project",
          title: "Agent variant",
          description:
            "Live applies each step at once; Staged stages the change for you to accept; Single-shot gives a large model every tool.",
        },
      ],
    },
    {
      title: "Quick Tips",
      icon: "fa-solid fa-lightbulb",
      tips: [
        {
          type: "success",
          title: "Settings are per device",
          description:
            "Model and agent choices stay in this browser or app. API keys are kept on the server, per account.",
        },
        {
          type: "warning",
          title: "On-device AI is for simple tasks",
          description:
            "Chat, explanations and simple builds. No Agent (no tool calls), and rougher answers than a cloud model.",
        },
        {
          type: "success",
          title: "Env vars still work",
          description: 'A provider marked "key from the environment" needs no key saved here.',
        },
      ],
    },
  ],
};
