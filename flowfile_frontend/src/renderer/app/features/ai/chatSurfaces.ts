// The chat's one-off streamed surfaces (explain a failed run, document a flow, a node's ✨ actions, lineage):
// each puts a user line and a streamed reply in the trail through the store's `runStreamed`.
import {
  streamGenerateDocumentation,
  streamInlineAction,
  streamLineageQuestion,
  streamRunFailureExplanation,
  type InlineActionType,
} from "../../api/ai.api";
import type { StreamDone } from "../../services/aiStreamClient";
import { assistantHost } from "../assistant/host";

export interface StreamedSurfaceOptions {
  userVisibleText: string;
  /** What later requests send for the turn in place of ``userVisibleText``. */
  wireText?: string;
  /** The task whose model the request takes (Settings, AI). */
  surface: string;
  streamFn: (
    handlers: {
      onChunk: (delta: string) => void;
      onDone: (finishReason: string, done: StreamDone) => void;
      onError: (message: string) => void;
    },
    signal: AbortSignal,
    pick: { provider: string; model: string | null; send_values: boolean },
  ) => Promise<void>;
  /** Optional post-success side effect; receives the final assistant text. */
  onSuccess?: (finalContent: string) => void;
  /** The reply names a change to the flow, so it gets **Do this in the flow** as a typed reply does. */
  handable?: boolean;
}

export function createChatSurfaces({
  runStreamed,
  refuse,
}: {
  runStreamed: (opts: StreamedSurfaceOptions) => Promise<void>;
  /** Shows a refusal as the chat's error, with nothing sent. */
  refuse: (message: string) => void;
}) {
  const explainRunFailure = async (
    flowId: number,
    nodeId: number,
    errorMessage: string,
    nodeName?: string,
  ): Promise<void> => {
    // "Fix with AI" entry point. Drops a synthetic user/assistant pair
    // into the chat then streams the server-built failure explanation
    // into the assistant placeholder. The wire-level user message is
    // composed by the backend via ``render_prompt_context``. The chat
    // shows the whole error; a later request carries only the short
    // sentence, since core decides how much of the error a model gets.
    const trimmedError = errorMessage.trim();
    const headline = nodeName ? `node "${nodeName}"` : `node ${nodeId}`;
    const asked = `Help me fix this error in ${headline}.`;
    const userVisibleText = trimmedError
      ? `Help me fix this error in ${headline}:\n\n${trimmedError}`
      : asked;

    await runStreamed({
      userVisibleText,
      wireText: asked,
      surface: "assistant_fix",
      handable: true,
      streamFn: (handlers, signal, pick) =>
        streamRunFailureExplanation(
          {
            flow_id: flowId,
            node_id: nodeId,
            ...pick,
            error_message: trimmedError || null,
          },
          handlers,
          signal,
        ),
    });
  };

  const generateDocumentation = async (flowId: number, flowName?: string): Promise<void> => {
    // "Generate documentation" entry point. The wire-level user
    // message is composed by the backend via ``render_prompt_context``
    // (surface="docgen") + the ``## Documentation request`` block; the
    // chat-visible synthetic turn is purely cosmetic.
    const trimmedName = flowName?.trim();
    const headline = trimmedName ? `\`${trimmedName}\`` : `flow ${flowId}`;
    const userVisibleText = `Generate documentation for ${headline}.`;

    await runStreamed({
      userVisibleText,
      surface: "docgen",
      streamFn: (handlers, signal, pick) =>
        streamGenerateDocumentation(
          {
            flow_id: flowId,
            ...pick,
          },
          handlers,
          signal,
        ),
    });
  };

  const runInlineAction = async (
    flowId: number,
    nodeId: number,
    action: InlineActionType,
    nodeName?: string,
  ): Promise<void> => {
    // Inline ✨ menu entry point. The wire-level user message is composed
    // by the backend via ``render_prompt_context`` (surface="explain") +
    // the ``## Action`` block; the chat-visible synthetic turn is purely
    // cosmetic. ``add_description`` action additionally writes the
    // generated text back to the node's description field through the
    // assistant host — handled in the ``onSuccess`` post-stream hook.
    const headline = nodeName ? `\`${nodeName}\`` : `node ${nodeId}`;
    const userVisibleText = inlineActionUserPrompt(action, headline);

    await runStreamed({
      userVisibleText,
      surface: "explain",
      streamFn: (handlers, signal, pick) =>
        streamInlineAction(
          {
            flow_id: flowId,
            node_id: nodeId,
            action,
            ...pick,
          },
          handlers,
          signal,
        ),
      onSuccess: (finalContent) => {
        if (action === "add_description") {
          const generated = finalContent.trim();
          if (generated) {
            assistantHost()
              .run({ type: "setNodeDescription", flowId, nodeId, description: generated })
              .catch(() => {
                // node-store already logs; the streamed text remains
                // visible in the chat so the user can copy-paste as a fallback.
              });
          }
        }
      },
    });
  };

  const askLineageQuestion = async (
    flowId: number,
    question: string,
    focusNodeId?: number,
  ): Promise<void> => {
    // "Ask about lineage" entry point. The wire-level user message is
    // composed by the backend via ``render_prompt_context``
    // (surface="lineage") + the ``## Run history`` + ``## Question``
    // blocks; the chat-visible synthetic turn is purely cosmetic. The
    // empty-question guard runs BEFORE ``_runStreamedChatSurface`` so
    // we don't open the drawer + push a placeholder for an obviously
    // bad call.
    const trimmedQuestion = question.trim();
    if (!trimmedQuestion) {
      refuse("Type a lineage question first.");
      return;
    }

    const userVisibleText = `[Lineage] ${trimmedQuestion}`;

    await runStreamed({
      userVisibleText,
      surface: "lineage",
      streamFn: (handlers, signal, pick) =>
        streamLineageQuestion(
          {
            flow_id: flowId,
            question: trimmedQuestion,
            ...pick,
            focus_node_id: focusNodeId ?? null,
          },
          handlers,
          signal,
        ),
    });
  };

  return { explainRunFailure, generateDocumentation, runInlineAction, askLineageQuestion };
}

const inlineActionUserPrompt = (action: InlineActionType, headline: string): string => {
  // Cosmetic-only — the wire-level prompt is built server-side.
  // Keep these short and human-readable so the chat shows a clean trace
  // of what the user clicked.
  switch (action) {
    case "explain":
      return `Explain ${headline}.`;
    case "add_description":
      return `Add description to ${headline}.`;
    case "regenerate_code":
      return `Regenerate the code in ${headline}.`;
  }
};
