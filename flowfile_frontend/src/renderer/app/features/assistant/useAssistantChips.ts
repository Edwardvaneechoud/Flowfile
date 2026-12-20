// The page in view as the sources row's chips, from the host's context, whichever window holds it.
import { computed, reactive, ref, watch } from "vue";
import { useAiNodeDesignerStore } from "../../stores/ai-node-designer-store";
import { useAiStore } from "../../stores/ai-store";
import { useNodeDesignerStore } from "../../stores/node-designer-store";
import { draftStatus } from "../ai/nodeDesigner/nodeDesign";
import { applyChecks, checkReference, type ReferenceCheck } from "./contextCheck";
import { assistantHost } from "./host";
import { pageContext } from "./pageContext";

/** The chips the chat reads, those dropped, and the Fix card's flow; checked while `open`. */
export function useAssistantChips(open: () => boolean) {
  const host = assistantHost();
  const context = host.context;
  const aiStore = useAiStore();

  // The node chip only where the Node Designer is: the AI window holds no draft to build.
  const nodeDraft = computed(() => {
    if (!host.buildsNodes || context.routeName !== "nodeDesigner") return null;
    const designer = useNodeDesignerStore();
    if (designer.codeOnly) return null;
    return {
      draftId: designer.draftId,
      name: designer.designerState.node_name,
      status: draftStatus(designer.sourceFile, designer.isDirty),
    };
  });

  const items = computed(() =>
    pageContext({
      routeName: context.routeName,
      query: context.query,
      params: context.params,
      flowId: context.flowId ?? -1,
      nodes: context.selectedNodes,
      node: nodeDraft.value,
    }),
  );

  // Chips removed by hand stay removed until the page changes.
  const removed = ref(new Set<string>());
  watch(
    () => context.routePath,
    () => {
      removed.value = new Set();
    },
  );

  const checks = reactive(new Map<string, ReferenceCheck>());

  // References are checked while the assistant shows, through the routes their pages use.
  watch(
    [open, () => items.value.filter((i) => i.kind === "ref").map((i) => i.key)],
    ([isOpen, keys]) => {
      for (const key of Array.from(checks.keys())) if (!keys.includes(key)) checks.delete(key);
      if (!isOpen) return;
      for (const item of items.value) {
        if (item.kind !== "ref" || checks.has(item.key)) continue;
        const key = item.key;
        checks.set(key, { status: "ok", name: null });
        void checkReference(item.refKind, item.id).then((result) => {
          if (checks.has(key)) checks.set(key, result);
        });
      }
    },
    { immediate: true },
  );

  // The designer's Build with AI puts the node chip back.
  if (host.buildsNodes) {
    watch(
      () => useAiNodeDesignerStore().chipRequests,
      () => {
        removed.value = new Set([...removed.value].filter((key) => !key.startsWith("customNode:")));
      },
    );
  }

  const shown = computed(() => applyChecks(items.value, checks, removed.value));
  const chips = computed(() => shown.value.chips);
  // While the node chip is there every message builds the node; the chat's sources are not used.
  const nodeChipOn = computed(() => chips.value.some((c) => c.kind === "customNode"));
  const dropped = computed(() => shown.value.dropped);

  // The store reads these when Send is pressed.
  watch(chips, (current) => aiStore.setPageContext(current), { immediate: true });

  const removeChip = (key: string): void => {
    removed.value = new Set([...removed.value, key]);
  };

  // A table chip removed by hand is not offered back as the tables of a reply on this page.
  watch(
    () =>
      items.value.flatMap((item) =>
        item.kind === "ref" &&
        item.refKind === "table" &&
        removed.value.has(item.key) &&
        /^\d+$/.test(item.id)
          ? [Number(item.id)]
          : [],
      ),
    (ids) => aiStore.setRemovedPageTables(ids),
    { immediate: true },
  );

  const fixFlowId = computed<number | null>(() => context.designerFlowId);

  return { chips, dropped, removeChip, fixFlowId, nodeChipOn };
}
