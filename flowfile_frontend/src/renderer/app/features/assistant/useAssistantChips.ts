// The page in view as the sources row's chips, read from the assistant host's context; whichever
// window holds the assistant uses it.
import { computed, reactive, ref, watch } from "vue";
import { useAiStore } from "../../stores/ai-store";
import { applyChecks, checkReference, type ReferenceCheck } from "./contextCheck";
import { assistantHost } from "./host";
import { pageContext } from "./pageContext";

/** The chips the chat reads, those dropped by their check, and the flow whose failed run the Fix card
 * offers to explain; references are checked while `open` says the assistant shows. */
export function useAssistantChips(open: () => boolean) {
  const context = assistantHost().context;
  const aiStore = useAiStore();

  const items = computed(() =>
    pageContext({
      routeName: context.routeName,
      query: context.query,
      params: context.params,
      flowId: context.flowId ?? -1,
      nodes: context.selectedNodes,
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

  const shown = computed(() => applyChecks(items.value, checks, removed.value));
  const chips = computed(() => shown.value.chips);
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

  return { chips, dropped, removeChip, fixFlowId };
}
