import { ref } from "vue";

export interface PickState {
  picked: number[];
  anchor: number | null;
}

export interface PickGesture {
  id: number;
  /** The rows the clicked one is listed with, in screen order: a Shift-click's range runs over them. */
  siblings: readonly number[];
  range: boolean;
  /** The table open in the detail pane, which a first Cmd/Ctrl- or Shift-click picks too when it is among the siblings. */
  open: number | null;
}

/** The tables a Cmd/Ctrl-click (toggle) or a Shift-click (range from the anchor) leaves picked. */
export const nextPicks = (state: PickState, gesture: PickGesture): PickState => {
  const { id, siblings, range, open } = gesture;
  const seeded =
    state.picked.length === 0 && open != null && open !== id && siblings.includes(open);
  const base = seeded ? [open] : state.picked;
  const anchor = state.anchor ?? (seeded ? open : null);
  if (range && anchor != null) {
    const from = siblings.indexOf(anchor);
    const to = siblings.indexOf(id);
    if (from >= 0 && to >= 0) {
      const span = siblings.slice(Math.min(from, to), Math.max(from, to) + 1);
      return { picked: [...new Set([...base, ...span])], anchor };
    }
  }
  const picked = base.includes(id) ? base.filter((p) => p !== id) : [...base, id];
  return { picked, anchor: picked.length ? id : null };
};

// Shared by every tree node and the catalog page, which clears it when it opens a table or unmounts.
const state = ref<PickState>({ picked: [], anchor: null });

/** The catalog tree's multi-selection of tables. */
export function useTablePicks() {
  const isPicked = (id: number): boolean => state.value.picked.includes(id);
  const pick = (gesture: PickGesture): void => {
    state.value = nextPicks(state.value, gesture);
  };
  const clear = (): void => {
    if (state.value.picked.length) state.value = { picked: [], anchor: null };
  };
  /** Drops picks that are no longer in the tree. */
  const keepOnly = (ids: Set<number>): void => {
    const picked = state.value.picked.filter((id) => ids.has(id));
    if (picked.length === state.value.picked.length) return;
    const anchor =
      state.value.anchor != null && ids.has(state.value.anchor) ? state.value.anchor : null;
    state.value = { picked, anchor };
  };
  return { state, isPicked, pick, clear, keepOnly };
}
