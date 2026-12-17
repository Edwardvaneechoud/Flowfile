// The canvas's nodes as the assistant names them: the node id core knows, and its label.

type CanvasNode = { id: string; data?: { id?: number | string; label?: string | null } };

interface CanvasInstance {
  getSelectedNodes?: { value: unknown[] };
  getNodes?: { value: unknown[] };
}

export interface CanvasNodeRef {
  id: number;
  label: string | null;
}

const toRef = (node: CanvasNode): CanvasNodeRef => ({
  id: Number(node.data?.id ?? node.id),
  label: node.data?.label ?? null,
});

const refs = (nodes: unknown[] | undefined): CanvasNodeRef[] =>
  ((nodes ?? []) as CanvasNode[]).map(toRef).filter((n) => Number.isFinite(n.id));

/** The selected nodes of a VueFlow instance; empty without one. */
export const readCanvasSelection = (instance: CanvasInstance | null | undefined): CanvasNodeRef[] =>
  refs(instance?.getSelectedNodes?.value);

/** One node of the canvas by its id, with its label when the canvas holds it. */
export const canvasNode = (
  instance: CanvasInstance | null | undefined,
  id: number,
): CanvasNodeRef => refs(instance?.getNodes?.value).find((n) => n.id === id) ?? { id, label: null };
