import type { CodeHelpFrame } from "../../../api/ai.api";
import { LspApi } from "../../../api/lsp.api";

/** The frames a kernel session holds with their columns, lazy ones worked out; none without a kernel that answers. */
export async function kernelFrames(
  kernelId: string | null | undefined,
  sessionId: number,
): Promise<CodeHelpFrame[]> {
  if (!kernelId) return [];
  const { dataframes } = await LspApi.dataframeSchemas(kernelId, {
    flow_id: sessionId,
    resolve_lazy_frames: true,
  });
  return dataframes.map((frame) => ({
    name: frame.name,
    columns: frame.columns.map((c): [string, string] => [c.name, c.dtype]),
  }));
}
