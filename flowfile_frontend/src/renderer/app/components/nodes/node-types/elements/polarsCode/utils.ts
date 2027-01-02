import { NodePolarsCode, PolarsCodeInput } from "../../../baseNode/nodeInput";

/** What a new step's editor holds. */
export const DEFAULT_POLARS_CODE = `# Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
# Return the result. \`pl\` is available; imports are not allowed.
def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
    return input_df`;

export const createPolarsCodeNode = (flowId: number, nodeId: number): NodePolarsCode => {
  const polarsCodeInput: PolarsCodeInput = {
    polars_code: DEFAULT_POLARS_CODE,
  };

  const nodePolarsCode: NodePolarsCode = {
    flow_id: flowId,
    node_id: nodeId,
    pos_x: 0,
    pos_y: 0,
    polars_code_input: polarsCodeInput,
    cache_results: false,
  };

  return nodePolarsCode;
};
