# Build flows visually

This guide is for data work that comes back: merging exports from two systems, cleaning the files a partner sends every month, or reconciling finance extracts. A flow holds every step, shows the data after each one, and can be run again by anyone.

![A flow drawn as an assembly line: a file and a database feed one conveyor belt riding on rollers, the labeled stations — drop duplicates, join, group by — stand on the belt, each showing a small preview of its output data, and the belt runs straight into one clean result on the right; a small greyed checklist below shows the same job done by hand.](../assets/images/concepts/flow-assembly-line.svg)

## 1. Learn the canvas with one real flow

**A node is one operation. The connections carry the data. After a run you can look at the data of any node.** The [Quickstart](../quickstart.md#your-first-flow-visually) builds a flow in five steps, and [Building Flows](visual-editor/building-flows.md) covers connecting, configuring, running and saving.

## 2. Know your toolbox

Most flows use the same five nodes: Read data, Filter data, Formula, Join and Group by. [Data Actions](visual-editor/nodes/index.md) lists every node, by task and by name. If the one you need is missing, [make it yourself](#7-reuse-your-work).

![Flowfile's node palette, grouped into its seven categories — Input Sources, Transformations, Combine Operations, Aggregations, Machine Learning, Output Operations, User Defined Operations — with the five everyday workhorses (Read data, Filter data, Formula, Join, Group by) highlighted in cyan and the rest dimmed.](../assets/images/guides/building-flows/node-palette-annotated.svg)


## 3. Write the logic as formulas

New columns and filter conditions use the [formula language](formulas/index.md), which looks like a spreadsheet formula with column names in brackets. A margin label:

```text
if [gross_income] / [unit_price] > 0.3 then "high margin" else "standard" endif
```

A cleanup:

```text
trim(uppercase([customer_code]))
```

The [function reference](formulas/functions.md) lists every function, and the [playground](https://edwardvaneechoud.github.io/polars_expr_transformer/) runs formulas on sample data in the browser.

## 4. Build in Development, ship in Performance

**Development** runs every node and keeps a preview of its data. **Performance**, the default for a new flow, calculates only what the outputs need, as one optimized query. Choose the mode in **Flow Settings**. It is saved with the flow, so scheduled runs and runs from the command line use it too: switch back to Performance when the flow is finished.

<details markdown="1">
<summary>See it: the execution mode in Flow Settings</summary>

![Flow Settings: Description, Execution Mode Development, Execution location Auto (default worker), Show details during execution ticked, Parallel workers 4](../assets/images/quickstart/flow_settings.png){ width="480px" }

</details>

**Cache results**, in a node's **General Settings**, stores the output of that node, so later runs use it again. Use it for a slow step whose inputs rarely change.

![The same flow run two ways: in Development every node is lit with a data preview beneath it; in Performance only the path to the output is lit, the exploratory branch is greyed out, and a cached node is short-circuited so its stored result is reused instead of recomputed.](../assets/images/concepts/dev-vs-performance.svg)

## 5. Deliver the result

- **A file**: [Write data](visual-editor/nodes/output.md#write-data) to Excel, CSV or Parquet.
- **A table others can query and chart**: [Write to Catalog](visual-editor/nodes/output.md#catalog-writer). The table keeps its history. See [Analyze your data](analyze-your-data.md).
- **Another system**: [Write to Database](visual-editor/nodes/output.md#database-writer) or [Write to cloud provider](visual-editor/nodes/output.md#cloud-storage-writer), through a [saved connection](data-elsewhere.md).

## 6. Automate what you built

A [schedule](visual-editor/catalog/schedules.md) runs the flow every night, every Monday, or when a table it reads is updated.

<details markdown="1">
<summary>Run it from the command line</summary>

A flow is a `.yaml` file:

```bash
flowfile run flow monthly_reconciliation.yaml --param month=2026-07
```

The exit code is 0 or 1, so it works in cron and CI. See the [CLI reference](deployment/cli.md). [Projects](projects.md) keep your flows in git.

</details>

## 7. Reuse your work


- **The same steps in several flows**: make a [subflow](visual-editor/subflows.md), a flow that other flows call.
- **An operation Flowfile does not have**: make a node in the [Node Designer](visual-editor/node-designer.md).
- **The flow as code**: [export it as Python](visual-editor/tutorials/code-generator.md). A flow of transformations becomes Polars code without a `flowfile` import, apart from a few nodes that need a small `polars_*` package. A flow that reads or writes through connections keeps an `ff` import.

---

**Start here:** [open the finished sales pipeline in your browser](../assets/try-sales-pipeline.html), then build it yourself with the [Quickstart](../quickstart.md).
