# Combine Operations

These actions join and stack datasets, follow relationships inside one table, and control which branches of a flow run.

| Action | What it does | Lite |
|---|---|:--:|
| [Join](#join) | Match rows from two datasets on shared key columns | ● |
| [Fuzzy match](#fuzzy-match) | Match rows on values that are similar but not identical | |
| [Union data](#union-data) | Stack datasets on top of each other | ● |
| [Cross join](#cross-join) | Every combination of rows from two datasets | ● |
| [Graph solver](#graph-solver) | Group records that are connected to each other — one input | |
| [Explode hierarchy](#explode-hierarchy) | Expand a bill of materials or chart of accounts to every level — one input | |
| [Gate](#gate) | Run a branch only when a condition holds | |
| [Wait For](#wait-for) | Hold a branch until another branch finishes | |
| [Run Flow](#run-flow) | Execute another flow as a single step | |

● marks the actions that [Flowfile Lite](../../deployment/lite.md), the browser version, includes.

## ![Join](../../../assets/images/nodes/join.svg){ width="44" height="44" } Join

Matches rows from two inputs on one or more key columns, like a VLOOKUP that returns whole rows.

| Setting | Description |
|---|---|
| **Join Type** | What happens to rows without a match. See the next table. |
| **Join Columns** | The pairs of columns to match. |
| **Left data** / **Right data** | The columns to keep from each input, with their new names and order. Hidden for semi and anti joins. |

| Type | Result |
|---|---|
| `inner` | Rows with a match in both inputs. |
| `left` | Every left row, with nulls where the right has no match. |
| `right` | Every right row, with nulls where the left has no match. |
| `full` | Every row from both inputs. `outer` is another name for it. |
| `semi` | Left rows that have a match. Adds no right columns. |
| `anti` | Left rows that have no match. |

Duplicate column names are renamed automatically. A key that repeats on both sides gives one row per combination.

## ![Fuzzy match](../../../assets/images/nodes/fuzzy_match.svg){ width="44" height="44" } Fuzzy match

Matches rows on values that are similar but not identical, such as "Acme Corp" and "ACME Corporation". Each match gets a score.

| Setting | Description |
|---|---|
| **Join Columns** | The pairs of columns to compare. |
| **Fuzzy Algorithm** | `levenshtein`, `jaro`, `jaro_winkler`, `hamming`, `damerau_levenshtein` or `indel`. |
| **Threshold Score** | The lowest similarity that counts as a match, 0 to 100. Default `80`. |
| **Left data** / **Right data** | The columns to keep from each input, with their new names and order. |

This is much slower than a [Join](#join), because it compares pairs of values. Join the exact matches first and pass only the remaining rows to Fuzzy match.

## ![Union data](../../../assets/images/nodes/union.svg){ width="44" height="44" } Union data

Stacks datasets and aligns their columns by name. A column that some inputs lack is filled with nulls. There are no settings.

Union is also where the branches of a [Gate](#gate) come together: it runs when at least one input ran. An input that *failed* still blocks it.

## ![Cross join](../../../assets/images/nodes/cross_join.svg){ width="44" height="44" } Cross join

Returns every combination of rows from two inputs: ten rows and five rows give fifty.

| Setting | Description |
|---|---|
| **Left data** / **Right data** | The columns to keep from each input, with their new names and order. All are kept by default. |

Use it to build a complete grid, such as every product for every month.

## ![Graph solver](../../../assets/images/nodes/graph_solver.svg){ width="44" height="44" } Graph solver

Takes one table of connections and gives everything that is connected the same group id. If A links to B and B links to C, all three are in one group.

| Setting | Description |
|---|---|
| **From Column** / **To Column** | The two ends of each connection. |
| **Output Column** | The column for the group id. |

After a [Fuzzy match](#fuzzy-match), this turns pairs of similar records into one group per real person or company.

## ![Explode hierarchy](../../../assets/images/nodes/explode_hierarchy.svg){ width="44" height="44" } Explode hierarchy

Takes one parent → child table and links every item to everything below it, multiplying quantities along the way. Use it for a bill of materials, a chart of accounts or an org chart. In SQL this is a `WITH RECURSIVE` query.

<!-- IMAGE-PLACEHOLDER-TO-CHANGE: the Explode hierarchy drawer on a bill-of-materials flow with Paths selected, and the exploded rows in the data preview -->

| Setting | Description |
|---|---|
| **Parent column** | The item that contains the child: the assembly, the parent account. |
| **Child column** | The item it contains: the component, the sub-account. |
| **Quantity column** | Optional. How many of the child one parent holds. Empty counts each row as 1. |
| **Output** | **Totals** (default), **Levels** or **Paths**. See the next table. |
| **Top-level items only** | Explodes only items that are never a child. Off by default, so subassemblies get rows of their own. |
| **Include each item itself** | Adds a level-0 row from each exploded item to itself, with quantity 1. Off by default. |
| **Max depth** | Optional. The number of levels to follow. |

| Output | One row per | Columns |
|---|---|---|
| **Totals** | ancestor and descendant | `ancestor`, `descendant`, `level`, `quantity`, `is_leaf` |
| **Levels** | ancestor, descendant and level | The same as Totals. |
| **Paths** | route from ancestor to descendant | Also `parent`, `quantity_per` and `path`. |

- `quantity` multiplies along a route. Totals adds up all routes, Levels the routes of one length, and Paths shows each route on its own.
- `level` is the number of steps down. Totals gives the shortest route.
- `is_leaf` means the item has no children anywhere in the input, also when **Max depth** cut it off.
- Only these columns come out. [Join](#join) other columns back on `ancestor` or `descendant`.
- Item columns keep the type of the ids when both are text or both are integers. Other combinations come out as text.
- Rows with an empty parent or child are skipped. Repeated rows are added together in Totals and Levels.
- **Paths** can return far more rows than the input when many assemblies share parts.

| Error | Cause |
|---|---|
| `the hierarchy contains a cycle, so its quantities are unbounded: a -> b -> c -> a` | An item contains itself. The message names the loop. |
| `` `quantity` is null for the edge b -> c `` | That row has no quantity. Fill it in or filter the row out. |

In Performance mode these errors can appear on the first later node that reads the rows.

[Explode a bill of materials](../tutorials/bill-of-materials.md) shows the three outputs on one example and how to get purchase lists, costs and account balances from them. In Python this is [`explode_hierarchy()`](../../python-api/reference/flowframe-operations.md#exploding-a-hierarchy).

## ![Gate](../../../assets/images/nodes/gate.svg){ width="44" height="44" } Gate

Runs the rest of a branch only when a condition holds. The data passes through unchanged. When the condition does not hold, the nodes after the gate are **skipped**, and the run still succeeds. To choose rows instead of branches, use [Filter data](transform.md#filter-data).

| Setting | Description |
|---|---|
| **Condition source** | **Flow parameter** (default) or **Formula**. |
| **Parameter** / **Operator** / **Value** | Compares a parameter from **Flow settings** with a value, using the parameter's type. Operators: equals, not equals, is one of, is not one of, is true, is false, is set. |
| **Formula** | A formula over the rows. The gate opens when **at least one row** matches. |
| **Add an else output** | Adds a second output, `E`, that runs when the condition does not hold. Off by default. |

### Conditions

<div class="ff-split" markdown>

<div markdown>
**Flow parameter.** Change the parameter to open or close the gate, also from the command line:

```bash
flowfile run flow my_flow.yaml --param env=prod
```

"Is one of" takes a comma-separated list. "Is true" accepts `true`, `1`, `yes` and `on`.
</div>

![Gate settings in parameter mode: the Condition source toggle and the Parameter, Operator, and Value row](../../../assets/images/guides/nodes/gate-parameter-settings.png)

</div>

**Formula.** The formula reads the gate's own data, or the data on the **Control** input at the bottom of the node when that is connected:

- `[status] = 'error'` on the gate's own data runs the branch only when there are error rows.
- `[null_rate] < 0.05` on a Group by connected to **Control** stops a write when the data quality is too low.

`${param}` works inside the formula. A formula that cannot run fails the gate. A formula gate is checked again on every run.

### If/else

Turn on **Add an else output**, put one branch on each output and join them with a [Union data](#union-data). Exactly one side runs.

```mermaid
graph LR
    R[Read data] --> G["Gate: env equals prod"]
    G -- "T (then)" --> P[Enrich for prod]
    G -- "E (else)" --> D[Sample for dev]
    P --> U[Union data]
    D --> U
    U --> W[Write data]
```

- **Different columns per branch.** Columns that only the skipped branch makes are missing from the result, not null, although the designer still shows them before the run. End both branches with a [Select data](transform.md#select-data) that gives them the same columns.
- **Nodes before the gate always run.** Put the gate before an expensive read, not after it.
- **On the canvas**, a skipped node has a hollow grey ring and shows as **Skipped** in the run report. The preview of a single node ignores gates.
- **In exported code**, a gate becomes an `if` block in Polars and `ff.Gate(...)` in the FlowFrame export.

![A run where the gate closed: Manual input and Gate show green success dots, and the Count records node behind the gate shows the hollow grey skipped ring](../../../assets/images/guides/nodes/gate-skipped-branch.png){ .ff-wide }

## ![Wait For](../../../assets/images/nodes/wait_for.svg){ width="44" height="44" } Wait For

Passes the **left** input through once the **right** input has finished. There are no settings.

Use it when a node depends on something another branch does, not on its data. For example, put it before an [Apply Model](ml.md#apply-model) that reads its model from the catalog, so that [Train Model](ml.md#train-model) saves the model first.

## ![Run Flow](../../../assets/images/nodes/run_flow.svg){ width="44" height="44" } Run Flow

Runs another flow from the catalog as one step. Its inputs and outputs are the other flow's Flow Input and Flow Output nodes.

| Setting | Description |
|---|---|
| **Flow** | The flow to run. It must be registered in the catalog. |
| **Parameter bindings** | A default, a fixed value or a column for each of its parameters. |
| **Iteration mode** | Once, with the values of the first row, or once per row, up to 1000. |

See [Subflows](../subflows.md) for wiring and error handling.

---

[← Transformations](transform.md) | [Next: Aggregations →](aggregate.md)
