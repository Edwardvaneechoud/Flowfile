# Write Python

Flowfile's Python API follows Polars. It adds saved connections, the catalog, and a canvas on which every pipeline can be opened.

**A method call adds a node to a graph; it does not run anything.** Python and the canvas edit the same graph.

![The code-and-canvas duality: a short Python pipeline on the left and the identical node graph on the right, joined by one shared FlowGraph object in the middle — open_graph_in_editor turns code into canvas, export as Python turns canvas back into code.](../assets/images/concepts/code-canvas-duality.svg)

## 1. First pipeline

Install with `pip install flowfile`, then:

```python
--8<-- "docs/examples/first_pipeline.py:example"
```

Nothing runs until `.collect()`, which gives the whole plan to the Polars optimizer. You can build a pipeline in parts, pass it between functions or branch it before any data is read. See [FlowFrame and FlowGraph](python-api/concepts/design-concepts.md).

## 2. Open it on the canvas

```python
ff.open_graph_in_editor(result.flow_graph)
```

Each operation is a node that you can inspect and edit. The `description=` of an operation becomes the label of its node. See [Visual UI Integration](python-api/reference/visual-ui.md).

## 3. Saved connections

Create a [connection](python-api/reference/cloud-connections.md) once, in code or in the app, and use it by name for PostgreSQL, MySQL, SQLite, DuckDB, SQL Server, Snowflake, S3, ADLS, GCS and Kafka. REST endpoints are read with `ff.read_api`. See [Reading Data](python-api/reference/reading-data.md) and [Writing Data](python-api/reference/writing-data.md).

## 4. The catalog from code

`ff.write_catalog_table` saves a frame as a table in the [catalog](visual-editor/catalog/index.md). This example saves an aggregate and reads it back with SQL. `read_catalog_sql` comes from `flowfile_frame`, not `ff`:

```python
--8<-- "docs/examples/catalog_analysis.py:example"
```

See also [Catalog References](python-api/reference/catalog-references.md).

## 5. Notebooks

[Notebooks](visual-editor/catalog/notebooks.md) are part of the catalog. Their Python cells run in a Docker [kernel](visual-editor/kernels.md) with the packages you choose, so everyone who opens the notebook has the same environment.

```python
lf = flowfile_ctx.read_catalog_table("sales_by_city")
flowfile_ctx.explore(lf)   # interactive explorer; .display(lf) for the table view
```

[`flowfile_ctx`](visual-editor/kernel-api.md) exists only in notebook cells and [Python Script](visual-editor/nodes/transform.md#python-script) nodes. A normal script uses the `ff.*` functions from [step 4](#4-the-catalog-from-code).

![A catalog notebook open next to the catalog tree: cells with execution counters, one reading a catalog table via flowfile_ctx, and the interactive explorer rendering below.](../assets/images/guides/notebooks/catalog-notebook.png)

## 6. Expressions and formulas


- **[Polars-style expressions](python-api/concepts/expressions.md)**: `ff.col`, `when/then`, `.str`, `.dt`, `.list`. When an expression has a formula form, it becomes an editable Formula or Filter node: `ff.col("amount") > 100` becomes `[amount] > 100`, `&` and `|` become `and` and `or`, and casts and the `.str` and `.dt` methods become formula functions. Otherwise it becomes a code node. See [which operations become which node](python-api/concepts/design-concepts.md#which-operations-become-which-node), and the [operations reference](python-api/reference/flowframe-operations.md) for the differences from Polars.
- **[Formula strings](python-api/concepts/formulas.md)**: `filter(flowfile_formula="[quantity] > 7")`. These always become editable nodes.

## 7. Ship and test it

A flow is saved as a `.yaml` file that you can keep in git and run in CI or cron:

```bash
flowfile run flow pipeline.yaml --param run_date=2026-07-04
```

The exit code is 0 or 1, and no server has to run. A visual flow also [exports as Python](visual-editor/tutorials/code-generator.md). A flow of transformations becomes Polars code without a `flowfile` import, apart from a few nodes that need a small `polars_*` package. A flow that reads or writes through connections keeps an `ff` import.

---

**Start here:** run the pipeline in step 1, then follow the [Python API quickstart](python-api/quickstart.md). The [reference](python-api/reference/index.md) lists every function.
