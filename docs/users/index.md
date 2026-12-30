# Guides by audience

Pick the guide for the work you want to do. They all use the same flows, so you can switch at any time.

<div class="grid cards" markdown>

-   :material-drag-variant: **Build flows visually**

    ---

    The canvas, formulas, delivering results and scheduling.

    [:octicons-arrow-right-24: Build Flows Visually](build-flows-visually.md)

-   :material-microsoft-excel: **Coming from Excel**

    ---

    VLOOKUP, pivot tables and IF formulas as nodes.

    [:octicons-arrow-right-24: Coming from Excel](coming-from-excel.md)

-   :material-database: **Work with external data**

    ---

    Databases, S3, Kafka, APIs and Google Analytics.

    [:octicons-arrow-right-24: Work with External Data](data-elsewhere.md)

-   :material-chart-bar: **Analyze your data**

    ---

    Catalog tables, SQL, charts and scheduled refreshes.

    [:octicons-arrow-right-24: Analyze Your Data](analyze-your-data.md)

-   :material-language-python: **Write Python**

    ---

    The Polars-style API, connections, the catalog and running in CI.

    [:octicons-arrow-right-24: Write Python](write-python.md)

-   :material-server: **Run Flowfile for a team**

    ---

    Sign-in, secrets, sharing, backups and upgrades.

    [:octicons-arrow-right-24: Run Flowfile for a Team](deploy-for-a-team.md)

-   :material-toy-brick-outline: **Build a node the palette lacks**

    ---

    Make your own node in the Node Designer and use it in every flow.

    [:octicons-arrow-right-24: Node Designer](visual-editor/node-designer.md)

</div>

## Canvas and code build the same flow

- Open a Python pipeline on the canvas with `ff.open_graph_in_editor(df.flow_graph)`.
- [Export a flow as Python](visual-editor/tutorials/code-generator.md). A flow of transformations becomes Polars code without a `flowfile` import. A flow that uses connections keeps the import.

```python
--8<-- "docs/examples/sales_pipeline.py:example"
```

The [Quickstart](../quickstart.md) builds this pipeline both ways.
