# Python API

Build pipelines in Python with an API that follows Polars. Every pipeline also opens in the visual editor.

Install the [Python package](../deployment/python.md) to use it. It is not part of [Flowfile Lite](../deployment/lite.md).

A `FlowFrame` works like a Polars `LazyFrame`, with the same expressions (`ff.col`, `ff.when`, `.str`, `.dt`). Flowfile adds connections to databases and cloud storage, the catalog, and the visual editor.

## Quick example

```python
--8<-- "docs/examples/sales_pipeline.py:example"
```

`result.collect()` runs it. `ff.open_graph_in_editor(result.flow_graph)` opens it on the canvas; see [Visual UI Integration](reference/visual-ui.md).

## Documentation

### [Quick Start](quickstart.md)
Install the package and build your first pipeline.

### [Core Concepts](concepts/index.md)

- [FlowFrame and FlowGraph](concepts/design-concepts.md) — how code becomes a flow
- [Expressions](concepts/expressions.md) — Polars-style column operations
- [Formulas in Python](concepts/formulas.md) — methods that accept the [formula language](../formulas/index.md)

### [API Reference](reference/index.md)

- [Reading Data](reference/reading-data.md)
- [Writing Data](reference/writing-data.md)
- [Data Types](reference/data-types.md)
- [DataFrame Operations](reference/flowframe-operations.md)
- [Aggregations](reference/aggregations.md)
- [Joins](reference/joins.md)
- [Cloud Storage](reference/cloud-connections.md)
- [Visual UI Integration](reference/visual-ui.md)
- [Catalog References](reference/catalog-references.md)
- [Native Node Classes](reference/native-nodes.md)

### [Tutorials](tutorials/index.md)

Ten short lessons, from a first pipeline to running it in production.
