# Visual Editor

Build data pipelines by connecting nodes on a canvas. Each node does one thing, such as reading a file or joining two tables, and shows its data after a run.

!!! tip "Try it in your browser first"
    [**Flowfile Lite**](../deployment/lite.md) runs in your browser at [demo.flowfile.org](https://demo.flowfile.org), with fewer nodes and no databases, scheduler or AI.

## Three concepts

- **Nodes** do the work. [Data Actions](nodes/index.md) lists every one.
- **Connections** carry the data from one node to the next, left to right.
- **Execution modes** decide what a run calculates. **Development** runs every node and keeps a preview of each. **Performance** runs only what the outputs need, as one optimized query.

To build a first flow, follow the [Quickstart](../../quickstart.md#your-first-flow-visually).

## In this section

<div class="grid cards" markdown>

-   :material-vector-polyline: **[Building Flows](building-flows.md)**

    ---

    Create, connect, configure, run and save.

-   :material-function-variant: **[Formulas](../formulas/index.md)**

    ---

    The language of the Formula and Filter nodes.

-   :material-graph-outline: **[Data Actions](nodes/index.md)**

    ---

    Every node, by task and by name.

-   :material-language-python: **[Sandboxed Python](kernels.md)**

    ---

    Run Python in a Docker container, as a node.

-   :material-toy-brick-outline: **[Node Designer](node-designer.md)**

    ---

    Build your own node, with its own settings form.

-   :material-school-outline: **[Worked Examples](tutorials/index.md)**

    ---

    Complete flows with data and expected results.

</div>

[Settings](settings.md) covers theme and user management.

## Visual or Python?

Both build the same flow: a visual flow [exports to Python](tutorials/code-generator.md), and a [Python pipeline](../python-api/index.md) opens on the canvas.
