# Building Flows

This page covers the canvas mechanics: creating a flow, adding and connecting nodes, running, and saving. For a complete worked pipeline, follow the [Quickstart](../../quickstart.md#your-first-flow-visually) — or open the finished [sales pipeline in your browser](https://demo.flowfile.org), no install needed.

## The interface

![Flowfile Interface Overview](../../assets/images/ui/full_ui.png){ width="800px" }

- **Left sidebar** — the node palette, grouped into seven categories ([full reference](nodes/index.md))
- **Center canvas** — the flow itself
- **Right sidebar** — settings for the selected node
- **Bottom panel** — data preview for the selected node

| Canvas control | Action |
|---|---|
| Mouse wheel | Zoom |
| Drag empty canvas | Pan |
| Shift + drag | Select multiple nodes |
| Alt + click (also ⌘ + click on macOS, Ctrl + click elsewhere) | Add a node to the selection, or remove it |
| Right-click | Context menu; add notes to the canvas |

## Create a flow

1. Click **+** after the flow tabs and choose **New flow** (`Cmd/Ctrl+N`). The same menu opens a flow, creates one at a location you pick, or imports an Alteryx workflow.
2. An empty canvas opens.
3. **Save** writes it as a `.yaml` file (`.json` also supported) — plain text that diffs and versions cleanly in Git. Legacy `.flowfile` files still open; re-save to convert.

## Add and connect nodes

1. Drag a node from the left sidebar onto the canvas.
2. Drag from a node's output handle to the next node's input to connect them.
3. Click a node to configure it in the right sidebar — alongside each node's own settings there is a shared **General Settings** tab with the node's description, its reference name (used for edge labels, see below), a toggle to cache its result between runs, and the backend it runs on. Clicking the canvas or another node, or minimizing the panel, saves it first; if the settings cannot be saved, the panel stays open with a warning, and clicking away again discards the unsaved changes.

![Node settings panel for a Formula node](../../assets/images/ui/node_settings_formula.gif)

## Run

1. Click **Run** in the top toolbar. An open settings panel is saved first; if its settings cannot be saved, the flow does not start and a notification says so.
2. Each node shows how its run went with a dot: blue while it runs, green when it succeeded, red when it failed, orange when its settings need a look, grey when it has not run yet. A failed node also gets a red ring. A hollow grey ring means the node was deliberately skipped behind a closed [Gate](nodes/combine.md#gate) — a successful outcome, not an error. Hover a dot to read what happened.
3. When the panel at the bottom is closed, a run opens it on **Results**; an open panel keeps the tab you are on. Its header shows how the run ended and how long it took on every tab, for example *Flow finished · 5 nodes · 4.2 s* or *Stopped at Formula · 1.8 s*; the same summary sits on the panel's button in the top toolbar while the panel is closed.

The bottom panel has three tabs:

- **Results** — how long the flow ran and how it ended, then every node in run order with its time. A failed node opens in place: what went wrong in plain words, **Edit settings**, **View input**, **Fix with AI**, **View logs** and **Show error text**. Nodes that did not run because of it are counted below the list. Clicking a red node on the canvas keeps Results open on its failure while its settings open on the right.
- **Data** — click a node to see its data. With the panel closed, double-click a node to open it. When the node failed, the reason shows there too.
- **Logs** — the flow's log, live while the flow runs: which node wrote each line, what it did, how long it took, and on the last line how the run ended. Pick one or more nodes under **All nodes** to see only their lines, or click the filter icon that appears when you point at a line; the pick stays on when you run again. The **errors** and **warnings** buttons keep only those, and the search box finds text in any line, a node's name, a level or a time such as `14:03`. A long plan is folded under its first line. **View logs** on a node in Results shows only that node's lines, at its first error if it failed; untick **Only lines from** to see the lines around them.

On a wide panel, Results shows the log or a node's data beside it. Click a node, or **Preview data** on its row, to see its data there; the **Logs** and **Data** buttons in the panel's header switch between the two, and pressing the lit one closes that side.

**Full table** in the same header shows that node's table over the whole canvas; **Exit full table** brings back the panel as it was.

The preview's status bar has **Copy** and **Download CSV**. Copy puts the selected rows, or the node's result, on the clipboard as tab-separated text that pastes into Excel or Google Sheets; it is capped at 10,000 rows and 100,000 cells (rows × columns). Download CSV saves up to 10,000 rows; to export a full result, add a [Write data](nodes/output.md) node. Copying the result or downloading needs a run with the node's current settings and cannot include list or struct columns.

In **Development** mode every node's data is available for preview after a run. A new flow starts in **Performance** mode, the default; switch to **Development** while you build it. In **Performance** mode only the steps needed for outputs execute, and the query optimizer works across nodes.

## Describe a flow

A description says what a flow does and which questions it answers, for people and for the [assistant](../../ai/assistant.md#find-the-right-flow).

1. Click the **About this flow** button (the info icon) at the left end of the toolbar. A panel opens beside the node palette. **Flow settings** has the same description at the top.
2. Click **Write one**, or **Edit** when there already is one. **Draft with AI** writes a first version from the flow's steps for you to change.
3. Click **Apply**, then save the flow. **Undo** takes back an applied change. Closing the flow with text you did not apply asks first.

![The About this flow panel beside the node palette: a description with a summary and two notes, the Edit button beside its heading](../../assets/images/guides/building-flows/about-this-flow-panel.png)

The text is Markdown, at most 10,000 characters. Its first paragraph is the **summary**: the [catalog's lists and filter](catalog/index.md#flow-descriptions) use it, and so does the assistant when it looks for a flow, up to 400 characters. A heading above that paragraph is skipped.

```markdown
Weekly revenue per region, from the raw orders. Shows which region sold most and how that changed since last week.

- Leaves out cancelled orders.
- Amounts are in euros.
```

The description is part of the flow's file, so a flow that is not in the catalog can have one too. For a flow in the catalog, saving also updates the description there.

## Flow settings

The **Flow settings** button (the sliders icon) in the top toolbar opens the flow-level settings:

![Flow Settings modal: Description, Execution Mode, Execution location Auto (default worker), Show details during execution, Parallel workers, and the Display and Parameters sections](../../assets/images/guides/building-flows/flow-settings-modal.png){ width="480px" }

| Setting | Options |
|---|---|
| Description | What the flow does; see [Describe a flow](#describe-a-flow) |
| Execution mode | **Development** (preview everything) / **Performance** (optimized, outputs only) |
| Execution location | **Auto (default worker)**, or a worker added under **Settings → Compute → Backends**, with its last check beside its id |
| Parallel workers | 1–32, default 4 |
| Show details during execution | More granular per-node status during runs |
| Show edge labels | Display each connection's name on the canvas |
| Warn about invalid node settings | Flag nodes whose settings no longer match their input, before you run |

**Execution location** picks the worker the flow runs on:

- **Auto (default worker)** is the worker that comes with Flowfile: on the same machine by default, the worker container in Docker.
- `worker:<name>` is a worker an administrator added on another host under **Settings → Compute → Backends**; any user can pick it. It shows the result of its last check ([Versions and the handshake](../deployment/remote-worker.md#versions-and-the-handshake)).

A flow run from the designer runs on a worker, so a step that runs out of memory fails on its own instead of taking Flowfile down. A flow saved with Local or Remote by an earlier version opens as **Auto**.

![The Execution location picker open in Flow Settings, offering Auto (default worker) and worker:team · Compatible, a worker added on the Backends page with the result of its last check.](../../assets/images/guides/compute/execution-location-picker.png){ width="600px" }

**Parallel workers** sets how many independent steps the worker runs at the same time, so a flow with independent branches finishes in a few *rounds* instead of one step after another. At 1 every step waits its turn.

![The same flow — four Read data inputs, a Group by and a Formula transforming two of them, all merged by Union data — at two Parallel workers settings. With one worker the seven steps run one after another (numbered 1 to 7) and the total-time bar is long; with four workers the four reads run together as round 1, the two transforms as round 2, and Union data as round 3, so the flow finishes in three rounds instead of seven and the total-time bar is far shorter, the rest marked time saved.](../../assets/images/concepts/parallel-workers.svg)

### A node's own backend

A node's **General Settings** tab has a **Compute backend** picker: **Auto (the flow's backend)**, the default, **Default worker**, or one of the workers added on the Backends page, each of those with its last check beside its id. **Manage backends** next to it opens that page. The picker never offers Local. A node's own backend is used only when the deployment has an exchange store ([Nodes on several backends](../deployment/remote-worker.md#nodes-on-several-backends)); otherwise every node runs on the flow's **Execution location**. **API response** has no such setting and runs on the flow's backend.

![A Filter data node's General Settings tab with the Compute backend picker open, offering Auto (the flow's backend), Default worker and worker:team · Compatible, with Manage backends beside it.](../../assets/images/guides/compute/node-compute-backend.png){ width="800px" }

With an exchange store, a node whose backend cannot run it (a worker that does not read local files or `https` URLs, a cluster without the node's operation or plugin) runs on the default worker instead, its data crossing to the other nodes through the store. This holds for a node on **Auto** and for one set to a backend of its own:

- Before you run, the node shows an amber **→ default worker** badge. Its tooltip names the backend that does not support it, and the **Compute backend** setting in its drawer says why, under the picker.
- After the run, the run card lists the nodes that ran on the default worker, and the flow log has a warning for each.
- A node the default worker cannot run either gets a red badge, and the run is refused with both reasons.

Without an exchange store nothing moves: the run is refused, and the message says an exchange store would let such nodes run on the default worker.

After a run, a refused one included, an edge between nodes placed on different backends shows a round badge with two arrows; hover it to see the two nodes. It reflects the last run, so a change of backend shows after the next one. When a crossing is refused (the exchange store could not be used, or the input was above the row limit), the reading node's row on the run report says why.

Each crossing is a copy: the upstream node's whole result is written to the exchange store and read back on the other backend, and the reading node stores its result even in **Performance** mode. Keeping connected nodes on one backend avoids it.

![A Read data node with an amber → default worker badge and a Select data node, joined by an edge with the round crossing badge; its tooltip reads Data copied between backends, Node 1 → Node 2: select, and says node 1's output is written to the exchange store for node 2 to read, which adds time to the run.](../../assets/images/guides/compute/crossing-badge.png){ width="480px" }

### Settings warnings

With **Warn about invalid node settings** on (the default), Flowfile checks each node against the columns its input will actually produce and marks the ones that no longer add up — without running the flow. Two things are flagged:

- Settings that reference a column that is gone, usually after an upstream rename or a column dropped in a Select.
- Formula and filter expressions that cannot run against the input — `[amount] + "x"` on a numeric column, or an advanced filter that does not produce true or false.

An amber dot appears on the node; hover it to see what is wrong. Fix the setting and the dot clears — no run needed.

Nodes that *tolerate* a missing column are never flagged. Select and Dynamic rename skip a column that is no longer there and keep running, and a Join ignores unavailable entries in its column lists — only a missing **join key** breaks the node, so only that warns.

!!! info "Silence is not a clean bill of health"
    The check never guesses. A node stays unmarked whenever its input schema cannot be known without running the flow — downstream of a custom node or Python Script that has to execute once first — and raw Python and SQL nodes are never checked at all. Run the flow to catch what static analysis cannot see.

### Edge labels and Python Script nodes

Each connection's name comes from the source node's **node reference** (default `df_{node_id}`). With edge labels on, the canvas shows the exact name a [Python Script node](kernel-api.md#writing-output-data) uses to read that input:

```python
total_sales = flowfile_ctx.read_input("total_sales")
sales_per_city = flowfile_ctx.read_input("sales_per_city")
```

Python Script nodes likewise publish named outputs with `flowfile_ctx.publish_output(df, "name")`.

## From here

- Open the finished sales pipeline: in-app via **Help & more → Templates**, [as a download](../../assets/flows/sales_pipeline.yaml), or [live in the browser](../../assets/try-sales-pipeline.html).
- [Worked examples](tutorials/index.md) — complete flows with data and expected results.
- [Node reference](nodes/index.md) — every node, per category.
