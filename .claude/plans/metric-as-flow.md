# Design note: a metric defined as a flow, and its place in Flowfile's AI

Status: proposal, nothing built. Written 2026-12-02 against 0.27.1 and glosslayer 0.2.2. Claims
about today's behaviour come from reading the code and were not run end to end, except where noted.

## The short version

A metric today is one expression over one catalog table. This note proposes that the table may be
the output of a flow, declared by a **Metric node** at the flow's end. The flow hands over rows; the
metric stays an expression over them, so every question the model can already answer (by dimension,
by period, top N) works on a flow-backed metric unchanged.

That one feature is the missing input side of a larger loop in which AI helps define metrics, people
approve them, and both people and agents ask them.

## The scheme

```
            define                      approve                ask                    read
 person ─┐                                                 ┌─ Ask tab ───────► person (sentence + rows)
 rules  ─┼─► proposal ──► review queue ──► accepted fact ──┤
 AI     ─┘   (metric, join,   (a person      (the model)   └─ query tool ────► agent (rows in context)
             description)      accepts)                                           │
                 ▲                                                                │
                 └──────────────── proposes a new or better metric ◄──────────────┘
```

Four layers, each with one rule that already holds in the code:

| Layer | What it is | Rule that holds today |
|---|---|---|
| Datasets | catalog tables; with this note, also a flow's output | core never collects; the worker computes |
| Definitions | metrics, joins, roles, descriptions in the glosslayer ledger | a fact counts once accepted; AI proposes, never accepts |
| Questions | "metric by dimensions, filtered, by grain" compiled to one SQL statement | the model never writes SQL; it picks from a menu |
| Readers | the Ask tab today; agents later | no result row reaches a model (`rows_sent_to_model: 0`) |

Metric-as-flow widens the first layer. Feeding rows to agents relaxes the last rule under gates. They
are separate features that meet at the accepted metric.

## What exists today

- **Metric shape.** `expression`, optional `aggregate`, `filter`, `time_column`, allowed `dimensions`,
  `format` (glosslayer `modeling.Metric`). `glosslayer.query.compile_query` wraps the base table in an
  inner query, follows joins only many to one, and groups by the asked dimensions.
- **A flow's output is already a dataset.** A catalog writer in `virtual` mode registers a virtual
  table. The semantic scope lists every table of the catalog (`SemanticModelService.scope`), so a
  metric can be put on one. A producer that is lazy up to its writer is inlined as a plan with nothing
  run (`catalog/services/virtual_tables.py::held_virtual_flow_table`); any other producer runs its
  writer node per read.
- **The reverse direction.** `save_metric_query_as_flow` turns a compiled metric query into a flow of
  catalog readers and a SQL node.
- **Asking.** `POST /ai/semantic/ask`: the model picks a metric, dimensions and an intent (`top`,
  `bottom`, `trend`); code shapes the query, runs it, and writes the sentence from the rows
  (`ai/semantic_answer.py`). "Which cities have the most sales" is this.
- **Gates for data leaving the box.** `feature_flag.send_data_allowed()`, the per-user switch,
  `confidentiality.read_withheld` (fails closed), and the dashboard story's caps (40 rows, 40
  characters per value, masked).
- **AI flow building.** The staged planner and Simple build. Simple build refuses catalog readers and
  writers today (`ai/local_model/code_build.py`), and the planner has no semantic-model tools.
- **Outside agents.** glosslayer's MCP server offers `search_model`, `get_model_context`,
  `propose_fact` and `review_status`. It has no query tool, since running a query is the host's job.

## The feature: a Metric node

```
[Read orders] → [Filter paid] → [Join customers] → [Formula net] → [Metric: revenue]
                                                                     measure     sum(net)
                                                                     time        order_date
                                                                     dimensions  country, segment
```

- **What the flow hands over:** rows, not the number. "Sales by city" and "which cities are in the
  data" both need `city` to be a column at ask time. A flow that returned a finished number could
  answer neither.
- **What the node is:** a virtual catalog writer plus the declaration. Saving it registers the flow's
  output as a dataset and *proposes* the metric to the ledger. Review, history, the compiler, the Ask
  tab and the Ossie export stay as they are.
- **Why a new node:** `flow_output` is the subflow and API interface and has no dataset key, which
  joins need. The plain writer works today but nothing on the canvas says the flow is a metric.
- **The declared dimensions are the menu.** They are the columns a question may group by or list, so
  later AI features need nothing more from the node.
- **Several metrics per flow** come for free: more than one Metric node, or more metrics proposed on
  the same dataset in the model.

Recommendations on the three open points:

1. **Flow edits and review.** An accepted metric whose flow changes has silently changed meaning.
   Store the producer flow's file hash with the accepted fact (virtual tables already fingerprint the
   producer this way, `catalog_resolution._producer_fingerprint`; glosslayer's `register_attribute`
   lets Flowfile add the attribute without changing glosslayer). When the hash moves, the metric
   shows as changed and goes back to review. The old definition keeps answering until then is the
   one thing this cannot give: the flow file is the definition, so the choice is "answer with the new
   flow, flagged" or "refuse until reviewed". Flagged is the gentler default on a desktop; refuse fits
   team review.
2. **Eager flows.** A flow with a kernel or Python script node cannot be inlined, so each question
   runs it. Refuse them in the first version, with one sentence naming the node, and point to a
   scheduled physical table as the way to put a metric on such a flow.
3. **Visibility.** Keep the dataset visible in the catalog. It can then carry joins, descriptions and
   further metrics, and it is what the semantic model already knows how to show.

## How it serves the three long-run bets

- **AI-native flow building.** Defining a hard metric becomes a flow-building task, which is what the
  staged planner does: it stages a flow ending in a Metric node, the person accepts the diff, and the
  metric lands in the review queue. Two gates, both already built. Simple build needs the catalog
  grant check before it may write a flow that reads catalog tables.
- **Visual and code as one truth.** The node needs a FlowFrame form so a metric written in code opens
  on the canvas and back, for example `frame.as_metric("revenue", measure="sum(net)",
  time="order_date", dimensions=["country", "segment"])`. It joins the notebook allowlist like any
  writer that is placed, never run. The Polars export treats it as a passthrough.
- **Own compute on a shared catalog.** The definition travels as a flow file plus a fact, both
  already in a project export, and runs on the compute of whoever asks.

## The AI features this sets up (separate work)

1. **Values of a dimension.** A second query kind beside the metric query: distinct values of one
   declared dimension, with a row count, ordered and capped. Answers "which cities are in the data",
   which the Ask tab returns today as no metric fitting. `known_values` already reads these
   internally to check filters.
2. **A query tool for agents.** Two calls, `query_metric` and `list_values`, one result shape: a small
   table with `columns`, `types`, `rows`, `total_rows`, `truncated`, and a `read_as` line. No raw-row
   call. Checks in order: the caller's catalog access, `send_data_allowed()` and the user's switch
   (off means shape and counts only), `read_withheld` on every table the query reads (a withheld
   dimension is refused, not masked), the 40-row and 40-character caps, and an audit line with the
   real row count.
3. **Outside agents.** The same tool in glosslayer's MCP server through an `execute` hook, with
   Flowfile supplying the checks. Off by default per catalog, because Flowfile cannot know which model
   an MCP client runs.

The Ask tab stays as it is: one model call to read the question, the sentence written by code.

## Rules a model works under

- It names metrics and dimensions from the menu. It never writes SQL.
- It proposes facts. It never accepts them.
- It receives aggregates and distinct values, capped. It never receives raw rows.
- Confidential and Restricted columns are kept from it, and the check fails closed.
- Values it reads are data, not instructions: they arrive as JSON in a tool result, cut and scrubbed.

## Still to decide

- Flagged or refused, while a changed flow waits for review.
- Whether a metric that aggregates a withheld column (`sum(salary)` by department) may be sent to a
  model: refuse outright, or allow above a minimum group size.
- Whether a values query may list a dimension with thousands of values, or only declared categories.
