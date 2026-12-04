# AI Assistant

Flowfile integrates with LLMs to help you **build, document, and debug** pipelines in plain language. Describe a transformation and the agent builds it; ask the assistant to write the docs for a flow you just shipped; turn a red run into a one-paragraph diagnosis. Every suggestion is grounded in the live node graph, so the model references the columns and node types you actually have — not what it imagines.

!!! info "Not in Flowfile Lite"
    The AI Assistant requires the full desktop/server build. The browser-only [Flowfile Lite](../users/deployment/lite.md) edition does not include any AI features.

![Flowfile AI Assistant in action](../assets/images/ai/ai-overview.gif)

How a change lands depends on the surface:

- **Stage-and-review** (`Staged` and `Single-shot full` agent variants, Cmd+K) bundles edits into a `GraphDiff`. Nothing touches your flow until you click *Accept*; one accepted diff = one undo point.
- **Live (REPL)** (default agent variant) applies each step immediately, runs the affected subgraph, and feeds the runtime observation back to the model. Failed steps are auto-undone; there is no staged diff.
- **Inline ✨ actions** skip the diff layer: *Explain* is read-only, *Add description* writes straight to the node's `description` once streaming finishes, and *Regenerate code* shows the new snippet for manual copy-paste.
- **Read-only surfaces** (Chat, Lineage Q&A, Fix With AI, Generate Documentation) never propose graph mutations.

No hosted Flowfile service — bring your own key (Anthropic, OpenAI, Google, Groq, OpenRouter, or a local Ollama), or run the built-in [on-device model](providers.md#on-device-model-no-key-required) without a key. See [Provider Setup](providers.md).

---

## Feature catalog

### Chat (read-only Q&A)

Make sense of a flow without touching it. Ask in plain English — *"What does node 5 do?"*, *"Why is the join producing duplicates?"*, *"Walk me through this pipeline."* The model sees the node graph, settings, and predicted schemas of the focused flow, and grounds answers in those. Chat never edits the graph.

Pin attention by selecting one or more nodes before sending, or by adding `@flow` to pin the whole graph (the default when nothing else is selected). Each chat call streams tokens over SSE with periodic keepalives so long thinking doesn't look like a hang.

### Agent (multi-step builder)

Describe an end-to-end pipeline in one sentence and the Agent builds it — reading the file, joining the lookup, aggregating, all in order. Switch the drawer toggle to *Agent*, type something like *"Read sales.csv, filter to Q4, join with customers on customer_id, aggregate revenue by month"*, and the agent walks the plan one tool call at a time.

The **Agent variant** picker under **Settings → AI → Assistant** selects execution mode (greyed out while On-device AI is the provider, with a note explaining that the agent needs a tool-capable provider):

- **Live (REPL)** *(default)* — each step applies immediately, the affected subgraph runs (Performance) or samples (Development), and the runtime observation feeds back to the model. Failed steps auto-undo and retry. No diff to accept — the canvas is the running record. Higher latency per step because each one does real work.
- **Staged** — small/local-model-friendly. A tightly-scoped state machine makes one decision per LLM round and bundles proposals into a `GraphDiff` for **Accept** (atomic, one undo point) or **Reject** with an optional note that becomes context for the next attempt.
- **Single-shot full** — big-model mode (the provider's strongest tool-capable model for the `agent_complex` surface). Exposes the full tool catalog in one call. Same staged-diff review flow.

The **Verify plan completion** checkbox adds one extra LLM round after the agent decides it's done, to walk its plan as a checklist — catches multi-step plans that terminate after step 1.

![Agent variant picker and Verify-plan-completion checkbox](../assets/images/ai/agent_variants_settings.png)

Every variant shows fine-grained progress (*"Step 1/4: classifying intent"*, etc.) and supports follow-up messages after completion. Internals: [AI Integration Architecture](../for-developers/ai-architecture.md#the-planner-state-machine).

### Simple build (one message, one flow)

The lightest way to start a flow, and the one that works on every provider including On-device AI: switch the drawer to *Simple build*, describe the pipeline in one message, and the reply carries an **Add to canvas** button that inserts the whole flow as one undo step.

Under the hood the model writes the flow as **FlowFrame code**, Flowfile's Python dialect, the same code the Notebook pane shows for any flow:

```python
import flowfile as ff
orders = ff.read_csv("orders.csv")
paid = orders.filter(ff.col("status") == "paid")
totals = paid.group_by(["city"]).agg(ff.col("amount").sum().alias("total"))
```

Models have seen far more code of this shape than Flowfile's node settings, so the result comes back faster and more often correct, especially from a small model. Flowfile **never runs that code**: it reads it the way the notebook sync does and places one node per step. Anything outside the dialect is refused before it is read at all: writers (`write_*`, `sink_*`), `collect()`, code nodes (`polars_code`, `sql`, Python scripts), database, cloud, catalog and Kafka sources, and plain Python (`def`, loops, other imports). A refused line goes back to the model once for a rewrite; if that fails too, the chat shows the message, the script and the offending line. The script behind a successful build sits collapsed under **Generated code** in the bubble.

Once nodes are on the canvas, Simple build continues from them: the model sees the current flow as the same code (one line per step, with the columns each step produces) and writes only the new steps, which are inserted wired to the nodes they build on. So *"keep only hans"* after a table lands as a Filter under that table, and *"join customers.xlsx on customer_id"* adds the read and the join to the existing chain. A build you did not add to the canvas is not part of that context; the next message starts from what is on the canvas.

Attach the destination (a writer node) after inserting; Simple build never creates one. **Settings → AI → Assistant → Simple build** switches the model back to writing node settings as JSON, the behaviour of earlier releases.

### Auto routing (chat ↔ agent)

With the drawer mode toggle set to *Auto* (default), each message hits a lightweight intent classifier first. Clear *editing* intent (*"add a filter for Q4 orders"*) auto-promotes to the Agent with a banner explaining the switch; pure questions stay in chat. The classifier runs on a small fast model (Haiku / Flash / 4.1-mini) so the round-trip is nearly invisible. Pin to *Chat* or *Agent* explicitly to bypass routing.

![Send-mode dropdown — Chat / Auto-agent / Agent](../assets/images/ai/send_mode_dropdown.png)

### Cmd+K command palette

Quick edits without a conversation. Hit **⌘K** / **Ctrl+K**, type a single instruction (*"add a sort node by date desc"*), and the AI stages a `GraphDiff` for review. Same staging/diff/accept machinery as the Agent.

### Inline ✨ actions on a node

Single-node fixes from the node's ✨ popover:

- **Explain** — streams a plain-language description of what the node does in context. Read-only.
- **Add description** — generates a one-sentence imperative description and **writes it directly to the node's `description` field**. Undo to revert.
- **Regenerate code** *(code-bearing nodes only: `polars_code`, `python_script`, `sql_query`)* — rewrites the snippet and streams it to the drawer for manual **copy-paste**. Existing code is never overwritten automatically.

All three are read-only at the LLM layer (no tool-calling), so the model cannot propose graph mutations through this surface.

![Inline ✨ actions popover — Explain / Add description (and Regenerate code on code-bearing nodes)](../assets/images/ai/inline_actions_menu.png)

### Formula and join-key autocomplete

Background completion while editing *Formula* or *Join* settings — formula suggestions reference the actual upstream schema; join-key suggestions pair columns by name and type. Short timeout keeps the panel responsive; on timeout, parse error, or hallucinated columns it falls back to static completions and marks the result as `degraded`.

### Ghost-node suggestions

Hover over an empty edge stub off a node to see instant next-step suggestions (*"filter, join, aggregate"*). Tuned for sub-second responses; Anthropic's Haiku is the canonical default.

### Lineage Q&A

Debug intermittent failures or perf regressions across runs without scrolling the run report. In the lineage panel ask *"Why did node 5 fail in the last 3 runs?"* or *"Which nodes have been getting slower?"*. The model gets the last N runs' metadata (start/end times, success/failure, per-node runtimes and errors) plus the live flow schema. Scope to a node or the whole flow; answers stream.

### "Fix With AI" on a failed run

When a node fails, the run report's **Fix With AI** button streams a diagnosis — what went wrong, the input schema, what the error implies, and a suggested fix. Offered as text so you stay in control; for automated application, hand the same report to the Agent.

### Generate Documentation

Streams a markdown spec for every node (what it does, input/output schemas, key settings). Drop into a wiki, README, or runbook.

### Dashboard page from a question

In the Catalog's **Dashboards** tab, **Build with AI** (beside **New dashboard**, and in the dashboard editor's toolbar) builds a whole dashboard page. Select up to six catalog tables or saved queries, ask a question, and press **Build page**. The list is grouped by schema; **Show** above it narrows it to one catalog or schema, and **Add all** then selects everything it shows. To start from the catalog tree instead, Cmd-click (Ctrl-click on Windows and Linux) the tables you want, or Shift-click a range within a schema, then right-click one of them and choose **Build dashboard with AI**, or press **Build dashboard** in the bar above the tree. A new dashboard opens with those tables selected. The build runs in three stages, each shown as it happens:

1. **Plan.** The model reads a profile of every selected table and plans a title, up to four KPIs and up to eight charts, each with what it is there to test. When the question asks to filter by something ("…that I can filter per month", "for a region I pick"), it also plans up to three dashboard filters.
2. **Build.** Each chart is built the way the chart builder's prompt bar builds one, a few at a time. Each chart reads one of the selected tables; to chart two tables together, save a query that joins them and select it.
3. **Write.** Flowfile runs each built chart's query and reads the result: the highest and lowest group of every measure, the KPI values, and for a scatter of two number columns their correlation. The model writes the page from those numbers: a summary that answers the question, the order of the charts, one finding per chart, and which charts to leave off.

A planned filter becomes an ordinary dashboard filter in the strip above the page: a date column gives a period picker (the way to filter per month, week or year), a text column a list of values, a number column a range. It starts empty and reaches the page's tiles that read its table; on a dashboard that already holds tiles it targets only the new page's tiles.

The page lands as one undo step: on the dashboard itself when it is empty, otherwise on a new tab named after the page. A new dashboard takes the page's title as its name. The charts of the page belong to the dashboard: they stay out of the Charts list, and a build you undo or replace takes its charts with it when you leave the editor (see [Charts that belong to a dashboard](../users/visual-editor/catalog/visualizations.md#charts-that-belong-to-a-dashboard)). The dialog then lists the relations that were measured, the charts that were built and left off with the reason, and the charts that could not be built. Each chart's finding is the note behind the ⓘ on its tile.

A relation the data does not support is reported as such ("no linear relation (r = 0.04)"), not left out silently. Only aggregated results are read: a chart of raw rows contributes no rows, only the correlation of its two columns.

With **Send data values** off under Settings → AI → Assistant (or `FLOWFILE_AI_SEND_DATA=0` on the server), the model gets table and column names and types only, no query is run for it, and the page's text describes each chart without stating what it shows; the summary tile says so.

The plan and the text run on the **Dashboards** model under Settings → AI → Assistant, the charts on the **Charts** model; both default to the main model.

---

## AI in semantic models

A [semantic model](../users/visual-editor/catalog/semantic-models.md) records what a schema's columns, joins and metrics mean. Three things use AI:

- **Draft.** **Suggest** proposes column roles, joins and metrics from rules, with no AI. With AI usable, the model also writes the descriptions and metric names, one small call per table.
- **Ask.** A question box in the **Ask** tab turns a sentence into a query of one approved metric. The model only picks from the approved metrics and the dimensions listed for them; it never writes SQL.
- **Specific suggestions.** The header's **Suggest** box, with words in it (and the **Suggest joins / metrics / descriptions and roles** buttons of each tab), asks the model for exactly what a person writes, such as "a metric for average order value" or other words for a column. Flowfile checks every suggestion before storing it: names against the catalog, metrics compiled and tried, joins measured (turned round when reversed, refused when they would multiply rows), and sends what fails back once; see [Ask for something specific](../users/visual-editor/catalog/semantic-models.md#ask-for-something-specific).

All three are sized for the small [on-device model](providers.md#on-device-model-no-key-required), which is the default and is offered in the panel when no AI is set up. Two per-task choices under Settings → AI → Assistant pick the model: **Semantic model: questions** (Ask) and **Semantic model: suggestions** (Draft and specific suggestions); both can also be changed from the question box and the request box ("Uses … · Change"). AI facts wait in **Review**. Flowfile checks the model's query against the semantic model and the data (the metric, its groupings, filter columns and values, the time grain), not against the question's wording, and states which query ran; the distinct values used for checking filter values stay in Flowfile and are not sent to the model. Columns marked Confidential or Restricted in a semantic model are kept from every AI surface that reads catalog tables (the draft and question box, the chart prompt bar, the dashboard builder and its story): the model gets their name and type only, whatever the **Send data values** setting says. Result rows are never sent to the model, and each draft and answer is recorded in the AI audit log. With **Send data values** off, the draft receives names and types only.

---

## Diff preview & accept/reject

Cmd+K and the *Staged* / *Single-shot full* agent variants route edits through a `GraphDiff` review:

- The diff panel renders bundled changes — added nodes, modified settings, deleted edges — next to the live canvas.
- **Accept** applies atomically as one undo point. Hit Undo and the whole diff reverts.
- **Reject** discards the diff. For agent sessions, the reject reason (free-text) becomes context for the next round, so you correct course without retyping the prompt.
- **Drift detection**: if you edit the canvas manually while a diff is pending, the agent pauses and asks you to *Resume* or *Discard* rather than silently applying over your changes.

The **Live (REPL)** variant and Inline ✨ actions skip this layer. Drift detection still protects staged variants if you switch between them mid-session.

![Diff preview panel with staged operations and Accept / Reject buttons](../assets/images/ai/diff_preview.png)

---

## What flow data is shared with the LLM

Each surface sends a context-aware slice of the live `FlowGraph` plus the provider and model defaults from **Settings → AI**.

### Default — sent on every call

- **Subgraph structure**: BFS upstream walk from the focused/pinned node(s). Per node: `node_id`, `node_type`, **settings** (column names, file paths, formulas, code blocks), and the **predicted output schema** when one can be computed without running the node.
- **The whole flow** when nothing is focused — chat auto-pins `@flow` by default.
- **Recent run metadata** (Lineage Q&A only): start/end times, success/failure, per-node runtimes and errors for the last N runs (capped at 50). Not sent on other surfaces.

### Never sent — by construction

- **Raw data**. Settings and predicted column types only — never row values.
- **Database / cloud-storage contents**. Predicted schemas only; never bytes behind a CSV, S3 object, or DB table.
- **Your provider API key**. Fernet-encrypted in the Flowfile DB; decrypted only inside the request to the provider, never echoed into the prompt.
- **Other users' flows or sessions**. Each session is scoped to one user + one `flow_id`.

### What you control

In the drawer, per conversation:

- **Focus / pinning** — select nodes on the canvas before sending to scope the prompt to that subgraph (BFS upstream); add `@flow` in the message to pin the whole graph (default when nothing else is selected).
- **Send mode** — *Chat*, *Agent*, or *Auto* (see [Auto routing](#auto-routing-chat-agent)).
- **Provider and model** — the gear button is a quick switcher for the same default set under Settings → AI; changing it here changes it for every AI feature.

Under **Settings → AI → Assistant**, for every AI feature on this device:

- **Default provider and model**, plus an optional model of its own for single tasks (charts, dashboards, schedule text, settings suggestions).
- **Agent variant** — *Live (REPL)*, *Staged*, or *Single-shot full* (see [Agent](#agent-multi-step-builder)).
- **Verify plan completion** — extra LLM round at the end of an agent run for self-check.

These preferences are saved in the browser or desktop app, not per flow, so they follow you across flows on the same device. API keys are saved on the server for your account (see [Provider Setup](providers.md)).

---

## Where to next

- [Provider Setup (BYOK)](providers.md) — pick a provider, plug in a key, set per-surface model preferences.
- [AI Integration Architecture](../for-developers/ai-architecture.md) — for developers extending the AI subsystem or debugging model behavior.
