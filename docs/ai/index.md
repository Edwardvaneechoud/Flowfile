# AI Assistant

Flowfile uses LLMs to answer questions about your data and to **build, document, and debug** pipelines in plain language. Ask a question of a table and code writes the answer from the result; describe a transformation and the agent builds it; turn a red run into an explanation and a staged fix. This page lists every AI feature, how a change reaches your flow, and what is sent to a model and kept.

!!! info "Not in Flowfile Lite"
    The AI features require the full desktop/server build. The browser-only [Flowfile Lite](../users/deployment/lite.md) edition does not include any of them.

Most of it lives in **[the assistant](assistant.md)**, a panel docked at the right of every page (the **Assistant** button in the top bar, or **⌘K** / **Ctrl+K**): asking files and catalog tables, profiling a table, pasting SQL or Python, explaining a failed run, and the chat, Simple build and agent below. The rest sits where you work: a node's ✨ actions, the run report, the chart builder, the dashboard library and the semantic model.

Every AI place works the same way underneath. It picks its provider and model by one rule ([Provider Setup](providers.md#which-provider-and-model-answer)), answers "AI is not set up" the same way when nothing can answer ([below](#ai-is-not-set-up)), follows the one **Send data values** switch ([What is sent](#what-is-sent-and-what-is-kept)), and shows its result in the same frame: what it was given, as the same pills as the chips above the assistant's box, which model answered, and **Right** / **Not right**.

<!-- IMAGE-PLACEHOLDER-TO-CHANGE: the overview below still shows the old Designer drawer; it should show the assistant dock beside the canvas, a chat reply with its footer, and a staged change -->
![Flowfile AI Assistant in action](../assets/images/ai/ai-overview.gif)

How a change lands depends on the feature:

- **Stage-and-review** (the agent's `Staged` and `Single-shot full` variants, Simple build, Paste SQL or Python, Explain and fix) bundles edits into a `GraphDiff`. Nothing touches your flow until you click *Accept*; one accepted diff = one undo point. A staged code node (Polars Code, SQL Query, Python Script) shows its code in the review panel, and a changed one marks the lines that changed.
- **Live (REPL)** applies transformations, typed-in data and reads of local files at once, runs the affected subgraph, and feeds the runtime observation back to the model. Failed steps are auto-undone. Everything else it may do goes into a change staged for review when the run ends: a code node, a catalog or connection reader, a flow output or API response, a deletion, and a read of a file that is neither on the canvas already nor named in your message.
- **Inline ✨ actions** skip the diff layer: *Explain* is read-only, *Add description* writes straight to the node's `description` once streaming finishes, and *Regenerate code* shows the new snippet for manual copy-paste.
- **Read-only features** (Chat, its answers from your data, What's in this table?, Lineage Q&A, Fix with AI, Generate Documentation) never change your flow.

The AI never adds, changes or deletes a writer, and never adds a Python Script node, on any of these paths, with one exception: asked to save a result, the agent may propose a **Write to Catalog** step that makes a [new catalog table](assistant.md#saving-a-result-as-a-catalog-table). There is no hosted Flowfile service: bring your own key (Anthropic, OpenAI, Google, Groq, OpenRouter, or a local Ollama), or run the built-in [on-device model](providers.md#on-device-model-no-key-required) without a key. See [Provider Setup](providers.md).

---

## Feature catalog

The assistant is one chat. [Its page](assistant.md) covers the panel, how a message is sorted, questions about your data, What's in this table?, Paste SQL or Python, Explain and fix and History. Chat, the agent and Simple build are below; the mode select beside **Send** picks *Auto-agent*, *Chat*, *Agent* or *Simple build*.

### Chat (read-only Q&A)

Make sense of a flow without touching it. Ask in plain English — *"What does node 5 do?"*, *"Why is the join producing duplicates?"*, *"Walk me through this pipeline."* The model sees the node graph, settings, predicted schemas, and any last run error on a failed node, plus a few masked sample values when **Send data values** is on (from steps already in memory or an unrun Read from Catalog step, without running the flow), and grounds answers in those. Chat never edits the graph.

In the Designer the dock's chips are the context: **This flow**, and the nodes selected on the canvas or open in the settings drawer. On other pages the chat reads what the page's chips name ([What the chat sees of the page](assistant.md#what-the-chat-sees-of-the-page)). Removing a chip keeps it out of the next message. Asked which data there is, the chat answers from the catalog you may read: the tables that fit, what each holds and the metrics defined on them ([What the chat knows of the catalog](assistant.md#what-the-chat-knows-of-the-catalog)). Asked what Flowfile can do or where something is, it names the page in the side menu. Adding `@flow` to a message pins the whole graph. Each chat call streams tokens over SSE with periodic keepalives so long thinking doesn't look like a hang.

### Agent (multi-step builder)

Describe an end-to-end pipeline in one sentence and the Agent builds it — reading the file, joining the lookup, aggregating, all in order. Pick *Agent* in the mode select, type something like *"Read sales.csv, filter to Q4, join with customers on customer_id, aggregate revenue by month"*, and the agent works through the plan.

The **Agent variant** picker under **Settings → AI → Assistant**, **Building flows**, selects how it works (greyed out while On-device AI is the provider, with a note explaining that the agent needs a tool-capable provider):

- **Staged** *(default)* — the agent stages its changes for review. With a strong model it first tries to make the whole change **in one step** (below) when no nodes are selected, and for a question about the data that the chat sends to the agent also when they are; otherwise, or when that cannot serve the run, it goes **step by step**: a tightly-scoped state machine makes one decision per LLM round. Either way the result is one `GraphDiff` for **Accept** (atomic, one undo point) or **Reject** with an optional note that becomes context for the next attempt.
- **Live (REPL)** — the steps Live may apply (see above) take effect immediately, the affected subgraph runs (Performance) or samples (Development), and the runtime observation feeds back to the model. Failed steps auto-undo and retry. The rest is staged when the run ends.
- **Single-shot full** — big-model mode (the provider's strongest tool-capable model for the `agent_complex` surface). Exposes the common steps with their settings and the graph tools in one call (not the Staged variant's step tools); every other step, your custom nodes included, is listed by name and the model looks up its settings when it needs it. It has a read-only preview tool (`read_node_preview`) that inspects a few masked sample values from run steps, unrun Read from Catalog steps, or local file Read steps without running the flow. Same staged-diff review flow.

**In one step.** The model is shown the canvas as the [notebook](../users/visual-editor/notebook.md) writes it, as FlowFrame code, and answers with the whole script as it should be after the change. Flowfile reads the script without running it, as the notebook's sync does, and turns the difference into added, changed and removed nodes, staged as one change. A step leaves the flow only when the model says it means to remove it: a step the script leaves out, or turns into a different kind of step, without saying so stays as it is, any rewritten step is added beside it, and the change says how many steps stayed. Changing a step's own settings, such as the value a filter keeps, is still a change. A question about the data that the chat sends to the agent ([Auto routing](#auto-routing)) only adds steps: every step already in the flow stays as it is. With nodes selected on the canvas, the model is told which steps they are. The script passes the same refusals as Simple build. This path serves a flow built from files and transformations and, on a single-user install, one that reads catalog tables: unlike Simple build, the script may then carry the flow's own catalog reads, written as they are, and no other, so the change never adds or changes a Read from Catalog step, and removes one only when the model says it means to. A Polars code, SQL, union or fuzzy match step, or a file writer, stands in the script as one fixed line the model cannot see into or change; a request about that step takes the steps instead. A canvas holding a database, cloud or other stored-connection reader or writer, a Python script or a custom node takes the steps too, and so does a Read from Catalog step on a server with several users, or one that reads a virtual table, a table of a catalog kept elsewhere or a table Flowfile cannot check. So does a run with **Send data values** off or a column kept back from AI, since this path sends the flow's settings as they are. A request that needs a step the script has no call for (stacking tables, a fuzzy match, a running total, a custom node), or a script that still does not build after one repair round, goes on as **Single-shot full** does, with every step at hand and the change still staged, and so does a canvas this path cannot take, except where values are off or a column is kept back.

Beside the flow the model is told what the flow's sources hold, and the files your message names by their path: each column's type, a few of its values, its lowest and highest, how many are missing and whether a value repeats. Flowfile reads at most the first 200,000 rows of a source for this, masks email addresses, phone and card numbers, and leaves a source out when it takes too long. With **Send data values** off, only the names and types of a file you name go. Before a change is shown, Flowfile works out the columns of every step in it, and a step that cannot run goes back to the model first. The run's working line says which it is ("Working on it in one step", "Working on it step by step"), and a fall-back says why.

Which models count as strong is a short list of model families in `flowfile_core/flowfile_core/ai/providers/strength.py` (as of 2026-12: OpenAI's `gpt-6-luna`, Anthropic's Claude Opus and Sonnet, Google's Gemini 2.5 Pro); every other model, and every model running on your own machine (the on-device model, Ollama), takes the steps.

The **Verify plan completion** checkbox adds one extra LLM round after the agent decides it's done, to walk its plan as a checklist — catches multi-step plans that terminate after step 1.

![Agent variant picker and Verify-plan-completion checkbox](../assets/images/ai/agent_variants_settings.png)

Every variant shows its progress and supports follow-up messages after completion. A run that stages nothing ends with "Nothing to stage.", followed by the model's words, formatted as a reply is, when the run has not shown them already; when a script written in one step changed nothing, Flowfile's own sentence follows instead (such as "The model wrote the flow back as it stands."), and when the model sent the flow back exactly as it stands and said why, its reason follows under that sentence, after "The model says:". When a run going step by step answers in words instead of adding a step, or ends by asking you something, that sentence shows once, formatted the same way. On a single-user install, a run the chat started for a question about the data that stages nothing and asks nothing back offers **Answer from the tables instead**, which answers the question with an answer card ([The Assistant](assistant.md#how-a-message-is-answered)). Internals: [AI Integration Architecture](../for-developers/ai-architecture.md#the-planner-state-machine).

### Simple build (one message, one flow)

The lightest way to start a flow, and the one that works on every provider including On-device AI: pick *Simple build* in the mode select, describe the pipeline in one message, and the reply carries an **Add to canvas** button that inserts the whole flow as one undo step.

Under the hood the model writes the flow as **FlowFrame code**, Flowfile's Python dialect, the same code the Notebook pane shows for any flow:

```python
import flowfile as ff
orders = ff.read_csv("orders.csv")
paid = orders.filter(ff.col("status") == "paid")
totals = paid.group_by(["city"]).agg(ff.col("amount").sum().alias("total"))
```

Models have seen far more code of this shape than Flowfile's node settings, so the result comes back faster and more often correct, especially from a small model. Flowfile **never runs that code**: it reads it the way the notebook sync does and places one node per step. Anything outside the dialect is refused before it is read at all: writers (`write_*`, `sink_*`), `collect()`, code nodes (`polars_code`, `sql`, Python scripts), database, cloud, catalog and Kafka sources, and plain Python (`def`, loops, other imports). A refused line goes back to the model once for a rewrite; if that fails too, the chat shows the message, the script and the offending line. The script behind a successful build sits collapsed under **Generated code** in the bubble.

Once nodes are on the canvas, Simple build continues from them: the model sees the current flow as the same code (one line per step, with the columns each step produces) and writes only the new steps, which are inserted wired to the nodes they build on. So *"keep only hans"* after a table lands as a Filter under that table, and *"join customers.xlsx on customer_id"* adds the read and the join to the existing chain. A build you did not add to the canvas is not part of that context; the next message starts from what is on the canvas.

Attach the destination (a writer node) after inserting; Simple build never creates one. **Node settings** under **Settings → AI → Assistant**, **Building flows**, **Simple build** switches the model back to writing node settings as JSON, the behaviour of earlier releases.

### Auto routing

With the mode select on *Auto-agent* (default) or *Chat*, a message first goes to a short model call that sorts it as chat, a change to the flow, or a question the data answers, wherever that answer can change what happens ([How a message is answered](assistant.md#how-a-message-is-answered)). In *Auto-agent*, a clear change (*"add a filter for Q4 orders"*) asked while a flow is open in the Designer auto-promotes to the Agent, with a banner explaining the switch, and so does a question the data answers, unless it follows an answer card or you added a table or file to the sources row: the agent stages the steps that work out the answer in the flow. Elsewhere, on a single-user install, a question the data answers gets an answer card in the chat. Everything else stays chat: a question about which data there is gets a written answer from the catalog, also with a flow open, and a request for a dashboard a reply with **Build a dashboard with AI** under it. The call runs on the **Auto: chat or agent** model under Settings → AI → Assistant, a small fast one by default. Pick *Agent* or *Simple build* to skip it.

![Send-mode dropdown — Chat / Auto-agent / Agent](../assets/images/ai/send_mode_dropdown.png)

### ⌘K / Ctrl+K

Opens and closes the assistant on any page, the same as the top bar's **Assistant** button. It does nothing while you type in a field, so the editors keep their own shortcuts.

### Inline ✨ actions on a node

Single-node fixes from the node's ✨ popover:

- **Explain** — streams a plain-language description of what the node does in context. Read-only.
- **Add description** — generates a one-sentence imperative description and **writes it directly to the node's `description` field**. Undo to revert.
- **Regenerate code** *(code-bearing nodes only: `polars_code`, `python_script`, `sql_query`)* — rewrites the snippet and streams it into the assistant's chat for manual **copy-paste**. Existing code is never overwritten automatically.

All three are read-only at the LLM layer (no tool-calling), so the model cannot propose graph mutations through this surface.

![Inline ✨ actions popover — Explain / Add description (and Regenerate code on code-bearing nodes)](../assets/images/ai/inline_actions_menu.png)

### Help in the code editors

Wherever you write code, the deep blue **Ask AI** bar writes it, changes it, fixes an error or explains it. You find it above the code of a **Polars code** and an **SQL Query** step. In a **Python Script** step, the flow's notebook and the catalog's notebooks, the ✨ button of a Python cell opens it. In the notebooks, **Write with AI** under the last cell starts a new one.

1. Say what the code should do, or what to change, and press **Enter**.
2. The new code shows in the bar as an **AI suggestion**, with the lines it takes out and puts in, and a sentence on what it does and what it assumed.
3. **Use this code** puts it in the editor, **Discard** drops it. Undo in the editor (**Ctrl+Z**, **Cmd+Z**) takes it back. A step is saved when you save its settings, as with code you type.

**Fix error** shows after a run that failed, and **Fix with AI** under a cell that ended in an error. **Explain** says what the code does and points out what looks wrong.

The model sees the code, the inputs or frames the code can use with their column types, and in a notebook the cells around it. Before you see code it is checked where that can be done without your rows:

| Editor | What is checked |
|---|---|
| Polars code | The rules of the step, and that the columns and types fit. Code that does more than plain Polars, and all code on a server with several users, is only read |
| SQL Query | That the query runs over the input's columns |
| The flow's notebook | That every line becomes a step on the canvas, and that the columns and types fit |
| Python Script, catalog notebooks | That it is valid Python and uses `flowfile_ctx` calls that exist |

Code that still does not fit after a second try is shown with what is wrong. In the flow's notebook the AI writes no step that saves data or opens a stored connection: add those on the canvas.

With **Send data values** off, the texts, numbers and comments in your code stay here too: the model gets a numbered mark in their place, and they are put back into its answer.

### Formula and join-key autocomplete

Background completion while editing *Formula* or *Join* settings — formula suggestions reference the actual upstream schema; join-key suggestions pair columns by name and type. Short timeout keeps the panel responsive; on timeout, parse error, or hallucinated columns it falls back to static completions and marks the result as `degraded`.

### Ghost-node suggestions

Hover over an empty edge stub off a node to see instant next-step suggestions (*"filter, join, aggregate"*). Tuned for sub-second responses; Anthropic's Haiku is the canonical default.

### Lineage Q&A

Debug intermittent failures or perf regressions across runs without scrolling the run report. In the lineage panel ask *"Why did node 5 fail in the last 3 runs?"* or *"Which nodes have been getting slower?"*. The model gets the last N runs' metadata (start/end times, success/failure, per-node runtimes and errors) plus the live flow schema. Scope to a node or the whole flow; answers stream.

### "Fix with AI" on a failed run

When a node fails, its row in the **Results** tab of the panel at the bottom of the designer opens in place with what went wrong. Its **Fix with AI** button streams a diagnosis into the assistant's chat — what went wrong, the input schema, what the error implies, and a suggested fix — as text. To have the fix staged on the canvas, use the dock's [Explain and fix](assistant.md#explain-and-fix). The run's error text is sent only when data values may be sent and no column is kept back; otherwise the model gets the kind of error alone.

### Generate Documentation

Streams a markdown spec for every node (what it does, input/output schemas, key settings). Drop into a wiki, README, or runbook.

### Dashboard page from a question

In the Catalog's **Dashboards** tab, **Build with AI** (beside **New dashboard**, and in the dashboard editor's toolbar) builds a whole dashboard page. Select up to six catalog tables or saved queries, ask a question, and press **Build page**. The list is grouped by schema; **Show** above it narrows it to one catalog or schema, and **Add all** then selects everything it shows. To start from the catalog tree instead, Cmd-click (Ctrl-click on Windows and Linux) the tables you want, or Shift-click a range within a schema, then right-click one of them and choose **Build dashboard with AI**, or press **Build dashboard** in the bar above the tree. A new dashboard opens with those tables selected. From the assistant, **Build a dashboard with AI** under a reply to a message that asks for a dashboard opens it the same way, with the catalog tables of the sources row and those the reply named selected, and the message in **Question** ([Build a dashboard from the chat](assistant.md#build-a-dashboard-from-the-chat)). The build runs in three stages, each shown as it happens:

1. **Plan.** The model reads a profile of every selected table and plans a title, up to four KPIs and up to eight charts, each with what it is there to test. When the question asks to filter by something ("…that I can filter per month", "for a region I pick"), it also plans up to three dashboard filters.
2. **Build.** Each chart is built the way the chart builder's prompt bar builds one, a few at a time. Each chart reads one of the selected tables; to chart two tables together, save a query that joins them and select it.
3. **Write.** Flowfile runs each built chart's query and reads the result: the highest and lowest group of every measure, the KPI values, and for a scatter of two number columns their correlation. The model writes the page from those numbers: a summary that answers the question, the order of the charts, one finding per chart, and which charts to leave off.

A planned filter becomes an ordinary dashboard filter in the strip above the page: a date column gives a period picker (the way to filter per month, week or year), a text column a list of values, a number column a range. It starts empty and reaches the page's tiles that read its table; on a dashboard that already holds tiles it targets only the new page's tiles.

The page lands as one undo step: on the dashboard itself when it is empty, otherwise on a new tab named after the page. A new dashboard takes the page's title as its name. The charts of the page belong to the dashboard: they stay out of the Charts list, and a build you undo or replace takes its charts with it when you leave the editor (see [Charts that belong to a dashboard](../users/visual-editor/catalog/visualizations.md#charts-that-belong-to-a-dashboard)). The dialog then lists the relations that were measured, the charts that were built and left off with the reason, and the charts that could not be built. Each chart's finding is the note behind the ⓘ on its tile.

A relation the data does not support is reported as such ("no linear relation (r = 0.04)"), not left out silently. Only aggregated results are read: a chart of raw rows contributes no rows, only the correlation of its two columns.

With **Send data values** off under Settings → AI → Assistant (or `FLOWFILE_AI_SEND_DATA=0` on the server), the model gets table and column names and types only, no query is run for it, and the page's text describes each chart without stating what it shows; the summary tile says so.

The plan and the text run on the **Dashboard pages** model under Settings → AI → Assistant, **Models per task**, the charts on the **Charts** model; both default to the main model.

---

## AI in semantic models

A [semantic model](../users/visual-editor/catalog/semantic-models.md) records what a schema's columns, joins and metrics mean. Three things use AI:

- **Draft.** **Suggest** proposes column roles, joins and metrics from rules, with no AI. With AI usable, the model also writes the descriptions and metric names, one small call per table.
- **Ask.** A question box in the **Ask** tab turns a sentence into a query of one approved metric. The model only picks from the approved metrics and the dimensions listed for them; it never writes SQL.
- **Specific suggestions.** The header's **Suggest** box, with words in it (and the **Suggest joins / metrics / descriptions and roles** buttons of each tab), asks the model for exactly what a person writes, such as "a metric for average order value" or other words for a column. Flowfile checks every suggestion before storing it: names against the catalog, metrics compiled and tried, joins measured (turned round when reversed, refused when they would multiply rows), and sends what fails back once; see [Ask for something specific](../users/visual-editor/catalog/semantic-models.md#ask-for-something-specific).

All three are sized for the small [on-device model](providers.md#on-device-model-no-key-required), which is the default and is offered in the panel when no AI is set up. Two tasks in the **Semantic models** group of **Models per task** under Settings → AI → Assistant pick the model: **Questions** (Ask) and **Suggestions** (Draft and specific suggestions); both can also be changed from the question box and the request box ("Uses … · Change"). AI facts wait in **Review**. Flowfile checks the model's query against the semantic model and the data (the metric, its groupings, filter columns and values, the time grain), not against the question's wording, and states which query ran; the distinct values used for checking filter values stay in Flowfile and are not sent to the model. A column marked Confidential or Restricted reaches the model by name and type only ([Columns kept back](#columns-kept-back)). Result rows are never sent to the model, and each draft and answer is recorded in the AI audit log. With **Send data values** off, the draft receives names and types only.

The assistant uses the same approved facts: a question in the dock over catalog tables [answers from an approved metric first](assistant.md#answers-from-an-approved-metric), every question over catalog tables is sent their accepted descriptions, roles, other names, joins, metrics and instructions, and a judged answer can [add a fact or a join](assistant.md#keep-what-an-answer-teaches) to the model.

---

## Diff preview & accept/reject

The *Staged* / *Single-shot full* agent variants, Simple build, Paste SQL or Python, Explain and fix, and what Live could not apply route edits through a `GraphDiff` review:

- The diff panel renders bundled changes — added nodes, modified settings, removed nodes, deleted edges — next to the live canvas. A code node shows its code read-only; a changed one shows the code before and after, with the changed lines marked. Staged Polars Code is checked statically without running it: broken input/output contracts (such as undefined variables or missing `output_df`) are refused before staging, and references to column names absent from the input schema add a non-blocking warning naming the nearest column.
- In the assistant the change waits at the bottom of the chat, right above the sources row and the box you type in, and takes at most half the chat: a long change scrolls inside it, with **Accept** and **Reject** in view. When the change belongs to a flow not currently on screen, the box names that flow and offers **Open the flow**.
- **Accept** applies atomically as one undo point. Hit Undo and the whole diff reverts. Accepting checks every step against the AI's node rules again, and refuses a settings change that names another node than the one it is for.
- **Reject** discards the diff. For agent sessions, the reject reason (free-text) becomes context for the next round, so you correct course without retyping the prompt.
- **Drift detection**: if you edit the canvas manually while a diff is pending, the agent pauses and asks you to *Resume* or *Discard* rather than silently applying over your changes.

The **Live (REPL)** variant and Inline ✨ actions skip this layer. Drift detection still protects staged variants if you switch between them mid-session.

![Diff preview panel with staged operations and Accept / Reject buttons](../assets/images/ai/diff_preview.png)

---

## What is sent, and what is kept

Every AI place decides what goes to a model by the same rule, and its result's footer shows what it was given as pills (**This flow**, a table with the columns an answer used) followed by a few words on what of them went, for example "Names and types · 1 column kept back · 2 approved facts" ([What each reply shows it was given](assistant.md#what-each-reply-shows-it-was-given)).

### Send data values

The **Send data values** switch (Settings → AI → Assistant, **Data sent to the AI**) applies to every AI place: the assistant, chat, the agent, Simple build, the node actions, lineage and documentation, the chart and dashboard builders and the semantic model's AI. It is on by default and kept per device. An administrator can turn it off for everyone with `FLOWFILE_AI_SEND_DATA=0`, or on a server with several users in its [AI policy](providers.md#a-servers-own-provider-and-policy); the switch then shows as turned off on this server.

| | Switch on | Switch off |
|---|---|---|
| Names | Tables, columns and their types, the flow's nodes, how they connect and their settings, and your prompt | The same, with node settings stripped of the data typed into them |
| Data values | Depending on the place: sample rows (masked for emails and card numbers, each cell cut short), row counts and summary statistics, the values typed into node settings (a Manual Input's rows, filter values, the literals in formulas, code and queries), and a run's error text | None. A run's error goes as its kind only, since its text can quote cells |

With the switch off only the on-device model gets data values, because it runs on this computer; no other model does. A request to any other model that does not say which way the switch is set counts as off. `FLOWFILE_AI_SEND_DATA=0` stops values for every model, the on-device one too. When values went to the on-device model, the result's footer says "kept on this computer". An earlier reply written with values is sent again only to a model that may get values, so a chat with the on-device model keeps its own earlier replies with the switch off, and a later request to another model leaves them out.

Facts people approved in a semantic model (descriptions, instructions, other names, metric definitions) are sent whatever the switch says, because the assistant needs them to answer, and the footer counts them when they went. A fact that names a kept-back column is not sent.

Lineage Q&A also sends the last runs' times, outcomes and per-node runtimes. Never sent: your provider API key (encrypted in the Flowfile database and used only for the request to the provider), and other people's flows, sessions or answers.

### Columns kept back

A column marked **Confidential** or **Restricted** in a [semantic model](../users/visual-editor/catalog/semantic-models.md) (by its own level, its semantic type's or its table's, accepted or still waiting for review) is kept back from every AI place, whatever the switch says. A table marked so keeps all its columns back, and a table whose level cannot be read is treated the same.

- **The assistant** leaves out a kept-back column's name, its facts, any join on it and its values; a question about a table kept back whole gets no answer. **What's in this table?** shows the column to you with a lock and leaves it out of the prompt.
- **A flow** (chat, the agent, Simple build, the node actions, documentation, lineage, Explain and fix, code written from words): the kept-back columns of the tables its Catalog Reader nodes read, and every column the flow derives from one of them (a rename, an aggregate, a joined copy), are replaced by a mark in what is sent, and no sample rows or error text go. The agent then takes its steps, never the one-call path.
- **The chart and dashboard builders and the semantic model's AI** see the column's name and type, and none of its values.

### What Flowfile keeps

Every AI request writes one record into the catalog database, `flowfile_catalog.db` (under `~/.flowfile/database/` unless `FLOWFILE_STORAGE_DIR` or `FLOWFILE_DB_PATH` says otherwise):

| What | Kept for |
|---|---|
| Who asked, the feature, the provider and model, your words, what was sent (the summary the footer shows, not the prompt), the token counts, the outcome and your verdict; for a flow change, the flow's name and the steps it added as Flowfile names them; an answer's sentence with the values it states and the model's own words; a profile's sentence, the model's summary and questions, and the lines on what looks off, which hold counts | 30 days from the request |
| The result rows, a chat reply's text, a profile's counts and values per column | 24 hours |
| An answer, profile, pasted flow or fixed run in the dock marked **Right** or **Not right**, with the flow behind it | A year from the verdict |

[History](assistant.md#history) in the assistant panel lists your own answers, profiles and flow changes from these records. Taking a verdict back puts the record on the 30-day clock again; **Forget this** deletes it at once; deleting a user deletes their records. A record past its time is no longer shown; Flowfile deletes such records when it starts and, at most once an hour, when it writes a new one. The records are never part of a project export.

The assistant's chat history and the AI settings (models, the data switch, the agent variant) are kept in the browser or the desktop app, not on the server. The prompt log, which writes every prompt in full, is off unless an operator sets `FLOWFILE_AI_LOG_PROMPTS` (see [AI Integration Architecture](../for-developers/ai-architecture.md#prompt-logging-debug)).

### On a server with several users

Where Flowfile runs for several people (`FLOWFILE_MODE=docker` or `server`):

- The assistant answers each person from what they may read: their own files, and the catalog tables they own or that were shared with them. A table, schema or flow of someone else's reads as if it did not exist, in an answer, in the tables the agent is told about and in a notebook cell.
- An AI record is its owner's alone: nobody else lists, reads, judges or deletes it, an administrator included.
- Only an administrator sets a provider's address (Ollama's built-in one included) and installs, starts or stops the on-device model. Anyone else uses the on-device model only while it runs.
- Each user's provider keys are their own. An administrator can offer a provider to everyone, so nobody needs a key of their own, and sets what AI may do on the server: which providers and models may answer, whether a person's own key is used, whether data values may be sent, and who may use AI. See [A server's own provider and policy](providers.md#a-servers-own-provider-and-policy).
- An administrator reads what AI read on the server (who asked, through which model, which tables and how many columns went with it), never a person's words, an answer or a row.

---

## AI is not set up

When nothing can answer a request, every AI place says so in the same words: "AI is not set up yet. Add a provider key, an Ollama address or the on-device model in Settings, AI." That happens when the request names no provider and you have none configured (a saved key, a provider's environment variable on the server, or a saved Ollama row), and the on-device model is not installed. Where the on-device model can be installed, the notice offers it with one click. On a server, someone who is not an administrator and has picked the on-device model is told instead that it is not running when it is installed but stopped. How the provider and model are picked is in [Provider Setup](providers.md#which-provider-and-model-answer).

"AI is turned off on this server" is a different message: `FEATURE_FLAG_AI` is off, and every AI route answers 503.

---

## Where to next

- [The Assistant](assistant.md) — asking your data, an answer's parts, verdicts and what they keep.
- [Provider Setup (BYOK)](providers.md) — pick a provider, plug in a key, choose a model per task.
- [AI Integration Architecture](../for-developers/ai-architecture.md) — for developers extending the AI subsystem or debugging model behavior.
