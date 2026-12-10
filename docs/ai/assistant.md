# The Assistant

The assistant is one chat in a panel beside every page. A message is answered as a chat, turned into a change to the open flow, or, when it asks for a number, a list or rows from your data, answered from a catalog table or a file with an answer card in the chat. The panel also describes what is in a table, turns pasted SQL or Python into a flow, and explains a failed run and stages its fix. Chat, the agent and Simple build are described in [AI Assistant](index.md); this page covers the panel, questions about your data and what each part of an answer means. What each request sends to a model is in [What is sent, and what is kept](index.md#what-is-sent-and-what-is-kept).

!!! info "Questions about data, Paste and Explain and fix need a single-user install"
    They run on the desktop app and on `flowfile run ui`. On a server with several users (`FLOWFILE_MODE=docker` or `server`) core does not answer their routes: a question about data is answered as chat, and the panel has no **Add a table**, **Add a file**, **What's in this table?**, **My answers**, Paste or Explain and fix. The chat, Simple build and the agent work as on the desktop, and the chat still reads what is on the page, as you.

<!-- IMAGE-PLACEHOLDER-TO-CHANGE: the assistant panel beside a catalog table, a question in the chat and its answer card under it, showing the sentence, the line naming the table the assistant chose, two notes, the checks line, the first rows and the thumbs -->

## Open it

Press the **Assistant** button in the top bar (beside **Search**), **Ask AI** in the Designer's toolbar, or **⌘K** / **Ctrl+K** on any page (not while typing in a field). The panel closes with its own **×** and stays out of a dashboard's present mode.

The panel opens docked at the right and narrows the page beside it. Drag its inner edge to change its width; a double-click on the edge restores the default. In the header, **Move to the left** or **Move to the right** docks it on the other side, and **Float** turns it into a window over the page that you move by its header and resize from its sides and lower corners. Release the window at the left or right edge of the page to dock it there, or press **Dock**. The panel opens where you left it. In a phone-sized window it fills the page.

## The sources row

Above the message box, the sources row shows what the panel takes from the page, as chips you can remove:

| Page | Chips |
|---|---|
| Designer | **This flow**, plus the selected nodes and the node open in the settings drawer |
| Catalog | The table, flow, schema, schedule or model open on the page |
| Dashboard | The dashboard |

A chip that names something you may not read is dropped, and the panel says so. A removed chip stays removed until the page changes.

Beside the chips, **Add a table** opens a searchable list of the catalog tables you may read, and **Choose a file** (**Add a file** once a source is there) adds a CSV, Excel or Parquet file. A file dropped anywhere on the panel is added too; it is uploaded to your files first, and **Send** waits until it is. A question about data reads the tables and files in this row, at most six. The tables and files you add belong to the page you added them on: they are cleared when the page changes.

## How a message is answered

In **Auto-agent** and **Chat** mode a message first goes to one short model call that sorts it, where its answer can change what happens: on a single-user install, and on a server in **Auto-agent** with a flow open in the Designer and a model other than the on-device one. Anywhere else the chat answers at once.

| Sorted as | What happens |
|---|---|
| Chat | The chat answers: a question about Flowfile, about the open flow, or about what is on the page. |
| A change to the flow | In Auto-agent, with a flow open in the Designer, the agent stages the change. Otherwise the chat answers. |
| A question the data answers | A number, a list or rows worked out from a table or a file. The answer is a card in the chat, under your question. |

That call is told which page you are on, how many things of each kind are in view (tables, schemas, dashboards, selected nodes), whether a flow is open and how many sources the row holds. It is never told a name. So "what is this?" means the table on a table's page and the dashboard on a dashboard. On a table's page that question, "what is this table for?" and "what does the status column mean?" are answered by the chat, which reads the table; "what's in this table?", "describe this table" and "profile it" start [What's in this table?](#whats-in-this-table). While it sorts, the chat shows it is working and takes no second message; **Stop** ends the wait and nothing is answered. A message it cannot sort in time goes to the chat. **Agent** mode and **Simple build** skip it. It runs on the **Auto: chat or agent** model in [Settings → AI → Assistant](providers.md#the-assistant-tab).

## What the chat sees of the page

The chat reads the items in the page's chips, as you:

| Item | What the chat reads |
|---|---|
| Table | Its full name, description and up to 40 columns with their types |
| Schema | Its path, description and the tables in it you may read (for a catalog, its schemas) |
| Registered flow | That it is a flow, not a table; its name, description and schema, the tables it reads and writes, and how its last run ended |
| Schedule | The flow it runs, when it runs, whether it is on, and how its last run ended |
| Model | Its name, version, kind and the flow that made it |
| Dashboard | Its name, description and tabs, and each chart's name with the table it reads |

It reads no values: a table's row count goes only when data values may be sent to the model that answers. A table kept back from AI as a whole is named as kept back and nothing more; a kept-back column, and a description that names one, are left out. A kept-back column's name in the name of a flow, schedule, model, dashboard or chart is masked, also when the column is in a table you may not read. An item you may not read, or that is gone, is left out. The reply's footer names the items that went. A chat with no flow and nothing on the page says it was given no table, instead of asking you to run a node.

## Questions about your data

A question the data answers reads the tables and files in the sources row. With none there, the assistant looks for the tables itself:

1. It lists catalog tables you may read: those of the schema or dashboard on the page, or those the open flow's Catalog Readers read, first; then those the [semantic model](../users/visual-editor/catalog/semantic-models.md)'s search finds for the question; then the most recently updated. Only tables stored by this install are listed, not virtual tables or tables of a catalog kept elsewhere.
2. The model sees each table's name, its accepted description and its column names with their types. It sees no rows, counts or statistics, and no table or column kept back from AI.
3. It names up to three tables, or says none fits. The card then names the table it chose ("The assistant chose the table sales.orders."), or says "No table fits the question." and suggests adding a table or naming the one to use.

The footer of such an answer lists the tables on that list as sent, since their names and columns went to the model.

The model writes FlowFrame code over the sources. Flowfile builds it into a flow without running anything the model wrote, then runs that flow where nothing can be written, and code writes the sentence from the result rows. When code refuses the script or its result (a script that could state a wrong number without saying so, a sum or average over rows that match nothing), the card states no number and says why and what to try next.

The question, and the choice of tables, go to the model of **Questions about data** in [Settings → AI → Assistant](providers.md#the-assistant-tab). Sample rows, and the masked literals of an earlier answer's lines in a follow-up, go to that model when **Send data values** is on, and always to the on-device model, which keeps them on this computer; a follow-up to another model with the switch off sends the earlier lines with their literals masked.

### An answer card in the chat

Later messages in the chat send the model one line naming the tables the answer read. They send the answer's sentence instead only when data values may go to that model and none of those tables had a column kept back from AI. A card from [What's in this table?](#whats-in-this-table) goes the same way: a line naming what it showed, with its summary only under the same rule. Data values may go to the on-device model whatever **Send data values** says, and to any other model when it is on; `FLOWFILE_AI_SEND_DATA=0` on the server stops them for every model. The call that sorts messages is told only that the data answered or was shown, never a name.

**Stop** stops waiting for the answer and the card says so; the answer is still worked out and shows in [My answers](#my-answers). The chat keeps a card as a reference to its answer, not a copy: after a reload the answer is read again, and one that was forgotten or has expired reads "This answer is no longer kept."

In the Designer each flow has its own chat; every other page shares one.

### An answer

| Part | What it is |
|---|---|
| **New answer** label | The sentence was written by code from the result of the flow behind it. No person has checked it yet. |
| The sentence | One value, one row, a ranking, a grouping (highest, lowest, how many groups share a value), a trend, a list of names, or a description of a table. Every number in it is a cell of the result or a count or difference worked out from cells. |
| **The assistant chose …** | The tables the assistant chose, when the question named no source. |
| Notes | Lines code wrote about what the code chose (below). |
| **The model wrote** | Text from the model, kept apart from code's lines: its `Assumes:` lines, and a metric it says it used that code could not confirm ("Says it used the metric revenue"). |
| **Used the metric …** | An approved metric the code follows, confirmed by code. |
| **Used N of your checked answers as examples** | Answers you marked right that went into the prompt as worked examples. |
| A chart | Bars for a ranking or a grouping, a line for a trend. |
| The checks line | What was read, how many rows the result has, what was sent to the model, how many columns were kept back, which approved facts went, and how many model calls it took. |
| The rows | The first ten rows of the result. Result rows are kept for 24 hours; after that the card offers **Run the flow again**, which runs the kept flow with no model call. |
| **Open the flow** | Opens the flow behind the answer as an unsaved flow in the Designer, in a tab of its own. The card goes along into that flow's chat. |
| Footer | Which model answered, and **Right** / **Not right**. |

The notes say what changes what the number covers. Code writes them from the script and from counts taken in the run, never the model. Those that change the number are marked with a warning sign.

- The rows the answer covers, when the code cut the rows before it aggregated ("Covers only the first 50 rows of orders").
- Each join between sources, and whether the semantic model holds it as an approved join.
- A join that returns more rows than its left side, followed by a sum, mean or count.
- What a second try changed, after a first try that matched no rows.
- The sheet it read, for a workbook with more than one.
- The step that left no rows, for a count of 0.
- That the model stated an assumption which is not shown, because it held a number the code does not use.

Each `Assumes:` line has **That's right**, which saves it as a fact (see [Keep what an answer teaches](#keep-what-an-answer-teaches)), and **No**, which marks the answer not right with that line as the reason.

### Follow-up questions

Right after an answer, a message that only makes sense as a change to it ("and by region?", "only for 2024") changes that answer, and the card says which steps changed. It reads the answer's own sources. While the sources row holds other tables or files than that answer read, the message is a new question over them.

### Answers from an approved metric

A new question over catalog tables alone (not a follow-up) first tries the approved metrics of their [semantic model](../users/visual-editor/catalog/semantic-models.md): the model picks one metric, its groupings and filters, as the semantic model's **Ask** tab does. When that pick runs whole, it is the answer: the card says **From the approved metric** with its name, shows how the question was read ("Read as: …"), and holds no model-written code. **Open the flow** gives catalog readers feeding one SQL Query node. A pick that is not whole falls through to the code path, as if it had not been tried.

### A question you checked before

When you ask a question again over the same sources, and you marked an earlier answer to it right, the new answer is still worked out, and the card adds "You checked an answer to this question on 9 December 2026." **Run that one again** runs the checked answer's flow on today's data, with no model call, and shows it as a second card.

## What's in this table?

With one file or table in the sources row, **What's in this table?** (or **What's in this file?**) profiles it, and its card goes into the chat; asking "what's in this table?" or "describe this table" does the same. Code counts every column over the whole source: how many rows are empty, how many values differ, the range of a number or date, and the commonest values. It then flags what looks off: a column empty in at least half the rows, a column with one value, dates written in more than one layout, a likely key whose values repeat. The model writes a short summary and three questions to ask next, shown as **The model wrote** and **Ask next, as the model suggests**; a click on a question asks it over that table or file.

A column kept back from AI shows in the table with a lock and is not put in the prompt. The counts and values are kept for 24 hours.

## Paste SQL or Python

**Paste SQL or Python** opens a box for a SQL query or a Polars or pandas script. In the Designer, choose **Add to this flow** or **New flow**, then **Make a flow**. The model rewrites the paste as FlowFrame code, and Flowfile turns the code into a change staged for review in the chat below, without running it. A step no node expresses can become a Polars Code or SQL Query node. Writers, stored connections, catalog tables, Python Script nodes and `collect()` are not staged. The reply lists each part the model left out, each node staged as code and each step dropped.

Only the pasted text is sent: nothing of the flow or its data.

## Explain and fix

On a flow whose last run failed, the panel shows "The last run failed at …" and **Explain and fix**. The explanation comes first, from the **Failed runs** model; then the agent stages a fix on that node in the chat below, where you accept or reject it like any staged change. The run's error text goes to a model only when data values may be sent to it and no column is kept back, since it can quote values; otherwise only the kind of error goes. Values may go to the on-device model whatever **Send data values** says and to any other model when it is on, so when the on-device model explains the failure, the agent that stages the fix, which runs on another model, gets the error text only with the switch on.

## My answers

**My answers**, the clock button in the chat's toolbar, lists your recent questions, profiles, fixes and pastes, newest first, with the verdict you gave. Choose one to put its card in the chat again, or **Back to the chat** to return. **Forget this** deletes it.

## Right and Not right

Every AI result in Flowfile ends in the same footer: which model answered, what was sent, and **Right** / **Not right**. On an answer card:

- **Right** keeps the answer, with the flow behind it, for a year from the verdict, and makes it available as a worked example for later questions over the same sources. Up to three such answers go into a prompt.
- **Not right** asks what was wrong (optional) and offers to save that reason as a fact.
- Pressing the lit thumb again takes the verdict back. The answer then expires when an unjudged one would: 30 days after it was asked.
- **Forget this** deletes the answer and the flow kept with it at once.
- After **Run the flow again**, a verdict given earlier reads "Judged right before the last run": it no longer shows as pressed, since it does not cover the new result.

On other AI results (a chat reply, a chart, a schedule written from words) the verdict is kept with that request's record, which goes after 30 days whatever the verdict.

## Keep what an answer teaches

A judged answer over catalog tables can add to the [semantic model](../users/visual-editor/catalog/semantic-models.md) of the tables it read:

- After **Right**, each join the code made that the model does not hold yet shows as "Remember this join: orders.cust_ref = customers.acct". **Remember** stores it through the semantic model's join check; a join the check refuses shows its reason.
- After **Not right** with a reason, **Save this as a fact about the data** opens a small form: **Where it belongs** (a column of a table it read, the table, or the schema's instructions) and **The fact, in your words**. With AI set up, the model drafts the words from your reason; with it off you write them. A saved fact is sent to the model with every later question about that table.

A fact or join is saved as your own edit, with a note naming the question it came from, so the semantic model's **History** shows where it came from. On a desktop it counts at once. An answer that read only files, or tables in a schema you may not change, offers nothing to keep and says why.
