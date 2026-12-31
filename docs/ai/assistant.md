# The Assistant

The assistant is one chat beside every page. Use it to ask about your data, change a flow, look into a table, turn SQL or Python into a flow, and repair a failed run.

The [AI Assistant](index.md) overview covers setup, the modes and how a change is accepted. [Data and Privacy](data-and-privacy.md) covers what is sent to a model.

<!-- IMAGE-PLACEHOLDER-TO-CHANGE: the assistant panel beside a catalog table, with a question and its answer card: the sentence, the notes, the first rows and the thumbs -->

## Open it

Press **Assistant** (✨) in the top bar, or **⌘K** / **Ctrl+K**.

- Drag the panel's inner edge to change its width.
- **Panel options** moves it to the other side, or floats it over the page.
- **Open in its own window** moves the chat into a separate window. **Dock back into the app** returns it.

There is one conversation for all pages and flows, and it stays after a restart. **New chat** clears it.

## Choose what it reads

The row above the message box shows what the assistant takes from the page:

| Page | What it takes |
|---|---|
| Designer | The open flow, and the nodes you selected |
| Catalog | The table, schema, flow, schedule or model on the page |
| Dashboard | The dashboard |
| Node Designer | The node you are designing. Your messages then [build that node](../users/visual-editor/node-designer.md#build-with-ai) |

Remove a chip to leave that item out. **Add a table** and **Choose a file** add more, up to six in total. Files can be CSV, Excel or Parquet, and you can also drop them on the panel.

A chip with a dashed outline is read only if your question needs it. **Any table** means the assistant looks for a fitting catalog table itself.

## Ask about your data

Ask for a number, a list or rows, such as "What was the revenue per region last year?". Where the answer comes from depends on what is in the row:

| In the row | What happens |
|---|---|
| A table or file you added | The answer comes from that source |
| The open flow, in **Ask** mode | The answer comes from the selected node, or from the flow's result |
| The open flow, in **Auto** mode | The assistant proposes steps that work out the answer. Accept them, then press **Show the answer** |
| Nothing | The assistant picks up to three tables from the catalog, and tells you which |

The model writes the calculation, and Flowfile runs it in a way that cannot save or change data. Flowfile then writes the sentence from the result, so the numbers do not come from the model.

You can also ask which data there is, such as "What do we have on sales?". The assistant then answers from table names and descriptions, and offers buttons to open a table or use it in your next question.

!!! note "Virtual tables"
    A question about data cannot read a [virtual table](../users/visual-editor/catalog/virtual-tables.md).

### Find the right flow

Ask which flow to use, such as "Which flow shows who stopped ordering?". The assistant names the catalog flow that fits and says why, or tells you that none does. **Open** under the reply goes to the flow's page in the catalog.

It compares your question with each flow's name and the summary of its [description](../users/visual-editor/building-flows.md#describe-a-flow), and also reads which tables the flow reads and writes and how its last run went. It does not read the steps. Describe a flow in the words people use to ask for it.

### Read an answer

| Part | What it tells you |
|---|---|
| **New answer** | Nobody has checked this answer yet |
| Notes | What the numbers cover, such as a filter or a join. A warning sign marks what can change the result |
| **The model wrote** | The model's own words, such as an assumption it made |
| The table | The first ten rows of the result. After 24 hours, **Run the flow again** brings them back |
| The footer | What was sent, and which model answered |

Read the notes and assumptions before you use a number. The calculation can run without errors and still not match what you meant.

**Open the flow** shows the steps behind the answer as a new, unsaved flow. For an answer about the open flow, **Add calculation to flow** adds those steps to it at once, and **Undo** takes them back.

### Continue from an answer

- **Follow up.** "And by region?" changes the answer above it.
- **Pick a reading.** When a question can mean several things, the card shows the other readings as buttons.
- **Pick a table.** When no table fits, the card asks which one to use.

### Answers from an approved metric

When a [semantic model](../users/visual-editor/catalog/semantic-models.md) has an approved metric that fits your question, the assistant uses it. The answer then says **From the approved metric**, and holds no calculation written by the model.

## Change a flow

Describe the change, such as "remove rows without an email and count customers per city". The change waits for you to [accept or reject it](index.md#how-a-change-reaches-your-flow). With no flow open, **Auto** starts a new one.

If **Auto** starts building when you wanted an answer, press **Answer instead**. The other way round, **Do this in the flow** or **Build this instead** under a reply turns it into a change.

Type "undo that" to get an **Undo** button. It takes back the last change in the flow, including one you made by hand.

### Saving a result as a catalog table

Ask for it by name: "save this as revenue_per_month". The assistant proposes a **Write to Catalog** node in the default schema, or in the one you name. The table is written when you accept the change and run the flow.

The assistant only makes new tables. A second run of the flow stops at that node, because the table then exists. To refresh the table on every run, set **Write mode** to **Overwrite** yourself.

## Run a flow

With a flow open in the Designer, type "run the flow". The assistant asks before it starts the run. Use a button, or type "yes" or "no". This needs a provider model: with the on-device model selected, use **Run** in the toolbar.

| Button | What it does |
|---|---|
| **Deny** | Runs nothing |
| **Allow once** | Runs the flow now and asks again next time |
| **Always allow in this flow** | Runs the flow now. A run you ask for in this flow then starts without the question, until you close the window or sign out |

The run is the one **Run** in the toolbar starts, so its progress and outcome show under **Results** and **Logs**.

Name a mode and the assistant sets it before the run: "run it in debug mode" switches the flow to **Development** mode, which keeps each node's data to look at, and "run it in performance mode" switches it to **Performance** mode. "Switch to development mode" changes only the [execution mode](../users/visual-editor/building-flows.md#flow-settings) and runs nothing. In **Auto** mode the assistant changes the mode without a question. In **Ask** mode a request to change only the mode is answered in words, and a run that also changes the mode is always asked about first.

**Always allow in this flow** covers the mode too: in **Auto** mode, "run it in performance mode" then switches the mode and starts the run without the question. The mode is saved before the run starts. If the run then does not start, or you press **Deny** after that, the flow keeps the new mode and the assistant says so.

A message that also changes the flow, such as "add a filter and run it", is handled as a change. Accept the change, then ask for the run.

## What's in this table?

Add one table or file and press **What's in this table?**. The card shows, per column, how many rows are empty, how many values differ, the range and the most common values. The first 100 columns are counted.

It also lists what looks off, such as a column that is mostly empty, dates written in more than one way, or a key with repeated values. The model adds a short summary and questions to ask next.

## Paste SQL or Python

1. Press **Paste SQL or Python** and paste a SQL query, or a Polars or pandas script.
2. In the Designer, choose **Add to this flow** or **New flow**.
3. Press **Make a flow**, then review and accept the change.

Your script is never run. Reading from the catalog or a database, and writing data, are left out, so add those nodes yourself. The reply lists what was not turned into nodes.

Only the pasted text is sent to the model.

## Explain and fix

When the last run of the open flow failed, the panel names the node that failed. Press **Explain and fix** to get an explanation and a proposed fix, which you accept or reject.

## Build a dashboard from the chat

Ask for a dashboard, then press **Build a dashboard with AI** under the reply. The [dashboard builder](../users/visual-editor/catalog/visualizations.md#build-a-dashboard-page-with-ai) opens with your question and tables filled in.

## Right and Not right

Every AI result has two thumbs. On an answer:

- **Right** keeps the answer for a year. Flowfile uses it as an example for later questions about the same data.
- **Not right** lets you say what was wrong, and keeps the answer for a year too.

Press the same thumb again to take it back.

### Keep what an answer teaches

An answer over catalog tables can add to their [semantic model](../users/visual-editor/catalog/semantic-models.md), so later questions go better:

| Button | What it saves |
|---|---|
| **Remember**, after **Right** | A join the answer used |
| **Keep … as a metric**, after **Right** | A calculation the answer used, such as the sum of `amount` |
| **Save as a fact**, after **Not right** | Your reason, as a fact about a table, column or schema |
| **Keep this assumption** | Something the model assumed |

You need to be allowed to change the schema. Where the semantic model uses review, what you save waits there first.

## History

The clock button opens **History**, with your answers and the flow changes the assistant made. Written chat replies are not listed.

Open a row to read it again, or press **Continue in the chat** to ask more about an answer. **Forget this** deletes the row. [What Flowfile keeps](data-and-privacy.md#what-flowfile-keeps) says how long rows stay.

## Tables of a remote catalog

When Flowfile is connected to a remote catalog, the assistant can also answer from its tables. It sees only what that catalog lets you read. What an answer teaches cannot be saved there from the card.
