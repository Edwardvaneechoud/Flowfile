# The Assistant

The assistant is a panel docked at the right of every page. It asks questions of files and catalog tables, describes what is in a table, turns pasted SQL or Python into a flow, explains a failed run and stages its fix, and holds the chat, Simple build and the agent described in [AI Assistant](index.md). This page covers the dock and what each part of an answer means. What each request sends to a model is in [What is sent, and what is kept](index.md#what-is-sent-and-what-is-kept).

!!! info "Ask your data, Paste and Explain and fix need a single-user install"
    They run on the desktop app and on `flowfile run ui`. On a server with several users (`FLOWFILE_MODE=docker` or `server`) core does not answer their routes, and the dock shows only its **Assistant** mode: chat, Simple build and the agent.

<!-- IMAGE-PLACEHOLDER-TO-CHANGE: the dock open beside a catalog table, in Ask your data mode, with an answer card showing the sentence, two notes, the checks line, the first rows and the thumbs -->

## Open it

Press the **Assistant** button in the top bar (beside **Search**), **Ask AI** in the Designer's toolbar, or **⌘K** / **Ctrl+K** on any page (not while typing in a field). The dock closes with its own **×** and stays out of a dashboard's present mode.

The dock takes context from the page it is on, shown as chips you can remove:

| Page | Chips |
|---|---|
| Designer | **This flow**, plus the selected nodes and the node open in the settings drawer |
| Catalog | The table, flow, schema, schedule or model open on the page |
| Dashboard | The dashboard |

A chip that names something you may not read is dropped, and the dock says so. A removed chip stays removed until the page changes.

The dock has two modes, **Ask your data** and **Assistant**. It opens on **Ask your data** while a catalog table or a file is there to ask about, and on **Assistant** otherwise.

## Ask your data

Type a question about the sources listed under **Asking about**: the catalog tables in the page's context, tables added with **Add a table** (a searchable list of the tables you may read), and files. Drop a CSV, Excel or Parquet file on the dock, or use **Choose a file**; a dropped file is uploaded to your files first. One question reads at most six files and tables.

The model writes FlowFrame code over those sources. Flowfile builds it into a flow without running anything the model wrote, then runs that flow where nothing can be written, and code writes the sentence from the result rows. When code refuses the script or its result (a script that could state a wrong number without saying so, a sum or average over rows that match nothing), the card states no number and says why and what to try next.

The question goes to the model of **Questions about data** in [Settings → AI → Assistant](providers.md#the-assistant-tab). Sample rows, and the masked literals of an earlier answer's lines in a follow-up, go to that model when **Send data values** is on, and always to the on-device model, which keeps them on this computer; a follow-up to another model with the switch off sends the earlier lines with their literals masked.

### An answer

| Part | What it is |
|---|---|
| **New answer** label | The sentence was written by code from the result of the flow behind it. No person has checked it yet. |
| The sentence | One value, one row, a ranking, a grouping (highest, lowest, how many groups share a value), a trend, a list of names, or a description of a table. Every number in it is a cell of the result or a count or difference worked out from cells. |
| Notes | Lines code wrote about what the code chose (below). |
| **The model wrote** | Text from the model, kept apart from code's lines: its `Assumes:` lines, and a metric it says it used that code could not confirm ("Says it used the metric revenue"). |
| **Used the metric …** | An approved metric the code follows, confirmed by code. |
| **Used N of your checked answers as examples** | Answers you marked right that went into the prompt as worked examples. |
| A chart | Bars for a ranking or a grouping, a line for a trend. |
| The checks line | What was read, how many rows the result has, what was sent to the model, how many columns were kept back, which approved facts went, and how many model calls it took. |
| The rows | The first ten rows of the result. Result rows are kept for 24 hours; after that the card offers **Run the flow again**, which runs the kept flow with no model call. |
| **Open the flow** | Opens the flow behind the answer as an unsaved flow in the Designer, in a tab of its own. |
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

After an answer, the next question changes it: "now by month" rewrites the same answer, and the card says which steps changed. **New question** starts over.

### Answers from an approved metric

A new question over catalog tables alone (not a follow-up) first tries the approved metrics of their [semantic model](../users/visual-editor/catalog/semantic-models.md): the model picks one metric, its groupings and filters, as the semantic model's **Ask** tab does. When that pick runs whole, it is the answer: the card says **From the approved metric** with its name, shows how the question was read ("Read as: …"), and holds no model-written code. **Open the flow** gives catalog readers feeding one SQL Query node. A pick that is not whole falls through to the code path, as if it had not been tried.

### A question you checked before

When you ask a question again over the same sources, and you marked an earlier answer to it right, the new answer is still worked out, and the card adds "You checked an answer to this question on 9 December 2026." **Run that one again** runs the checked answer's flow on today's data, with no model call, and shows it as a second card.

## What's in this table?

With one file or table in the dock, **What's in this table?** (or **What's in this file?**) profiles it. Code counts every column over the whole source: how many rows are empty, how many values differ, the range of a number or date, and the commonest values. It then flags what looks off: a column empty in at least half the rows, a column with one value, dates written in more than one layout, a likely key whose values repeat. The model writes a short summary and three questions to ask next, shown as **The model wrote** and **Ask next, as the model suggests**; a click on a question asks it.

A column kept back from AI shows in the table with a lock and is not put in the prompt. The counts and values are kept for 24 hours.

## Paste SQL or Python

**Paste SQL or Python** opens a box for a SQL query or a Polars or pandas script. In the Designer, choose **Add to this flow** or **New flow**, then **Make a flow**. The model rewrites the paste as FlowFrame code, and Flowfile turns the code into a change staged for review in the **Assistant** mode, without running it. A step no node expresses can become a Polars Code or SQL Query node. Writers, stored connections, catalog tables, Python Script nodes and `collect()` are not staged. The reply lists each part the model left out, each node staged as code and each step dropped.

Only the pasted text is sent: nothing of the flow or its data.

## Explain and fix

On a flow whose last run failed, the dock shows "The last run failed at …" and **Explain and fix**. The explanation comes first, from the **Failed runs** model; then the agent stages a fix on that node in the **Assistant** mode, where you accept or reject it like any staged change. The run's error text goes to a model only when data values may be sent to it and no column is kept back, since it can quote values; otherwise only the kind of error goes. Values may go to the on-device model whatever **Send data values** says and to any other model when it is on, so when the on-device model explains the failure, the agent that stages the fix, which runs on another model, gets the error text only with the switch on.

## My answers

**My answers** lists your recent questions, profiles, fixes and pastes, newest first, with the verdict you gave. Click one to show it again. **Forget this** deletes it.

## Right and Not right

Every AI result in Flowfile ends in the same footer: which model answered, what was sent, and **Right** / **Not right**. On an answer in the dock:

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
