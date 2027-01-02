# AI Assistant

AI is deeply integrated in Flowfile. You can ask about your data, build and repair flows, write code, and make charts and dashboards, all in plain language.

You bring your own key for a model provider, or run a model on your own computer. The AI proposes changes, and you accept or reject them.

!!! info "Not in Flowfile Lite"
    The AI features need the desktop app, the Python package or a server. The browser-only [Flowfile Lite](../users/deployment/lite.md) has none of them.

## Set it up

1. Open **Settings → AI → Providers**.
2. Pick a provider, paste your API key and press **Save**. To work without a key, choose **On-device AI** or a local Ollama server.
3. Press **Assistant** in the top bar, or **⌘K** / **Ctrl+K**, and type a question.

[Provider Setup](providers.md) lists the providers and models, and explains how to give a task its own model.

### AI is not set up

Flowfile shows "AI is not set up yet" when it has no model to use. Add a provider key, an Ollama address or the on-device model.

"AI is off on this server" means an administrator turned AI off with `FEATURE_FLAG_AI`.

## What it can do

[The assistant](assistant.md) is one chat, docked at the right of every page. The other features sit next to the thing they work on.

<!-- IMAGE-PLACEHOLDER-TO-CHANGE: the assistant docked beside the canvas, with a question, its answer and a proposed change waiting for Accept -->

| Feature | Where to find it | What it does | Changes your flow? |
|---|---|---|---|
| **Ask a question** | Assistant | Answers from the open flow, the catalog, or the data in a table or file, and [finds the flow you need](assistant.md#find-the-right-flow) | Only if you press **Add calculation to flow** |
| **Build or change a flow** | Assistant | Adds, changes and removes nodes from your description | After you accept |
| **What's in this table?** | Assistant, with one table or file added | Counts the values in every column and points out what looks off | No |
| **Paste SQL or Python** | Assistant | Turns a query or script into nodes | After you accept |
| **Explain and fix** | Assistant, when the last run failed | Explains the error and proposes a fix | After you accept |
| **Fix with AI** | A failed node in the **Results** tab | Explains the error in the chat | No |
| **Explain**, **Add description**, **Regenerate code** | The ✨ button in a node's settings | Explains the node, writes its description, or shows new code to copy | Only **Add description**, at once |
| **Suggest next node** | Right-click a node | Proposes the node that could follow | When you pick one |
| **Generate documentation**, **Ask about lineage** | Right-click the canvas | Documents the flow, or answers questions about its recent runs | No |
| **Draft with AI** | A flow's [description](../users/visual-editor/building-flows.md#describe-a-flow) | Writes a first description from the flow's steps | When you apply it |
| **Suggest keys** | Join settings | Fills in the columns to join on | When you save the settings |
| **Ask AI** | [Code editors](#help-in-the-code-editors) | Writes, changes, fixes and explains code | When you use the code and save |
| **Charts** | Above the [chart builder](../users/visual-editor/catalog/visualizations.md#describe-a-chart) | Builds a chart from a description | No |
| <a id="dashboard-page-from-a-question"></a>**Dashboards** | **Catalog → Dashboards → Build with AI** | Builds a [dashboard page](../users/visual-editor/catalog/visualizations.md#build-a-dashboard-page-with-ai) that answers a question | No |
| **Schedules** | A new schedule, set to **Custom (cron)** | Turns "every weekday at 9am" into a schedule | No |
| **Semantic models** | A schema's [semantic model](../users/visual-editor/catalog/semantic-models.md) | Proposes descriptions, joins and metrics for you to review, and answers questions with approved metrics | No |
| **Custom nodes** | [Node Designer](../users/visual-editor/node-designer.md#build-with-ai) | Writes a node of your own from a description | No |

## Choose what a message may do

The menu beside **Send** sets the mode:

| Mode | What happens |
|---|---|
| **Auto** | Flowfile decides whether your message is a question or a change. A change is always shown for review first. With a flow open, a question about its data can also be answered with proposed steps. |
| **Ask** | You get an answer. The flow is never changed. |
| **Build** | Your message changes the open flow. |

The on-device model offers **Ask** and **Build** only.

**Settings → AI → Assistant → Building flows** sets how **Build** works:

| Build mode | What happens |
|---|---|
| **Staged** (default) | The whole change waits for you to accept it. |
| **Live** | Most steps are applied and run at once. See [the warning below](#how-a-change-reaches-your-flow). |
| **Single-shot full** | Like **Staged**, for large models that handle many tools at once. |
| **Simple build** | One reply holds the whole flow, with an **Add to canvas** button. Works with every provider, and is the only choice for the on-device model. |

## How a change reaches your flow

1. The proposed change waits at the bottom of the chat. It lists each step, with the code of any code node.
2. **Accept** applies the whole change. One **Undo** takes it back.
3. **Reject** discards it. You can add a reason, which the AI uses in its next attempt.

If you add or remove nodes while the AI is working, it pauses and asks whether to go on.

!!! warning "Live mode changes the flow without asking"
    In **Live**, new and changed transformations, typed-in data and local files you named are applied and run at once. A step that fails is undone. Code nodes, catalog and connection readers, and deletions still wait for you to accept them.

The AI never adds, changes or deletes a node that writes data, in any mode. The one exception is a [new catalog table](assistant.md#saving-a-result-as-a-catalog-table): it can propose one, and nothing is written until you accept the change and run the flow.

## Help in the code editors

The **Ask AI** bar sits above the code of a **Polars code** and an **SQL Query** node. In a **Python Script** node and in notebooks, the ✨ button of a Python cell opens it.

1. Describe the code you want, or the change, and press **Enter**.
2. Read the suggestion, which marks the lines that change. Flowfile checks the code and tells you when something does not fit.
3. Press **Use this code** or **Discard**.

**Fix error** appears after a failed run, and **Explain** tells you what the code does.

## What is sent to a model

Your message goes to the provider you chose, with the names and column types it needs. **Send data values**, under **Settings → AI → Assistant**, decides whether data goes too:

- **On** (default): the model can also get sample rows, statistics, the values typed into your nodes, and error messages.
    - Ask why a run failed, and the model gets the error message.
    - Ask about the open flow, and it can get a few sample rows from steps that have already run, with email addresses, phone numbers and card numbers masked.
- **Off**: the model gets names, types and the shape of your flow.

The on-device model gets values either way, because they stay on your computer. A column marked **Confidential** or **Restricted** in a semantic model never has its values sent, to any model.

Flowfile keeps a record of each request for 30 days, and for a year when you mark a data answer **Right** or **Not right**. The steps and messages of runs that change a flow are not removed automatically. [Data and Privacy](data-and-privacy.md) has the full lists: what is sent, what is kept and where.

## On a server with several users

- The AI reads only what you may read, and your questions and answers are yours alone.
- An administrator can offer one provider to everyone, limit the models, turn data values off, and choose who may use AI.
- An administrator can see who used AI, with which model and which tables, but not what was asked or answered.

See [A server's own provider and policy](providers.md#a-servers-own-provider-and-policy).
