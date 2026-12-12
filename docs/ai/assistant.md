# The Assistant

The assistant is one chat in a panel beside every page. A message is answered as a chat, turned into a change to the open flow, or, when it asks for a number, a list or rows from your data, answered from a catalog table or a file with an answer card in the chat; with a flow open, the agent can instead add the steps that work the answer out. A question about which data there is gets a written answer from the catalog. The panel also describes what is in a table, turns pasted SQL or Python into a flow, explains a failed run and stages its fix, and lists your earlier answers and flow changes in History. Chat, the agent and Simple build are described in [AI Assistant](index.md); this page covers the panel, questions about your data and what each part of an answer means. What each request sends to a model is in [What is sent, and what is kept](index.md#what-is-sent-and-what-is-kept).

!!! info "Questions about data, Paste and Explain and fix need a single-user install"
    They run on the desktop app and on `flowfile run ui`. On a server with several users (`FLOWFILE_MODE=docker` or `server`) core does not answer their routes: a question about data is answered as chat (in **Auto-agent** with a flow open in the Designer, the agent stages the steps that work it out), and the panel has no **Add a table**, **Add a file**, **What's in this table?**, **History**, Paste or Explain and fix. The chat, Simple build and the agent work as on the desktop, and the chat still reads what is on the page and the catalog you may read, as you.

<!-- IMAGE-PLACEHOLDER-TO-CHANGE: the assistant panel beside a catalog table, a question in the chat and its answer card under it, showing the sentence, two notes, the first rows, the line "Looked at 14 tables, this schema's first; chose orders.", the orders pill marked chosen with its column pills, the words on what went and the thumbs -->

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

A chip reads "This table", "This schema" and so on until its name is checked; one that names something you may not read is dropped, and the panel says so. A removed chip stays removed until the page changes.

On a single-user install two more chips say what a question about data reads when the row holds no table or file. They are drawn with a dashed outline and no fill, since they are used only if the question calls for them, and their hover says when. Right after an answer card, that answer's tables show as chips: a follow-up reads them again, and removing one makes the next question a new one. Right after a card that could not answer from the tables or files it read, those show the same way, and asking again reads them (see [Follow-up questions](#follow-up-questions)). When the row is empty after a written reply about particular tables, and no answer card has come since, the tables that reply named or read show the same way, and a question that only makes sense with that reply ("how many records join?") reads them. **Any table** says the assistant looks for a table in the catalog if your question needs one (see [Questions about your data](#questions-about-your-data)); removing it leaves such a question to the chat. While **This flow** is in the row, **Any table** is not shown: **This flow** stands for the flow and the tables it reads, as its hover says, so a question about the data answered with a card is asked over the tables the flow's Read from Catalog steps read. When the assistant cannot tell those tables (a flow built from files, say), it finds a table itself, looking first at any the flow reads. Removing **This flow** brings **Any table** back.

Beside the chips, **Add a table** opens a searchable list of the catalog tables you may read, and **Choose a file** (**Add a file** once a source is there) adds a CSV, Excel or Parquet file. A file dropped anywhere on the panel is added too; it is uploaded to your files first, and **Send** waits until it is. A question about data reads the tables and files in this row, at most six. The tables and files you add belong to the page you added them on: they are cleared when the page changes.

## How a message is answered

In **Auto-agent** and **Chat** mode a message first goes to one short model call that sorts it, where its answer can change what happens: on a single-user install, and on a server in **Auto-agent** with a flow open in the Designer and a model other than the on-device one. Anywhere else the chat answers at once.

| Sorted as | What happens |
|---|---|
| Chat | The chat answers: a question about Flowfile, about the open flow, or about what is on the page. |
| A change to the flow | In Auto-agent, with a flow open in the Designer, the agent stages the change. With no flow open on a single-user install, a request to build what the chat just described ("implement it in a flow", "do it") is answered with a card over the tables the chat was about, and its flow opens in the Designer by itself. A request that says itself what to build and from which tables ("build a flow that counts customers per country from the customers table") is answered the same way, but from the tables in the row, else the tables the assistant finds for it, also right after a reply about other tables. Otherwise the chat answers. |
| A question the data answers | A number, a list or rows worked out from a table or a file. The answer is a card in the chat, under your question. In Auto-agent, with **This flow** in the row and a model other than the on-device one, the agent instead stages the steps that work out the answer in the flow, starting from the step that holds the data; nothing changes until you accept them. A question that changes the answer card right above it, one that asks again the question of a card right above it that could not answer from its own tables, or one asked with a table or file you added to the row, still gets a card. |
| A question about which data there is | Which tables or sources there are, what data there is on a subject, or which table to use ("What data do we have on sales?", "What are our data sources?"). The chat answers in writing from the catalog (see [What the chat knows of the catalog](#what-the-chat-knows-of-the-catalog)). Nothing is worked out from the data: no answer card and no agent run, also with a flow open. A question that also asks for a number or rows from that data is a question the data answers. A message about tables the chat already named ("How do those sources align?") is not such a question: the chat answers it about those tables (see [The tables the chat is about](#the-tables-the-chat-is-about)), or, when it needs their values, it is a question the data answers. |
| A request for a dashboard | A dashboard asked for, or whether or how one can be made ("Can I build a dashboard with AI?"), also with a flow open. The chat answers, and **Build a dashboard with AI** under the reply opens the dashboard builder (see [Build a dashboard from the chat](#build-a-dashboard-from-the-chat)). One chart or one number is still a question the data answers. |

That call is told which page you are on, how many things of each kind are in view (tables, schemas, dashboards, selected nodes), whether a flow is open and how many sources the row holds, and, with a flow open, whether steps can be added to it. It is never told a name. So "what is this?" means the table on a table's page and the dashboard on a dashboard. On a table's page that question, "what is this table for?" and "what does the status column mean?" are answered by the chat, which reads the table; "what's in this table?", "describe this table" and "profile it" start [What's in this table?](#whats-in-this-table). While it sorts, the chat shows it is working and takes no second message; **Stop** ends the wait and nothing is answered. A message it cannot sort in time goes to the chat. **Agent** mode and **Simple build** skip it. It runs on the **Auto: chat or agent** model in [Settings → AI → Assistant](providers.md#the-assistant-tab).

With a flow open, a message that says what the flow or its output should hold ("it should be EUR not USD", "we don't need the amount column") is a change to the flow; a question whose answer is in the data's values ("how many rows does the input have?") is a question the data answers, also when it names a step; a request for code, a formula or SQL to read or copy is answered by the chat. Where steps can be added to the flow (Auto-agent, **This flow** in the row, a model other than the on-device one and no table or file you added) and a step is selected in the Designer, a question about what that step puts out ("how many rows come out of this step?") is a question the data answers, so the agent adds the steps that work it out, also right after you rejected a change.

Where steps cannot be added to the flow (Chat mode, the on-device model, or a table or file you added to the row), a question about what a step or the flow puts out, such as "how many rows come out of this filter?", is answered by the chat, which can name the step that would work it out; a question about the data the flow reads is still answered from that data.

A change the assistant proposes waits at the bottom of the chat, right above the sources row and the box you type in, and takes at most half the chat: a long change scrolls inside it, with **Accept** and **Reject** in view, and messages you send meanwhile come in above it.

When a question about the data went to the agent and the run staged its steps, the run says "Accept the change to see the answer." Once you accept, **Show the answer** under the run opens the Data view on the last step the change added and fetches its rows; it is greyed out while the flow runs. The run keeps **Show the answer** after a reload and after the app is closed and opened again; when that step has since been taken out of the flow (by an undo, say), pressing it says so. A run whose change you rejected says nothing about an answer. When the assistant cannot tell which step it is, the run tells you instead to right-click the last step the change added, choose **View Data** and press **Fetch Data**.

When the agent finds no steps to add for such a question and asks you nothing back (the flow does not read the table the question is about, say, or a step already holds the answer), the run ends "Nothing to stage." and, on a single-user install, offers **Answer from the tables instead**. It answers the same question as an answer card in the chat, asked together with the message you sent before it, so a follow-up such as "But I mean in the input?" still says what it is about, from catalog tables the assistant finds itself, looking first at the tables the flow reads; the message is not sorted again. The run's own lines stay. The button shows while the run is the last thing in the chat, a line for an accepted or rejected change after it aside, and nothing is being answered, so it goes once the card is there.

When a message goes to the agent, a banner says why and names the agent variant the run uses (**Staged**, or **Single-shot full**; a switch from the chat never applies steps live). **Continue as agent** leaves that message with the agent, whether its run is still going or has ended, and the banner does not ask again in that chat; later messages are still sorted, so a question is still answered as one. **Keep this as chat instead** stops the run, takes back the change it already staged, so nothing is left to accept, and answers that one message as Chat mode would: a question about the data gets its answer card on a single-user install, anything else a written reply. The mode stays Auto-agent, and the run reads "Taken back: answered in the chat instead." in place of its ending, also after a reload or a restart of the app (a run taken back before it finished says so only until the app is reloaded). Hover over **Keep this as chat instead** to see what it does. The banner goes once the run's change is accepted or rejected, the run ends without staging anything (it answered in words or asked you something back), you stop the run, another run starts or you send the next message.

The chat keeps a short line, not shown, saying what an agent run did, and later messages are sent with it like any reply, so a request typed after a run is read as a new request, not as the one the run already took. For a run that changed nothing, the line holds Flowfile's sentence and then the model's reason, when it gave one, marked as the model's.

The chat sees the open flow's steps, settings and columns, not the values in its data. In Auto-agent, with **This flow** in the row and a model other than the on-device one, a question that needs those values is answered with the step that would work it out and the step it would start from, and a reply that describes steps ends by pointing at **Do this in the flow** instead of telling you to type "do it". **Do this in the flow**, under the last reply the chat wrote for a message you typed (not under a reply from Generate documentation, Explain, a lineage question or Fix with AI, nor under one written from the catalog), then hands that message to the agent, which stages the steps for you to review; **Keep this as chat instead** then only stops that run and takes back what it staged, and the written reply stays.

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

It reads no values: a table's row count goes only when data values may be sent to the model that answers. A table kept back from AI as a whole is named as kept back and nothing more; a kept-back column, and a description that names one, are left out. A kept-back column's name in the name of a flow, schedule, model, dashboard or chart is masked, also when the column is in a table you may not read. An item you may not read, or that is gone, is left out. The page goes to the model right before your newest message, so "this" means what is on the page now, even after a talk about something else. Under the reply the items that went show as pills (see [What each reply shows it was given](#what-each-reply-shows-it-was-given)), and a table's description counts as a fact from the catalog the way an answer card counts it: the semantic model's accepted description, else the table's own description in the catalog, also while the model still has it to review. A chat with no flow and nothing on the page reads the catalog (see below) but no data: for a question that needs the data's values it says it cannot see them, and for a question about a flow that it was given no flow, instead of asking you to run a node, and it never tells you to switch to agent mode: asked for a step, it says that steps go into a flow you can open in the Designer. On a single-user install, with a model other than the on-device one, a reply that describes steps over tables instead ends by offering to build them: say "do it" and the assistant builds them as a new flow, which opens in the Designer.

## The tables the chat is about

After a reply or an answer card about particular catalog tables, the chat reads those tables again for your next message, the way it reads a table on the page: the tables the latest reply named or read, else those of the latest answer card among the last six messages, at most six. A table the chat was given this way stays only while the replies name it: a reply counts it as its own only when it writes the table's full name, so after a reply about other tables the chat moves on to those, and a reply that names none of them leaves the chat on the tables of the reply before it. So "how do those sources align?" or "what do these tables have in common?" is answered about them: the chat compares their columns, names those they share and which could join them, says which looks like a summary of the other when the columns show it, and says what cannot be told without the values. It brings in no other table of the catalog unless you ask for other data. It does not do this while **This flow** is in the row or after you removed the dashed chips of those tables, and a table whose chip you removed from the page stays out. As for the page, no values go, a table you may not read or that is gone is left out and counted, and the tables it read show as pills under the reply.

## What the chat knows of the catalog

A question about which data there is is answered by the chat from the catalog, as you: you see only what you may read. The chat reads each catalog and schema you may see with how many tables you may read in it (at most 40 schemas), then up to 12 tables that may fit the question: those of the schema or dashboard on the page, or those the open flow reads, first, then those the [semantic model](../users/visual-editor/catalog/semantic-models.md)'s search finds for the question and for your own last three messages before it, then the most recently updated. Each table goes with its accepted description, up to 12 columns with their types, and up to 8 approved metrics of its semantic model by name and description. The on-device model gets 6 tables, 6 columns, 3 metrics and 12 schemas. Virtual tables and tables of a catalog kept elsewhere are not listed.

It reads no values, so it goes whatever **Send data values** says: no rows, no row counts, no example values and no metric formulas or filters. A table kept back from AI as a whole is left off and counted, kept-back columns are left out and counted, and a description that names a kept-back column is left out, as is a metric whose name, formula, filter or time column names one. A chat with no flow and nothing on the page reads the catalog for every message, except one sorted as something else while the chat is about tables a reply or card named; anywhere else only for a message sorted as a question about which data there is.

The reply names the tables that fit with a line on what each holds and their metrics; for a question about all the data it goes by catalogs and schemas. Under it, each table the reply names by its full name (at most six) shows its short name (the full name on hover), **Open**, which opens the table's page, and, on a single-user install, **Add to next question**, which adds the table to the sources row for your next question. It then reads **Added**; while the row holds six tables and files it is greyed out. The pills say how many tables the chat looked at, where it looked first and which the reply named ("Looked at 12 tables, this schema's first; chose sales and sales_by_region.", or "Looked at 12 tables." when it named none), and the words after the pills count the descriptions and metric names that went as facts from the catalog.

The chat also knows what Flowfile has and where: asked whether Flowfile can build a dashboard, schedule a flow or run SQL, or where database connections are kept, it names the place in the side menu (such as **Catalog → Dashboards**, **Operate → Schedules** or **Settings → Connections**) instead of another tool. Asked how to run a flow every day or how another system can call a flow, it gives the steps in the screen's words, starting with saving the flow in the catalog.

## Build a dashboard from the chat

Under the reply to a message that asks for a dashboard, or whether or how one can be made, **Build a dashboard with AI** opens a new dashboard with the [AI dashboard builder](index.md#dashboard-page-from-a-question): your message is in its **Question** field, selected so that typing replaces it, and the catalog tables of the sources row are selected, then those the reply named (at most six); with none, pick them in the builder. The button shows while AI is set up, and stays with the reply after a reload. On a server with several users messages are sorted only in **Auto-agent** with a flow open in the Designer, so there the button shows only under a reply in a flow.

## Questions about your data

A question the data answers reads the tables and files in the sources row. With none there and **This flow** in the row, it reads the tables the flow's Read from Catalog steps read. Otherwise the assistant looks for the tables itself:

1. It lists catalog tables you may read: those of the schema or dashboard on the page, or those the open flow's Catalog Readers read, first; then those the [semantic model](../users/visual-editor/catalog/semantic-models.md)'s search finds for the question; then those it finds for your own earlier messages in the chat, so a table you named a few messages ago is on the list; then the most recently updated. Only tables stored by this install are listed, not virtual tables or tables of a catalog kept elsewhere.
2. The model sees each table's name, its accepted description and its column names with their types. It sees no rows, counts or statistics, and no table or column kept back from AI.
3. It names up to three tables, or says none fits. The card then says in one line how many tables it looked at, where it looked first and which it chose ("Looked at 14 tables, this schema's first; chose orders."), and shows the chosen tables' pills marked **chosen**; or it says "No table fits the question." and asks which table to use (see [When the tables do not hold the answer](#when-the-tables-do-not-hold-the-answer)).

Every table on that list counts in that line, since its name and columns went to the model.

The question goes to the model with the last few messages of the chat before it, so "this" and "it" read as the chat meant them, and the pills say "with the chat so far". The chat's replies go only when data values may go to that model, and never one that names a column kept back from AI; otherwise only your own messages and the cards' fixed lines go.

The model writes FlowFrame code over the sources. Flowfile builds it into a flow without running anything the model wrote, then runs that flow where nothing can be written, and code writes the sentence from the result rows. When code refuses the script or its result (a script that could state a wrong number without saying so, a sum or average over rows that match nothing), the card states no number and says why and what to try next. It does the same when the first script grouped or summed and failed, and the second try only lists columns as they are, sorted or not: those rows no longer answer the question, so the card says why the first try could not, instead of showing them. When Flowfile's worker, which reads the data, cannot be reached, the card says so and asks you to check that it is running, with the worker's own message in the box below.

A question the names and types answer by themselves, such as which columns there are, what type a column has or which table holds a column, gets no code and no flow. The card answers in writing: "Read from the names and types. No rows were read." (or "No flow was run." when sample rows went to the model), then the model's words under **The model wrote**, with no rows and no **Open the flow**. When those words hold a number the names and types do not give, other than a count of the columns, tables or files, they are not shown: the card says so and suggests asking for the count on its own.

### When the tables do not hold the answer

When no table fits the question, or the model says the data cannot answer it, the card asks you back, "Which table should I use?" or "Is the answer in another table?", with up to four catalog tables you may read suggested under it: those the assistant looked through for the question first, then the tables of the card's own schema (with none, of the schema on the page), never one it already read. **More tables** shows the whole searchable list, the tables it already read marked **Added**, and **Fewer tables** or **Esc** shrinks it again. Pick one and the same question is asked again at once, as a new card, over the card's tables and the one you picked; the first card then says "Asked again with orders." Since the answer may be in no table at all, a card where the model says the data cannot answer also says you can ask about the columns the data has instead. A card that already read six files and tables, as many as one question may, asks nothing back.

The question, and the choice of tables, go to the model of **Questions about data** in [Settings → AI → Assistant](providers.md#the-assistant-tab). Sample rows, and the masked literals of an earlier answer's lines in a follow-up, go to that model when **Send data values** is on, and always to the on-device model, which keeps them on this computer; a follow-up to another model with the switch off sends the earlier lines with their literals masked.

### When the question reads more than one way

A question the columns can measure in more than one way, such as "Who is our best customer?", is answered with the likeliest reading, which the model states among its assumptions, and up to two other readings show under the answer after "Another way to read it:" as buttons. A click asks that reading as a follow-up to the answer, and the card then says "Asked: …". When no reading is likelier than another ("Which supplier is the most reliable?"), the card says "The question can be read in more than one way." and asks "Which do you mean?" with up to four readings as buttons: a click asks the question again at once, as a new card, with that reading under it, over the card's tables and a table you picked on it, and the card then says "Asked again: …". The readings are the model's words; when sample rows went to that model, they show only while data values may go to the model of **Questions about data**.

### An answer card in the chat

Later messages in the chat send the model one line naming the tables the answer read; for an answer from the names and types that line is "I answered that from the names and types of orders.", never the model's words. They send the answer's sentence instead only when data values may go to that model and none of those tables had a column kept back from AI. A card from [What's in this table?](#whats-in-this-table) goes the same way: a line naming what it showed, with its summary only under the same rule. Data values may go to the on-device model whatever **Send data values** says, and to any other model when it is on; `FLOWFILE_AI_SEND_DATA=0` on the server stops them for every model. The call that sorts messages is told only that the data answered or was shown, or that the names and types answered, never a name. For a card that ended without an answer, or whose wait you stopped, later messages and that call get one line saying the data could not answer the question (or show what it holds), with no name and no reason. When data values may not go to its model, these lines are the only earlier replies that call gets.

**Stop** stops waiting for the answer and the card says so; the answer is still worked out and shows in [History](#history). The chat keeps a card as a reference to its answer, not a copy: after a reload the answer is read again, and one that was forgotten or has expired reads "This answer is no longer kept."

In the Designer each flow has its own chat; every other page shares one. When a flow opens from a card in that shared chat (with **Open the flow**, or by itself after a request to build) and the flow's own chat holds nothing yet, the conversation goes along into it, without a message still waiting for its answer; the replies there carry no **Right** / **Not right**, which stay in the shared chat.

### An answer

| Part | What it is |
|---|---|
| **New answer** label | The sentence was written by code from the result of the flow behind it. No person has checked it yet. |
| The sentence | One value, one row, a ranking, a grouping (highest, lowest, how many groups share a value), a trend, a list of names, or a description of a table. Every number in it is a cell of the result or a count or difference worked out from cells. |
| Notes | Lines code wrote about what the code chose (below). |
| **The model wrote** | Text from the model, kept apart from code's lines: its `Assumes:` lines, and a metric it says it used that code could not confirm ("Says it used the metric revenue"). |
| **Used the metric …** | An approved metric the code follows, confirmed by code. |
| **Another way to read it:** | Other readings of the question the model offers, as buttons that ask them (see [When the question reads more than one way](#when-the-question-reads-more-than-one-way)). |
| A chart | Bars for a ranking or a grouping, a line for a trend. |
| The checks line | How many rows were read (for a profile), how many rows the result has and how many model calls it took. |
| The rows | The first ten rows of the result. Result rows are kept for 24 hours; after that the card offers **Run the flow again**, which runs the kept flow with no model call. |
| **Open the flow** | Opens the flow behind the answer as an unsaved flow in the Designer, in a tab of its own. The card goes along into that flow's chat. |
| Footer | What the answer was given, as pills (below), which model answered, and **Right** / **Not right**. |

The notes say what changes what the number covers. Code writes them from the script and from counts taken in the run, never the model. Those that change the number are marked with a warning sign.

- The rows the answer covers, when the code cut the rows before it aggregated ("Covers only the first 50 rows of orders").
- Each join between sources, and whether the semantic model holds it as an approved join.
- A join that returns more rows than its left side, followed by a sum, mean or count.
- What a second try changed, after a first try that matched no rows.
- The sheet it read, for a workbook with more than one.
- The step that left no rows, for a count of 0.
- That the model stated an assumption which is not shown, because it held a number the code does not use.

Each `Assumes:` line has **Keep this assumption**, which opens the form that saves that assumption as a fact or as a metric (see [Keep what an answer teaches](#keep-what-an-answer-teaches)), its words starting with the question it was made for (`For "Revenue by region?": …`) under "This is what the model assumed to answer that question.", and gives the answer no verdict, and **Not so: mark not right**, which marks the answer not right with that line as the reason. An assumption kept already shows where in place of its button: "Kept on table sales" when one of the tables, columns or schemas the answer read holds it as a fact, or "Kept as the metric revenue" when a metric the answer worked out is saved with the assumption as its description.

### What each reply shows it was given

Under every reply (a chat answer, an answer card, a profile, an agent run, a Simple build, an explained failure) the things it was given show as pills, the same as the chips above the box, without their remove button:

| Pill | When |
|---|---|
| **This flow** (the flow's name on hover) | The open flow went: its nodes, their settings and columns |
| The selected node by its kind (**Filter data**), or **3 nodes** (their kinds on hover, in the flow's order) | Only the selected nodes and what feeds them went |
| A table, a file, a schema, a schedule, a model, a dashboard | That item went; a table or a schema shows its short name, as its chip does, the full name on hover |
| **chosen** after a table | The assistant chose that table itself |
| Smaller pills after a table | The columns a data answer used from that table (read, filtered on, grouped by, summed, counted or sorted on), worked out by code from what the answer ran, at most six and then "+N more". A column counts for a table only when the step using it read that table's column: after a join, a column both tables have counts for the one whose column the step read. A join's key counts for both sides. A column the answer made, such as a new total, is not one of them. A profile reads every column, so it shows none. |

After the pills a few words say what of them went: "Names and types", "Names, types and 20 sample rows", "Names, types and settings" (a flow or its nodes when no row went: what is typed into the steps), "Names, types, settings and the error" (an explained failure whose error text went whole), "Names, types and values, kept on this computer" (the on-device model), and how many columns were kept back. Facts about the data from the catalog (a table's description and what its semantic model holds) and the chat so far go without a chip, so the words name them when they went ("3 facts from the catalog", "2 checked answers as examples", "with the chat so far"), and a page item left out is counted ("1 item left out"). A reply given nothing from the page says "Nothing from the page" and shows no pill. The pills come from the request's own record, so they read the same after a reload, after a chip is removed and on another page; an agent run's pills stay in the chat after its steps are gone.

### Follow-up questions

Right after an answer, a message that only makes sense as a change to it ("and by region?", "only for 2024") changes that answer, and the card says which steps changed. It reads the answer's own sources, shown as chips above the box until you send; tables the assistant chose for the first answer stay marked **chosen**. While the sources row holds a table or file that answer did not read, or once you remove one of those chips, the message is a new question; a table it did read, such as the one on the page, keeps it a follow-up.

Right after a card that could not answer, or whose wait you stopped, a message that asks for that question again ("Can you try again?") or only makes sense with it asks the card's question again with your message added, as a new card. With nothing in the sources row it reads that card's own tables and files, shown as chips above the box until you send, unless you removed them; a card that found no table, or that ended because its tables cannot answer, could not be read or are kept back from AI, is asked again over the sources a new question would read. The chat shows what you typed.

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

## History

**History**, the clock button in the chat's toolbar, lists your answers, profiles and the changes the assistant made to flows (agent runs, Simple build, pasted flows and fixed runs), newest first under **Today**, **Yesterday** and the date; chat replies are not listed. Each row shows an icon for its kind, your question or request, the time, a second line saying what came of it, and your thumb when you gave one. The second line is an answer's sentence, "Answered from the names and types." for an answer in writing, or why there was none; what a profile shows; or for a flow change what it staged and what became of it ("2 steps added to Sales, accepted.", "Nothing staged in Sales.", "Stopped before it finished."). Small buttons above the list, **All**, **Answers**, **Flow changes**, **Marked right** and **Not right**, each show only when it would change the list. A question that got no answer and was asked again, such as with a picked table, is listed once, as its latest ask, besides any you gave a verdict. **Show more** loads older rows, and **Back to the chat** returns to the chat.

Choose a row to open it inside History. Your chat stays exactly as it was: nothing is added to it and no message is sent. An answer or a profile shows as its card, where **Right** / **Not right**, **Run the flow again** and **Forget this** work as in the chat, and **Open the flow** opens the flow without adding the card to that flow's chat. A flow change shows your words, the flow's name, the steps it added by name, what became of the change and when, the pills of what was sent, which model answered and the thumbs, with **Go to the flow** while that flow is open in the Designer and **Forget this**. **Back to History** returns to the list where you left it.

**Continue in the chat**, at the top of an opened answer or profile, closes History and puts its card at the end of the chat, so your next question can read its tables. A new question from a card (one a profile suggests, or the card's question asked again with a picked table) also closes History and is asked in the chat.

A line under the list says how long things are kept: 30 days, and an answer, profile, pasted flow or fixed run you marked right or not right a year from your verdict. A flow change keeps the flow's name and the steps it added as Flowfile names them, and nothing of your data. **Forget this** deletes a row at once.

## Right and Not right

Every AI result in Flowfile ends in the same footer: the pills of what it was given, which model answered, and **Right** / **Not right**. A card that stopped before a model's reply could decide it (the data could not be read, the worker could not be reached, a table is kept from AI, the model could not be reached, it took too long, or there was no table to choose from) shows neither, since there is no reply to judge. On an answer card:

- **Right** keeps the answer, with the flow behind it, for a year from the verdict, and makes it available as a worked example for later questions over the same sources. Up to three such answers go into a prompt.
- **Not right** asks what was wrong (optional) and offers to save that reason as a fact. It keeps the answer a year from the verdict too.
- Pressing the lit thumb again takes the verdict back. The answer then expires when an unjudged one would: 30 days after it was asked.
- **Forget this** deletes the answer and the flow kept with it at once.
- After **Run the flow again**, a verdict given earlier reads "Judged right before the last run": it no longer shows as pressed, since it does not cover the new result.

A profile, a pasted flow and a fixed run are kept the same way: a year from a verdict, either one. On other AI results (a chat reply, a flow change the agent or Simple build staged, a chart, a schedule written from words) the verdict is kept with that request's record, which goes after 30 days whatever the verdict.

## Keep what an answer teaches

A judged answer over catalog tables can add to the [semantic model](../users/visual-editor/catalog/semantic-models.md) of the tables it read:

- After **Right**, each join the code made that the model does not hold yet shows as "Remember this join: orders.cust_ref = customers.acct". **Remember** stores it through the semantic model's join check; a join the check refuses shows its reason.
- After **Right**, each measure the code worked out that no metric holds yet shows as "Keep sum of amount as a metric". A measure is a sum, average, minimum, maximum, count or count of different values of one column of a table the answer read, over every row of that table: a filter, a join or a cut of the rows before it offers none. The line opens the form with a **Name** (the one the code gave it, changed when a metric of the schema has it already), a **Description** and **What it is** ("sum of amount on table sales"), and **Save** proposes it as a metric on that table, checked as any metric is. The form opened from **Keep this assumption** lists these measures first ("A metric on table sales: sum of amount"), then the places for a fact, and fills the description with the assumption. A measure a metric holds already saves nothing and the form names that metric.
- After **Not right** with a reason, **Save this as a fact about the data** opens a small form: **Where it belongs** (a column of a table it read, the table, or the schema's instructions) and **The fact, in your words**. With AI set up, the model drafts the words from your reason; with it off you write them. A saved fact is sent to the model with every later question about that table. A fact on a table or a column goes first in that table's or column's list of facts, with the question and the date, which the semantic model shows under **Facts**; a fact on the schema goes first in the schema's instructions. A fact kept there already is not added again, and the form says "Already kept on table sales."; otherwise it says where it went ("Saved as a fact on table sales.", or "Proposed as a fact on table sales. It waits for review." where review is on) and offers **Open in the semantic model**. The assistant reads the five newest facts of each table and column, and as much of each as it reads of a description; when a fact is longer, or the schema's instructions grow past what it reads, the form says so.

A fact, metric or join is saved as your own edit, with a note naming the question it came from, so the semantic model's **History** shows where it came from. On a desktop it counts at once. An answer that read only files, or tables in a schema you may not change, offers nothing to keep and says why.
