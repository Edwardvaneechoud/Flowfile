# Data and Privacy

This page lists what the AI features send to a model, what they hold back, and what Flowfile keeps afterwards. The same rules apply to every AI feature.

Requests go straight from your Flowfile to the provider you chose. With the [on-device model](providers.md#on-device-model-no-key-required) they stay on your computer.

## Send data values

The **Send data values** switch is under **Settings → AI → Assistant**, in **Data sent to the AI**. It is on by default and applies to the device you set it on.

| | Switch on | Switch off |
|---|---|---|
| Your message | Sent | Sent |
| Names of tables, columns and nodes, column types, and how the flow is connected | Sent | Sent |
| Node settings | Sent | Sent without the values you typed in, such as filter values and manual rows |
| Sample rows, row counts and statistics | Sent when the feature needs them | Not sent |
| Error messages | Sent | Only the kind of error |

Email addresses, phone numbers and card numbers in sample rows are masked. This works by pattern, so do not rely on it to hide personal data.

Four things do not follow the switch:

- **The on-device model** always gets values, because they stay on your computer.
- **Approved facts from a semantic model**, such as descriptions and metric definitions, are always sent. A fact that names a column kept back from AI is not.
- **A flow's description** can be sent when you ask about the catalog or the flow's page, so do not write values in it that a model may not see. One that names a column kept back from AI is not sent.
- **Draft with AI** for a flow's description is always treated as if the switch is off, for every model.

An administrator can turn data values off for everyone with `FLOWFILE_AI_SEND_DATA=0`, which also covers the on-device model.

Every AI result shows what it was given, and which model answered. Your API key is stored encrypted and is used only to call the provider.

## Columns kept back

Mark a column or table **Confidential** or **Restricted** in its [semantic model](../users/visual-editor/catalog/semantic-models.md#confidentiality) to keep its values from every model, whatever the switch says.

- The assistant and the features that read a flow leave out the column's name too, and every column the flow derives from it.
- For a flow that reads such a column, no sample rows and no error text are sent.
- The chart builder, the dashboard builder and the semantic model's own AI get the column's name and type, never a value.

This does not hide the column from people who can open the table.

## What Flowfile keeps

| What | Where | How long |
|---|---|---|
| A record of each request: your question, the model, a summary of what was sent, and the outcome, such as an answer's sentence | Catalog database | 30 days |
| An answer, table profile, pasted flow or fixed run you marked **Right** or **Not right** | Catalog database | One year from your verdict |
| Result rows, the text of a chat reply, and the counts of a table profile | Catalog database | 24 hours |
| The steps the AI took to change a flow, with their settings | Catalog database | Not removed automatically |
| The messages of each run in which the assistant changes a flow, so the run can continue after a restart | The `ai_sessions` folder in Flowfile's storage | Not removed automatically |
| The chat and your AI settings | Your browser or the desktop app | Until you clear them |

[History](assistant.md#history) lists your answers and flow changes. **Forget this** deletes a record at once, and deleting a user deletes all of theirs. Neither removes the two rows marked "Not removed automatically".

The full prompts of all other requests are kept only when an operator turns on the [prompt log](../for-developers/ai-architecture.md#prompt-log).

## On a server with several users

- The AI reads only your own files, and the catalog tables you own or that were shared with you. Anything else looks as if it does not exist.
- Nobody else can open your records, administrators included. An administrator sees who used AI, with which model, which tables were read and how many of their columns.
- Provider keys are personal, unless an administrator offers a provider to everyone.
- Only an administrator can set a provider's address, or install, start and stop the on-device model.

[A server's own provider and policy](providers.md#a-servers-own-provider-and-policy) covers what an administrator can limit.
