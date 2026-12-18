# Build and edit custom nodes with AI

Proposed design for Flowfile desktop and server. This document describes work to implement.

**Keep the open draft as the source of truth.** Give the existing assistant an explicit **Build with AI** action in Node Designer. Each request proposes a small change to the form, Python or both. Users can refine the proposal, apply it, edit by hand, test and ask again. Writing a node to the installation requires an explicit save action.

## What the user sees

Open **Extend → Node Designer** on a blank draft or a saved node. **Build with AI** beside **Run test** opens the existing assistant dock with the node name and **New**, **Editing** or **Unsaved** visible. The prompt says “What should this node do?” on a new draft and “What would you like to change?” otherwise. A removable node target returns the composer to ordinary chat. General chat and flow-building requests stay separate from the node's conversation.

Keep the library, Form, Code and Test in their current places. Collapse Node settings if space is tight, respect the existing Form / Code switch and use the dock's narrow layout on small windows. From a review row, **Show in form** or **Show code** focuses the relevant part. Show pending changes in the dock until applied. After applying, briefly highlight affected controls and code lines in the workbench.

### Example session

The names and sample values below are illustrative.

| What the person does | What Flowfile shows |
|---|---|
| On a blank draft, asks “Build a node to clean product codes.” | “**Trim product codes** already removes surrounding spaces. It takes one table and returns one.” Offer **Open existing**, **Use a copy**, **Start new**. Only show matches backed by the local library. |
| Chooses **Use a copy** and names it **Clean product codes**. | The original stays untouched. The copy has the existing column picker and trim logic. “Which other changes should it make?” offers checkboxes for **Uppercase**, **Remove hyphens** and **Remove internal spaces**. “Where should the result go?” offers radio buttons for **Replace selected column** or **Add a new column**. |
| Chooses uppercase, remove hyphens and add a column. | Review shows one new **Output column** text field, default `clean_code`, and the changed lines of `process`. The current column picker, original input and local execution stay in place. **Apply changes**, **Discard** and a follow-up box are available. |
| Before applying, says “Make uppercase optional, on by default.” | The same proposal gains a toggle and a conditional expression. The review still includes the new output column. One **Apply changes** applies both requests together. |
| Renames the output label by hand to **Destination**. Then asks “Keep hyphens after all.” | The next review removes only the hyphen-removal step. **Destination**, the uppercase toggle, other code and test inputs survive. |
| Applies and clicks **Run test**. | With the toggle on, the sample `" ab-12 "` produces `"AB-12"` in `clean_code`. With it off, the result is `"ab-12"`. The original column retains its value. **Save** writes the copy. Reopening it restores the visual form and code. |

### When to ask questions

Ask only when plausible answers change behavior, data loss, the interface or execution requirements. A precise request such as “Change the label to Destination” goes straight to review. Use one compact card with up to three related questions, stable option IDs, optional free text and **Continue**. Checkboxes allow several choices. Radios allow one. Show an inline field for a dependent answer, such as a new column name. Mark safe defaults and allow **Use suggested defaults** for optional choices. Require an explicit selection for destructive choices. Support keyboard navigation and readable validation messages.

Keep these answers scoped to the current request. A checkbox here specifies what the author wants. Add an actual runtime switch to the node only when users of that node should have a choice. On follow-ups, reuse settled decisions unless the new request contradicts them. Avoid asking again about the number of inputs or environment when the draft already settles it.

### Save and open

| Where the person is | Available actions |
|---|---|
| In Node Designer | **Apply changes** updates the unsaved draft. **Undo AI change** reverses the last applied change when still current. **Run test** and **Save** use the existing actions. While a proposal is pending, make clear that the header actions use the current draft. |
| On **Extend → Custom Nodes** | In a second delivery, add **Build with AI** beside **New node**. Use the same dock and a temporary new draft. **Open in Custom Node Designer** transfers the reviewed design as unsaved work. **Save and open** confirms the name and destination, saves once and opens the returned filename. |
| Looking at a saved match | **Open existing** uses the named `nodeDesigner` route with `?openFile=`. **Use a copy** uses the existing duplicate flow and requires a distinct name. Never switch away from the active draft on a model's recommendation alone. |

For an unsaved handoff, keep the proposal and conversation in memory, resolve dirty and restore prompts first, then consume the handoff once on successful navigation. Never put source, prompts or sample data in the URL. Protect the shared `__new__` draft slot before starting a copy or opening another new draft. If saving fails, keep the proposal available. If opening fails after saving, retry only the open step.

## How it works

### 1. Give the model the right context

- **Designer rules.** Generate a compact description from the Python `DesignerState` and component definitions. Add worked examples for a column selector, a toggle controlling a group, settings access, Polars inputs and named outputs. Explain local versus kernel execution, dependency declarations and optional schema prediction. Keep example nodes aligned with the actual parser and code generator through tests.
- **This draft.** Read current unsaved metadata, ordered groups and controls, ports, environment, applicable method text and the selected control or group. Include the current request, answers and a short history of accepted decisions. Rebuild context on each send. The editor wins over older messages and disk. An explicit “start over” uses the existing New action and its unsaved-work guard.
- **Existing nodes.** Search `registry.all()` manifests locally using exact name/key first, then tags, category, intro and port compatibility. Offer up to five relevant matches with a short reason. Include installed community nodes. Exclude broken and private entries from suggestions, identify mounted nodes as read-only and offer no file action that cannot resolve them. A built-in match can link to its palette instructions. Do not query the online registry by default. Resolve any selected ID against the actual registry again before opening. Never import node classes or send the library's source files to find matches.
- **Privacy.** Keep the full draft between the editor and core. Project a separate, bounded model context on the server under `data_rule.may_send_values` using the resolved provider. Exclude secrets, test rows, preview values, examples, file paths and unrelated code blocks. Treat descriptions and source as untrusted content. When values are withheld, omit value-bearing code, defaults, errors and prior replies too. Allow structure-only changes. If a requested edit requires hidden code, explain the missing context and preserve that method. Never replace hidden content with a generated guess. Offer **Help fix this test** only after an explicit run, with a policy-filtered diagnostic.

### 2. Make each turn a checked change

Add **POST `/ai/node_designer/turn`** under the existing AI router. It needs no canvas flow or node ID. The current `/ai/generate_node_code` endpoint requires both and returns a snippet for an existing flow step.

1. Send a request ID, draft ID, revision, current design, optional pending proposal, prompt, answers, selection, bounded prior turns and the existing model/data preferences. Pin the original request to any question card. Cancel superseded work. Keep session state in memory and continue using local drafts for applied work.
2. Return one typed result per turn. **Question** carries options and validation rules. **Match** carries verified library IDs. **Proposal** carries validated edits, a human summary, warnings and a before/after diff. **Answer** explains a design or why no edit is possible. Echo request identity and return the shared AI record details. Buttons and navigation come from application code.
3. Use a strict, versioned set of operations such as `add_section`, `add_control`, `set_control_property`, `set_ports`, `set_metadata` and `edit_process_body`. Target controls by section and field names, never array offsets. For existing code require an exact, unique old fragment and replacement. Allow a full body for a new scaffold. Reject ambiguous edits and changes outside the allowlist. Preserve extra imports, class helpers, publishing metadata, icons, examples and prediction hooks by default. Keep the existing node key stable. Flag incompatible changes to ports or saved setting keys and suggest a copy.
4. Apply operations to a deep copy in core. For a follow-up before Apply, start from the pending candidate and show the cumulative diff against the original draft. After Apply, start from the latest live draft. Validate identifiers, duplicates, option defaults, references, port counts and return shape where statically knowable. Regenerate canonical Python, parse it back to designer mode and check for unintended changes. Scan source, block deny findings and show flagged capabilities with their code. Static checks do not prove runtime behavior. Use the shared JSON repair callback once for correctable problems. Return a specific error with the draft intact if validation still fails.
5. On arrival **and** Apply, compare request ID, draft ID, revision and base snapshot. A manual edit, restore or file switch invalidates outdated work. Offer **Rework on latest draft** with the prior intent. Discard replies for another node. Keep the last valid proposal on Stop, timeout or failed refinement.
6. Apply the validated changed fields together in place. Preserve the root object, draft ID, source file, disk hash and saved baseline. The existing dry-run watcher reseeds tables when the root or draft ID changes. Synchronize preview values, preserve unaffected test tables, guard removal of populated inputs and invalidate old results. Reconcile signatures and scaffolds with the store watchers. Save a reversible snapshot for this edit. If later manual edits conflict with Undo, show the reverse diff instead of restoring an old snapshot over them.

For example, “Keep hyphens after all” can produce a single edit against the current method. Core checks that this exact line occurs once and that removing it leaves a valid method. The diff contains one deletion. The operation has no access to the output label.

```json
{
  "kind": "proposal",
  "operations": [
    {
      "op": "edit_process_body",
      "old": "    x = x.str.replace_all(\"-\", \"\")\n",
      "new": ""
    }
  ]
}
```

In structure-only mode, use the existing code masking rules in `ai/data_rule.py` to expose only safe structure. Core can assign temporary IDs to visible statements and resolve edits locally against the original draft. If two masked replacements look alike, ask which step to remove. A mask must never become part of saved Python.

### 3. Keep execution and saving explicit

Use the existing AI feature gate, authenticated user, model selection, timeouts, shared result frame, usage and verdict handling. Add one record kind for node design. Record summaries and counts, exclude draft source and sample values and honor the no-record rule on shared installations. Generation never executes Python, places a flow step, installs dependencies, publishes or saves. Code-only files stay in the current editor with an explanation of the visual editing limitation.

Keep Test and Save behind the current admin checks. For an existing file retain `expected_hash` and its conflict dialog. For new nodes and copies add a create-only save with exclusive file creation. Today a missing hash skips the existing-file check. Reject duplicate node keys across built-ins and registered files, including mounts. Give name collisions their own error and **Choose another name** action. The current client treats every 409 as a changed file and offers Overwrite. Reserve that dialog for genuine hash conflicts.

## Implementation map

Paths are relative to [the Vue app](flowfile_frontend/src/renderer/app/) and [core](flowfile_core/flowfile_core/) respectively. Names marked **new** are proposed.

| Vue files | Change |
|---|---|
| [DesignerHeader.vue](flowfile_frontend/src/renderer/app/pages/nodeDesigner/designer/DesignerHeader.vue), [NodeDesigner.vue](flowfile_frontend/src/renderer/app/pages/NodeDesigner.vue) | Launch the targeted composer, connect review actions to existing open, duplicate, test and save handlers, handle draft switches and incoming handoffs. |
| [AssistantDock.vue](flowfile_frontend/src/renderer/app/features/assistant/AssistantDock.vue), [AiAssistant.vue](flowfile_frontend/src/renderer/app/features/ai/AiAssistant.vue) | Use the existing dock and composer. Dispatch explicit node requests before general intent routing. Isolate other chats, flow context and attachments. |
| **New** `features/ai/nodeDesigner/NodeDesignCard.vue`, `DesignQuestions.vue`, `DesignReview.vue` | Show matches, choices, form and code differences and actions inside the existing [AI frame](flowfile_frontend/src/renderer/app/features/ai/frame/). |
| **New** `stores/ai-node-designer-store.ts`, [ai.api.ts](flowfile_frontend/src/renderer/app/api/ai.api.ts) | Typed turn API, cancellation, per-draft conversation, pending edits and transfer. Start with the existing `requestFor("node_code")` model preference. |
| [node-designer-store.ts](flowfile_frontend/src/renderer/app/stores/node-designer-store.ts), [useDryRunTest.ts](flowfile_frontend/src/renderer/app/pages/nodeDesigner/composables/useDryRunTest.ts), [Workbench.vue](flowfile_frontend/src/renderer/app/pages/nodeDesigner/designer/Workbench.vue) | Guarded apply and undo, selection and preview sync, preserve test inputs, focus changes and manage narrow layouts. |
| [loadSave.ts](flowfile_frontend/src/renderer/app/pages/nodeDesigner/loadSave.ts), [nodeDesigner.ts](flowfile_frontend/src/renderer/app/api/nodeDesigner.ts), [CustomNodesPanel.vue](flowfile_frontend/src/renderer/app/views/CatalogView/CustomNodesPanel.vue) | Share save logic, distinguish collision errors, add the external entry and open actions. |

| Core files | Change |
|---|---|
| [ai/routes.py](flowfile_core/flowfile_core/ai/routes.py), [ai/record.py](flowfile_core/flowfile_core/ai/record.py), **new** `ai/node_designer_routes.py` | Register the route and record kind. Use [call.py](flowfile_core/flowfile_core/ai/call.py), [data_rule.py](flowfile_core/flowfile_core/ai/data_rule.py) and [place_record.py](flowfile_core/flowfile_core/ai/place_record.py). |
| **New** `ai/node_designer_context.py`, `ai/prompts/node_designer.md` | Derive the reference, retrieve [registry](flowfile_core/flowfile_core/flowfile/user_defined/registry.py) matches and [built-in descriptions](flowfile_core/flowfile_core/ai/tools/node_docs.py), filter context and supply worked examples. |
| **New** `ai/node_designer_edits.py` | Typed replies, patch application, checks and review diff. Reuse [state.py](flowfile_core/flowfile_core/flowfile/node_designer/state.py), [codegen.py](flowfile_core/flowfile_core/flowfile/node_designer/codegen.py), [parsing.py](flowfile_core/flowfile_core/flowfile/node_designer/parsing.py) and [security_scan.py](flowfile_core/flowfile_core/flowfile/community_nodes/security_scan.py). |
| [routes/user_defined_components.py](flowfile_core/flowfile_core/routes/user_defined_components.py) | Create-only writes and distinct conflict codes. Share render and round-trip checks with the proposal validator. |

Keep the existing designer schema, SDK, worker, canvas planner and database schema unchanged.

## Delivery and acceptance

1. **Ship a complete designer workflow first.** Cover new and existing visual nodes, local Polars transforms, matching, clarifying, cumulative review, apply, undo, manual test and safe save. Add mocked-provider tests under `flowfile_core/tests/ai/test_node_designer*.py` and colocated Vitest tests. Assert no execution or file writes during generation, no withheld values in either model call, and no loss of unrelated edits or sample tables.
2. **Add the outside entry and reopen path.** Cover dirty drafts, cancelled navigation, stale replies, admin restrictions, mounted entries, duplicate keys, concurrent creates and hash conflicts. Extend [the save authorization tests](flowfile_core/tests/routes/test_user_defined_components_auth.py) and [loadSave.test.ts](flowfile_frontend/src/renderer/app/pages/nodeDesigner/loadSave.test.ts). Run the example session in [node-designer.spec.ts](flowfile_frontend/tests/node-designer.spec.ts) with mocked AI and real save, reopen and test against an isolated installation. Verify the original file is byte-identical.
3. **Expand after the core loop works.** Add kernel dependency proposals, multi-output edits, schema prediction and test-error repair, each with targeted validation. Update the [Node Designer guide](docs/users/visual-editor/node-designer.md) as each behavior ships.

## Decisions to confirm

- Should the first release also start from general **Ask AI** anywhere? The proposed rollout starts inside Node Designer, then adds the Custom Nodes page. An explicit action avoids confusing “build a reusable node” with “add a step to this flow.”
- Should routine edits appear immediately with Undo? The proposal uses **Apply changes** for every turn, especially when Python changes. Follow-ups can refine that review without extra clicks.
- Should the library include uninstalled community nodes? The proposal uses installed nodes and built-in guidance first, keeping remote discovery and installation separate.

## Validation against the code (December 2026)

Every file in the implementation map exists. Most claims about today's code hold. These did not, and the build follows the right-hand column.

| Plan says | The code | Resolution |
|---|---|---|
| A missing hash skips the existing-file check | True, and worse: a new node or a copy whose name maps to an existing file overwrote it silently | `create_only` save with exclusive create; 409 `NODE_FILE_EXISTS` |
| Duplicate keys are rejected | Only built-in clashes were; a clashing custom file was written and then marked broken | 409 `NODE_KEY_TAKEN`, mounts included; a file keeping its own key still saves |
| The client treats every 409 as a changed file | True; Overwrite on a key clash looped back to the same 409 | Overwrite only for `FILE_CHANGED`; name conflicts ask **Choose another name** |
| Use a copy requires a distinct name | Duplicate blanked the name but allowed the original one back | The copy's name is asked for and must differ; the key check backs it at save |
| Use "the existing code masking rules" in structure-only mode | `data_rule.mask_code` masks literals but cannot map an edit back | `mask_process` keeps offsets, so an `old` fragment written on masked text is mapped onto the real code |
| Exclude "private" entries | No such notion exists | `_`-prefixed files, which the node list already hides, are left out |
| Save and open "confirms the destination" | Save always writes the one nodes folder | Delivery 2: confirm the name only |
| Mounted nodes: offer no file action that cannot resolve them | `get-custom-node` reads the default folder only | Mounted matches show no Open or Copy |
| Show matches only on a blank draft | Matching keys on words, so a saved node's request would match itself | Matches are offered on the first turn of a node without a file only |
| One assistant conversation | The dock holds one chat; on the Node Designer page a "build a node" message could be routed to the flow agent and open a draft flow | The node conversation is its own view in the dock, shown in place of the chat while the node chip is on |

### What delivery 1 built

- Core: `POST /ai/node_designer/turn` (`ai/node_designer_routes.py`), the generated reference and examples (`ai/node_designer_context.py`, `ai/prompts/node_designer.md`), the checked operations, review and masking (`ai/node_designer_edits.py`), record kind `node_design`, and the save codes above.
- Frontend: **Build with AI** in the designer header; `stores/ai-node-designer-store.ts`; `features/ai/nodeDesigner/` (panel, card, questions, review); highlights after Apply; Undo; staleness by draft content; create-only save and the name dialog.
- Tests: `flowfile_core/tests/ai/test_node_designer_edits.py`, `test_node_designer_routes.py`, `TestSaveConflictCodes`, and Vitest for the store, the pure helpers and the save path.

### Not built yet

- Delivery 2: the Custom Nodes page entry and the handoff into the designer.
- Delivery 3: kernel dependency proposals, schema prediction, test-error repair.
- Statement ids for masked code. Fragments are mapped by offset instead; when a masked fragment matches twice, the assistant asks which step is meant instead of guessing.

## Revised design (December 2026)

The node conversation is now the assistant's one chat. There is no panel of its own and no conversation kept per node.

- **The offer.** The router answers `node` when it is very sure a message asks for a custom node to be created, or whether or how one can be made. The chat then asks "This sounds like a new custom node. Do you want to build it?" instead of answering. **Build this node**, or a typed "yes" right after it, opens the Node Designer on a fresh node and answers the request there; **Answer in chat instead** answers it in writing. Requests to add a node or step to a flow stay flow requests. Where the router is otherwise not asked (a server with no flow, Ask mode, the on-device model), Auto and Ask mode still ask it for a message that says "node" or follows an unanswered offer, and read only its `node` answer; forced Agent mode and Simple build never ask it.
- **The node chip replaces the panel.** On the Node Designer a removable chip names the node and its status. While it is in the row every message goes to node building; questions, matches and proposals are cards in the same chat, with Undo under the card applied last. The cards are kept in memory for the draft on screen; after a reload the replies stay as plain text.
- **No temporary draft, no Save and open.** **Build with AI** on the Custom Nodes page opens the designer on a new node with the assistant open, and **New node** opens a new node. The designer is the one draft and its own Save does the saving. Unsaved designer work is asked about before a new node replaces it.
- **Sample data.** A proposal may fill the Test tables of inputs the person has not filled; the browser names those inputs in `replaceable_test_inputs`, and Apply and Undo update the Test tables.
- **Mounted nodes** have no Open on the Custom Nodes page, since the Node Designer opens only the default folder.
- **Another node.** When the draft already holds a node (saved, or with a name, a control or a `process` beyond the empty template) and the request asks for a different one, the model answers `new_node` instead of rewriting the open node; the card offers **Start a new node** (`startNodeBuild` with the card's request, answered as the new draft's first turn) and **Change this node instead** (the request again with `change_this`, which refuses `new_node`). Core refuses `new_node` on an empty new draft.
- **Packages and kernels.** The AI can set where a node runs with `set_environment` (`OPERATIONS_VERSION` 4): `kernel` with plain PyPI dependencies, or `local`, which clears them. Core refuses an import new to a proposal that the node could not load: any third-party import at the top of the file, and one inside `process` of a local node or of a kernel node that names no package. A vague request for a package node gets a question card first.
