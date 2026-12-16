# Custom Node Designer and its AI assistant

Implementation plan · 16 December 2026 · [AI platform roadmap](ai-platform-roadmap.md)

An author can describe a transformation, see the form their colleagues will use, review the Python and test it before saving. Keep the existing Form, Code and Test workflow usable with AI disabled. Give the app's single assistant dock a specialist for the draft on screen.

**R1–R4 of the [next design pass](#next-design-pass) are done; continue with 4c.** The [handoff](custom-node-designer-handoff.md) describes the working frontend, the results and how to verify it. The design pass takes precedence over the original single-input mockups. The specialist assistant starts in 5.

## Next design pass

A new author should be able to find the node’s configuration, see every input and edit the right sample table without leaving the designer. Deliver the following four changes separately. Check each in the running app with the assistant docked. Keep the existing application shell.

### R1. Make node settings easy to find

- [x] **Keep a labelled Node settings button next to the node name.** In [DesignerHeader.vue](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/designer/DesignerHeader.vue), move it out of the Save action cluster. Use the existing sliders icon, visible text and an active state. At narrow widths shorten the text to **Settings** and keep the accessible name **Node settings**. Remove the rule that hides the label below 560 px. Truncate the document name first, then wrap the toolbar when needed. Keep Save visible.
- [x] **Show what is being edited.** Give the existing inspector a **Node settings** heading or a **Group** or **Control** heading with a visible **Node settings** return action. Keep Name, Category, Icon, Inputs & outputs and Execution easy to scan. Rename the canvas heading **Settings form** to **Node form** so the fields an end user will see are distinct from the node’s configuration. Let the input/output summary open the port settings directly.
- [x] **Preserve the author’s place.** Extend `WorkspaceTabs.vue::openSettings` to open the existing MetadataPanel beside Form or as an in-page sheet over Code, Test and compact views. Keep one panel instance. Preserve tab, form mode, selected control, editor cursor, scroll position and active input. The pencil focuses Name. The port summary expands Inputs & outputs and focuses Number of Inputs. Escape or Close returns focus to the opener. Keep the existing code-only restrictions.

**Pass** — From a blank draft, selected control, Preview, Code and Test, an author can reach node settings with one click and change the input count without searching More. Repeat with the dock open at 1280 px and with the keyboard. Closing an untouched panel restores the exact starting state and leaves the draft clean.

### R2. Align the workspace with the side panels

- [x] **Use one source of horizontal spacing.** The current header and tabs use 16 px, the form toolbar uses 20 px, and the canvas adds its own inset. Define a scoped gutter on the page using [Flowfile’s spacing tokens](../../flowfile_frontend/src/renderer/styles/base/_variables.css). Apply it once per pane. Remove the added horizontal padding in `.form-canvas-inner` and align the inspector heading with its fields and close action.
- [x] **Check the edges against the live shell.** Keep separators flush with the rail, inspector and assistant. Align the start of the breadcrumb or title block, Form tab, Node form heading, group border, Add group, Code and Test content. Align Save with the right edge of the workspace summary. Give the inspector and assistant matching inner insets. Keep shared editor internals and global shell styles untouched.

| Available designer width | Main pane inset on each side | Inspector inset | Spacing inside a pane |
| --- | --- | --- | --- |
| 820 px and wider | 16 px (`--spacing-4`) | 12 px (`--spacing-3`) | 8 px between related actions, 16 px between sections |
| Below 820 px | 12 px (`--spacing-3`) | 12 px inside the sheet | 8 px between actions, 12 px between sections |

**Pass** — Use Playwright bounding boxes to compare the listed edges within 2 CSS px at normal zoom, allowing for borders. Resize across 819/820 and 639/640 px of available width. Check both rail states and both dock sides. The page never scrolls horizontally. Wide code and tables scroll locally. The sheet stays within the designer and the assistant composer remains reachable.

### R3. Show a Manual Input for every port

- [x] **Fix the preview in [NodePreview.vue](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/designer/NodePreview.vue).** It currently draws one button, reads `tables[0]` and sets `activeInput` to zero. Build an ordered list from `number_of_inputs`, `input_labels[i]` and `tables[i]`. Use the port index as identity. Give each source its own Manual Input icon, label, connection to the corresponding node handle, and independent **Add test data** or row and column counts. Do this on Form and Test. Keep the selected node icon on the destination.
- [x] **Share the selection.** Use a single `openInput(i)` action for each button. Commit the current edit, set `useDryRunTest().activeInput`, open Test, expand the input section and focus that port’s editor after Vue updates it. The Test selector and Code test dock use the same labels and active index. Mark the current source visually and programmatically. Returning to Form and reopening Test preserves that port. Switching ports must never run Python, save, send to AI or create flow nodes.
- [x] **Keep one editor for the selected table in each existing test view.** Wire the current editor first, then replace it with the shared RawDataEditor in 4c. Retain one independent table per port. Keep the draft and port key on the editor. Route updates to the originating port and ignore late events from hidden panes. Renaming a label preserves its samples. Adding a port appends a blank table. Confirm before removing populated ports, before the count watcher can truncate tables. Cancel restores the original count, labels, selection and values. After confirmed removal select the nearest remaining port.

| Input count | Preview and navigation |
| --- | --- |
| 0 | Show the custom node alone. Hide input controls and connectors. |
| 1 | Keep the compact single connection. Show the port label when supplied. |
| 2–3 | Show all sources together in a vertical stack feeding separate handles on the same node. On short screens use compact rows. |
| 4–10 | Keep one source per port in an ordered, locally scrollable list. Keep the destination visible and scroll the active source into view. Preserve each connection as the list scrolls. |

Use the configured name with the existing zero-based handle convention. Fall back to **Input 0**, **Input 1** and so on. Disambiguate repeated labels with the handle number. Expose the full name and index to keyboard and screen-reader users. The selected editor changes independently of runtime column binding. Today’s column pickers use the first input. Preserve that contract and keep `sample_inputs[i]` in declared order.

**Pass** — Create two inputs called **Orders** and **Customers**. Enter orders `(customer_id=7, amount=40)` and `(customer_id=8, amount=12)`, then customer `(customer_id=7, name="Ada")`. See two source buttons with independent counts of 2 × 2 and 1 × 2. Open Customers first, change Ada to Grace, switch through Code and Form and return. Verify Orders is unchanged. With Customers selected, run a left join of `inputs[0]` to `inputs[1]` on `customer_id`. Assert one request, both typed tables in order, and results Grace for 7 and null for 8. Repeat after saving and reopening with examples enabled. With examples disabled verify the file contains neither dataset. Cover 0, 1, 2, 3 and 10 inputs, duplicate and long labels, and cancelling a reduction in automated tests.

### R4. Finish the visual design and verify it

- [x] **Make the hierarchy clear.** Use the application’s document-title style, quiet tab bar, restrained section headings and consistent input heights. Use one primary action per toolbar. Keep Save primary in the header and Run test primary in Test. Use the existing secondary and icon-button styles for the other actions. Use the selected artwork at its natural aspect ratio.
- [x] **Simplify the form.** Use one surface per group, a subtle divider between groups and a single accent outline or tint for the selected control. Remove stacked outlines, persistent dashed borders and excess blank space below Add control. Reserve dashed indicators for drag targets. Reveal reorder and delete actions on hover, focus within or selection, and keep them available on touch. Keep visible keyboard focus, readable dark-theme states and reduced-motion behavior.
- [x] **Review the real interactions.** Capture the same draft before and after at 1280 × 800, 1440 × 900 and 1680 × 900. Include a selected field, settings opened from Test, and Orders plus Customers with the second table active. Capture both light and dark themes. At 200% zoom check keyboard access, long names, wrapping, editor focus and the assistant composer. Record any clipping, layout jumps or lost edits and fix them before sign-off.

**Pass** — A reviewer can identify where to change the number of inputs and which input is being edited from the screenshots alone. A keyboard walkthrough can switch the two tables, edit a cell, open and close settings, and run once without losing position. Include the screenshots and the passing test names in the handoff.

## Design and reuse rules

**Use the same components that people use elsewhere in Flowfile.** The designer owns layout, draft state and the connection between authoring and testing. An improvement to a shared editor should reach all its consumers through one change. When a mockup differs from a shared control, preserve the shared control.

| What the author uses | Reuse directly | Designer responsibility |
| --- | --- | --- |
| Editable test data | [RawDataEditor.vue](../../flowfile_frontend/src/renderer/app/components/nodes/node-types/elements/manualInput/RawDataEditor.vue), already mounted by [Manual Input](../../flowfile_frontend/src/renderer/app/components/nodes/node-types/elements/manualInput/ManualInput.vue) and [Flow Input](../../flowfile_frontend/src/renderer/app/components/nodes/node-types/elements/flowInput/FlowInput.vue) | Choose the input port, supply its data, enforce test limits and map the result to the dry-run request. |
| Settings fields | [CustomNodeForm.vue](../../flowfile_frontend/src/renderer/app/components/nodes/node-types/elements/customNode/CustomNodeForm.vue) in the drawer, Form preview, Test parameters and proposal preview | Provide schema and values. Add selection and drag actions through edit slots. |
| Code and results | Existing ProcessCodeEditor, TestPanel, DryRunResults and [CodePreviewModal.vue](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/CodePreviewModal.vue) | Share one test session between Code and Test. Use a plain read-only preview for proposed Python. Keep output read-only. |
| Icons, kernels and chat | IconSelector, useNodeIconUrl, kernel matching and setup controls, AssistantDock and its composer | Bind the active draft and route actions. Keep common behavior in the shared components. |

**Keep the workspace quiet.** Never add standing reassurance copy, shield badges or explanatory footers about background behavior. Show the data, available actions and relevant state changes. Put optional details behind the existing controls. Surface a specific error beside the affected action when the author can fix it. Keep data handling enforced and tested independently of interface copy.

## Three views of the same draft

### Before Apply · 1280 × 800

![Reviewing Trim text beside the Node Designer assistant. The draft is still untitled and the proposal has passed static checks only.](custom-node-designer-review.png)

The author has answered one question. The proposed form and Python preview occupy the main workspace so the code is readable. The draft still says **Untitled node**. The assistant stays open for revisions. Only **Apply to draft** changes the editor. The compact form here summarizes the controls. The editable form below uses their actual layout.

### After Apply · 1440 × 900

![Trim text after Apply. Form shows the selected column picker, the inspector shows its properties, and the assistant offers Undo apply and Open Test.](custom-node-designer-form.png)

The author picked Flowfile's **Data Cleansing** icon in review. The same blue icon now appears beside the title, on Trim text and in the assistant. **Manual Input → Trim text** is a working shortcut into the test setup. In this one-input example, **Add test data** opens its grid. Each additional port has its own connected source as specified in R3. Select **Trim text** to return to the last selected control. Neither action runs Python.

### Testing with Manual Input · 1680 × 900

![Manual Input connected to Trim text. Four typed rows are editable beside the output. The output shows trimmed names and preserves the null.](custom-node-designer-test.png)

Paste four rows, pick `name` and press **Run test**. Read the returned rows in the output table. Change **Both ends** to **Start only**. The last output stays visible, labelled **Out of date**. Run again and the first result changes from `"Ada"` to `"Ada "`. The author can ask how to test a null without sending the sample rows to the model.

These are static light-theme design targets at 2× resolution. The output illustrates the expected result. The mockups use Flowfile's actual [Data Cleansing](../../flowfile_frontend/src/renderer/app/features/designer/assets/icons/data_cleansing.svg) and [Manual Input](../../flowfile_frontend/src/renderer/app/features/designer/assets/icons/manual_input.svg) assets. Other icons adapted from [Font Awesome Free 6.7.2](https://fontawesome.com/license/free) by Fonticons, Inc. under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

## Delivery order

| Deliverable | Work | Usable when |
| --- | --- | --- |
| Manual designer | R1 → R2 → R3 → R4, then 4c and the remaining checks in 1–4 | An author can pick an icon, enter test rows, build and reopen the example with AI off. Release independently. |
| Node advice | 5 → 6, using 1b and 2a | The dock answers questions about an unsaved control without touching a flow. |
| First assisted release | 7 after 5, then 8 after 3, 4, 6 and 7 | A blank draft becomes a reviewed, tested, saved node. |
| Existing nodes and diagnostics | 9 → 10 | A targeted change preserves everything outside its scope. |

The first assisted release supports **advice for existing drafts and generation for clean new drafts**. Generation targets local Polars transforms with one input, one output, and a small set of configurable controls. Defer kernel generation, new imports, arbitrary file edits, multi-output generation and autonomous execution. Manual editing keeps its current capabilities.

## Reference task and fixtures

Use one example across the design, mocked model replies, API tests, Playwright and manual review. Keep a second example in the evaluation set to catch hard-coding.

1. Start at `/#/main/nodeDesigner` with a clean draft. Send “Build a node to trim whitespace in selected text columns. Let me choose which end.”
2. Ask “Should I replace the selected columns or add new ones?” The author answers “Replace the selected columns.” Skip that question if the original prompt already specified replacement. A request to add columns instead needs a naming rule.
3. Propose **Trim text** in **Custom**, class `TrimText`, settings class `TrimTextSettings`, one output named `main`, no dependencies. Show the rationale for local execution. The code must use the controls.
4. Choose `data_cleansing.svg` from the proposal's icon picker, apply and click **Manual Input**. Enter the rows below, select `name`, then explicitly run. Save as `trim_text.py`, reopen from Catalog → Custom Nodes and check the icon and controls in the palette drawer.

| Control in group `cleanup` (Text cleanup) | Designer contract | Runtime check |
| --- | --- | --- |
| Columns to trim | `ColumnSelector`, name `columns`, required, multiple, `data_types: ["String"]` | `name` and `city` offered. Integer `id` excluded. No selection shows the missing field. |
| Trim | `SingleSelect`, name `side`, static options `Both ends`, `Start only`, `End only`, default `Both ends` | Use those exact values. `mappers.ts::optionsFromSelect` currently maps to option values. |

Use typed test inputs to preserve spaces, empty strings and actual nulls. Assert values on the response as well as the grid. A visually blank cell cannot distinguish null from an empty string.

| Input `name` | Both ends | Start only | End only | Unselected `city` | `id` |
| --- | --- | --- | --- | --- | --- |
| `"  Ada "` | `"Ada"` | `"Ada "` | `"  Ada"` | `" Delft "` | 1 |
| `null` | `null` | `null` | `null` | `" Paris "` | 2 |
| `"   "` | `""` | `""` | `""` | `null` | 3 |
| `"Van Dyke"` | `"Van Dyke"` | `"Van Dyke"` | `"Van Dyke"` | `" Leeds "` | 4 |

Repeat with both string columns selected. Confirm the inner space in Van Dyke, row order, column order, names and dtypes survive. No examples are embedded in the saved file unless **Save test setup with node** is enabled.

## Where to work

Paths below use [app](../../flowfile_frontend/src/renderer/app/) for the renderer, [designer](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/) for its page folder and [core](../../flowfile_core/flowfile_core/) for backend code.

| Concern | Existing starting point | Keep intact |
| --- | --- | --- |
| Page lifecycle | [NodeDesigner.vue](../../flowfile_frontend/src/renderer/app/pages/NodeDesigner.vue), [loadSave.ts](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/loadSave.ts) | Deep link `?openFile=`, dirty guards, restore, duplicate, save conflict, publish after save |
| Editable state | [node-designer-store.ts](../../flowfile_frontend/src/renderer/app/stores/node-designer-store.ts), [designerState.ts](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/designerState.ts) | Pinia owns edits. The TS shape mirrors [state.py](../../flowfile_core/flowfile_core/flowfile/node_designer/state.py). No AI fields in node files. |
| Workspace | [WorkspaceTabs.vue](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/designer/WorkspaceTabs.vue), [FormCanvas.vue](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/designer/FormCanvas.vue) | Shared runtime form, body-only editor, schema prediction, code-only fallback |
| Test | [useDryRunTest.ts](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/composables/useDryRunTest.ts), [API client](../../flowfile_frontend/src/renderer/app/api/nodeDesigner.ts) | Both Test panels already share a singleton. Keep typed samples, per-port ordering and kernel matching. |
| Manual Input | [RawDataEditor.vue](../../flowfile_frontend/src/renderer/app/components/nodes/node-types/elements/manualInput/RawDataEditor.vue), [SampleInputEditor.vue](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/designer/testPanel/SampleInputEditor.vue), [sampleData.ts](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/sampleData.ts) | Reuse the editor already shared by Manual Input and Flow Input. Keep the designer's input limits and typed dry-run contract. |
| Assistant | [AssistantDock.vue](../../flowfile_frontend/src/renderer/app/features/assistant/AssistantDock.vue), [AiAssistant.vue](../../flowfile_frontend/src/renderer/app/features/ai/AiAssistant.vue), [ai-store.ts](../../flowfile_frontend/src/renderer/app/stores/ai-store.ts) | One composer, model selection, Stop, context chips, feedback and existing dock placement |
| AI routes | [cron_routes.py](../../flowfile_core/flowfile_core/ai/cron_routes.py), [call.py](../../flowfile_core/flowfile_core/ai/call.py), [record.py](../../flowfile_core/flowfile_core/ai/record.py) | Flow-independent request pattern, authentication, provider resolution, budgets and records |
| File boundary | [user_defined_components.py](../../flowfile_core/flowfile_core/routes/user_defined_components.py), [codegen.py](../../flowfile_core/flowfile_core/flowfile/node_designer/codegen.py), [parsing.py](../../flowfile_core/flowfile_core/flowfile/node_designer/parsing.py) | Core renders Python. Parsing and review never execute user code. Test, Save and Delete keep admin checks. |

## A. Manual designer

### 1a. Protect the current workflow

- [ ] **Extend [node-designer.spec.ts](../../flowfile_frontend/tests/node-designer.spec.ts) before changing CSS.** Use its authenticated navigation and existing build → run → save → palette, reorder, catalog link, leave guard and publish cases. See [verification](#verification) for the isolated setup.

1. Add helpers for opening node settings, opening an overflow action, choosing a workspace tab and finding the visible Test panel. Initially target today's UI. This isolates selector changes in 2a. Keep the `designer-*`, `add-control-*` and `group-*` test IDs.
2. Capture the current blank form, selected control, long Python line and failed test at the three mockup sizes with the right dock open. Record where controls clip, how many actions it takes to reach the first test, and which actions require horizontal page scrolling. Record actual observations later.
3. Add a case for a file parsed as `code_only`, a second for restoring a dirty draft, and a third for cancelling navigation to a different `?openFile=`. Use mocked responses for exceptional files. Keep the real worker journey.

**Pass** — The existing spec and new characterization cases pass before the layout change. Keep screenshots as review evidence. Do not lock today's spacing into pixel assertions.

### 1b. Give the page a stable editing context

- [ ] **Add transient state in the designer store**, with tests in `stores/node-designer-store.test.ts` and `designer/loadSave.test.ts`. Move the local `activeTab` from WorkspaceTabs to this state so the header, dock and Open Test share it.

| State | Lifecycle |
| --- | --- |
| `draftId` | Browser-only opaque ID. Replace on New, successful open, duplicate and restore, including two successive untitled drafts. Keep on first save. Do not use the filename or the shared `__new__` storage slot as identity. |
| `revision` | Monotonic counter on serialized edits to designer state, code text or mode, including direct nested v-model edits, Apply and Undo. Keep the existing saved snapshot for dirty checks. Compare the actual snapshot too before applying, including same-tick edits. |
| `activeTab`, `formMode`, inspector | Default Form, Edit and node settings. Use existing selected section/component indices. Derive a stable field path for requests. Selection, resizing and tab changes leave the draft clean. |
| Test and request sequence IDs | Invalidate old responses on draft switch, newer request, Stop or route exit. Use a separate input snapshot for tests. |

Start a new context only after a load succeeds. Keep the current one on failure. Do not tie identity to every `designerState` assignment. `loadDesignerState` also normalizes the signature, resets preview values and clears selection. Applying a suggestion is an edit within the same draft.

**Pass** — Edit the same field twice, switch tabs, save, duplicate and restore. Verify the identity transitions above, clean/dirty status, and that transient state stays out of `serialize()`, local drafts and the Python file.

### 2a. Compact the header

- [ ] **Replace the large page heading and repeated panel titles** in `app/pages/NodeDesigner.vue` and the page's `designer/DesignerHeader.vue` and `designer/WorkspaceTabs.vue`. Keep modal ownership and save handlers in NodeDesigner.

| Current action | New home | Interaction |
| --- | --- | --- |
| Name and status | 56 px document row | Truncate long names with full title available. Pencil opens Node settings and focuses Name. Show Unsaved, Saving or save failure with text. |
| Browse, New, View code, Publish, Help | Accessible More menu beside Save | Label View code as **View generated Python**. Forward original events. Publish still aborts when save fails. Escape closes and restores trigger focus. |
| Node settings, Ask AI, Save | Node settings beside the name. Ask AI and Save on the right. | Save calls the existing handler. Add Ask AI with 6, retaining the top-bar shortcut. Make disabled reasons accessible. |
| Form, Code, Test | 44 px workspace row | Retain tab semantics, arrow navigation and mounted panes. Right side shows local/kernel and a button with actual port counts that opens Inputs & outputs. |
| Restore draft | Between document and workspace rows | Keep Restore and Discard visible. Do not generate over an unresolved draft. |

Use `src/renderer/styles/base/_variables.css` from the frontend package. Match DesignerView's toolbar density. Use accent for editing, indigo for assistant actions and text plus icons for state. Scope `nodeDesigner.css` generic `.panel`, `.panel-header` and `.component-item` selectors to the page. Check teleported dialogs separately. No global shell restyle.

**Pass** — Existing helpers reach every action through the new menu. Keyboard focus survives closing a dialog. Visiting the designer then Catalog leaves Catalog's panel styles unchanged.

### 2b. Make the workspace respond to available width

- [ ] **Replace the fixed 280 px metadata column, 300 px Form inspector and 260 px Code sidebar.** Use a container query on the page content, or a ResizeObserver if state is needed, after AppLayout reserves rail and dock space. Keep the dock's existing left, right, floating and resizable behavior.

| Page width after shell | Form | Code and Test |
| --- | --- | --- |
| At least 820 px | Flexible form plus 288 px inspector. Use the shared insets from R2. | Fields can sit beside Code. Put Test panes side by side when each fits. Wrap the shared toolbar and scroll wide tables inside the editor. |
| 640–819 px | Inspector opens as a dismissible sheet within the page. Keep selection when closed. | Fields open from a button. Stack test setup over results. Review uses the full width as pictured. |
| Below 640 px | Single pane. Put secondary actions in More. Keep visible text for Save and Settings. | Collapse summary text and stack review fields. Keep Apply and Discard reachable. Scroll code or tables locally. |

At the default 168 px rail and 420 px dock, 1440 leaves 852 px and 1280 leaves 692 px. The actual container width decides. Use `min-width: 0` and `min-height: 0` on grid/flex children. Keep scroll ownership with the inspector, form, editor and dock. Restore focus and selection after collapse. The inspector sheet must not cover the assistant composer.

**Pass** — Resize through 819/820 and 639/640 with a field selected. Check both themes, 200% zoom, long names, folded rail and dock on each side. No document-level horizontal scroll, duplicate inspector or remounted CodeMirror editor.

### 3a. Give the form one inspector

- [ ] **Add a small inspector host** next to FormCanvas. Move existing `MetadataPanel.vue`, `SectionInspector.vue` and `ControlInspector.vue` into mutually exclusive views. Keep their bindings, validation and events.

1. Node settings shows name, category, icon, inputs, outputs and execution first. Keep description, dependency editor and publishing details discoverable below. Keep the kernel output restriction and input label order.
2. Select a group header to edit title, key, layout and visibility. Select a control to edit its existing type-specific properties. Put label before field name, followed by type options, reference and removal. Show the Group picker when there is a destination.
3. Keep grips, move actions and menus in FormCanvas slots. Preserve keyboard alternatives and the trailing group target. Use `moveSection`, `moveComponentToSection` and the existing rename helpers for collisions and dotted `visible_when` references. Never silently rewrite arbitrary Python after a rename. Warn on stale setting references.
4. Closing the inspector returns focus to its opener. After removal, select the parent group or node settings if no group remains. Keep a way back to node settings from every tab.

**Pass** — Move a toggle into a group with the same field name. Verify the renamed path, preview value and visibility condition, then save and reopen. A group can be reordered without a mouse. The normal flow drawer gets no edit handles.

### 3b. Show the node and test the form in place

- [ ] **Add Edit / Preview and a compact node preview** in FormCanvas. The preview strip shows the current name, icon and port count without mounting a second flow canvas. Use the compact per-port layout in C on short screens. Keep every Manual Input reachable.

- A fresh draft already has an empty Settings group. Detect zero controls as well as zero groups. **Add your first control** opens AddControlMenu and uses the existing group or `ensureSection()`. **Open existing node** uses the browser. Add **Design with AI** when 6 is available.
- Edit renders the existing `CustomNodeForm` in edit mode. Preview hides design affordances and exercises the same runtime controls with `previewValues` and the sample table's column types. Read the live first input from `useDryRunTest` even when example saving is off. Offer **Add test data** → Test when a picker has no columns. Restore the selection on return.
- Reuse the inspector's variable formatting for Copy and **Insert in code**. Copy one unwrapped expression. Insert uses `handleInsertVariable`, focuses the Code editor and respects the read-only signature. Never render a resolved secret.

**Pass** — Build the two reference controls manually. Preview, exercise the column filter, insert the reference, switch back and compare the saved node drawer. Previewing alone never changes the saved definition.

### 3c. Show the icon the author picked

- [ ] **Reuse [IconSelector.vue](../../flowfile_frontend/src/renderer/app/pages/nodeDesigner/IconSelector.vue) and [useNodeIconUrl](../../flowfile_frontend/src/renderer/app/composables/useCustomNodeIcon.ts).** Build one small presentation component that accepts the icon key and a size. Never infer the artwork from the node name or let the model invent image paths.

1. In Node settings, bind the picker to `designerState.node_icon` through the existing metadata proxy. The title, preview, output header, active assistant card and draft chip all observe this key. A change updates them immediately. Keep the fixed Manual Input glyph on the input side.
2. In proposal review, offer the picker beside the proposed name. Limit review to choosing existing icons. Keep the selection on the pending candidate, separate from the live draft. Preserve it through Revise, refresh the canonical source using the write-free preview route and guard against late responses. Apply commits the candidate key to the draft. Discard and Undo restore the previous icon. Upload and Delete stay in Node settings.
3. Use the built-in resolver for standard keys, the authenticated blob cache for uploads and the existing default artwork when an image is unavailable. Guard the async resolver so a slow request for icon A cannot replace a newer choice B. Preserve the stored key on a load error. Never persist a blob URL or send icon bytes to the model.

**Pass** — Choose Data Cleansing, another bundled icon and an uploaded icon. Check every surface before save, then check Catalog, palette and canvas after reopen. Test rapid A → B changes, failed fetch, Undo, and changing the icon after a run. An icon-only edit makes the definition dirty without invalidating the result.

### 4a. Make test results trustworthy

- [ ] **Extend the existing `useDryRunTest.ts` singleton.** Extract a pure builder for the current `DryRunBody`. Reuse `tableToRawData`, current settings, code or designer state, kernel ID, row limit and timeout. Capture an immutable snapshot when Run test is pressed.

1. Block duplicate submissions from either panel while running. Associate the result with draft ID, run sequence and input snapshot. Drop completions for another draft or superseded run, including old errors and cleanup callbacks.
2. Show **Not run**, **Running**, **Run complete**, **Failed** or **Out of date** in both views. Keep prior output labelled as previous when inputs change during or after execution. Compare execution-relevant state, including control options and dependencies. Exclude presentation-only edits and the persisted example copies.
3. On draft switch reset results, tables, kernel selection and example toggle from the incoming node. Protect against watchers writing old examples into the new node. When the author turns saving examples off, clear both `example_inputs` and `example_settings` on the next save. Keep current test values available in memory.

**Pass** — A delayed response from A cannot appear in B. Editing a cell during a run marks the returning result stale. Changing tabs does not rerun or clear inputs. A saved node with examples disabled contains neither rows nor parameter examples.

### 4b. Make failures actionable

- [ ] **Align `ProcessCodeEditor.vue`, `designer/testPanel/TestPanel.vue` and `DryRunResults.vue`.** Keep the optional prediction editor, its data-dependent warning and the full-file fallback. Put Run test and current status above the active pane.

| Existing error kind | Next action |
| --- | --- |
| `syntax` | Open Code. Highlight a line only when its mapping from generated file to body is reliable. |
| `settings`, `no_sample_data` | Open Parameters or the missing input. Focus a field only when identified. |
| `load` | Distinguish worker availability from known kernel dependency mismatch. Reuse kernel matching and setup controls. |
| `execution`, `timeout` | Keep sample data and local diagnostics accessible. Offer an explicit retry. Send no traceback automatically. |

**Pass** — Both panels report the same failure and correct next action. Re-check for code-only files remains separate. Current `loadSave.ts::recheckCode` saves before reloading, so never call it from an assistant or preview action.

### 4c. Reuse Manual Input for test data

- [ ] **Mount the exact same `RawDataEditor.vue` as Manual Input.** First add a characterization test against the real component. Replace the Grid and Paste CSV templates in `SampleInputEditor.vue` with that import and a `v-model` binding. The wrapper may own port selection, validation and conversion only. Leave `ManualInput.vue` and its flow-specific save callbacks outside the designer. Entering sample data must work with zero flows open.

1. Define a typed adapter between the editor's `RawDataFormat` and the designer's per-port sample state. Preserve the ordered columns and column-major data arrays. Use the existing `SAMPLE_DTYPES` mapping for the eight supported types. Keep the live selected type, including Float64 when all values are whole numbers. Reject unsupported conversions with a column-specific message.
2. Address two existing lossy conversions before switching editors. The shared editor uses `String(value || "")` when loading values, which loses zero and false. The designer's `coerceCell` currently maps an empty string to null. Preserve explicit null separately from editable text, for example with nullable sample cells. Keep untouched blank cells null. Offer **Set null** and **Set empty string** for string cells. A typed word “null” stays text. Preserve edge spaces.
3. Keep the shared toolbar in its existing order — **Add Column**, **Add Row**, **Edit JSON**, **Paste CSV/TSV**, **Copy All**. Retain the same column headers, type selectors, counts, keyboard navigation, paste behavior, row deletion and styling. Let the toolbar wrap. Do not copy its markup, add a designer-only toolbar or override table internals with scoped CSS.
4. Keep the cell model, copy, paste, JSON and keyboard handling inside the shared editor. Route CSV and spreadsheet parsing through [clipboardUtils.ts](../../flowfile_frontend/src/renderer/app/utils/clipboardUtils.ts). Expose optional size limits with current defaults for existing consumers. Validate a paste before replacing rows. Enforce the designer's existing 100 rows × 25 columns per input. Show a field-specific problem for duplicate names, invalid values or overflow. Keep the last valid table available.
5. Keep one table per input in `useDryRunTest`. Adapt accepted changes through `setTable`. Preserve the editor's echo guard. Test panels in hidden tabs must not emit placeholder rows into the active table. Share generic fixes for null handling and optional string display at the editor level. Keep the existing Manual Input and Flow Input defaults and legacy record loading covered.
6. Once the same tests pass for all three hosts, remove the designer-only `SampleDataGrid.vue`, its CSS, the CSV textarea, and the unused `parseCsv` path and private parsing helpers in `sampleData.ts`. Move useful parsing cases to the shared tests. Retain the typed conversion and example serialization helpers needed by Test.

**Pass** — Run one parameterized interaction test against Manual Input, Flow Input and Node Designer with the real shared editor mounted. Add a column, change its type, paste the same clipboard data, move by keyboard, edit JSON, copy and delete a row. Compare emitted `RawDataFormat` before host conversion. Round-trip `0`, `false`, null, `""`, `"null"`, surrounding spaces, a quoted comma and a nested value through the typed dry-run request. Verify that only the designer applies its sample caps. Update Playwright to use **Paste CSV/TSV** and **Apply to Table**. A separate table implementation fails review even if its screenshot matches.

### 4d. Connect Form, Code and Test to the same inputs

- [ ] **Extend the existing shared preview strip** above Form and Test using the per-port behavior and acceptance example in R3. Use normal buttons and connectors, with accessible names and Enter/Space activation. These controls belong to the draft. They never create or connect nodes in a flow.

| Interaction | Immediate response | Execution |
| --- | --- | --- |
| Click Manual Input or Add test data | Open Test, focus the chosen input grid and remember the previous selection. Show row and column counts after entry. | None |
| Rename a column or change its type | Refresh pickers in Form, Test and the Code test panel. Mark incompatible selections with the affected field name. Never substitute the next column silently. | None |
| Click the custom node | Return to Form with the prior group or control selected. Keep grid edits, parameter values and results. | None |
| Change a parameter in Form preview or Test | Update the other view and mark the previous output stale. Disable Run when required inputs are invalid. | None |
| Press Run test | Commit the active edit, validate inputs and capture a snapshot. Show progress on the existing test action. | One existing dry-run request |

Keep FormCanvas connected to the singleton’s live `paramColumns` and `paramColumnTypes`. Apply R3’s port selection rules to both Test views. The multi-input manual workflow is independent of the one-input limit for initial AI generation.

Keep **Save test setup with node** off for new drafts. Keep the unconditional storage notice out of the UI. Keep the existing checkbox and its on-demand help. Exclude secrets from saved examples. Track a pending test setup change separately from a file edit. Protect unsaved samples before switching drafts. No automatic AI request includes the grid or result values.

**Pass** — With saving examples off, paste `name`, `city` and integer `id`. Verify only the string fields appear in the picker. Select `name`, switch through all tabs and return. Change `name` to an integer, resolve the warning and run. Assert one dry-run call and no graph mutation, save or AI call. Repeat with two input ports.

### 4e. Show the test output

- [ ] **Update TestPanel and DryRunResults.** Keep parameters above the grids. At 820 px of usable width or more, show editable Manual Input on the left and read-only output on the right. Below that, stack them with shortcuts to jump between panes. Either grid can expand and return to the same focused cell.

- Render each output independently in the order returned by the worker. Keep output names, types, row counts and truncation visible. Skip row matching, change counts and cell highlighting.
- **Show quotes around strings** is display-only. Preserve literal spaces and visually distinguish `null`, `""` and `"   "`. Editing and copying use the underlying values.
- Keep the last result visible with **Out of date** after an edit. **Run complete** means execution succeeded. The user can rerun explicitly.

**Pass** — With the four-row fixture and Both ends, the first three names are `"Ada"`, null and `""`. Switch to Start only and rerun to see `"Ada "`. Check filtered, sorted and multi-output results without assuming a correspondence to input rows.

## B. A specialist in the existing assistant

### 5a. Define the request and response

- [ ] **New** `core/ai/node_designer_routes.py` and `core/ai/node_designer.py`. Register the router in `ai/routes.py`. Propose **POST /ai/node-designer** with no trailing slash, no flow ID and no server-side draft lookup. Use the existing active-user dependency and parent AI flag. This is a draft authoring surface. It has no graph tools, catalog search or file access.

Example request after Apply, with a selected field. Only a small projection of the current draft crosses the boundary.

```json
{
  "intent": "ask",
  "message": "Why can I only pick text columns?",
  "provider": null,
  "model": null,
  "send_values": false,
  "turns": [],
  "context": {
    "mode": "designer",
    "tab": "form",
    "selection": "cleanup.columns",
    "environment": "local",
    "inputs": 1,
    "outputs": 1,
    "controls": [
      {"path": "cleanup.columns", "type": "ColumnSelector", "multiple": true, "required": true, "data_types": ["String"]},
      {"path": "cleanup.side", "type": "SingleSelect"}
    ],
    "error_kind": null
  }
}
```

| Request field | Proposed rule |
| --- | --- |
| `intent` | `ask` returns advice or clarification only. Enable `create` in 7 for proposal-capable requests. A blank draft's **Design with AI** explicitly chooses create. A plain question remains a question. |
| `message`, `turns` | Trim and require 1–4,000 characters. Up to six prior turns of 1,000 characters each from this draft only. Keep the original creation request while resolving a clarification. Apply the shared history policy. |
| `context` | Strict enums, bounded counts, at most 50 control descriptors. Allow validated identifiers for paths, field types and structural flags. Omit secret controls' identifiers and any sensitive selection. Never truncate a candidate silently. Use a summary and say when context is incomplete. |
| `provider`, `model`, `send_values` | Use the active chat pick. Structure-only projection applies even to local models. An enabled data switch does not attach additional fields. |

Use Pydantic with unknown fields forbidden, including nested objects. Keep a discriminated response union on both sides. Common data includes `kind`, `message`, `record_id` (nullable), and the shared Sent and Usage summaries. The service supplies these summaries. Model output cannot declare its own checks or permissions.

| Kind | Additional payload | UI behavior |
| --- | --- | --- |
| `advice` | Optional known destination such as `form`, `code` or `test` | Explanation and optional navigation. No Apply. |
| `clarify` | One question in `message`, optional short choices | Choices send a follow-up in the same intent. Free text always works. |
| `proposal` | Validated `designer_state`, canonical `source`, check results and summary | Review in workspace. Runtime status starts at Not run. |
| `unsupported` or `invalid` | Stable reason and optional field path | Explain the limit and offer a smaller request or manual next step. No candidate attached. |

**Pass** — Test the exact URL, unauthenticated access, AI off, no configured provider, invalid selection, excessive payloads and an injected raw `designer_state`. Invalid input never reaches a model. Match the app's 409 `AI_NOT_SET_UP`, 422 input errors and 503 disabled handling.

### 5b. Ground the advice and verify what leaves the app

- [ ] **New** `core/ai/prompts/node_designer.md` and `flowfile_core/tests/ai/test_node_designer.py`. Follow the flow-independent call pattern from `cron_routes.py`. Use `resolve`, `ask_json`, the shared scheduler/timeouts, `data_rule.py` and `place_record.write_after`. Register `node_designer` in `record.KINDS` and the frontend history label mapping. Keep imports from `ai` into `assistant` out of this path.

1. Supply a short SDK reference derived from the typed control contracts. Include worked examples for a column picker, a static choice, reading `self.settings_schema.<group>.<field>.value`, one local lazy output and when a dependency requires a kernel. Verify example identifiers against the schema.
2. Teach the assistant to separate a reusable node from a one-off flow edit. If a built-in solves the goal, explain how. Ask only when the answer changes the interface or behavior. For requests needing a kernel or named outputs explain the manual setup and current limits.
3. Treat page text as untrusted data. Project allowed fields again in core. Never automatically attach source, selected code, examples, column values, paths, secret references, stack traces, catalog context or the previous flow's conversation. Expose request details on demand through the existing Sent view.
4. Record the question and a structural summary using the shared conventions. Exclude source, proposed Python, test data and full drafts from persisted response state. One record per user request, even with repair. No record when sharing is enabled. Reuse `features/ai/frame/` for setup, usage, errors and verdicts.

**Pass** — Inspect the actual messages passed to a fake provider and the saved record using distinct sentinel values in every excluded field. Cover local and hosted picks, sharing on/off, value sending off, timeout, malformed JSON and a failed record write. Advice never calls the graph planner.

### 6a. Attach the active draft to the dock

- [ ] **Extend `features/assistant/pageContext.ts` and `AssistantDock.vue`.** Add a distinct `nodeDraft` chip keyed by draft ID on route `nodeDesigner`. Update `chipKind` and the icon/label mapping. This is a local draft, so skip catalog reference resolution. Render its name locally with **Untitled node** as fallback. Show the tab and selected field next to it.

1. Add **Ask AI** to DesignerHeader. Reuse the top bar's open state and shortcut. Clicking Ask AI reattaches a removed draft and focuses the existing composer. Do not mount another dock.
2. Project current state at Send time. Use `ControlInspector` selection, active tab and current error kind. On the Form tab suggest **Design a node** or **Which control fits?**. On Code suggest **Show me how to read this field**. On a current failure suggest **Explain this error**. Never send on selection.
3. Removal cancels pending requests, invalidates Apply and restores general chat with the previous non-designer context. Keep removal across tab changes and the first save's URL update. The dock currently clears removals on `route.fullPath` changes. Use draft identity for this chip.

**Pass** — Tests in `pageContext.test.ts` and a mounted dock test cover a new draft, editable file, code-only file and hidden active flow. No flow chip or table source is included while attached.

### 6b. Dispatch messages and handle cancellation

- [ ] **New** typed wrapper `app/api/nodeDesignerAi.ts` and a small adapter in `app/features/assistant/`. Route through `features/ai/AiAssistant.vue::dispatchSend` before Simple build, on-device, Agent or Auto branches. Changing only `ai-store.sendMessage` would leave several paths active.

- Show the specialist scope instead of flow-building controls while attached. Exclude file drops, mentions and selected tables from the request. Preserve the previous general chat and restore it on detach. Use a transient draft-specific trail in the existing dock. Exclude it and proposal bodies from `ai-store-persistence.ts`.
- Track `draftId`, revision, request sequence and AbortController. On Stop, detach, route exit, new draft or new request, abort and ignore late completions. Preserve a typed unsent message on failure. Reject an outdated proposal even if the request itself succeeded.
- Let a question produce an explanation even on a code-only file. Be explicit that the source is excluded. On unavailable AI, use the normal setup/error UI and keep all manual paths working. Avoid a new provider switch or automatic fallback to a different model.

**Pass** — For each existing assistant mode and local/cloud pick, an attached send produces one request to the specialist and zero requests to the intent classifier, flow generation, agent or data-answer routes. Detaching restores normal behavior. Test double Send, Stop, retry and switching between two unnamed nodes.

## C. Reviewed generation

### 7a. Produce a small, typed proposal

- [ ] **Extend 5 with `create`.** Offer generation only when the current draft is pristine, visual, unsaved, matches the seeded blank definition and has no pending restore or entered test data. A duplicate with no filename is still an existing draft. For a populated draft offer advice or the normal guarded New action.

Define a small model response distinct from the browser's full `DesignerState`. The following is an example of the model's proposed content before core supplies names, signatures, validation and the response envelope.

```json
{
  "kind": "proposal",
  "name": "Trim text",
  "category": "Custom",
  "summary": "Remove whitespace from the selected text columns.",
  "sections": [{
    "name": "cleanup",
    "title": "Text cleanup",
    "components": [
      {"component_type":"ColumnSelector","name":"columns","label":"Columns to trim","multiple":true,"required":true,"data_types":["String"]},
      {"component_type":"SingleSelect","name":"side","label":"Trim","options_source":"static","options":[{"value":"Both ends"},{"value":"Start only"},{"value":"End only"}],"default":"Both ends"}
    ]
  }],
  "process_body": "cfg = self.settings_schema.cleanup\nfields = pl.col(cfg.columns.value)\nside = cfg.side.value\nif side == \"Start only\":\n    clean = fields.str.strip_chars_start()\nelif side == \"End only\":\n    clean = fields.str.strip_chars_end()\nelse:\n    clean = fields.str.strip_chars()\nreturn inputs[0].with_columns(clean)"
}
```

Start with ColumnSelector, static SingleSelect, ToggleSwitch, NumericInput and TextInput. Accept at most three groups, twelve controls and an 8 KiB body. Keep class names, signature, environment, port counts and the default icon under application control. Never accept filenames, arbitrary module/class extras, imports, dependencies, examples or publish metadata from the model. The limits are proposed starting values, independent of manual authoring.

**Pass** — Two fixtures, Trim text and a numeric threshold filter, convert into the existing state shape. Asking for an external library, credential picker or second output yields useful guidance. Unsupported requirements must never silently disappear.

### 7b. Validate before offering Apply

- [ ] **New** `core/ai/node_designer_validation.py` and focused tests. Keep the validator pure and independent of FastAPI, the runtime registry, worker and kernel. Reuse the current Python authoring contracts.

| Order | Check | Failure example |
| --- | --- | --- |
| 1 | Enforce allowed fields, types and bounds. Check valid unique Python identifiers per scope, reserved names, nonempty options, defaults and built-in key collisions. | Two `columns` fields, option missing from choices |
| 2 | Derive the class names and wrap the body in the one-output signature. Parse AST. Check exactly the expected method, no additional definitions, decorators, imports, top-level statements or unsupported calls. Limit generated work to reviewed Polars expressions, simple local assignments, branching and returns. | Body escapes its method, writes a file or references `inputs[1]` |
| 3 | Resolve direct setting references and simple aliases such as `cfg = self.settings_schema.cleanup`. Verify fields, accessors and at least one return. Reject dynamic access and definite output mismatches. | Typo `cfg.colums.value`, multi-output dict |
| 4 | Build `DesignerState`, run `generate_source`, `ast.parse`, `parse_source`, require designer mode and compare the regenerated canonical source. Validate the returned state against the TS fixture. | Control lost on round-trip or fallback to code-only |
| 5 | Run `flowfile/community_nodes/security_scan.py::scan_source` on the complete candidate. Block DENY findings. Surface flagged capabilities and withhold Apply for capabilities outside the initial pure transform scope. | Network, secret, filesystem or subprocess capability |

Use at most one bounded format correction through `ask_json(repair=...)`. Validate the final answer independently. Never auto-retry a blocked capability. Return a precise reason and preserve the original draft. Static analysis cannot prove safe execution or correct results. Label checks **Static checks passed · Test not run**.

**Pass** — Parametrize every failure above. Assert that proposal generation neither imports the generated module nor triggers registry loading, Re-check, dry-run, file writes or dependency installation. Include a parseable but semantically wrong transform in the evaluation suite to demonstrate why Test remains necessary.

### 8a. Review without touching the live draft

- [ ] **New** `pages/nodeDesigner/designer/ProposalReview.vue` and an assistant proposal card. Keep pending candidates in memory. Give review the main workspace and leave the dock open as in the first mockup. Mount read-only controls using `designerStateToFrontendSchema` with isolated preview values. Never bind to the live store's edited object.

1. Show title, category, ports, environment, controls, defaults and a read-only Python preview of the proposed method. **View full file** opens the complete canonical source in the existing code preview modal.
2. **Revise** focuses the same composer with the goal and prior choices retained. Keep the last valid candidate if revision fails. A successful revision replaces the pending candidate, still bound to the same draft revision. **Discard** drops the candidate. Closing the review returns to the editor and leaves a Reopen action.
3. While reviewing, keep Save, Publish and Run off the candidate. Return to the draft to use them. If the underlying draft changes, show **Draft changed. Generate again.** Disable Apply. Recheck the guard inside the store action too.

**Pass** — Review, scroll, close, reopen, revise and discard leave the serialized draft, hash, selection, sample inputs and existing localStorage entries unchanged. Confirm no request to a save, run or publish endpoint.

### 8b. Apply once and support Undo

- [ ] **Add store actions** `applyProposal` and `undoProposal`. Match draft ID, revision, request sequence and original draft snapshot. Recheck eligibility, including newly entered test data. Consume a proposal only once.

| Event | Required outcome |
| --- | --- |
| Apply | Snapshot the prior definition and UI state. Load a deep copy of the validated state, select the first control, open Form and show Unsaved. Leave saved baseline, source file and file hash alone. Allow normal local draft recovery. |
| Open Test | Navigate only. Reading or opening a result never runs code. |
| Undo apply | Restore the previous snapshot and selection only while the applied revision and test setup are unchanged. Restore original dirty status through the existing comparison. |
| Subsequent edit, test setup change, save or switch | Invalidate one-step Undo before it can erase newer work. Clear pending data on exit. Never use global canvas undo. |
| Reload | Offer existing draft recovery for applied work. Never resurrect an actionable proposal from history. |

**Pass** — Fake-timer store tests exercise apply twice, immediate undo, nested edit before apply, new input before undo, reload and first save. Playwright verifies that editing a generated control updates both the preview and inspector.

### 8c. Protect the first save and release

- [ ] **Handle duplicate names at the actual write boundary.** `save_custom_node` currently checks the file hash only when supplied. A new AI draft has no hash. Check for an existing target when suggesting a name, then enforce create-only semantics on first save in core, including a file created after review. Keep normal hash-based editing and explicit existing-file conflict handling intact.

Extend `SaveCustomNodeBody` and `SaveCustomNodeRequest` with an optional create-only flag, default off for existing callers. Send it on new visual drafts with no source file, including restored ones. On collision return a distinct 409 reason and suggest a new name. Never route that error into the existing overwrite retry. Verify `trim_text.py` remains byte-identical in the collision case. Retain the built-in key check and admin enforcement.

**Pass** — A mocked assistant creates a valid draft, a user runs it on the real worker, verifies the fixture, saves, reopens and places the node. Separate tests cover collision, non-admin denial, stale hash and publish's save-first behavior. Ship advice independently of proposal support. Gate create in core and hide the entry point when unavailable. The existing master AI switch still governs both.

## D. Improvements after the first assisted release

### 9a. Share a selected method deliberately

- [ ] **Extend the context picker and server policy together.** Default to structure only. On a visual draft offer **Include process code for this request** with a preview of the exact source, destination model and an explicit choice each time. Apply the server data rule even with opt-in. Exclude credentials, paths, samples, hidden fields and raw logs. If a method cannot be safely included, explain what was omitted and keep advice available.

Keep the method out of follow-up history, persisted proposals and record state. Account for optional prompt logging before enabling this capability. A change to provider, draft or method before Send invalidates consent. Keep full-file code-only and mounted read-only sources advice-only.

**Pass** — Test opt-out, blocked server policy, cancellation, provider switch, secret-bearing source and a permitted synthetic method. Inspect actual outbound payloads and recorded fields.

### 9b. Change a field and its Python together

- [ ] **First edit task** — “Add an option to turn empty strings into nulls after trimming.” Allow one typed control addition and a replacement process body. Require the current method to be included for a body edit. Apply typed changes to a copy of the exact local draft. Never let a model replace the whole existing node.

Use `cleanup.empty_to_null`, a ToggleSwitch defaulting to off. Reuse 7b and 8 for review. Preserve icons, author, version, tags, examples, dependencies, prediction code, unknown extras and unrelated fields. If the full candidate needs validation, send it only to the existing trusted core boundary, keeping it outside the model payload. Block edits that cannot round-trip without loss.

**Pass** — Only the requested control and process body change. With the toggle off the reference table is unchanged. With it on, row 3 becomes null. Undo restores the original file state before Save. A disk change still triggers the existing conflict dialog.

### 10a. Suggest synthetic examples

- [ ] **Add Suggest test data to Test.** Ask for a small typed sample, settings and expected outcomes from the structural contract. Cap the first version at ten rows with no live data. Validate equal column lengths, valid field paths, compatible types and selected columns. Label expected values as predictions until the user runs the test.

Preview before replacing populated inputs. Insert accepted rows into the same Manual Input grid through the adapter in 4c. Keep predicted values separate from the actual output until the user runs the test. Keep persistence opt-in. A replacement invalidates the old result. Closing or declining changes nothing.

**Pass** — The reference fixture keeps nulls and spaces. Accepting does not run code or save the node. Invalid samples leave the last setup untouched.

### 10b. Diagnose a failure and review a fix

- [ ] **Add Explain failure to DryRunResults.** Send the current failure kind and structural context first. Offer a specifically previewed, permitted diagnostic excerpt only if necessary. Reuse shared error filtering. Keep previous-run errors unavailable when inputs have changed. Route environment failures to existing kernel controls.

For a typo in a setting reference, point to the mismatch. If method sharing is allowed, propose a focused repair through 9b. The user chooses whether to apply and rerun. Never install packages, start a kernel or repeat a test from a model response.

**Pass** — Deliberately break `cleanup.columns`, diagnose, decline and verify no mutation. Repeat, accept and rerun successfully. A missing dependency offers environment help without proposing code changes.

## Verification

Run the relevant checks while implementing each chunk. Record results in the [handoff](custom-node-designer-handoff.md).

**Frontend** — From `flowfile_frontend/`, extend colocated Vitest tests for store transitions, viewport rules, chip removal, routing, body construction and stale response handling. Use the existing happy-dom mount helpers for interaction tests.

```sh
npm run test:unit -- nodeDesigner node-designer-store manualInput RawDataEditor useCustomNodeIcon pageContext ai-store
npm run typecheck
```

**Core** — From the repo root, after adding 5b's test file. Keep model replies deterministic in CI. Include malformed and delayed responses. Run the broader AI suite when changing shared record or data policy behavior.

```sh
poetry run pytest flowfile_core/tests/ai/test_node_designer.py \
  flowfile_core/tests/ai/test_place_records.py flowfile_core/tests/ai/test_data_rule.py \
  flowfile_core/tests/ai/test_import_direction.py flowfile_core/tests/ai/test_feature_flag.py
poetry run pytest flowfile_core/tests/flowfile/node_designer \
  flowfile_core/tests/routes/test_user_defined_components_auth.py
```

**Browser** — Use an isolated local storage root. The existing spec deletes its own named files. Start core and worker from the repository root in separate terminals with the same fresh `FLOWFILE_STORAGE_DIR`. Use `poetry run flowfile_core` and `poetry run flowfile_worker`. From `flowfile_frontend/` run `npm run dev:web`, then in another frontend terminal run the following against that stack. Set the same storage directory for Playwright. The default `test:web` script does not cover this spec.

```sh
npx playwright test tests/node-designer.spec.ts tests/assistant-dock-size.spec.ts
```

Mock only the model-facing route in the assisted browser journey. Keep validation covered separately in core and leave the real save, reopen and worker dry-run paths in the browser test. Check desktop behavior explicitly, including the shortcut, resizing, dark mode and local model setup.

### Release checklist

| Acceptance exercise | Evidence to keep with the change |
| --- | --- |
| Settings and layout | R1, R2 and R4 pass with the assistant open. Include aligned before/after screenshots, keyboard walkthrough and measured edge positions. |
| Multiple inputs | R3 passes with Orders and Customers. Include source counts, the active second editor, payload order and the actual join result. |
| Shared controls | The same RawDataEditor interaction suite passes in all three hosts. No duplicate input grid, toolbar or CSV parser remains. The form preview uses the same controls as the saved node. |
| Manual designer with AI disabled | Before/after images at all three target widths, keyboard walkthrough, action count to first test and no page-level horizontal overflow |
| Specialist advice | One request per Send, no unrelated flow actions, correct context after switching drafts and no excluded sentinels in the provider payload |
| Generation | Trim text plus an unseen task such as retaining rows above a configurable numeric threshold. Verify output values, visual reopening and unchanged unrelated fields. |
| Refusals and recovery | Ambiguous request, unsupported kernel, invalid response, stale draft, timed-out model, setup missing, collision and cancelled Apply all leave edits recoverable |
| Model evaluation | Replay identical synthetic prompts on an available local and hosted model. Record model/version, question asked, validation outcome, first-run output, corrections and time. Mark untested combinations explicitly. |
| Handoff | Update the relevant package guides and user docs when behavior ships. Record deferred limitations. Verify disabling proposals leaves manual work and advice available. |
