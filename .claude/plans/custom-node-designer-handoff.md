# Continue the Flowfile custom Node Designer

You are taking over implementation in the same Flowfile checkout. The user approved the mockups and asked to start implementation in manageable chunks. Read AGENTS.md, the root CLAUDE.md and applicable package CLAUDE.md files first. Follow the repository frontend and testing guides. Inspect `git status --short`, `git diff` and the untracked files. Preserve existing work. Leave changes uncommitted unless the user asks otherwise.

**R1–R4 are done. After two more rounds of feedback the three tabs are gone: the designer is one workbench (below), built and verified. Next is 4c, the shared Manual Input editor, unless the user steers first.** A real separate-window pop-out of a part was raised by the user and is not built (see *Open*).

Use the checkout containing the first slice. A copy of the design documents alone contains no application changes. When space runs low, update this handoff with the current status, tests and next action.

## Design pass status (16 December 2026)

| Change | State | Where it lives |
| --- | --- | --- |
| R1 · Discoverable settings | Done | `DesignerHeader.vue` puts a labelled **Node settings** button (`designer-settings`, short label **Settings** under 720 px, accessible name kept) beside the name with an `is-on` state. The port summary is a button (`designer-ports`) that opens Inputs & outputs and focuses Number of inputs. One inspector (`#node-designer-inspector`) lives in the tab content: beside Form, a sheet over Code, Test and compact views. `store.settingsOpen` layers node settings over the tab, form mode and selection, so Close or Escape returns to them; a selection clears it. Control and Group views have a **Node settings** return action. The canvas heading is **Node form**. |
| R2 · Consistent spacing | Done | `nodeDesigner.css` defines `--nd-gutter` (16 px, 12 px below 820 px), `--nd-inset` (12 px, matching the assistant header) and `--nd-section-gap` on the page's children. Header, tab bar, form toolbar, canvas, Code and Test use it once; `.form-canvas-inner` lost its own inset; the shared `.listbox-wrapper` margin is zeroed in FormCanvas only. |
| R3 · One source per input | Done | `inputPorts.ts` (pure, tested) names ports: label, `Label (i)` when repeated, else `Input i`; full name `Input i: Label`. `NodePreview.vue` draws one Manual Input per port feeding its own handle on a tall destination (single, stack, then a scrollable list from 4 ports with a sticky destination title). Every source calls `WorkspaceTabs.openInput(i)`. `TestPanel.vue` has a labelled tab list (arrow keys, Home/End) used by both the Test tab and the Code dock. `SampleInputEditor` carries its port and draft, and `useDryRunTest.setTable` drops edits for another draft or a removed port. Reducing the count confirms first when a removed port holds data (`MetadataPanel.setInputCount`, opened without autofocus so the committing Enter cannot press Remove); Keep leaves everything as it was, Remove selects the nearest port left. |
| R4 · Visual finish | Done | Flat group cards with one accent state (group header tint plus border when the group is the target; control border plus 6 % tint when a control is), actions on hover, focus-within, selection and touch, dashed only for drop targets, reduced motion respected. Insert Variable is secondary, so Save and Run test are the only primaries. Inspector inputs are 32 px with a focus ring. The Test info icon renders again (the tooltip's `el-` class had replaced the icon font). On windows under 650 px tall the preview and the pane below scroll together. Closing settings over a sheet that stays open keeps focus in that sheet. |
| Node list, now on the left | Done | `NodeLibrary.vue` is mounted by `pages/NodeDesigner.vue` as a full-height column left of the whole designer (`.node-designer-page` wraps it and `.node-designer-container`), on every tab. It folds to a 40 px rail with a vertical label, like the catalog's tree, remembered in `flowfile.nodeDesigner.library.v1`. Below a 1100 px page (`LIBRARY_DOCK_MIN_WIDTH`) it never takes width: the rail stays and the list opens over the designer with a backdrop, focus in Search, Escape back to the rail. Opening a node goes through the dirty guard. The form and its toolbar stop at `--nd-form-width` (880 px). |
| Input preview redrawn | Done | `NodePreview.vue` draws the node as a compact card with one handle per input on its left edge and one per output on its right (16 px apart, as tall as the handles need). Each Manual Input source fans into its own handle with a curved SVG edge, dashed until that input holds test data. From five inputs the source list scrolls inside the strip (a partial next source and a fade show there is more); only sources in view draw an edge and the others' handles dim. The selected input is marked on Test only. |

Screenshots of the workbench as it is now (graph and test data as one canvas at the bottom): `custom-node-designer-shots/round4/`. The step before it (graph on top, result dock below): `custom-node-designer-shots/round3/after/` (both themes: control selected, after Escape, test data panel, result, Code expanded, 1440, 1100, and the one-pane layout at 900 px) against `round3/baseline/` (the three tabs). Second round: `custom-node-designer-shots/round2/{baseline,after}/` (1, 2, 6 and 10 inputs, test data, list folded and opened over a narrow page, both themes) and `round3/baseline/` (Form, Code and Test before any flow change).

Screenshots of R1–R4: `custom-node-designer-shots/baseline/` (before, both themes, three sizes) and `custom-node-designer-shots/after/` (same draft with a selected field, Orders plus Customers with Customers active, settings opened from Test and Form with the dock, both themes at 1280 × 800, 1440 × 900 and 1680 × 900, plus 200 % zoom with a long name, ten inputs and the node list at 2000 px).

## The workbench (16 December 2026)

The user's words: clicking an input jumped to the Test tab; the strip vanished on Code; Escape did nothing; the tabs did not feel like one screen; "we need to be sota"; and, on seeing the proposal, "this makes more sense… when the screen is small we should have an option to pop out parts or something".

- `designer/Workbench.vue` replaces `WorkspaceTabs.vue` (deleted, with `FormFieldsOverview.vue`). Top to bottom: Form and Code side by side (`.authoring`, form column `clamp(340px, 40%, 520px)`), then the **Test** dock (`data-testid="result-dock"`, toggle `result-toggle`, status `result-status`, Run `result-run`). The side panel (`#node-designer-inspector`) is on the right and holds node settings only.
- The Test dock is one static flow canvas (`.flow-canvas`, dotted like the Designer's): the graph `NodePreview.vue` (inputs → node → **Output**) is always visible in it, and opening the dock unfolds the data under the graph, the input tables (`input-data-panel`, `testPanel/InputTables.vue`) on the left and the result (`output-panel`, `testPanel/TestPanel.vue`) on the right. The user asked for exactly this: test data in a side panel "feels not at the right place", "it's basically flowfile canvas, but then just more static". Clicking an input opens the dock on that input's table and marks the source; clicking the node opens its form as a **Settings preview** popover above it (`node-form-popover`, the test's parameter values, with a link to Node settings); clicking an Output opens the dock on that output. The single unlabelled input is called **Test data** (the user's wording, not "Manual Input"); the selected input is marked and its table card carries its name and accent. There is one Output node per output (`preview-output-<i>`, `runSummary.ts::outputSummaries`).
- **Run test** is in `DesignerHeader.vue` (`test-run`, secondary; Save stays the only primary) and on the dock bar (`result-run`), because the user looked for it beside the result. The port summary (`designer-ports`, hidden under 900 px) is in the header. `useDryRunTest.run()` opens the dock; `canRun` lives there too. Cmd/Ctrl+Enter runs from anywhere, the code editor included (a `Prec.highest` keymap in the workbench). `runSummary.ts` (pure, tested) words the last run for the dock and the Output node.
- `testPanel/TestPanel.vue` is now only the kernel choice and the result. Test parameters are the form's Preview values; "Save test setup with node" is on the dock bar.
- Finding the settings panel: when it is closed and Form and Code are side by side, a 40 px rail labelled **Settings** (`settings-rail`) stands at the right edge, mirroring the node list's rail; it opens node settings. A selected control's or group's properties are a popover beside it (`props-popover`, `store.propsOpen`, placed by `Workbench.vue::placeProps`, under the control where there is no room beside it); the user asked for this because the right panel felt disconnected from the control. A press anywhere outside a popover closes it. The header's **Node settings** button is a toggle (`aria-pressed`, `toggleSettings`); the name's pen always opens. A docked panel's close button is a fold chevron, a sheet's an X.
- An empty form says it is optional (`form-optional`: "Optional. Add controls only if people using this node should choose something.") and has no "Open existing node" button any more (the user called it misleading; the node list does that).
- Escape steps back once per press: a popover, then node settings, then an expanded part, then the selection (window listener in the workbench; skipped while a dialog, menu, select list, `.modal-overlay` or the node list overlay is open). It does not fold the dock.
- Widths (workbench width W, `ResizeObserver`): Form and Code side by side from 860 px (`SPLIT_MIN_WIDTH`), else one pane with a Form | Code switch (`PaneSwitch.vue`, `role="tab"`). Node settings open by themselves only when W − 288 ≥ 860; a panel the person asked for docks while the rest keeps 760 px (`DOCK_MIN_CENTER`), else it is a sheet over the workbench. In the dock the two data cards stack under 700 px. The node list docks from a 1280 px page.
- Expand: `ExpandButton.vue` on Form, Code and Test sets `store.expanded`; that part takes the room of the others, Escape or the button restores.
- `store.activeTab` is now `"form" | "code"` (the pane shown when only one fits); `resultOpen` (the dock unfolded) and `expanded` are new and reset per draft.

## Open

- **Pop-out to its own window.** The user asked for "an option to pop out parts or something" on small screens. Built: expand-in-place. Not built: a separate window. The designer's draft lives in one Pinia store per window, so a second window needs the draft, the run and the selection synced between windows (the Designer's pop-outs do this over the flow change feed; the node designer has no equivalent). Ask before building it.
- The Test dock has a fixed height when open (`clamp(320px, 50%, 560px)`), no drag edge. Its nodes are cards, not the Designer's own node tiles; making them the real tiles is a possible next step toward "basically the Flowfile canvas".
- `ProcessCodeEditor.vue` gained `bare` (no card, no heading) for the Code pane; the schema-prediction editor still uses its own card inside the collapsible.

## What the user cares about

- Make the designer interactive with the actual selected icon and live test data. Reuse Flowfile controls. Keep the existing runtime form, Manual Input editor and assistant dock as single implementations.
- No shield badges, reassurance banners, diff viewer, change counts, inline change highlights or input/output comparison. Show useful errors when action is needed.
- Keep the manual editor usable with AI off. The eventual specialist must work without an open flow. Exclude sample values and secrets from model requests. Review and Apply precede any AI edit. Run test, Save and Publish are separate explicit actions.

## Current working tree

Paths here are relative to `flowfile_frontend/src/renderer/app`. Everything is frontend only and uncommitted.

- First slice (earlier session): compact header and More menu, runtime CustomNodeForm in Edit and Preview, `NodeIcon.vue` over useNodeIconUrl, draft identity and revision in `node-designer-store.ts` and `loadSave.ts`, one shared dry-run session, dirty dialog surviving hash navigation.
- This pass: `pages/nodeDesigner/{inputPorts.ts,inputPorts.test.ts}` and `designer/NodeLibrary.vue` are new. Changed: `pages/NodeDesigner.vue`, `designer/{DesignerHeader,WorkspaceTabs,MetadataPanel,ControlInspector,SectionInspector,FormCanvas,NodePreview,NodeIcon}.vue`, `designer/testPanel/{TestPanel,SampleInputEditor}.vue`, `composables/useDryRunTest.ts` and its test, `nodeDesigner.css`, `stores/node-designer-store.ts` and its test, `tests/node-designer.spec.ts`.
- `useDryRunTest.ts` still has no execution snapshot or Out of date state. The designer still edits samples with its old SampleDataGrid and CSV box; 4c replaces them. No specialist AI, generation backend or proposal UI exists yet.
- Second and third rounds: new `designer/{Workbench,PaneSwitch,ExpandButton,NodeLibrary,NodePreview}.vue`, `designer/testPanel/InputTables.vue`, `runSummary.ts` and its test. Deleted `designer/{WorkspaceTabs,FormFieldsOverview}.vue`. Changed `pages/NodeDesigner.vue`, `DesignerHeader.vue`, `testPanel/{TestPanel,DryRunResults}.vue`, `ProcessCodeEditor.vue`, `composables/useDryRunTest.ts`, `nodeDesigner.css`, the store and its tests, `loadSave.test.ts`, `tests/node-designer.spec.ts`.
- Known limits: on a 1440 px window with the assistant docked there is room for one pane (the switch shows). Uploaded non-square icons were not checked against a real upload. Kernel nodes were not exercised (the kernel choice sits in the Result dock; Run test is disabled with a title until one is chosen).

## After the design pass

Complete the shared Manual Input editor in 4c and verify all three hosts before beginning AI work.

1. Characterize `components/nodes/node-types/elements/manualInput/RawDataEditor.vue` as used by Manual Input and Flow Input. Inspect `pages/nodeDesigner/{sampleData.ts,designer/testPanel/SampleInputEditor.vue,composables/useDryRunTest.ts}`. Mount the real editor in tests. Verify typing, column type, keyboard navigation, paste, JSON, copy and row deletion. Keep tests independent of open flows.
2. Add the typed conversion and optional limits using the existing RawDataFormat, dtype mappings and clipboard utilities. Test null, empty string, zero, false, whitespace, the literal word null, quotes, Float64 and nested values. Preserve the last valid table on invalid input. Keep the 100 row and 25 column caps specific to the designer.
3. Replace the old grid and CSV UI with the shared RawDataEditor in the thin SampleInputEditor wrapper. Keep per-port state and the editor echo guard. Hidden panes must never overwrite active values. Remove the obsolete grid and private CSV parsing once the three hosts pass. Update the Playwright selectors for the real shared editor, including the live city column check and Paste CSV/TSV → Apply to Table. Run the Trim text fixture with example saving both off and on. Point the spec helpers `pasteSample` and `cellValues` (used by the R3 cases) at the shared editor too, and keep the per-port `port` and `draftId` on the wrapper.
4. Finish 4a, 4b, 4d and 4e. Add immutable run snapshots, Out of date status, actionable errors and parameter validity. Verify input, output and saved examples. Finish outstanding 1–3 checks including keyboard focus, reference copying and rename warnings, uploaded icons, dark theme and zoom. Then follow 5–10 for specialist advice and reviewed generation. Do not add a second composer or wire designer requests to flow editing.

## Verified checkpoint after R1–R4 (16 December 2026)

- `npm run test:unit`: 5,054 tests passed in 370 files. New: `inputPorts.test.ts` (0, 1, 2, 3 and 10 ports, labels, repeated and long names, empty tables, populated ports beyond a reduction), the session test for per-port routing and nearest-port selection, and the store test for `settingsOpen`.
- `npm run typecheck`, ESLint and Prettier on every changed renderer file, `npm run build:renderer-only` to a scratch directory and `git diff --check` passed.
- Playwright on an isolated core, worker and Vite stack (ports 62651–62653): 14 passed, `tests/node-designer.spec.ts` in order plus `tests/assistant-dock-size.spec.ts`. New cases: *node settings open over every tab and close back to the same place* (R1, dock open at 1280, keyboard), *every pane starts and ends on the same gutter* (R2, 1100/820/819/640/639 px, rail open and folded, dock right and left, inspector insets), *each input has its own source and test table, sent in port order* (R3: Orders and Customers, Ada → Grace kept across Code and Form, arrow keys between tables, Code dock in sync, one request with both typed tables in order, Grace for 7 and null for 8, save and reopen with examples, Keep and Remove on a reduction, no dataset in the file without examples), *ten inputs keep one connected source each in a scrollable list*, and *the custom node list beside the form opens saved nodes*. The R3 cases were written first and failed on the old preview.
- Found and fixed while testing: one count change opened two confirms, and the Enter that committed it pressed Remove in the second.
- Not exercised: an AI provider, a Docker kernel, a real uploaded icon.

## Verified before merge (16 December 2026)

- `npm run test:unit`, `vue-tsc`, ESLint and Prettier on the changed renderer files, a production `vite build` and `git diff --check`: all clean; 5,061 unit tests in 371 files.
- Playwright on the isolated stack: `tests/node-designer.spec.ts` (13 cases, run in order, at 1440 × 900 via `test.use`) and `tests/assistant-dock-size.spec.ts`. The cases cover the icon and live columns beside the assistant, Escape and both popovers, the gutter at 1100/860/820/819/640/639/900 px, per-input tables in port order with Cmd/Ctrl+Enter, ten inputs and two outputs, the build case with the settings preview, and the node list.
- User docs (`docs/users/visual-editor/{node-designer,custom-node-tutorial,kmeans-kernel-node,creating-custom-nodes,community-nodes}.md`) describe the one-screen designer; their screenshots and the gif still show the three tabs and carry `IMAGE-PLACEHOLDER-TO-CHANGE` comments.
- An independent read of the new components found seven defects, all fixed: a click into a form control no longer moves focus into the properties popover (the last input, key or pointer, decides); Escape and Cmd/Ctrl+Enter are ignored from outside the page and while an Element Plus popover is open; the settings preview opens under the node when the Test canvas is expanded; both popovers follow a scroll of the form and a resize; the first popover is measured at its real height; a control moved past the selected one keeps the selection (`moveComponent`); the node list's rail names `aria-controls` only while the list exists.
- Not exercised: an AI provider, a Docker kernel, a real uploaded icon, 200 % zoom on the new layout.

## Verification

From `flowfile_frontend`, run `npm run test:unit`, `npm run typecheck`, targeted ESLint on changed renderer files and `npm run build:renderer-only`. Run the full Node Designer spec in order because the browse and Catalog cases reuse the saved E2E Upper fixture.

Use a disposable local stack. The spec deletes named fixtures. Never point it at the user's running backend. This helper combines the commands used in this checkout. From the repo root, choose unused ports and run the following in a fresh Bash shell with dependencies already installed. Stop only the processes you launched.

```bash
set -eu
root="$PWD"
scratch="$(mktemp -d)"
mkdir -p "$scratch/data"
export FLOWFILE_CORE_PORT=62651 FLOWFILE_WORKER_PORT=62652
for port in 62651 62652 62653; do
  if lsof -nP -iTCP:"$port" -sTCP:LISTEN; then
    echo "Port $port is already in use. Choose unused ports before continuing."
    exit 1
  fi
done
export FLOWFILE_STORAGE_DIR="$scratch/data" FLOWFILE_DB_PATH="$scratch/db.sqlite"
export FLOWFILE_MODE=electron FLOWFILE_TELEMETRY=0 FLOWFILE_WORKER_POOL_SIZE=1
export API_URL="http://127.0.0.1:$FLOWFILE_CORE_PORT" TEST_URL=http://127.0.0.1:62653
HOME="$scratch" "$root/.venv/bin/flowfile_worker" --host 127.0.0.1 --port "$FLOWFILE_WORKER_PORT" --core-port "$FLOWFILE_CORE_PORT" >"$scratch/worker.log" 2>&1 &
worker=$!
HOME="$scratch" WORKER_HOST=127.0.0.1 "$root/.venv/bin/flowfile_core" --host 127.0.0.1 --port "$FLOWFILE_CORE_PORT" --worker-port "$FLOWFILE_WORKER_PORT" >"$scratch/core.log" 2>&1 &
core=$!
cd flowfile_frontend
node_modules/.bin/vite --config vite.config.mjs --port 62653 --strictPort --host 127.0.0.1 >"$scratch/web.log" 2>&1 &
web=$!
trap 'kill "$web" "$core" "$worker" 2>/dev/null || true' EXIT
ready=0
for attempt in {1..90}; do
  kill -0 "$web" "$core" "$worker"
  if curl -s -o /dev/null "$API_URL/" && curl -fsS -o /dev/null "$TEST_URL/" && curl -s -o /dev/null "http://127.0.0.1:$FLOWFILE_WORKER_PORT/"; then
    ready=1
    break
  fi
  sleep 1
done
if [ "$ready" != 1 ]; then
  echo "Stack unavailable. Check $scratch for logs."
  exit 1
fi
kill -0 "$web" "$core" "$worker"
node_modules/.bin/playwright test tests/node-designer.spec.ts tests/assistant-dock-size.spec.ts --workers=1 --output="$scratch/results" --reporter=line
```

Record what changed, test results and exact next steps here before handing back. Keep the implementation and handoff in this checkout.
