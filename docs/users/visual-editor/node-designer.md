# Node Designer

The Node Designer lets you build reusable custom nodes visually — no Python file to write by hand. When the palette doesn't have the operation you need, you build it here: drag controls to lay out the settings form, write the transformation as one small `process` method, test it against sample data, and save. Your node then appears in the palette alongside the built-in ones, with its own settings form — usable by anyone on your team, whether or not they code.

The node's `.py` file is the single source of truth. The designer writes it, and — because a well-formed node file round-trips — it can reopen that file and load it straight back into the visual editor. Hand-written files that stay within the visual subset reopen visually too; anything more exotic opens in code-only mode.

!!! info "Not in Flowfile Lite"
    The Node Designer requires the full desktop/server build and is not available in the browser-only [Flowfile Lite](../deployment/lite.md) edition. Use the **Polars Code** node for custom logic there.

!!! note "Docker deployments: authoring is admin-only"
    A saved node is one `.py` file shared by the whole install, and its code runs on the server once the node is placed in a flow. So in server/Docker mode saving, deleting and test-running nodes (**Run test**) require an **admin** account — the same gate as installing [community nodes](community-nodes.md) and [mounting extra node directories](#mounting-other-directories). Every user can still place and configure the installed nodes. On the desktop, where the default user is an admin, nothing changes.

<!-- IMAGE-PLACEHOLDER-TO-CHANGE: the designer as one screen: saved-node list on the left, Form and Code side by side, the Test canvas at the bottom with test data, the node and its output, Node settings on the right. The gif below shows the earlier three-tab layout. -->
![Node Designer Interface](../../assets/images/guides/node-designer/custom-node-designer.gif)

---

## Quick Start

!!! tip "Prefer to follow along?"
    The [**Build your first custom node**](custom-node-tutorial.md) tutorial walks the whole thing click-by-click in a few minutes. For a node that needs a third-party library, see [K-Means on a Kernel](kmeans-kernel-node.md). This page is the reference behind them.

1. Open **Extend → Node Designer** in the side menu.
2. In **Node settings** on the right, set the node's name and category.
3. Under **Form**, drop controls into a group with **Add a control**.
4. Under **Code**, write your `process` logic (body only — the signature is fixed).
5. In the **Test** canvas at the bottom, click **Test data**, enter a small sample, and click **Run test**.
6. Click **Save**. The node loads immediately — no restart.

!!! tip "No restart needed"
    Flowfile hot-reloads the custom-nodes directory. A saved node is available in the palette right away. If a file was added outside the designer while Flowfile was open, click **Rescan** (in the Node Designer's **Browse** dialog, or on the **Extend → Custom Nodes** page) to pick it up.

---

## Layout

The designer is one screen. Nothing is on a separate tab, so the form, the code and the test stay in view together.

| Region | What it holds |
|--------|---------------|
| **Custom nodes** (left) | Your saved nodes by category, with search. Click one to open it; **+** starts a new node. Folds to a rail. |
| **Form** and **Code** (centre) | The settings form your node's users see, and the `process` method, side by side. On a narrow window a **Form \| Code** switch shows one at a time. |
| **Test** (bottom) | A static canvas: a **Test data** node per input, your node, and an **Output** node per output. Unfolded, each node's table shows under it. |
| **Node settings** (right) | The node's identity, inputs and outputs, execution environment and description. Folds to a rail. |

The header has the node's name, a **Node settings** button that shows and hides the right panel, **Run test**, a **⋯** menu (**New**, **Browse**, **View generated Python**, **Publish**) and **Save**. **Unsaved** next to the name marks unsaved changes.

**Form**, **Code** and **Test** each have an expand button that gives that part the whole workspace. **Esc** steps back one thing at a time: an open popover, then **Node settings**, then an expanded part, then the selection.

---

## Node settings panel

The right panel holds everything about the node except its form and logic. Open it with **Node settings** in the header, the **Node settings** rail on the right edge, or the pen next to the name. The name, category and icon come first, followed by four collapsible groups.

### Name, category and icon

| Field | Description |
|-------|-------------|
| **Name** | The node's name and internal identifier. |
| **Category** | The palette group the node lands in — a real combobox (see [Category](#category-real-palette-groups)). |
| **Node Icon** | The icon shown on the canvas and in the palette (see [Icons](#icons)). |

### Inputs & outputs

- **Number of inputs** — how many input ports the node has (0–10). Inputs arrive positionally in `process`. **Input names** label each port; the Test canvas shows one **Test data** node per input under that name. Lowering the number asks first when a removed input holds test data.
- **Number of outputs** — how many output ports (1–10). When there is more than one output, an **Output names** editor appears; each name becomes a separate output handle and its own **Output** node on the Test canvas. (For the isolated-kernel environment, output names are always editable.)

The port summary in the header (for example `Local · 2 inputs → 1 output`) opens this group directly.

### Execution

The [execution environment picker](#execution-environment) — Local or Isolated kernel.

### Description

- **Title** — the display name shown on the node.
- **Description** — the intro text shown in the node's settings drawer and the palette tooltip. [Markdown is supported](#markdown-in-descriptions).

### Publishing

Optional metadata used when you share the node through the community registry:

- **Author** — your name or GitHub handle.
- **Version** — a semver string (for example `1.0.0`).
- **Tags** — search keywords for the community browser.

These fields are absent by default and don't affect how the node runs — they only matter when you publish it. **Publish** saves any pending changes automatically before it opens, so these edits are the ones it uses. See [Community Nodes](community-nodes.md) for the full publish-and-install walkthrough.

---

## Category (real palette groups)

**Category** is a combobox: pick a standard group (Custom, Input, Transform, Combine, Aggregate, ML, Output) or type a new name to create your own group. Existing custom categories from your other nodes appear under **Your categories**.

The category is a real palette group. A node with category `Text Processing` appears under a **Text Processing** group in the palette; the group is created from the name. The default, `Custom`, keeps the historical **User Defined Operations** group. Naming a built-in group exactly places the node in that group.

---

## Form

**Form** is the settings form your node's users will see — built WYSIWYG. What you assemble here is exactly what renders in the node's settings drawer. A form is optional: a node with no controls runs as it is.

### Groups

A **group** is a titled, collapsible section of the form (a `Section` in the SDK). Add one with **Add group**. Each group has:

- A **display title** (shown to users), inline-editable.
- A **Python name** (used in your `process` code, e.g. `main_section`), editable next to the title and sanitized to a valid identifier.

Click a group's header to select it; its properties open in a popover beside it.

### Adding controls

Inside a group, click **Add a control** to open a popover of the available control types:

| Control | Use case | Value type |
|---------|----------|-----------|
| **Text Input** | Names, patterns, custom strings | `str` |
| **Numeric Input** | Thresholds, counts, percentages | `float` |
| **Toggle Switch** | Enable/disable a feature | `bool` |
| **Single Select** | Choose one option from a list | `str` |
| **Multi Select** | Choose several options | `list[str]` |
| **Column Selector** | Pick column(s) from the input data | `str` / `list[str]` |
| **Column Action** | A column paired with an operation choice | `dict` |
| **Slider** | A value within a range | `float` |
| **Secret Selector** | API keys, passwords, credentials | `SecretStr` |

The keyword name you give a control is the field name you read in `process`.

!!! note "Secrets are your responsibility"
    Flowfile does not scan your `process` code to verify a secret is handled safely. Don't log secrets, expose them in error messages, or write them to output. Secrets are also **not available in the isolated-kernel environment** — reading one there fails at run time.

### Control and group properties

Selecting a control or a group opens its properties in a popover beside it — the field name, label, and type-specific options (min/max for a numeric input, the option list for a select, allowed data types for a column selector, and so on). A click anywhere outside the popover, or **Esc**, closes it; the selection stays.

A control's properties also have an **Insert Variable** action that adds a typed accessor line (`<field>: <type> = self.settings_schema.<group>.<field>.value`) at the top of your `process` body.

### Preview values double as test settings

Switch the form from **Edit** to **Preview** to use it the way your node's users will. The values you enter there are functional: they are the settings **Run test** uses, and "Save test setup with node" persists them as the node's `example_settings`. Clicking your node on the Test canvas opens the same form as a **Settings preview** popover.

---

## Code

**Code** is where you write the `process` method.

- A **read-only signature header** shows the fixed signature: `def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:`. You edit the **body only** — the designer composes the header and body back into the full method when it saves.
- The editor has Polars-aware autocompletion, including your form's fields.
- **Insert Variable** in a control's properties adds that control's accessor to the body.
- **Ctrl+Enter** (**⌘↵** on macOS) runs the test from inside the editor.

### The `process` contract

- Inputs are **`pl.LazyFrame`**, one per input port, passed positionally: `inputs[0]`, `inputs[1]`, …
- Return a `pl.LazyFrame` or `pl.DataFrame` (the framework normalizes either), or a `dict` keyed by output name for a multi-output node.
- Read a control's value with `self.settings_schema.<group>.<field>.value`.

Because inputs are lazy, prefer lazy Polars operations and return the frame unmaterialized. If a step genuinely needs eager data (a per-row Python callback, a shape-dependent branch), call `.collect()` **inside** `process` — it materializes in the isolated worker process, not in Flowfile's core.

```python
def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:
    lf = inputs[0]
    prefix = self.settings_schema.main_section.prefix_text.value
    cols = self.settings_schema.main_section.columns_to_change.value
    return lf.rename({c: f"{prefix}_{c}" for c in cols})
```

### View code

**View generated Python** in the **⋯** menu (and the Browse dialog's **Code** action) shows the full generated `.py` file — the class, settings schema, and process method the designer will write. The frontend never generates this Python itself; the backend renders it from your design, which is what guarantees the file round-trips.

---

## Test

The **Test** canvas at the bottom runs the node against sample data without adding it to a flow — the same execution path a real run uses. It draws the node the way a flow does: a **Test data** node per input on the left, your node in the middle, an **Output** node per output on the right.

1. Click a **Test data** node. The canvas unfolds and that input's table opens under it. Edit the grid directly or use **Paste CSV**. With several inputs, click another **Test data** node or its tab above the table to switch; an edge is dashed until its input has rows.
2. Click **Run test** — in the header, on the Test bar, or with **Ctrl+Enter** (**⌘↵** on macOS).
3. Each **Output** node shows its row and column count, and the result opens under the outputs: a **per-output preview grid**, the output schema, row count, run duration, and which environment ran it. **Logs** and any **error** (with a collapsible traceback) appear with it.

The settings used are your form's Preview values. For an isolated-kernel node, the result card also has a **Kernel** selector: the dry run executes on that kernel, and **Run test** stays disabled until one is chosen. The selector ranks your kernels against the node's live [dependencies](#execution-environment) (same badges as the node's settings drawer), can add missing packages to a near-miss kernel, and offers **Create kernel for this node** when nothing matches.

### Save the test setup with the node

Tick **Save test setup with node** on the Test bar to persist the samples and settings into the file as `example_inputs` and `example_settings`. They travel with the node and reload the next time you open it, so the dry run is reproducible. Samples are capped (a small grid, not a dataset) and stored inside the `.py` file.

---

## Build with AI

Building a node with AI happens in the assistant's one chat, the same chat you use on every other page.

**Starting from anywhere.** Ask the assistant for a new custom node in plain words, for example "create a custom node that trims the spaces around text" or "can I make my own node?". When it is sure that is what you want, it does not answer in writing. It asks "This sounds like a new custom node. Do you want to build it?" with two buttons:

- **Build this node** opens the Node Designer on a fresh node with the assistant open, and your request is answered there as the first reply. Typing "yes" right after the question does the same.
- **Answer in chat instead** answers your message in writing, as the chat always does.

A request such as "add a node that filters rows" or "I'd like a step that counts words" is not asked about: steps on a flow are also called nodes, so those stay requests for the flow. The question comes in the assistant's Auto and Ask modes on any page, with or without a flow open, but not in Agent mode or Simple build; on a shared server, unless a flow is open in Auto mode, the assistant looks for it only in a message that says "node", or in a "yes" right after its question.

**Starting from the Custom Nodes page.** **Extend → Custom Nodes** has **Build with AI** beside **New node**. It opens the Node Designer on a fresh node with the assistant open. **New node** opens a fresh node without the assistant.

If the Node Designer holds unsaved work when you start a new node, you are asked first, because a new node discards that work. **Discard and start new** goes ahead; **Open the unsaved node** takes you to that node as it is; closing the question changes nothing.

**On the Node Designer page.** Above the assistant's text box a chip names the node and says whether it is **New**, **Editing** or **Unsaved**. While the chip is there, every message you send builds this node: describe the node ("Build a node to clean product codes") or a change ("Change the label to Destination"). **Build with AI** in the designer's header opens the assistant and puts the chip back if you removed it. Remove the chip (its ✕) to chat about anything else; it comes back when you open the page again or another node.

Each reply is a card in the chat, one of:

- **Questions**, when the answer changes what the node does: up to three, with the safe choices ticked. **Use suggested defaults** takes them. A choice that can remove data is never picked for you.
- **Nodes that already exist**, on a new node and only for its first reply, when one already does what you ask. **Open existing** opens it; **Use a copy** opens a copy under a name you choose, leaving the original untouched; **Start new** builds a new one. A node kept in a mounted folder is only named: it is in the Designer's palette, and the Node Designer does not open it.
- **A proposal**: what changes on the form, the code change, and any warnings, such as code that runs a subprocess, or a change of name or setting that flows using the saved node would notice. Ask for more before applying and the proposal grows; **Apply changes** applies it all at once.
- **An answer** in words, when there is nothing to change or the change needs something the assistant was not shown.
- **Another node?**, when a node is already open and you ask for a different one ("create another node that removes @"). The open node stays as it is: **Start a new node** opens a fresh node and answers your request there, asking first about unsaved work, and **Change this node instead** turns the open node into what you asked.

Nothing changes until you press **Apply changes**, and nothing is written to disk until you press **Save**. Applying marks the changed controls and code lines for a moment and keeps your preview values. **Undo AI change**, under the card applied last, takes that change back while the draft is as it left it; once you have edited the draft since, it says so instead of overwriting your edits.

A proposal may also bring sample data for the **Test** tables. It fills only the inputs whose table is still empty, the starter table, or sample data the assistant wrote earlier that you left as it was. A table you filled yourself is kept, and the proposal says so. After **Apply changes** the Test tables show the new rows, and **Undo AI change** puts the old ones back.

With sample data a proposal also sets the node's test settings where they need a value to run, such as the column a required column picker reads, to values in that sample, so **Run test** works at once. It sets only a setting still on its default value, or one the assistant set earlier that you left as it was; a setting you chose yourself is kept, and the proposal says so. The proposal lists the settings it sets under **Test settings**. After **Apply changes** the node's settings in the Test dock show them, and **Undo AI change** puts the earlier values back, leaving any you changed since. Running a test, or saving the test setup with the node, does not count as an edit, so **Undo AI change** stays available.

When a node needs a Python package other than Polars, the assistant sets it to run in a kernel with that package as its dependency (see [Execution environment](#execution-environment)), imports the package inside `process` and says so in a warning. Testing or running such a node needs a kernel that has the package: pick one in the Test dock, or create one there for the node. When the request leaves the package or the kind of result open, as "calculate the vector of a string with a Python package" does, the assistant asks first which one you want.

Every proposal is checked before you see it. It must apply to the draft as it is now, read only controls the form has, keep the inputs and outputs consistent, import no package the node could not load where it runs, and open again in the visual designer, and the security scanner must allow its code. Generating a proposal never runs code, installs a package or saves a file. If you edit the draft while the assistant is working, its proposal is not applied; **Rework on latest draft** asks again on your current draft. The cards belong to the node they were made for: open another node and their buttons go. After a reload the replies stay in the chat as text, without buttons.

What the model is sent follows your AI data setting (**Settings → AI**). It gets the node's form, its `process` code, its descriptions and the chat's last messages, never your test rows, the values of your test settings or file paths. When data values may not go to the model, text, numbers and comments in `process` are hidden from it, as are the defaults typed into text and number controls; its edits are mapped back onto your real code, and a hidden value it would have to invent is refused. A node open in [code-only mode](#code-only-mode) shows no chip and cannot be changed this way.

---

## Execution environment

Every node declares where its `process` runs. The Execution group offers two cards:

- **Local (Polars)** — the default. `process` runs in a `flowfile_worker` subprocess: a killable, isolated child that owns the dataset memory. Fast, no Docker. The worker does not pip-install anything, so a local node may use only packages already available to Flowfile.
- **Isolated kernel** — `process` runs inside a Docker kernel. Use it when the node needs third-party libraries or stronger isolation. A **Dependencies (pip)** tag editor on this card records the packages the node needs — they show on the node's kernel badge and tell users which kernel to pick. Kernel nodes can declare multiple named outputs. Secrets are not available here.

!!! warning "Dependencies are a requirement, not an install step"
    Flowfile does not pip-install a node's dependencies at run time. The kernel you run the node on must already provide them — through its image flavour (the standard **ML** image ships scikit-learn, XGBoost, LightGBM, and statsmodels) or through packages added to the kernel itself in the [Kernel Manager](kernels.md#creating-a-kernel). Flowfile checks the requirement for you: the node's kernel picker marks matching kernels, can add the missing packages to an existing kernel, or pre-fills a new kernel from the list — and running a scikit-learn node on a Base kernel fails fast with a clear "missing packages" error rather than a `ModuleNotFoundError`.

The picker shows live Docker status. When Docker is unavailable, the Isolated-kernel card explains why and offers **Open Python Kernels** and **Retry** — never a silent, dead dropdown. Create and start kernels under **Settings → Compute → Python Kernels** (see [Kernel Execution](kernels.md)) first.

Local execution needs nothing beyond Flowfile itself; the isolated-kernel environment needs Docker. The designer itself is the same either way — only where `process` runs changes.

!!! note "Legacy nodes still load"
    Older nodes that used a `requires_kernel` flag still load — it maps to the isolated-kernel environment automatically.

### How kernel execution works

For an isolated-kernel node, Flowfile builds a self-contained script from your node file: it defines your node class, bakes your settings values in as JSON, reads the inputs through `flowfile_ctx.read_inputs()`, calls your real `process` method, and publishes each declared output with `flowfile_ctx.publish_output()`. Your `process` code is unchanged, and the `self.settings_schema.<group>.<field>.value` access pattern works identically.

```python
def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:
    from sklearn.ensemble import RandomForestClassifier

    df = inputs[0].collect()   # collect once for the eager sklearn API
    target = self.settings_schema.main_section.target_column.value

    X = df.drop(target).to_numpy()
    y = df[target].to_numpy()
    model = RandomForestClassifier(n_estimators=100).fit(X, y)
    flowfile_ctx.log_info(f"Trained with accuracy {model.score(X, y):.3f}")

    return df.with_columns(pl.Series("prediction", model.predict(X))).lazy()
```

For the full `flowfile_ctx` API (artifacts, display, logging, catalog access) available inside kernels, see [The flowfile_ctx API](kernel-api.md).

### Kernel selector in a flow

When you drop a kernel-enabled node onto the canvas, its settings drawer shows a **Kernel** picker to choose which kernel instance runs it. The picker marks which kernels satisfy the node's required packages, and node lists (the palette and the **Extend → Custom Nodes** page) carry a readiness badge so you can see before placing a node whether a suitable kernel already exists. The same applies in the designer's Test canvas, which has its own Kernel selector.

---

## Icons

**Node Icon** in **Node settings** lets you pick from the standard icon set or upload your own. The icon appears on the canvas and in the palette. Kernel-environment nodes carry a small corner badge on the canvas.

---

## Markdown in descriptions

The node **Description** (intro) renders as Markdown in the settings drawer and the palette hover tooltip, so you can use bold, links, and lists. Canvas labels stay plain single-line text.

---

## Browse, edit, duplicate

**Browse** opens the custom-node library. Each node card offers:

- **Edit** — load the node into the designer. If the file is within the visual subset, it opens with its form and code; otherwise it opens in [code-only mode](#code-only-mode).
- **Duplicate** — start a new node from a copy.
- **Code** — view the file's source read-only.
- **Delete** — remove the node (with a confirmation).
- **Rescan** — re-read the directory to pick up files added outside the designer.

A file that failed to load (a syntax or import error) stays listed with a warning marker rather than vanishing, so you can open and fix it.

Saving a new node or a duplicate never replaces a file that is already there. When another node already uses the file name, or the node's name, Save asks you to **Choose another name**. Only a node you opened from a file that changed on disk since offers to overwrite it or reload it.

The first time you save a hand-written node from the designer, its formatting is canonicalized; the designer shows a diff preview before writing.

---

## Code-only mode

A file that uses constructs outside the visual subset — builder objects, dynamic construction, non-literal component arguments — still loads, but in **code-only mode**: a single full-file editor with a banner listing the parser issues that kept it out of the visual editor. **Run test** still works. Click **Re-check** after editing to re-parse; if the file now fits the subset, the form comes back.

---

## Mounting other directories

The default custom-nodes directory is `~/.flowfile/user_defined_nodes/`, but you can register additional folders — for example a version-controlled repo of shared nodes. Register a directory under **Extend → Custom Nodes** (or via `POST /custom-node-mounts`); registrations persist in a `mounts.json` next to the default directory.

Mounted directories are **read-only sources**: a save always writes to the default directory, never into a mount. Nodes from mounts appear in the palette and on the Custom Nodes page like any other, but the Node Designer does not open them, so their rows on the Custom Nodes page have no **Open**.

---

## The Custom Nodes page

Open **Extend → Custom Nodes** to see every custom node across the default directory and all mounts, with its source, category, and load state. From there you can **Rescan**, manage mount folders, start a **New node** or **Build with AI**, and open a node of the default directory straight into the designer (a deep link with `?openFile=<file.py>`).

---

## Programmatic alternative

Everything the designer builds is also writable as a plain Python file — useful for version control or generating nodes programmatically. The two paths interoperate: a file written in the visual subset reopens visually. The SDK reference lives under For Developers: [Custom Nodes in Code](creating-custom-nodes.md).

---

## Related Documentation

- [Custom Nodes in Code](creating-custom-nodes.md) — the Python SDK reference (For Developers).
- [Custom nodes in the Python API](../python-api/reference/native-nodes.md#custom_node-and-customnode) — placing and installing nodes from Python.
- [Custom Node Tutorial](custom-node-tutorial.md) — a guided end-to-end build (local execution).
- [K-Means on a Kernel](kmeans-kernel-node.md) — build the same node visually and as code, running scikit-learn in a kernel.
- [Kernel Execution](kernels.md) — creating and running Docker kernels.
- [The flowfile_ctx API](kernel-api.md) — the API available inside kernel nodes.
- [Building Flows](building-flows.md) — using nodes in workflows.
