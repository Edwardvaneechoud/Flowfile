# Coming from Alteryx

Flowfile can import an Alteryx Designer workflow (`.yxmd`) and rebuild it as a Flowfile flow. Every tool becomes a Flowfile node, a piece of generated Polars code, or a clearly marked placeholder, and you get a report that says which is which. Nothing is silently guessed: a tool Flowfile cannot reproduce faithfully is marked, never approximated with a green badge.

## How to import

**In the app:** open the **Create** dropdown in the header and choose **Import Alteryx workflow…** (the empty canvas offers the same button), pick a `.yxmd` file, and read the report before you run the flow.

![The Create dropdown in the Flowfile header with the Import Alteryx workflow entry](../assets/images/alteryx/header-import-button.png)

**From the command line:**

```bash
flowfile import alteryx my_workflow.yxmd
```

Add `--inspect` to print the report without writing a flow, `--format md` for a Markdown table, and a directory instead of a file to import a whole folder:

```bash
flowfile import alteryx ./workflows --inspect --format md --out coverage.md
```

## Your `.yxdb` data

Flowfile reads Alteryx's `.yxdb` data files directly, both the classic layout and the one the AMP engine writes. An Input Data tool that reads a `.yxdb` becomes a Read node on that same file; if the workflow names a path from another machine, repoint the node at your copy. You can also open a `.yxdb` in any flow with the [Read data](visual-editor/nodes/input.md#read-data) node, or from Python with `read_yxdb`.

Flowfile does not write `.yxdb`. An Output Data tool that wrote one is imported as a Parquet writer, and the report says so.

To turn `.yxdb` files into Parquet (or CSV with `--csv`) for other tools, convert one file or a whole folder:

```bash
flowfile convert yxdb ./alteryx_data --out ./parquet_data
```

## What the report tells you

Every Alteryx tool gets one row with a status:

| Status | Meaning |
|---|---|
| `converted` | A Flowfile node that does the same thing. Run it. |
| `partial` | A node was built, but something needs your eye: the message says exactly what (row order, an invented column name, an option Alteryx has and Flowfile does not). |
| `commented` | The tool's expression could not be translated. The original is kept as a comment inside a stub node so you can rewrite it. |
| `placeholder` | No Flowfile equivalent. A pass-through node carries the tool's full configuration as comments so you can rebuild it by hand. |
| `out_of_scope` | Spatial, reporting, Calgary, machine-learning, computer-vision and GenAI tools. The importer does not convert these; a pass-through node keeps the rest of the flow connected. Most common spatial steps can be [rebuilt by hand](#rebuild-spatial-tools). |
| `no_op` | Tools with no data effect (Message, Test, Detour). Nothing is emitted. |

Every wire that could not be connected is reported on both of its ends.

![The import report: one placeholder, two partial and several converted rows, each with the reason](../assets/images/alteryx/import-dialog-report.png)

Open the flow and the report's notes are on the canvas: a placeholder node carries a visible warning label, and its settings hold the original Alteryx configuration as comments so you can rebuild the step in place.

![The imported flow on the canvas with the placeholder node labelled Needs manual conversion](../assets/images/alteryx/imported-flow-canvas.png)

![A placeholder node opened: the Polars Code settings show the reason and the original Alteryx configuration as comments](../assets/images/alteryx/placeholder-node.png)

## Rebuild spatial tools

The importer does not convert spatial tools yet, but Flowfile has [Spatial nodes](visual-editor/nodes/spatial.md) for the common ones. Replace the pass-through node with the node in this table:

| Alteryx tool | Flowfile node |
|---|---|
| Create Points | [Create points](visual-editor/nodes/spatial.md#create-points) |
| Buffer | [Buffer](visual-editor/nodes/spatial.md#buffer) |
| Trade Area, by radius | [Buffer](visual-editor/nodes/spatial.md#buffer) around a point |
| Spatial Info | [Spatial info](visual-editor/nodes/spatial.md#spatial-info) |
| Distance | [Distance](visual-editor/nodes/spatial.md#distance) |
| Spatial Match | [Spatial match](visual-editor/nodes/spatial.md#spatial-match) |
| Find Nearest | [Find nearest](visual-editor/nodes/spatial.md#find-nearest) |
| Trade Area by drive time, Spatial Process, Make Grid, Heat Map, Generalize, Smooth, Poly-Build, Poly-Split | No node |

The settings are not the same, so check two things. Flowfile has no miles or kilometres setting: results are in metres on longitude and latitude. And **Buffer** needs **Measure in** filled in to take its distance in metres.

## Coverage, measured

Measured on Alteryx's own 121 One Tool Example workflows (923 tools), with their `.yxdb` inputs read directly. Numbers as of the first release after Flowfile 0.27.1. Earlier releases ship an older importer that converts fewer tools without a caveat; upgrade before comparing. Open the sections below for the per-tool detail.

| | |
|---|---|
| Tools in scope (everything except the out-of-scope categories above) | 678 |
| Mapped to a node (`converted` + `partial` + `commented`) | **559 · 82%** |
| Fully converted, no caveat | 456 · 67% |
| Of all 923 tools, mapped | 61% |
| Sample workflows that run end to end without a placeholder in the chain | 40 of 121 |

??? success "Tools that convert cleanly on every sample instance"

    Tools Flowfile converts cleanly on every sample instance: Select, Filter (simple and custom), Formula, Sort, Unique, Summarize, Join, Union, Transpose, Cross Tab, Record ID, Text To Columns, Text Input, Browse, Data Cleansing (both macros), Multi-Field Formula, Dynamic Rename, Date Time, Rank, Imputation, Weighted Average, Random Records, Count Records, Append Fields, API Output.

??? warning "Tools that convert with a caveat (partial), and why"

    Tools that convert with a caveat on some or all instances (`partial`), and why:

    | Tool | Why partial |
    |---|---|
    | Output Data | Flowfile does not write `.yxdb`, so a `.yxdb` output is written as Parquet; multi-file output is refused. |
    | Pearson Correlation, Spearman Correlation | The arithmetic is verified; the output layout and the name of the leading column are Flowfile's. |
    | Field Summary, Basic Data Profile | The profile columns are Flowfile's choice. The rendered-report anchors have no Flowfile equivalent. |
    | Sample, Select Records, Running Total, Make Group, Rank | Order-dependent. Alteryx's sample workflows rely on arrival order; Flowfile only promises order after an explicit Sort. Converted cleanly when a Sort feeds them. |
    | Summarize | `First`/`Last` are order-dependent; a few exotic aggregations are generated code. |
    | Join | Alteryx's join-select configuration is applied where the source columns are known; otherwise you are told. |
    | Union | By-position and manual modes carry a message; by-name converts. |
    | Generate Rows | Loops that are a plain numeric or date range convert; a step that depends on a column is refused. |
    | Create Samples | Split sizes match; membership differs because the two shuffles are different generators. |
    | Date Time Now | One row, evaluated when the flow runs. |
    | RegEx | Regex dialects differ; the generated pattern is shown for you to verify. |
    | Dynamic Rename (right-input modes) | Resolved at import time when the name source is a Text Input; otherwise refused. |

??? failure "Tools not converted yet (placeholder)"

    Not converted (placeholder), by frequency in the samples: Directory, Join Multiple, Blob Convert, Fuzzy Match, XML Parse, Find Replace, Jupyter Code, Multi-Row Formula, Tile, Blob Input, Make Columns, Multi-Field Binning, Arrange, Dynamic Input, Dynamic Select, Dynamic Replace, JSON Parse, Base64 Encoder, Auto Field, Oversample Field. Each placeholder carries the tool's configuration as comments. If one of these blocks a real workflow of yours, [open a node request](https://github.com/Edwardvaneechoud/Flowfile/issues/new?template=alteryx_node_request.yml); requests are ranked by how often they come up.

## Known limitations

The importer is measured on Alteryx's sample workflows, not on production ones. These are the gaps we know about and have not closed:

- **Numbers are checked against Alteryx's own comment boxes, not against Designer.** One real-world workflow has been verified frame-equal end to end. Where a sample workflow states an expected value, the converted flow reproduces it; where it does not, nothing has been compared.
- **Row order.** Alteryx's sample workflows rely on arrival order; Flowfile does not promise it without a Sort. Tools that depend on it are marked `partial` unless a Sort feeds them.
- **Nulls in correlations.** Pearson's grid turns a variable with any null into NaN; covariance and Spearman drop the pair. Alteryx's rule is not stated anywhere we could check. Covariance divides by n−1; Alteryx's divisor is unrecorded.
- **A fixed date in a simple-mode Filter** is compared as text. On a real date column that raises at run time. Fix: use a formula filter, or convert the column first.
- **Rank tie rules (Standard, Competition) and Sample's Random and First-N-percent modes** are not built; the sample workflows describe their behaviour and the nodes are refused until built.
- **Cross Tab** column names: the sample workflows show Alteryx replacing special characters with underscores; Flowfile keeps the raw values. No golden output has been compared yet.
- **Fuzzy Match** is not built. The placeholder tells you how to rebuild it with Flowfile's Fuzzy Match node (mode, field, threshold), and warns that the matches will differ: Alteryx's default match style is a TF-IDF-weighted scorer with its own text pre-processing, while Flowfile's node scores plain Jaro similarity.
- **Regex** patterns are compiled by Polars' engine at import time; lookaround and backreferences are refused, everything else is shown for you to verify.
- **MD5 and Base64.** `MD5_UTF8` and both Base64 functions map exactly; `MD5_ASCII` and `MD5_UNICODE` hash different bytes and are refused.
- **Macros and wizards** (`.yxmc`, `.yxwz`) are imported for their data tools; control wires and questions are not reproduced.
- **Spatial columns in a `.yxdb`** arrive as raw bytes, which the [Spatial nodes](visual-editor/nodes/spatial.md) cannot read. For points, save the longitude and latitude as number columns in Alteryx and use **Create points**. The column keeps its Alteryx name; Parquet files converted with Flowfile 0.27.1 or earlier have `__spatial` added to it.
- **Comments** travel as text only; colours, fonts and shapes are dropped.
- **Text Input dates.** A Text Input column whose cells are all `yyyy-MM-dd` or `yyyy-MM-dd HH:mm:ss` is typed Date or Datetime, as the sample workflows show Alteryx doing. Padded cells are trimmed first, a code column that happens to hold dates is typed too, and `HH:mm:ss` stays text because Flowfile has no Time column. A Formula that parses such a column with `DateTimeParse` raises, because the column is already a date.

If you hit something not on this list, that is the report we want: open an issue with the report row and, if you can, the tool's configuration.

---

*Alteryx is a trademark of Alteryx, Inc. Flowfile is an independent project and is not affiliated with, sponsored by or endorsed by Alteryx, Inc. The importer reads workflow files you own; it contains no Alteryx software.*
