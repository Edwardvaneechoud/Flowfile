# Coming from Alteryx

Flowfile can import an Alteryx Designer workflow (`.yxmd`) and rebuild it as a Flowfile flow. Every tool becomes a Flowfile node, a piece of generated Polars code, or a clearly marked placeholder, and you get a report that says which is which. A tool that Flowfile cannot reproduce exactly is always marked in the report.

## How to import

**In the app:** click the **+** after the flow tabs and choose **Import Alteryx workflow…** (the home page has it too), pick a `.yxmd` file, and read the report before you run the flow.

<!-- IMAGE-PLACEHOLDER-TO-CHANGE: the + menu after the flow tabs with the Import Alteryx workflow entry (assets/images/alteryx/header-import-button.png shows the old Create dropdown) -->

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
| `out_of_scope` | Reporting, Calgary, machine-learning, computer-vision and GenAI tools, and the [spatial tools](#spatial-tools) without a matching node. Not converted. A pass-through node keeps the rest of the flow connected. |
| `no_op` | Tools with no data effect (Message, Test, Detour). Nothing is emitted. |

Every wire that could not be connected is reported on both of its ends.

![The import report: one placeholder, two partial and several converted rows, each with the reason](../assets/images/alteryx/import-dialog-report.png)

Open the flow and the report's notes are on the canvas: a placeholder node carries a visible warning label, and its settings hold the original Alteryx configuration as comments so you can rebuild the step in place.

![The imported flow on the canvas with the placeholder node labelled Needs manual conversion](../assets/images/alteryx/imported-flow-canvas.png)

![A placeholder node opened: the Polars Code settings show the reason and the original Alteryx configuration as comments](../assets/images/alteryx/placeholder-node.png)

## Spatial tools

The spatial tools in this table become [Spatial nodes](visual-editor/nodes/spatial.md). Miles and kilometres stay as they are in the workflow, and both outputs of Spatial Match and Find Nearest are connected. On a pip install, running the imported flow needs the `geo` extra: `pip install "flowfile[geo]"`.

| Alteryx tool | Becomes | Differences |
|---|---|---|
| Create Points | [Create points](visual-editor/nodes/spatial.md#create-points) | Only plain longitude and latitude (`Double`) are read. A latitude above 90 stops Buffer, Distance and Find nearest later in the flow. |
| Trade Area, one size | [Buffer](visual-editor/nodes/spatial.md#buffer), and a Formula node for `RadiusSize` | The edge can lie about 0.5% off. Areas over 10 miles can differ more. |
| Trade Area, several sizes or rings | A Polars code node | One row per size, in the order the sizes are listed. Alteryx does not state its row order. |
| Buffer | [Buffer](visual-editor/nodes/spatial.md#buffer) | The outline has other corner points, and it is not simplified to 1% of the distance. |
| Spatial Info | [Spatial info](visual-editor/nodes/spatial.md#spatial-info), and a Select or Polars code node for Alteryx's column names | Only the area, the centroid and the bounding rectangle are made. The report names the other items. |
| Distance | [Distance](visual-editor/nodes/spatial.md#distance) | A Distance set to measure to the inside edge gives `0` from inside a polygon here, not the distance to that edge. No direction and no nearest point. |
| Spatial Match | [Spatial match](visual-editor/nodes/spatial.md#spatial-match) | A point exactly on a border does not match for Within and Contains, and does for Intersects and Touches. Alteryx does not state its rule. Matches on lines, and of polygons with polygons, can differ; the report says how. |
| Find Nearest | [Find nearest](visual-editor/nodes/spatial.md#find-nearest) | At most the number of matches asked for, where Alteryx returns more when several are equally near. The distance to a line or polygon runs to its nearest edge. No `Direction` column. |
| Generalize | [Generalize](visual-editor/nodes/spatial.md#generalize), and a Select when the source column is left out | Other corner points can stay. A polygon, part or hole up to about twice the threshold across disappears; Alteryx does not state what it does with those. With **Preserve Consistency for Entire Layer** on, neighbours can get gaps or overlaps here, because Flowfile draws every row by itself. |
| Spatial Process | [Spatial process](visual-editor/nodes/spatial.md#spatial-process), and a Filter when the tool gives no empty shapes | Polygons only. Where two polygons do not overlap, a cut gives the whole polygon, where Alteryx's help says it gives an empty shape. A polygon that crosses itself stops the run. |
| Poly-Build | [Build shapes](visual-editor/nodes/spatial.md#build-shapes), and a Sort on the group field | Points only. Too few points for the shape give an empty shape; Alteryx does not state what it does with those. Without a sequence field, points that tie in the Sort in front can be joined in another order: add the field with their order to that Sort. |
| Make Grid | [Make grid](visual-editor/nodes/spatial.md#make-grid), and a Select that drops the shape for a grid per object | Cells can lie a little differently, so a shape can also get other cells. Their names count from the north-west corner, such as `Grid21_10`. One grid over all shapes comes out without the input columns. Alteryx does not state its row order. A grid of more than 1,000,000 cells stops the run. |

Poly-Build and Make Grid are always `partial`, and so is Generalize, except on points. No output of these four tools has been compared with Alteryx's.

**Shape of the earth.** The two programs use a slightly different one. Distances can differ by about 0.5% and areas by about 1%, so a tool that measures is marked `partial` even when nothing else differs.

**Lines and polygons.** Trade Area, Distance and Find Nearest start from the middle of a line or polygon, as in Alteryx. A Spatial info node in front of them makes that middle, which can lie slightly differently. Shapes from a `.yxdb` always get that node, because the workflow does not say what kind they are. The middle of a point is the point itself.

**Shapes in the data.** Shapes typed into a Text Input or Map Input, and those in a `.yxdb`, become a [geometry column](visual-editor/nodes/spatial.md#geometry-columns) when a converted spatial tool reads them. A Polars code node behind the input does this.

- A workflow does not record which kind of shape a `.yxdb` holds, so the importer assumes points or polygons from the tool that reads them. When that is wrong, the run stops with a message that names the right kind. Set `SHAPES` in that node to it.
- A geometry column holds one kind of shape. A typed-in column that does not hold only points or only polygons stays text, and the spatial tools that read it become placeholders.
- A Union of different kinds of shapes stops the run. The report marks it.
- A Select keeps a geometry column as it is, also where the workflow changes it to text. A Filter or Formula can test whether a shape is missing. The report marks one that does more with a shape.

**Not converted.** These cases turn a tool into a placeholder:

- Trade Area and Find Nearest by drive time, and a Distance that asks for no straight-line distance.
- Trade Area with areas that may not overlap.
- Trade Area and Buffer with a size from a field.
- Find Nearest that skips matches at distance 0.
- Spatial Match on another relation than Within, Contains, Intersects, Touches, or Touches or Intersects.
- Spatial Process on points or lines, and Poly-Build on lines or polygons.
- Poly-Build that makes a polygon or line without a sequence field, unless the order of its points is known: typed in, read from a file or sorted, with only tools in between that keep the order.
- Make Grid that clips its cells to points or lines.

Heat Map, Smooth and Poly-Split have no matching node and are `out_of_scope`.

## Coverage, measured

Measured on Alteryx's own 121 One Tool Example workflows (923 tools), with their `.yxdb` inputs read directly. Numbers as of the first release after Flowfile 0.27.1. Earlier releases ship an older importer that converts fewer tools without a caveat; upgrade before comparing. The numbers predate the conversion of [spatial tools](#spatial-tools) and count all of them as out of scope. Open the sections below for the per-tool detail.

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
- **Spatial columns in a `.yxdb`** are read as raw bytes. The importer turns them into a geometry column only where a converted [spatial tool](#spatial-tools) reads them. In a flow you build yourself, the [Spatial nodes](visual-editor/nodes/spatial.md) cannot use the raw column: for points, export the longitude and latitude as number columns and use **Create points**. The column keeps its Alteryx name; Parquet files converted with Flowfile 0.27.1 or earlier have the suffix `__spatial`.
- **Comments** travel as text only; colours, fonts and shapes are dropped.
- **Text Input dates.** A Text Input column whose cells are all `yyyy-MM-dd` or `yyyy-MM-dd HH:mm:ss` is typed Date or Datetime, as the sample workflows show Alteryx doing. Padded cells are trimmed first, a code column that happens to hold dates is typed too, and `HH:mm:ss` stays text because Flowfile has no Time column. A Formula that parses such a column with `DateTimeParse` raises, because the column is already a date.

If you hit something not on this list, that is the report we want: open an issue with the report row and, if you can, the tool's configuration.

---

*Alteryx is a trademark of Alteryx, Inc. Flowfile is an independent project and is not affiliated with, sponsored by or endorsed by Alteryx, Inc. The importer reads workflow files you own; it contains no Alteryx software.*
