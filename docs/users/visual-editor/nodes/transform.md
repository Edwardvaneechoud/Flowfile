# Transformations

Transformations choose rows and columns, calculate values and clean text. Most take one input and return one table. **Filter data** can have a second output, and **SQL Query**, **Polars code** and **Python Script** accept up to 10 inputs.

| Action | What it does | Lite |
|---|---|:--:|
| [Filter data](#filter-data) | Keep only the rows that match a condition | ● |
| [Select data](#select-data) | Choose, rename and reorder columns | ● |
| [Sort data](#sort-data) | Order rows by one or more columns | ● |
| [Formula](#formula) | Calculate one new or replacement column | ● |
| [Multi-field formula](#multi-field-formula) | Apply one calculation across many columns at once | |
| [Data cleansing](#data-cleansing) | Fix nulls, whitespace, stray characters and casing in one pass | |
| [Drop duplicates](#drop-duplicates) | Remove repeated rows | ● |
| [Rename columns](#rename-columns) | Rename many columns by one rule | ● |
| [Add record Id](#add-record-id) | Number the rows, optionally restarting per group | ● |
| [Take Sample](#take-sample) | Work with the first N rows while you build | ● |
| [Text to rows](#text-to-rows) | Split a delimited cell into one row per value | |
| [SQL Query](#sql-query) | Query the connected inputs with SQL | |
| [Polars code](#polars-code) | Write a Polars expression directly | ● |
| [Python Script](#python-script) | Run Python in an isolated kernel container | |

● marks the actions that [Flowfile Lite](../../deployment/lite.md), the browser version, includes.

## ![Filter data](../../../assets/images/nodes/filter.svg){ width="44" height="44" } Filter data

Keeps the rows that match a condition.

| Setting | Description |
|---|---|
| **Basic filter / Advanced filter** | Build the condition from a column, operator and value, or write a [formula](../../formulas/index.md) that returns `true` or `false`. Basic by default. |
| **Single output / Split into pass/fail outputs** | Split sends matching rows out of handle `P` and the rest out of `F`. Single by default. |
| **Column**, **Operator**, **Value** | The basic condition. In and Not in take a comma-separated list. Date columns get a date picker, except for In and Not in, which take `YYYY-MM-DD` values. |
| **And** | The end of a Between range, inclusive. |

| Advanced expression | Keeps |
|---|---|
| `[City] = 'Amsterdam'` | Rows where `City` is "Amsterdam" |
| `[Country] = 'USA' and [Sales] > 100` | Rows matching both conditions |
| `is_not_empty([email])` | Rows that have an email address |

## ![Select data](../../../assets/images/nodes/select.svg){ width="44" height="44" } Select data

Chooses which columns to keep, their names and their order.

| Setting | Description |
|---|---|
| **Column Selection** | The columns to keep. |
| **Reordering** | Drag columns into place, or sort them alphabetically. |
| **Rename Column** | A new name for a selected column. |
| **Keep missing columns** | Passes columns that are not in the list through, after the listed ones, so a column the source gains later is kept. Off, only the ticked columns come out. On by default; off for a node made by `.select(...)` in code or the [notebook](../notebook.md). |

A selected column that the input no longer has is marked unavailable; the node does not fail.

## ![Sort data](../../../assets/images/nodes/sort.svg){ width="44" height="44" } Sort data

Orders rows by one or more columns.

| Setting | Description |
|---|---|
| **Sort Columns** | The columns to sort by, applied in the order listed. |
| **Sort Order** | `asc` or `desc`, per column. |

## ![Formula](../../../assets/images/nodes/formula.svg){ width="44" height="44" } Formula

Adds a column calculated with the [formula language](../../formulas/index.md). If the name already exists, the column is replaced.

| Setting | Description |
|---|---|
| **Column Name** | The new or replaced column. |
| **Formula** | The expression, for example `round([price] * (1 - [discount]), 2)`. |
| **Data Type** | `Auto` takes the type from the formula. Any other choice casts the result. |

Columns are written as `[column]`. The [function reference](../../formulas/functions.md) lists every function, and the [playground](https://edwardvaneechoud.github.io/polars_expr_transformer/) runs formulas against sample data in the browser. Formulas compile to Polars expressions.

## ![Multi-field formula](../../../assets/images/nodes/multi_field_formula.svg){ width="44" height="44" } Multi-field formula

<div class="ff-split" markdown>

<div markdown>
Runs one formula over many columns. **Preview** in the drawer lists the columns it reads and the names it writes before you run it.

| Placeholder | Stands for |
|---|---|
| `[_CurrentField_]` | The value of the column being processed. |
| `[_CurrentFieldName_]` | Its name, as text. |
| `[_CurrentFieldType_]` | Its data type, as text, such as `"Float64"`. |

Other columns can be used by name.
</div>

![Multi-Field Formula settings: Apply to set to Specific columns, the formula [_CurrentField_] / [Total] * 100, Output set to Write to new columns with the suffix % Total and data type Float64, and the Preview mapping January through April onto January % Total through April % Total](../../../assets/images/guides/nodes/multi-field-formula-settings.png)

</div>

| Setting | Description |
|---|---|
| **Apply to** | **All columns** (default), **Specific columns** or **By data type**. |
| **Select columns** / **Select data type** | The columns, or the one type group: Numeric, String, Date, Boolean, Binary, Complex or Other. |
| **Formula** | The expression, evaluated once per column. |
| **Output** | **Overwrite selected columns** (default) or **Write to new columns**. |
| **Prefix** / **Suffix** | Builds the names of new columns. At least one is required. A name that already exists is an error. |
| **Data type** | The type results are cast to. `Auto` keeps the type of the expression. |

**Example: each month as a share of the total.** Apply `[_CurrentField_] / [Total] * 100` to the twelve month columns, write to new columns with the suffix ` % Total`, and set the type to `Float64`. This adds `January % Total` to `December % Total`.

All columns are calculated in one pass: a formula that reads a column being overwritten gets its original value. In Python this is [`multi_field_formula()`](../../python-api/reference/flowframe-operations.md#one-formula-over-many-columns). The Polars [code export](../tutorials/code-generator.md) does not support it; the FlowFrame export does.

## ![Data cleansing](../../../assets/images/nodes/data_cleansing.svg){ width="44" height="44" } Data cleansing

<div class="ff-split" markdown>

<div markdown>
Fixes nulls, whitespace, unwanted characters and casing in one step. A new node fills nulls and trims whitespace on every column.

Text rules change only text columns, and the zero rule only numeric ones; other types pass through.
</div>

![Data Cleansing settings: the Remove null data, Columns to cleanse, Replace nulls, Remove unwanted characters, and Modify case sections](../../../assets/images/guides/nodes/data-cleansing-settings.png)

</div>

| Section | Option | Effect |
|---|---|---|
| Remove null data | Rows that are null in every field | Drops the row when *every* column is null. An empty string is not null. Off by default. |
| Remove null data | Columns that are null in every row | Drops the column. Decided when the flow runs, so the output can have fewer columns than the preview showed. Off by default. |
| Columns to cleanse | All columns / Selected columns | Where the rules below apply. The two rules above always look at the whole table. |
| Replace nulls | With blank text, in text columns | On by default. |
| Replace nulls | With 0, in numeric columns | On by default. |
| Remove unwanted characters | Leading and trailing whitespace | On by default. |
| Remove unwanted characters | Tabs, line breaks and repeated spaces | Each run of whitespace becomes one space. |
| Remove unwanted characters | All whitespace | Replaces the two options above. |
| Remove unwanted characters | Letters / Numbers / Punctuation | Letters include accented ones; punctuation is ASCII only. |
| Modify case | UPPERCASE / lowercase / Title Case | Title Case capitalizes the letter after any non-letter: `3rd street` becomes `3Rd Street`. |

The rules run in this order: fill nulls, remove characters, clean whitespace, change case.

!!! tip "Cleanse before a join or group by"
    `"Amsterdam "` and `"amsterdam"` are different keys. Trim and lowercase both inputs before a [Join](combine.md#join) or [Group by](aggregate.md#group-by).

In Python this is [`data_cleansing()`](../../python-api/reference/flowframe-operations.md#cleaning-messy-text).

## ![Drop duplicates](../../../assets/images/nodes/unique.svg){ width="44" height="44" } Drop duplicates

Removes rows that have the same values in the columns you choose.

| Setting | Description |
|---|---|
| **Columns** | The columns to compare. The other columns do not count. |
| **Keep strategy** | Which row of each set stays: **Any** (default), **First**, **Last**, or **None** to remove them all. |

## ![Rename columns](../../../assets/images/nodes/dynamic_rename.svg){ width="44" height="44" } Rename columns

Renames many columns with one rule.

| Setting | Description |
|---|---|
| **Rename mode** | **Prefix** (default), **Suffix**, **Formula** or **First row**. |
| **Prefix** / **Suffix** | The text to add before or after each name. |
| **Formula** | A [formula](../../formulas/index.md) for the new name, where `[column_name]` is the current one: `uppercase([column_name])`. |
| **Apply to** | **All columns** (default), **Specific columns** or **By data type**. By data type renames nothing until a type is picked. |

**First row** uses the first row of data as column names and drops that row, whichever columns are selected. A null or empty name there is an error.

## ![Add record Id](../../../assets/images/nodes/record_id.svg){ width="44" height="44" } Add record Id

Adds a column that numbers the rows.

| Setting | Description |
|---|---|
| **Output Column Name** | Default `record_id`. |
| **Offset** | The first number. Default `1`. |
| **Group By** | Restarts the numbering for each group. Off by default. |
| **Group By Columns** | The columns that define the groups. |

## ![Take Sample](../../../assets/images/nodes/sample.svg){ width="44" height="44" } Take Sample

Keeps the first rows of the table.

| Setting | Description |
|---|---|
| **Sample Size** | Number of rows to keep. Default `1000`. |

## ![Text to rows](../../../assets/images/nodes/text_to_rows.svg){ width="44" height="44" } Text to rows

Splits a delimited cell into one row per value and repeats the other columns. `red,green,blue` becomes three rows.

| Setting | Description |
|---|---|
| **Column to Split** | The column holding the delimited text. |
| **Output Column Name** | Defaults to the original column. |
| **Split by Fixed Value** | Splits on **Delimiter**. Default `,`. |
| **Split by Column** | Takes the delimiter from another column. |

## ![SQL Query](../../../assets/images/nodes/sql_query.svg){ width="44" height="44" } SQL Query

Runs a `SELECT` over the connected inputs, in the Polars SQL dialect. The inputs are tables named `input_1`, `input_2`, … in connection order, up to 10.

| Setting | Description |
|---|---|
| **SQL Query** | The statement to run. |

```sql
SELECT c.name, SUM(o.amount) AS total
FROM input_1 c
JOIN input_2 o ON c.id = o.customer_id
GROUP BY c.name
```

A query must start with `SELECT` or `WITH`. Statements that change data or schema are refused, and so is a file or URL named in the query. To query catalog tables, use the [SQL editor](../catalog/sql-editor.md). In Python this is [`frame.sql()` and `ff.sql()`](../../python-api/reference/flowframe-operations.md#sql-queries).

## ![Polars code](../../../assets/images/nodes/polars_code.svg){ width="44" height="44" } Polars code

Runs [Polars](https://docs.pola.rs/) code over the inputs.

| Setting | Description |
|---|---|
| **Code** | A function with one parameter per input, in connection order. Each is a Polars `LazyFrame`, and the function returns the output. |

```python
def enrich(orders: pl.LazyFrame, customers: pl.LazyFrame) -> pl.LazyFrame:
    return orders.join(customers, on='customer_id', how='left')
```

The function and its parameters can have any name, and helper functions go inside it. Code that is not a single function runs as a snippet: it reads `input_df` (or `input_df_1`, `input_df_2`, … with several inputs) and returns `output_df` or its last expression:

```python
input_df.filter(pl.col('Age') > 30)
```

- `pl` is available, and `geo` for [geometry](#geometry). Imports are not allowed.
- The designer predicts the columns by running the code on empty inputs. Code that needs a real value from its input shows its columns after the first run.
- On a multi-user server the code runs in a Docker container of your own. See [Polars Code on a multi-user server](../kernels.md#polars-code-on-a-multi-user-server).
- With an [AI provider set up](../../../ai/providers.md), the bar above the editor writes, changes, fixes or explains the code. See [Help in the code editors](../../../ai/index.md#help-in-the-code-editors).

### Geometry

`geo` is [GeoPolars](https://github.com/pola-rs/geopolars), an early release. Use it for what the [Spatial](spatial.md) nodes do not cover, such as [reading shapes stored as text](spatial.md#shapes-stored-as-text). This adds a point per row and its distance to Utrecht in metres:

```python
def distance_to_utrecht(cities: pl.LazyFrame) -> pl.LazyFrame:
    utrecht = geo.point(pl.lit(5.12), pl.lit(52.09), crs='EPSG:4326')
    return cities.with_columns(
        place=geo.point('longitude', 'latitude', crs='EPSG:4326')
    ).with_columns(metres=geo.distance('place', utrecht))
```

- `crs` names the [coordinate system](spatial.md#coordinate-systems). On longitude and latitude (`EPSG:4326`), `distance`, `length` and `area` return metres, but `buffer` and `simplify` work in degrees. Convert first to use metres there: `geo.to_crs('place', 'EPSG:28992')`.
- **Write to Catalog** accepts a geometry column when overwriting, or when appending the same type of shape in the same `crs`. For the other write modes, convert it to text first: `geo.to_wkt('place').ext.storage()`.
- In your own Python code, import `flowfile` before you read data that holds a geometry.
- The desktop app includes `geo`. With pip, install `"flowfile[geo]"`. It is not available on a multi-user server yet.

## ![Python Script](../../../assets/images/nodes/python_code.svg){ width="44" height="44" } Python Script

Runs Python in a Docker [kernel](../kernels.md), written in a notebook-style editor. Use it for libraries and logic that Polars code cannot run.

| Setting | Description |
|---|---|
| **Kernel** | The running kernel to use. |
| **Code** | The cells to run. They read inputs and write outputs with the [flowfile_ctx API](../kernel-api.md). |
| **Output Names** | Named outputs. Default `main`. |

---

[← Input Sources](input.md) | [Next: Combine Operations →](combine.md)
