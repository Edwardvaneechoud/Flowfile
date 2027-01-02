# Coming from Excel

This guide translates spreadsheet work to Flowfile: filters, formulas, VLOOKUP and pivot tables. In Flowfile each step is a node on a canvas. To repeat the work on next month's file, change the file and run the flow again.

## 1. Sheets become flows

A sheet often mixes raw data, helper columns and a pivot table, and does not show the order of the steps. A **flow** is a chain of steps from left to right, and you can look at the data after each one.

![On the left, one spreadsheet crams raw columns, helper-formula columns, and a pivot together with tangled arrows — the order of steps lives in your head. On the right, the same work is a left-to-right flow (read → formula → dedupe → group by) where every node shows its output data.](../assets/images/concepts/sheet-vs-flow.svg)

| In Excel | In Flowfile |
|---|---|
| A sheet of rows | A table flowing from node to node, previewed at every step |
| A formula column (`=IF(...)`) | A [Formula node](visual-editor/nodes/transform.md#formula) |
| VLOOKUP / XLOOKUP | A [Join node](visual-editor/nodes/combine.md#join) |
| A pivot table | [Group By or Pivot nodes](visual-editor/nodes/aggregate.md) |
| Data → Remove Duplicates | A [Drop Duplicates node](visual-editor/nodes/transform.md#drop-duplicates) |
| `TRIM`, `CLEAN`, `PROPER` helper columns | A [Data Cleansing node](visual-editor/nodes/transform.md#data-cleansing) — nulls, whitespace, and casing in one step |
| Filter and sort buttons | [Filter and Sort nodes](visual-editor/nodes/transform.md#filter-data) |
| Redoing the steps by hand next month | Re-running the flow — or [scheduling it](visual-editor/catalog/schedules.md) |
| Save As → .xlsx | A [Write Data node](visual-editor/nodes/output.md) — Excel, CSV, or Parquet |

## 2. Your formulas still work

Flowfile's [formula language](formulas/index.md) is close to Excel's. You refer to columns by name in square brackets instead of to cells, and write conditions as `if … then … else … endif`:

| Excel | Flowfile formula |
|---|---|
| `=IF(B2>100,"High","Low")` | `if [amount] > 100 then "High" else "Low" endif` |
| `=ROUND(B2*C2,2)` | `round([price] * [quantity], 2)` |
| `=A2&" "&B2` | `concat([first_name], " ", [last_name])` |
| `=IFERROR(B2,0)` (blank handling) | `ifnull([discount], 0)` |
| `=TODAY()` | `today()` |
| `=DATEDIF(A2,TODAY(),"d")` | `date_diff_days(today(), [hire_date])` |

A formula applies to the **whole column**, so there is nothing to drag down. Write `and` and `or` between conditions instead of `AND()` and `OR()`. The [function reference](formulas/functions.md) lists every function, and the [playground](https://edwardvaneechoud.github.io/polars_expr_transformer/) runs formulas on sample data in the browser.

## 3. VLOOKUP is a Join

A VLOOKUP takes columns from another sheet by matching a key. In Flowfile that is a **Join** node with two inputs:

1. Two Read data nodes — the main table and the lookup sheet.
2. A Join node, both connected, key column picked on each side.
3. Join type **left** keeps every row of the main table, with empty values instead of `#N/A` where there is no match. **Inner** keeps only the rows that match.

A Join matches on any column and returns as many columns as you want. To match names that are almost equal, such as "Acme Corp" and "ACME Corporation", use [Fuzzy match](visual-editor/nodes/combine.md#fuzzy-match).

![A side-by-side translation: on the left an Excel =VLOOKUP(A2,Sheet2!A:C,3,FALSE) against a lookup sheet; on the right the same two tables as Read data nodes feeding a Join, with the matched key column highlighted on both sides — the same operation, two ways.](../assets/images/concepts/vlookup-to-join.svg)


## 4. Pivot tables are two nodes

An Excel pivot table does two things, which are two nodes in Flowfile:

- **Group By** makes summary rows — one row per group with sums, means, medians, counts. "Total sales per city" is a Group By.
- **Pivot** turns the values of a column into columns, like the "Columns" area of a pivot table. [Unpivot](visual-editor/nodes/aggregate.md#unpivot-data) does the reverse, for example for a sheet with a column per month.

## 5. What you gain


- **Size.** Excel stops at 1,048,576 rows. Flowfile runs on [Polars](https://pola.rs) and has no such limit.
- **Repeating.** Run the same steps on a new file.
- **Reading along.** A colleague can see each step and its data.
- **Sharing without files.** Save the result in the [catalog](visual-editor/catalog/index.md), chart it, and [refresh it on a schedule](visual-editor/catalog/schedules.md). See [Analyze your data](analyze-your-data.md).

## 6. Your first flow, in Excel terms

The [Quickstart](../quickstart.md#your-first-flow-visually) does a typical spreadsheet job: open a file (Read data), Remove Duplicates (Drop duplicates), filter on quantity (Filter data with `[quantity] > 7`), and total the income per city (Group by).

---

**Start here:** [open the finished sales pipeline in your browser](../assets/try-sales-pipeline.html), then build it yourself with the [Quickstart](../quickstart.md).
