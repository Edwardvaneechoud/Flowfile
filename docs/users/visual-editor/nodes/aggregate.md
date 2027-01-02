# Aggregations

These actions summarize rows or change the layout of a table.

| Action | What it does | Lite |
|---|---|:--:|
| [Group by](#group-by) | One row per group, with totals, averages or counts across the rest | ● |
| [Pivot data](#pivot-data) | Turn the values of one column into columns of their own | ● |
| [Unpivot data](#unpivot-data) | Turn a set of columns back into rows | ● |
| [Count records](#count-records) | Count the rows of the table | ● |
| [Window functions](#window-functions) | Rolling, cumulative, rank, tile and partition-aggregate calculations, without collapsing rows | |

● marks the actions that [Flowfile Lite](../../deployment/lite.md), the browser version, includes.

## ![Group by](../../../assets/images/nodes/group_by.svg){ width="44" height="44" } Group by

Returns one row per combination of the group columns, with an aggregation for each other column you add.

| Setting | Description |
|---|---|
| **Group By Columns** | The columns that define the groups. |
| **Aggregations** | A source column and a function: Count, Sum, Mean, Median, Min, Max, N unique, First, Last or Concat. |
| **Output Column Name** | Optional. The name of the result. |

## ![Pivot data](../../../assets/images/nodes/pivot.svg){ width="44" height="44" } Pivot data

Turns the values of one column into columns of their own.

| Setting | Description |
|---|---|
| **Index Columns** | The columns that define the rows. |
| **Pivot Column** | Its distinct values become the new columns. |
| **Value Column** | The values that fill them. |
| **Aggregations** | Applied when several values land in one cell. |

Pivot has to read the data to know its columns, so it runs eagerly.

## ![Unpivot data](../../../assets/images/nodes/unpivot.svg){ width="44" height="44" } Unpivot data

The reverse of Pivot: turns columns into rows, with one column for the name and one for the value. Use it on a sheet that has a column per month.

| Setting | Description |
|---|---|
| **Index Columns** | The columns to keep, repeated on each new row. |
| **Value Columns** | The columns to turn into rows. |
| **Selection Mode** | `column` lists the value columns, `data_type` picks them by type. |
| **Data Type Selector** | The type to pick, for `data_type`. |

## ![Count records](../../../assets/images/nodes/record_count.svg){ width="44" height="44" } Count records

Returns the number of rows in one column, `number_of_records`. It has no settings.

## ![Window functions](../../../assets/images/nodes/window_functions.svg){ width="44" height="44" } Window functions

<div class="ff-split" markdown>

<div markdown>
Adds columns calculated over a set of related rows, such as a running total, a rank or a group average. Every input row stays; [Group by](#group-by) returns one row per group instead.
</div>

![The Window Functions settings: Partition by set to file_path, an empty Order by, and one window function row — Rolling mean over size_bytes writing size_bytes_rolling_mean, with a window size of 3 rows and incomplete windows left empty.](../../../assets/images/guides/nodes/window-functions-settings.png)

</div>

| Setting | Description |
|---|---|
| **Partition by** | Optional. Restarts the calculation for each group. |
| **Order by** | The row order inside each group. Required for rolling and tile functions. |
| **Window functions** | One row per new column: the function, the source column, a new and unique name, and the function's parameters. |

| Function | Parameters | Result |
|---|---|---|
| Rolling sum / mean / min / max / std | Window size in rows. Incomplete windows are `null` (default), calculated from fewer rows, or `0`. | The aggregate over the last rows |
| Cumulative sum / count / min / max | | The aggregate up to each row |
| Rank | Ties: `ordinal`, `dense`, `min`, `max` or `average` | The rank of each row |
| Tile | Number of groups | Equal-sized buckets of the ordered rows |
| Mean / sum / min / max / count / std / median | | One value per group, on every row of the group. SQL: `AVG(x) OVER (PARTITION BY g)` |

**Example.** Mean of `amount`, partitioned by `region`, named `region_avg`:

| region | amount | region_avg |
|---|---|---|
| north | 10 | 20.0 |
| north | 30 | 20.0 |
| south | 5 | 5.0 |

In Python: `df.with_columns(ff.col("amount").mean().over("region").alias("region_avg"))`.

---

[← Combine Operations](combine.md) | [Next: Spatial →](spatial.md)
