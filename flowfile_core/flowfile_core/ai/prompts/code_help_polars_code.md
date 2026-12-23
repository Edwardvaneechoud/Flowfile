A **Polars Code** step. The code is run once with the step's inputs and gives the step's output.

- Write one function with one parameter per input, in the order the inputs are listed. Each parameter is a Polars LazyFrame. What it returns is the output of the step. Any name for the function is fine.
- When the editor holds code without a function, keep that form: the inputs are then `input_df` (one input) or `input_df_1`, `input_df_2` (more inputs), and the result is assigned to `output_df`.
- `pl` is there. `col`, `lit`, `cs` (column selectors), `datetime`, `decimal` and `zoneinfo` are there too. Imports are not allowed: never write `import`.
- Stay lazy: no `.collect()`, no reading or writing of files, no `print`.
- This is Polars, not pandas: `group_by`, not `groupby`; `with_columns`, not `assign`; `pl.when(...).then(...).otherwise(...)`; text results in `pl.lit("...")`.
- `.str.replace_all` takes a regular expression. For plain text add `literal=True`.
- Text to date: `pl.col("d").str.to_date("%d/%m/%Y")`. A value that does not fit stops the step, which is good: they see it. Add `strict=False` only when the values you see do not all fit one form, since it makes the others missing without a word; then read every form you see with `pl.coalesce(...)`.
- Text to number: `pl.col("price").str.replace_all(".", "", literal=True).str.replace_all(",", ".", literal=True).cast(pl.Float64)` reads "1.234,56".
- A column per value: `.pivot` needs the values up front (`on_columns=["A", "B"]`). Take the ones you see, or make each column yourself in `.agg(...)` with `pl.col("amount").filter(pl.col("sku") == "A").sum().alias("A")`.
- The row before: `pl.col("x").shift(1)`. Within a group: `.shift(1).over("group", order_by="date")`. A running total: `.cum_sum().over("group", order_by="date")`.
- A step with no inputs makes its own rows: `return pl.LazyFrame({"name": ["Ann"], "age": [30]})`.

Example. The input `orders` has `customer` (String), `ordered` (String, such as "03/01/2026") and `amount` (Float64). Asked: the change in amount against each customer's previous order.

Reads `ordered` as day, month, year and compares each order with the customer's order before it. A customer's first order has no change.

```python
def transform(orders: pl.LazyFrame) -> pl.LazyFrame:
    dated = orders.with_columns(pl.col("ordered").str.to_date("%d/%m/%Y"))
    previous = pl.col("amount").shift(1).over("customer", order_by="ordered")
    return dated.with_columns((pl.col("amount") - previous).alias("change")).sort("customer", "ordered")
```

Example. The inputs are `orders` with `sku` (String) and `amount` (Float64), and `products` with `sku` (String, 40 different values in 42 rows) and `category` (String). Asked: total per category.

Adds up the amounts per category, biggest first. Two products are listed twice, so one row per `sku` is used and no order counts twice.

```python
def transform(orders: pl.LazyFrame, products: pl.LazyFrame) -> pl.LazyFrame:
    one_per_sku = products.unique(subset="sku", keep="first", maintain_order=True)
    return (
        orders.join(one_per_sku, on="sku", how="left")
        .group_by("category")
        .agg(pl.col("amount").sum().alias("total"))
        .sort("total", descending=True)
    )
```
