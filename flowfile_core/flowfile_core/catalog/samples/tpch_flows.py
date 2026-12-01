"""Benchmark flows registered with each TPC-H scale: TPC-H queries built from the designer's own nodes.

Each flow reads the scale's tables with Catalog Readers, filters with Flowfile formulas, joins, aggregates and sorts
with native nodes, and writes its answer to a ``bench_*`` table, in Performance mode, so a run's duration in the run
history measures the engine on that scale. The flows are built with ``flowfile_frame`` when the scale is loaded and
are not run then; readers and writers name their tables by ``namespace_full_name``.
"""

from collections.abc import Callable
from dataclasses import dataclass


def _revenue(ff):
    return (ff.col("l_extendedprice") * (1 - ff.col("l_discount"))).alias("revenue")


def _q1(ff, ns: str):
    lineitem = ff.read_catalog_table("lineitem", namespace_full_name=ns, description="Read line items")
    return (
        lineitem.filter(
            flowfile_formula='[l_shipdate] <= to_date("1998-09-02")',
            description="Shipped by 1998-09-02",
        )
        .with_columns(
            [
                (ff.col("l_extendedprice") * (1 - ff.col("l_discount"))).alias("disc_price"),
                (ff.col("l_extendedprice") * (1 - ff.col("l_discount")) * (1 + ff.col("l_tax"))).alias("charge"),
            ],
            description="Discounted price and charge",
        )
        .group_by(["l_returnflag", "l_linestatus"], description="Aggregate per return flag and line status")
        .agg(
            [
                ff.col("l_quantity").sum().alias("sum_qty"),
                ff.col("l_extendedprice").sum().alias("sum_base_price"),
                ff.col("disc_price").sum().alias("sum_disc_price"),
                ff.col("charge").sum().alias("sum_charge"),
                ff.col("l_quantity").mean().alias("avg_qty"),
                ff.col("l_extendedprice").mean().alias("avg_price"),
                ff.col("l_discount").mean().alias("avg_disc"),
                ff.col("l_orderkey").count().alias("count_order"),
            ]
        )
        .sort(["l_returnflag", "l_linestatus"], description="Order by flag and status")
    )


def _q3(ff, ns: str):
    customers = ff.read_catalog_table("customer", namespace_full_name=ns, description="Read customers").filter(
        flowfile_formula='[c_mktsegment] = "BUILDING"', description="Building segment"
    )
    orders = ff.read_catalog_table("orders", namespace_full_name=ns, description="Read orders").filter(
        flowfile_formula='[o_orderdate] < to_date("1995-03-15")', description="Ordered before 1995-03-15"
    )
    lineitem = ff.read_catalog_table("lineitem", namespace_full_name=ns, description="Read line items").filter(
        flowfile_formula='[l_shipdate] > to_date("1995-03-15")', description="Shipped after 1995-03-15"
    )
    return (
        customers.join(orders, left_on="c_custkey", right_on="o_custkey", description="Customers with their orders")
        .join(lineitem, left_on="o_orderkey", right_on="l_orderkey", description="Orders with their lines")
        .with_columns([_revenue(ff)], description="Revenue per line")
        .group_by(["o_orderkey", "o_orderdate", "o_shippriority"], description="Revenue per order")
        .agg([ff.col("revenue").sum().alias("revenue")])
        .sort(["revenue", "o_orderdate"], descending=[True, False], description="Highest revenue first")
        .head(10, description="Top 10 orders")
    )


def _q6(ff, ns: str):
    lineitem = ff.read_catalog_table("lineitem", namespace_full_name=ns, description="Read line items")
    return (
        lineitem.filter(
            flowfile_formula=(
                '[l_shipdate] >= to_date("1994-01-01") and [l_shipdate] < to_date("1995-01-01") '
                "and [l_discount] >= 0.05 and [l_discount] <= 0.07 and [l_quantity] < 24"
            ),
            description="1994, discount 5-7%, fewer than 24 units",
        )
        .with_columns([(ff.col("l_extendedprice") * ff.col("l_discount")).alias("revenue")], description="Revenue")
        .group_by(["l_linestatus"], description="Revenue per line status")
        .agg([ff.col("revenue").sum().alias("revenue")])
    )


def _read(ff, ns: str, name: str, what: str):
    return ff.read_catalog_table(name, namespace_full_name=ns, description=f"Read {what}")


def _q9(ff, ns: str):
    parts = _read(ff, ns, "part", "parts").filter(
        flowfile_formula='contains([p_name], "green")', description="Parts with green in the name"
    )
    return (
        parts.join(
            _read(ff, ns, "lineitem", "line items"),
            left_on="p_partkey",
            right_on="l_partkey",
            description="Their lines",
        )
        .join(
            _read(ff, ns, "supplier", "suppliers"), left_on="l_suppkey", right_on="s_suppkey", description="Suppliers"
        )
        .join(
            _read(ff, ns, "partsupp", "part suppliers"),
            left_on=["l_suppkey", "p_partkey"],
            right_on=["ps_suppkey", "ps_partkey"],
            description="Supply cost",
        )
        .join(_read(ff, ns, "orders", "orders"), left_on="l_orderkey", right_on="o_orderkey", description="Orders")
        .join(
            _read(ff, ns, "nation", "nations"),
            left_on="s_nationkey",
            right_on="n_nationkey",
            description="Supplier nation",
        )
        .with_columns(
            flowfile_formulas=[
                "year([o_orderdate])",
                "[l_extendedprice] * (1 - [l_discount]) - [ps_supplycost] * [l_quantity]",
            ],
            output_column_names=["o_year", "amount"],
            description="Year and profit",
        )
        .group_by(["n_name", "o_year"], description="Profit per nation and year")
        .agg([ff.col("amount").sum().alias("sum_profit")])
        .sort(["n_name", "o_year"], descending=[False, True], description="Nation, newest year first")
    )


@dataclass(frozen=True)
class BenchmarkFlow:
    key: str
    name: str
    description: str
    build: Callable
    table: str


FLOWS: list[BenchmarkFlow] = [
    BenchmarkFlow(
        "q01",
        "TPC-H Q1 · Pricing summary",
        "Scans almost every line item and computes eight aggregates per group.",
        _q1,
        "bench_q01_pricing_summary",
    ),
    BenchmarkFlow(
        "q03",
        "TPC-H Q3 · Shipping priority",
        "Joins customers, orders and line items, then keeps the ten most valuable open orders.",
        _q3,
        "bench_q03_shipping_priority",
    ),
    BenchmarkFlow(
        "q06",
        "TPC-H Q6 · Forecasting revenue change",
        "A selective scan of one year of line items in a discount and quantity band.",
        _q6,
        "bench_q06_forecast_revenue",
    ),
    BenchmarkFlow(
        "q09",
        "TPC-H Q9 · Product type profit",
        "Profit per nation and year on green parts: a name pattern over a six-way join.",
        _q9,
        "bench_q09_product_type_profit",
    ),
]


def build(flow: BenchmarkFlow, schema: str):
    """The flow's graph for ``Samples.<schema>``, laid out, in Performance mode, not run.

    The writer is added to the graph directly: ``FlowFrame.write_catalog_table`` would run the write, and with it
    the whole query, while the flow is being built.
    """
    import flowfile_frame as ff
    from flowfile_core.catalog.samples import SAMPLES_CATALOG
    from flowfile_frame.catalog import add_write_to_catalog

    namespace = f"{SAMPLES_CATALOG}.{schema}"
    frame = flow.build(ff, namespace)
    graph = frame.flow_graph
    writer_id = add_write_to_catalog(
        graph,
        frame.node_id,
        table_name=flow.table,
        namespace_full_name=namespace,
        description=f"Answer of the {flow.name} benchmark flow",
    )
    frame._add_connection(frame.node_id, writer_id)
    graph.flow_settings.name = flow.name
    graph.flow_settings.description = flow.description
    graph.flow_settings.execution_mode = "Performance"
    graph.apply_layout()
    return graph
