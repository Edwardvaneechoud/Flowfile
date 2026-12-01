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
        .write_catalog_table(
            "bench_q01_pricing_summary",
            namespace_full_name=ns,
            description="Answer of the TPC-H Q1 benchmark flow",
        )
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
        .write_catalog_table(
            "bench_q03_shipping_priority",
            namespace_full_name=ns,
            description="Answer of the TPC-H Q3 benchmark flow",
        )
    )


def _q5(ff, ns: str):
    def read(name: str, what: str):
        return ff.read_catalog_table(name, namespace_full_name=ns, description=f"Read {what}")

    region = read("region", "regions").filter(flowfile_formula='[r_name] = "ASIA"', description="Asia")
    orders = read("orders", "orders").filter(
        flowfile_formula='[o_orderdate] >= to_date("1994-01-01") and [o_orderdate] < to_date("1995-01-01")',
        description="Ordered in 1994",
    )
    return (
        region.join(read("nation", "nations"), left_on="r_regionkey", right_on="n_regionkey", description="Nations")
        .join(read("supplier", "suppliers"), left_on="n_nationkey", right_on="s_nationkey", description="Suppliers")
        .join(read("lineitem", "line items"), left_on="s_suppkey", right_on="l_suppkey", description="Their lines")
        .join(orders, left_on="l_orderkey", right_on="o_orderkey", description="Orders of 1994")
        .join(
            read("customer", "customers"),
            left_on=["o_custkey", "n_nationkey"],
            right_on=["c_custkey", "c_nationkey"],
            description="Customers in the supplier's nation",
        )
        .with_columns([_revenue(ff)], description="Revenue per line")
        .group_by(["n_name"], description="Revenue per nation")
        .agg([ff.col("revenue").sum().alias("revenue")])
        .sort(["revenue"], descending=True, description="Highest revenue first")
        .write_catalog_table(
            "bench_q05_local_supplier_volume",
            namespace_full_name=ns,
            description="Answer of the TPC-H Q5 benchmark flow",
        )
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
        .write_catalog_table(
            "bench_q06_forecast_revenue",
            namespace_full_name=ns,
            description="Answer of the TPC-H Q6 benchmark flow",
        )
    )


@dataclass(frozen=True)
class BenchmarkFlow:
    key: str
    name: str
    description: str
    build: Callable


FLOWS: list[BenchmarkFlow] = [
    BenchmarkFlow(
        "q01",
        "TPC-H Q1 · Pricing summary",
        "Scans almost every line item and computes eight aggregates per group.",
        _q1,
    ),
    BenchmarkFlow(
        "q03",
        "TPC-H Q3 · Shipping priority",
        "Joins customers, orders and line items, then keeps the ten most valuable open orders.",
        _q3,
    ),
    BenchmarkFlow(
        "q05",
        "TPC-H Q5 · Local supplier volume",
        "A six-way join: revenue from suppliers and customers in the same Asian nation.",
        _q5,
    ),
    BenchmarkFlow(
        "q06",
        "TPC-H Q6 · Forecasting revenue change",
        "A selective scan of one year of line items in a discount and quantity band.",
        _q6,
    ),
]


def build(flow: BenchmarkFlow, schema: str):
    """The flow's graph for ``Samples.<schema>``, laid out, in Performance mode, not run."""
    import flowfile_frame as ff
    from flowfile_core.catalog.samples import SAMPLES_CATALOG

    graph = flow.build(ff, f"{SAMPLES_CATALOG}.{schema}").flow_graph
    graph.flow_settings.name = flow.name
    graph.flow_settings.description = flow.description
    graph.flow_settings.execution_mode = "Performance"
    graph.apply_layout()
    return graph
