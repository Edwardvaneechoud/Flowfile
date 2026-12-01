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


def _q7(ff, ns: str):
    pair = '[n_name] = "FRANCE" or [n_name] = "GERMANY"'
    suppliers_nation = (
        _read(ff, ns, "nation", "supplier nations")
        .filter(flowfile_formula=pair, description="France or Germany")
        .rename({"n_nationkey": "supp_nationkey", "n_name": "supp_nation"})
    )
    customers_nation = (
        _read(ff, ns, "nation", "customer nations")
        .filter(flowfile_formula=pair, description="France or Germany")
        .rename({"n_nationkey": "cust_nationkey", "n_name": "cust_nation"})
    )
    lineitem = _read(ff, ns, "lineitem", "line items").filter(
        flowfile_formula='[l_shipdate] >= to_date("1995-01-01") and [l_shipdate] <= to_date("1996-12-31")',
        description="Shipped in 1995 or 1996",
    )
    return (
        _read(ff, ns, "supplier", "suppliers")
        .join(suppliers_nation, left_on="s_nationkey", right_on="supp_nationkey", description="Supplier nation")
        .join(lineitem, left_on="s_suppkey", right_on="l_suppkey", description="Their lines")
        .join(_read(ff, ns, "orders", "orders"), left_on="l_orderkey", right_on="o_orderkey", description="Orders")
        .join(_read(ff, ns, "customer", "customers"), left_on="o_custkey", right_on="c_custkey", description="Buyers")
        .join(customers_nation, left_on="c_nationkey", right_on="cust_nationkey", description="Customer nation")
        .filter(flowfile_formula="[supp_nation] != [cust_nation]", description="Trade between the two nations")
        .with_columns(
            flowfile_formulas=["year([l_shipdate])", "[l_extendedprice] * (1 - [l_discount])"],
            output_column_names=["l_year", "volume"],
            description="Year and volume",
        )
        .group_by(["supp_nation", "cust_nation", "l_year"], description="Volume per nation pair and year")
        .agg([ff.col("volume").sum().alias("revenue")])
        .sort(["supp_nation", "cust_nation", "l_year"], description="Order by nations and year")
    )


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


def _q10(ff, ns: str):
    orders = _read(ff, ns, "orders", "orders").filter(
        flowfile_formula='[o_orderdate] >= to_date("1993-10-01") and [o_orderdate] < to_date("1994-01-01")',
        description="Ordered in Q4 1993",
    )
    lineitem = _read(ff, ns, "lineitem", "line items").filter(
        flowfile_formula='[l_returnflag] = "R"', description="Returned"
    )
    return (
        _read(ff, ns, "customer", "customers")
        .join(orders, left_on="c_custkey", right_on="o_custkey", description="Their orders")
        .join(lineitem, left_on="o_orderkey", right_on="l_orderkey", description="Returned lines")
        .join(
            _read(ff, ns, "nation", "nations"),
            left_on="c_nationkey",
            right_on="n_nationkey",
            description="Customer nation",
        )
        .with_columns([_revenue(ff)], description="Revenue per line")
        .group_by(
            ["c_custkey", "c_name", "c_acctbal", "c_phone", "n_name", "c_address", "c_comment"],
            description="Lost revenue per customer",
        )
        .agg([ff.col("revenue").sum().alias("revenue")])
        .sort(["revenue"], descending=True, description="Most lost revenue first")
        .head(20, description="Top 20 customers")
    )


def _q12(ff, ns: str):
    lineitem = _read(ff, ns, "lineitem", "line items").filter(
        flowfile_formula=(
            '([l_shipmode] = "MAIL" or [l_shipmode] = "SHIP") and [l_commitdate] < [l_receiptdate] '
            'and [l_shipdate] < [l_commitdate] and [l_receiptdate] >= to_date("1994-01-01") '
            'and [l_receiptdate] < to_date("1995-01-01")'
        ),
        description="Late mail and ship lines received in 1994",
    )
    urgent = '[o_orderpriority] = "1-URGENT" or [o_orderpriority] = "2-HIGH"'
    return (
        _read(ff, ns, "orders", "orders")
        .join(lineitem, left_on="o_orderkey", right_on="l_orderkey", description="Orders with late lines")
        .with_columns(
            flowfile_formulas=[f"if {urgent} then 1 else 0 endif", f"if {urgent} then 0 else 1 endif"],
            output_column_names=["high_line", "low_line"],
            description="High or low priority",
        )
        .group_by(["l_shipmode"], description="Lines per ship mode")
        .agg([ff.col("high_line").sum().alias("high_line_count"), ff.col("low_line").sum().alias("low_line_count")])
        .sort(["l_shipmode"], description="Order by ship mode")
    )


def _q14(ff, ns: str):
    lineitem = _read(ff, ns, "lineitem", "line items").filter(
        flowfile_formula='[l_shipdate] >= to_date("1995-09-01") and [l_shipdate] < to_date("1995-10-01")',
        description="Shipped in September 1995",
    )
    return (
        lineitem.join(
            _read(ff, ns, "part", "parts"), left_on="l_partkey", right_on="p_partkey", description="Part types"
        )
        .with_columns(
            flowfile_formulas=[
                "[l_extendedprice] * (1 - [l_discount])",
                'if starts_with([p_type], "PROMO") then [l_extendedprice] * (1 - [l_discount]) else 0 endif',
            ],
            output_column_names=["revenue", "promo"],
            description="Revenue and promoted revenue",
        )
        .group_by(["l_linestatus"], description="Totals for the month")
        .agg([ff.col("revenue").sum().alias("revenue"), ff.col("promo").sum().alias("promo")])
        .with_columns(
            flowfile_formulas=["100 * [promo] / [revenue]"],
            output_column_names=["promo_revenue"],
            description="Promotion share in percent",
        )
    )


def _q19(ff, ns: str):
    lineitem = _read(ff, ns, "lineitem", "line items").filter(
        flowfile_formula=(
            '([l_shipmode] = "AIR" or [l_shipmode] = "REG AIR") and [l_shipinstruct] = "DELIVER IN PERSON"'
        ),
        description="Air, delivered in person",
    )

    def band(brand: str, size: str, containers: list[str], low: int, high: int, max_size: int) -> str:
        boxes = " or ".join(f'[p_container] = "{size} {c}"' for c in containers)
        return (
            f'([p_brand] = "{brand}" and ({boxes}) and [l_quantity] >= {low} and [l_quantity] <= {high} '
            f"and [p_size] >= 1 and [p_size] <= {max_size})"
        )

    bands = " or ".join(
        [
            band("Brand#12", "SM", ["CASE", "BOX", "PACK", "PKG"], 1, 11, 5),
            band("Brand#23", "MED", ["BAG", "BOX", "PKG", "PACK"], 10, 20, 10),
            band("Brand#34", "LG", ["CASE", "BOX", "PACK", "PKG"], 20, 30, 15),
        ]
    )
    return (
        lineitem.join(_read(ff, ns, "part", "parts"), left_on="l_partkey", right_on="p_partkey", description="Parts")
        .filter(flowfile_formula=bands, description="Three brand, container and size bands")
        .with_columns([_revenue(ff)], description="Revenue per line")
        .group_by(["l_shipinstruct"], description="Total revenue")
        .agg([ff.col("revenue").sum().alias("revenue")])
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
        "q05",
        "TPC-H Q5 · Local supplier volume",
        "A six-way join: revenue from suppliers and customers in the same Asian nation.",
        _q5,
        "bench_q05_local_supplier_volume",
    ),
    BenchmarkFlow(
        "q06",
        "TPC-H Q6 · Forecasting revenue change",
        "A selective scan of one year of line items in a discount and quantity band.",
        _q6,
        "bench_q06_forecast_revenue",
    ),
    BenchmarkFlow(
        "q07",
        "TPC-H Q7 · Volume shipping",
        "Trade between France and Germany per year, with the nation table joined twice.",
        _q7,
        "bench_q07_volume_shipping",
    ),
    BenchmarkFlow(
        "q09",
        "TPC-H Q9 · Product type profit",
        "Profit per nation and year on green parts: a name pattern over a six-way join.",
        _q9,
        "bench_q09_product_type_profit",
    ),
    BenchmarkFlow(
        "q10",
        "TPC-H Q10 · Returned item reporting",
        "The twenty customers who returned the most in one quarter: four tables and a wide group-by.",
        _q10,
        "bench_q10_returned_item_reporting",
    ),
    BenchmarkFlow(
        "q12",
        "TPC-H Q12 · Shipping modes and order priority",
        "Late lines per ship mode, split by order priority with conditional formulas.",
        _q12,
        "bench_q12_shipping_modes",
    ),
    BenchmarkFlow(
        "q14",
        "TPC-H Q14 · Promotion effect",
        "The share of one month's revenue that came from promoted parts.",
        _q14,
        "bench_q14_promotion_effect",
    ),
    BenchmarkFlow(
        "q19",
        "TPC-H Q19 · Discounted revenue",
        "Revenue from three brand, container and size bands: a join filtered by a wide OR.",
        _q19,
        "bench_q19_discounted_revenue",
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
