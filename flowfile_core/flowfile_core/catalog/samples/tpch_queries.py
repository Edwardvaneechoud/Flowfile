"""TPC-H queries that run in the catalog's SQL editor, written for one scale's schema.

The editor runs Polars SQL, which has no correlated subqueries, so the queries that need one (2, 4, 11, 13, 15,
16, 17, 18, 20, 21, 22) are left out; date windows are written as literal bounds instead of interval arithmetic.
"""

import re
from dataclasses import dataclass


@dataclass(frozen=True)
class BenchmarkQuery:
    number: int
    title: str
    description: str
    sql: str

    def for_schema(self, schema: str) -> str:
        return self.sql.replace("{s}", schema).strip() + "\n"

    @property
    def table_name(self) -> str:
        """The query virtual table it is registered as: ``q01_pricing_summary_report``."""
        return f"q{self.number:02d}_" + re.sub(r"[^a-z0-9]+", "_", self.title.lower()).strip("_")


QUERIES: list[BenchmarkQuery] = [
    BenchmarkQuery(
        1,
        "Pricing summary report",
        "Aggregates almost every line item: a full scan with eight aggregates per group.",
        """
-- TPC-H Q1: pricing summary report
SELECT
    l_returnflag,
    l_linestatus,
    SUM(l_quantity) AS sum_qty,
    SUM(l_extendedprice) AS sum_base_price,
    SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
    SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
    AVG(l_quantity) AS avg_qty,
    AVG(l_extendedprice) AS avg_price,
    AVG(l_discount) AS avg_disc,
    COUNT(*) AS count_order
FROM {s}.lineitem
WHERE l_shipdate <= DATE '1998-09-02'
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus
""",
    ),
    BenchmarkQuery(
        3,
        "Shipping priority",
        "The ten unshipped orders of highest value in one market segment: a three-way join and a top-N.",
        """
-- TPC-H Q3: shipping priority
SELECT
    l.l_orderkey,
    SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue,
    o.o_orderdate,
    o.o_shippriority
FROM {s}.customer AS c
JOIN {s}.orders AS o ON c.c_custkey = o.o_custkey
JOIN {s}.lineitem AS l ON l.l_orderkey = o.o_orderkey
WHERE c.c_mktsegment = 'BUILDING'
    AND o.o_orderdate < DATE '1995-03-15'
    AND l.l_shipdate > DATE '1995-03-15'
GROUP BY l.l_orderkey, o.o_orderdate, o.o_shippriority
ORDER BY revenue DESC, o.o_orderdate
LIMIT 10
""",
    ),
    BenchmarkQuery(
        5,
        "Local supplier volume",
        "Revenue from suppliers and customers in the same nation of Asia: a six-way join.",
        """
-- TPC-H Q5: local supplier volume
SELECT
    n.n_name,
    SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue
FROM {s}.customer AS c
JOIN {s}.orders AS o ON c.c_custkey = o.o_custkey
JOIN {s}.lineitem AS l ON l.l_orderkey = o.o_orderkey
JOIN {s}.supplier AS su ON l.l_suppkey = su.s_suppkey AND c.c_nationkey = su.s_nationkey
JOIN {s}.nation AS n ON su.s_nationkey = n.n_nationkey
JOIN {s}.region AS r ON n.n_regionkey = r.r_regionkey
WHERE r.r_name = 'ASIA'
    AND o.o_orderdate >= DATE '1994-01-01'
    AND o.o_orderdate < DATE '1995-01-01'
GROUP BY n.n_name
ORDER BY revenue DESC
""",
    ),
    BenchmarkQuery(
        6,
        "Forecasting revenue change",
        "One year of line items in a discount and quantity band: a selective scan and a single sum.",
        """
-- TPC-H Q6: forecasting revenue change
SELECT SUM(l_extendedprice * l_discount) AS revenue
FROM {s}.lineitem
WHERE l_shipdate >= DATE '1994-01-01'
    AND l_shipdate < DATE '1995-01-01'
    AND l_discount BETWEEN 0.05 AND 0.07
    AND l_quantity < 24
""",
    ),
    BenchmarkQuery(
        7,
        "Volume shipping",
        "Trade between France and Germany per year: the nation table joined twice.",
        """
-- TPC-H Q7: volume shipping
SELECT
    supp_nation,
    cust_nation,
    l_year,
    SUM(volume) AS revenue
FROM (
    SELECT
        n1.n_name AS supp_nation,
        n2.n_name AS cust_nation,
        EXTRACT(YEAR FROM l.l_shipdate) AS l_year,
        l.l_extendedprice * (1 - l.l_discount) AS volume
    FROM {s}.supplier AS su
    JOIN {s}.lineitem AS l ON su.s_suppkey = l.l_suppkey
    JOIN {s}.orders AS o ON o.o_orderkey = l.l_orderkey
    JOIN {s}.customer AS c ON c.c_custkey = o.o_custkey
    JOIN {s}.nation AS n1 ON su.s_nationkey = n1.n_nationkey
    JOIN {s}.nation AS n2 ON c.c_nationkey = n2.n_nationkey
    WHERE (
            (n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
            OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')
        )
        AND l.l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
) AS shipping
GROUP BY supp_nation, cust_nation, l_year
ORDER BY supp_nation, cust_nation, l_year
""",
    ),
    BenchmarkQuery(
        9,
        "Product type profit",
        "Profit per nation and year on parts with 'green' in their name: a pattern filter over a six-way join.",
        """
-- TPC-H Q9: product type profit measure
SELECT
    nation,
    o_year,
    SUM(amount) AS sum_profit
FROM (
    SELECT
        n.n_name AS nation,
        EXTRACT(YEAR FROM o.o_orderdate) AS o_year,
        l.l_extendedprice * (1 - l.l_discount) - ps.ps_supplycost * l.l_quantity AS amount
    FROM {s}.part AS p
    JOIN {s}.lineitem AS l ON p.p_partkey = l.l_partkey
    JOIN {s}.supplier AS su ON su.s_suppkey = l.l_suppkey
    JOIN {s}.partsupp AS ps ON ps.ps_suppkey = l.l_suppkey AND ps.ps_partkey = l.l_partkey
    JOIN {s}.orders AS o ON o.o_orderkey = l.l_orderkey
    JOIN {s}.nation AS n ON su.s_nationkey = n.n_nationkey
    WHERE p.p_name LIKE '%green%'
) AS profit
GROUP BY nation, o_year
ORDER BY nation, o_year DESC
""",
    ),
    BenchmarkQuery(
        10,
        "Returned item reporting",
        "The twenty customers who returned the most in one quarter: a four-way join and a wide group-by.",
        """
-- TPC-H Q10: returned item reporting
SELECT
    c.c_custkey,
    c.c_name,
    SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue,
    c.c_acctbal,
    n.n_name,
    c.c_address,
    c.c_phone,
    c.c_comment
FROM {s}.customer AS c
JOIN {s}.orders AS o ON c.c_custkey = o.o_custkey
JOIN {s}.lineitem AS l ON l.l_orderkey = o.o_orderkey
JOIN {s}.nation AS n ON c.c_nationkey = n.n_nationkey
WHERE o.o_orderdate >= DATE '1993-10-01'
    AND o.o_orderdate < DATE '1994-01-01'
    AND l.l_returnflag = 'R'
GROUP BY c.c_custkey, c.c_name, c.c_acctbal, c.c_phone, n.n_name, c.c_address, c.c_comment
ORDER BY revenue DESC
LIMIT 20
""",
    ),
    BenchmarkQuery(
        12,
        "Shipping modes and order priority",
        "Late line items per ship mode, split by order priority: conditional aggregation over a join.",
        """
-- TPC-H Q12: shipping modes and order priority
SELECT
    l.l_shipmode,
    SUM(CASE WHEN o.o_orderpriority IN ('1-URGENT', '2-HIGH') THEN 1 ELSE 0 END) AS high_line_count,
    SUM(CASE WHEN o.o_orderpriority NOT IN ('1-URGENT', '2-HIGH') THEN 1 ELSE 0 END) AS low_line_count
FROM {s}.orders AS o
JOIN {s}.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE l.l_shipmode IN ('MAIL', 'SHIP')
    AND l.l_commitdate < l.l_receiptdate
    AND l.l_shipdate < l.l_commitdate
    AND l.l_receiptdate >= DATE '1994-01-01'
    AND l.l_receiptdate < DATE '1995-01-01'
GROUP BY l.l_shipmode
ORDER BY l.l_shipmode
""",
    ),
    BenchmarkQuery(
        14,
        "Promotion effect",
        "The share of one month's revenue from promoted parts: a join with a conditional sum.",
        """
-- TPC-H Q14: promotion effect
SELECT
    100.00 * SUM(CASE WHEN p.p_type LIKE 'PROMO%' THEN l.l_extendedprice * (1 - l.l_discount) ELSE 0 END)
        / SUM(l.l_extendedprice * (1 - l.l_discount)) AS promo_revenue
FROM {s}.lineitem AS l
JOIN {s}.part AS p ON l.l_partkey = p.p_partkey
WHERE l.l_shipdate >= DATE '1995-09-01'
    AND l.l_shipdate < DATE '1995-10-01'
""",
    ),
    BenchmarkQuery(
        19,
        "Discounted revenue",
        "Revenue from three brand, container and size combinations: a join filtered by a wide OR.",
        """
-- TPC-H Q19: discounted revenue
SELECT SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue
FROM {s}.lineitem AS l
JOIN {s}.part AS p ON p.p_partkey = l.l_partkey
WHERE l.l_shipmode IN ('AIR', 'REG AIR')
    AND l.l_shipinstruct = 'DELIVER IN PERSON'
    AND (
        (
            p.p_brand = 'Brand#12'
            AND p.p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
            AND l.l_quantity BETWEEN 1 AND 11
            AND p.p_size BETWEEN 1 AND 5
        )
        OR (
            p.p_brand = 'Brand#23'
            AND p.p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
            AND l.l_quantity BETWEEN 10 AND 20
            AND p.p_size BETWEEN 1 AND 10
        )
        OR (
            p.p_brand = 'Brand#34'
            AND p.p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
            AND l.l_quantity BETWEEN 20 AND 30
            AND p.p_size BETWEEN 1 AND 15
        )
    )
""",
    ),
]
