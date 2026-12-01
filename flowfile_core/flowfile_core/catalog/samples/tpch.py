"""The TPC-H schema at any scale factor, generated as lazy Polars plans.

Eight tables with the cardinalities, keys, value domains and dependencies of the TPC-H specification (sparse order
keys, two thirds of customers with orders, four suppliers per part that every line item's supplier is one of, order
status and total price derived from the order's lines, return flags and line status from the 1995-06-17 cut-off).
Text columns come from a grammar like dbgen's but not dbgen's own, and prices are ``Float64``, so the data is
TPC-H-shaped rather than dbgen output: results on it are not comparable with published TPC-H results.

A table is planned in chunks of its driving key (``SampleTable.chunks``); each chunk is a plan that holds no rows,
so the compute backend generates and writes it and core never holds the data.
"""

import datetime
import math
from collections.abc import Callable
from dataclasses import dataclass

import polars as pl

from flowfile_core.catalog.samples._random import (
    money,
    pick,
    pooled_text,
    text_pool,
    uniform,
    zero_padded,
)

START_DATE = datetime.date(1992, 1, 1)
CURRENT_DATE = datetime.date(1995, 6, 17)
END_DATE = datetime.date(1998, 12, 31)
_ORDER_DATE_DAYS = (END_DATE - datetime.timedelta(days=151) - START_DATE).days

REGIONS = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"]
NATIONS = [
    ("ALGERIA", 0),
    ("ARGENTINA", 1),
    ("BRAZIL", 1),
    ("CANADA", 1),
    ("EGYPT", 4),
    ("ETHIOPIA", 0),
    ("FRANCE", 3),
    ("GERMANY", 3),
    ("INDIA", 2),
    ("INDONESIA", 2),
    ("IRAN", 4),
    ("IRAQ", 4),
    ("JAPAN", 2),
    ("JORDAN", 4),
    ("KENYA", 0),
    ("MOROCCO", 0),
    ("MOZAMBIQUE", 0),
    ("PERU", 1),
    ("CHINA", 2),
    ("ROMANIA", 3),
    ("SAUDI ARABIA", 4),
    ("VIETNAM", 2),
    ("RUSSIA", 3),
    ("UNITED KINGDOM", 3),
    ("UNITED STATES", 1),
]
COLORS = (
    "almond antique aquamarine azure beige bisque black blanched blue blush brown burlywood burnished chartreuse "
    "chiffon chocolate coral cornflower cornsilk cream cyan dark deep dim dodger drab firebrick floral forest "
    "frosted gainsboro ghost goldenrod green grey honeydew hot indian ivory khaki lace lavender lawn lemon light "
    "lime linen magenta maroon medium metallic midnight mint misty moccasin navajo navy olive orange orchid pale "
    "papaya peach peru pink plum powder puff purple red rose rosy royal saddle salmon sandy seashell sienna sky "
    "slate smoke snow spring steel tan thistle tomato turquoise violet wheat white yellow"
).split()
TYPE_SIZES = ["STANDARD", "SMALL", "MEDIUM", "LARGE", "ECONOMY", "PROMO"]
TYPE_FINISHES = ["ANODIZED", "BURNISHED", "PLATED", "POLISHED", "BRUSHED"]
TYPE_METALS = ["TIN", "NICKEL", "BRASS", "STEEL", "COPPER"]
CONTAINER_SIZES = ["SM", "LG", "MED", "JUMBO", "WRAP"]
CONTAINER_KINDS = ["CASE", "BOX", "BAG", "JAR", "PKG", "PACK", "CAN", "DRUM"]
SEGMENTS = ["AUTOMOBILE", "BUILDING", "FURNITURE", "MACHINERY", "HOUSEHOLD"]
PRIORITIES = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"]
INSTRUCTIONS = ["DELIVER IN PERSON", "COLLECT COD", "NONE", "TAKE BACK RETURN"]
SHIP_MODES = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"]

_NOUNS = (
    "foxes ideas theodolites pinto-beans instructions dependencies excuses platelets asymptotes courts dolphins "
    "multipliers sauternes warthogs frets dinos attainments somas patterns forges braids frays warhorses dugouts "
    "notornis epitaphs pearls tithes waters orbits gifts sheaves depths sentiments decoys realms pains grouches "
    "escapades accounts packages requests deposits"
).split()
_VERBS = (
    "sleep wake are cajole haggle nag use boost affix detect integrate maintain nod was lose sublate solve thrash "
    "promise engage hinder print x-ray breach eat grow impress mold poach serve run dazzle snooze doze unwind "
    "kindle play hang believe doubt"
).split()
_ADJECTIVES = (
    "furious sly careful blithe quick fluffy slow quiet ruthless thin close dogged daring brave stealthy permanent "
    "enticing idle busy regular final ironic even bold silent express special pending unusual"
).split()
_ADVERBS = (
    "sometimes always never furiously slyly carefully blithely quickly fluffily slowly quietly ruthlessly thinly "
    "closely doggedly daringly bravely stealthily permanently enticingly idly busily regularly finally ironically "
    "evenly boldly silently"
).split()
_PREPOSITIONS = (
    "about above across after against along among around at atop before behind beneath beside besides between "
    "beyond by despite during except for from inside into near of on outside over past since through throughout "
    "to toward under until up upon without with within"
).split()
_TERMINATORS = [".", ";", ":", "?", "!", " --"]
_SENTENCE_SHAPES = [
    ["adj", "noun", "verb", "adv", "prep", "the", "adj", "noun"],
    ["noun", "verb", "adv"],
    ["adv", "adj", "noun", "verb", "prep", "the", "noun"],
    ["adj", "adj", "noun", "verb", "adv", "prep", "the", "adj", "noun"],
    ["noun", "prep", "the", "adj", "noun", "verb"],
]
_WORDS = {"noun": _NOUNS, "verb": _VERBS, "adj": _ADJECTIVES, "adv": _ADVERBS, "prep": _PREPOSITIONS}
_ALPHANUMERIC = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 ,."


def _sentence(rng) -> str:
    shape = rng.choice(_SENTENCE_SHAPES)
    words = [word if word == "the" else rng.choice(_WORDS[word]).replace("-", " ") for word in shape]
    return " ".join(words) + rng.choice(_TERMINATORS)


_TEXT = text_pool(1992, 512, _sentence)
_ADDRESS = text_pool(1995, 512, lambda rng: "".join(rng.choice(_ALPHANUMERIC) for _ in range(14)))


def counts(scale: float) -> dict[str, int]:
    """The row counts of the tables whose size the scale sets exactly (``lineitem`` averages four per order)."""
    return {
        "region": 5,
        "nation": 25,
        "supplier": max(1, int(10_000 * scale)),
        "part": max(1, int(200_000 * scale)),
        "partsupp": 4 * max(1, int(200_000 * scale)),
        "customer": max(1, int(150_000 * scale)),
        "orders": max(1, int(1_500_000 * scale)),
        "lineitem": 4 * max(1, int(1_500_000 * scale)),
    }


def _index(low: int, high: int) -> pl.LazyFrame:
    return pl.LazyFrame().select(pl.int_range(low, high, dtype=pl.Int64).alias("_i"))


def _phone(key: pl.Expr, stream: int, nation: pl.Expr) -> pl.Expr:
    return pl.format(
        "{}-{}-{}-{}",
        nation + 10,
        uniform(key, stream, 100, 999),
        uniform(key, stream + 1, 100, 999),
        uniform(key, stream + 2, 1000, 9999),
    )


def _address(key: pl.Expr, stream: int) -> pl.Expr:
    return pooled_text(key, stream, _ADDRESS, 3, 10, 40, separator="")


def _retail_price(partkey: pl.Expr) -> pl.Expr:
    return ((90_000 + (partkey // 10) % 20_001 + 100 * (partkey % 1_000)) / 100).round(2)


def _supplier_of(partkey: pl.Expr, which: pl.Expr, suppliers: int) -> pl.Expr:
    return (partkey + which * (suppliers // 4 + (partkey - 1) // suppliers)) % suppliers + 1


def _order_key(index: pl.Expr) -> pl.Expr:
    return (index // 8) * 32 + index % 8 + 1


def _order_date(orderkey: pl.Expr) -> pl.Expr:
    return pl.lit(START_DATE) + pl.duration(days=uniform(orderkey, 40, 0, _ORDER_DATE_DAYS))


def _line_count(orderkey: pl.Expr) -> pl.Expr:
    return uniform(orderkey, 41, 1, 7)


class _Line:
    """One line item's values from its key ``orderkey * 8 + linenumber``; also usable inside ``list.eval``."""

    def __init__(self, key: pl.Expr, parts: int, suppliers: int):
        self.partkey = uniform(key, 50, 1, parts)
        self.suppkey = _supplier_of(self.partkey, uniform(key, 51, 0, 3), suppliers)
        self.quantity = uniform(key, 52, 1, 50)
        self.discount = uniform(key, 53, 0, 10) / 100
        self.tax = uniform(key, 54, 0, 8) / 100
        self.ship_days = uniform(key, 55, 1, 121)
        self.commit_days = uniform(key, 56, 30, 90)
        self.receipt_days = uniform(key, 57, 1, 30)
        self.extended_price = (self.quantity * _retail_price(self.partkey)).round(2)
        self.charge = self.extended_price * (1 + self.tax) * (1 - self.discount)


def _region(scale: float, low: int, high: int) -> pl.LazyFrame:
    key = pl.col("_i")
    return _index(low, high).select(
        pl.col("_i").alias("r_regionkey"),
        pl.lit(pl.Series(REGIONS)).gather(pl.col("_i")).alias("r_name"),
        pooled_text(key, 1, _TEXT, 3, 31, 115).alias("r_comment"),
    )


def _nation(scale: float, low: int, high: int) -> pl.LazyFrame:
    key = pl.col("_i")
    return _index(low, high).select(
        pl.col("_i").alias("n_nationkey"),
        pl.lit(pl.Series([name for name, _ in NATIONS])).gather(key).alias("n_name"),
        pl.lit(pl.Series([region for _, region in NATIONS], dtype=pl.Int64)).gather(key).alias("n_regionkey"),
        pooled_text(key + 100, 2, _TEXT, 3, 31, 114).alias("n_comment"),
    )


def _supplier(scale: float, low: int, high: int) -> pl.LazyFrame:
    key = pl.col("s_suppkey")
    return (
        _index(low, high)
        .select((pl.col("_i") + 1).alias("s_suppkey"))
        .with_columns(uniform(key, 10, 0, 24).alias("s_nationkey"))
        .select(
            "s_suppkey",
            zero_padded("Supplier#", key).alias("s_name"),
            _address(key, 11).alias("s_address"),
            "s_nationkey",
            _phone(key, 12, pl.col("s_nationkey")).alias("s_phone"),
            money(key, 15, -99_999, 999_999).alias("s_acctbal"),
            pooled_text(key, 16, _TEXT, 3, 25, 100).alias("s_comment"),
        )
    )


def _part(scale: float, low: int, high: int) -> pl.LazyFrame:
    key = pl.col("p_partkey")
    color_step = uniform(key, 20, 1, 18)
    color_base = uniform(key, 21, 0, len(COLORS) - 1)
    colors = pl.lit(pl.Series(COLORS))
    name = pl.concat_str(
        [colors.gather((color_base + i * color_step) % len(COLORS)) for i in range(5)],
        separator=" ",
    )
    manufacturer = uniform(key, 22, 1, 5)
    return (
        _index(low, high)
        .select((pl.col("_i") + 1).alias("p_partkey"))
        .select(
            "p_partkey",
            name.alias("p_name"),
            pl.format("Manufacturer#{}", manufacturer).alias("p_mfgr"),
            pl.format("Brand#{}{}", manufacturer, uniform(key, 23, 1, 5)).alias("p_brand"),
            pl.concat_str(
                [pick(key, 24, TYPE_SIZES), pick(key, 25, TYPE_FINISHES), pick(key, 26, TYPE_METALS)],
                separator=" ",
            ).alias("p_type"),
            uniform(key, 27, 1, 50).alias("p_size"),
            pl.concat_str([pick(key, 28, CONTAINER_SIZES), pick(key, 29, CONTAINER_KINDS)], separator=" ").alias(
                "p_container"
            ),
            _retail_price(key).alias("p_retailprice"),
            pooled_text(key, 30, _TEXT, 1, 5, 22).alias("p_comment"),
        )
    )


def _partsupp(scale: float, low: int, high: int) -> pl.LazyFrame:
    suppliers = counts(scale)["supplier"]
    key = pl.col("_k")
    return (
        _index(low, high)
        .select((pl.col("_i") + 1).alias("ps_partkey"), pl.int_ranges(0, 4, dtype=pl.Int64).alias("_which"))
        .explode("_which")
        .with_columns((pl.col("ps_partkey") * 4 + pl.col("_which")).alias("_k"))
        .select(
            "ps_partkey",
            _supplier_of(pl.col("ps_partkey"), pl.col("_which"), suppliers).alias("ps_suppkey"),
            uniform(key, 60, 1, 9_999).alias("ps_availqty"),
            money(key, 61, 100, 100_000).alias("ps_supplycost"),
            pooled_text(key, 62, _TEXT, 5, 49, 198).alias("ps_comment"),
        )
    )


def _customer(scale: float, low: int, high: int) -> pl.LazyFrame:
    key = pl.col("c_custkey")
    return (
        _index(low, high)
        .select((pl.col("_i") + 1).alias("c_custkey"))
        .with_columns(uniform(key, 70, 0, 24).alias("c_nationkey"))
        .select(
            "c_custkey",
            zero_padded("Customer#", key).alias("c_name"),
            _address(key, 71).alias("c_address"),
            "c_nationkey",
            _phone(key, 72, pl.col("c_nationkey")).alias("c_phone"),
            money(key, 75, -99_999, 999_999).alias("c_acctbal"),
            pick(key, 76, SEGMENTS).alias("c_mktsegment"),
            pooled_text(key, 77, _TEXT, 3, 29, 116).alias("c_comment"),
        )
    )


def _customer_with_orders(orderkey: pl.Expr, customers: int) -> pl.Expr:
    """A customer key not divisible by three, as dbgen leaves a third of customers without orders."""
    eligible = max(1, customers - customers // 3)
    pick_index = uniform(orderkey, 42, 0, eligible - 1)
    return pl.min_horizontal((pick_index // 2) * 3 + pick_index % 2 + 1, pl.lit(customers))


def _orders(scale: float, low: int, high: int) -> pl.LazyFrame:
    sizes = counts(scale)
    key = pl.col("o_orderkey")
    lines = pl.int_ranges(key * 8 + 1, key * 8 + _line_count(key) + 1, dtype=pl.Int64)
    line = _Line(pl.element(), sizes["part"], sizes["supplier"])
    cutoff_days = (CURRENT_DATE - START_DATE).days
    order_day = (pl.col("o_orderdate") - pl.lit(START_DATE)).dt.total_days()
    first_ship = order_day + pl.col("_ship").list.min()
    last_ship = order_day + pl.col("_ship").list.max()
    return (
        _index(low, high)
        .select(_order_key(pl.col("_i")).alias("o_orderkey"))
        .with_columns(
            _order_date(key).alias("o_orderdate"),
            lines.list.eval(line.ship_days).alias("_ship"),
            lines.list.eval(line.charge).list.sum().round(2).alias("o_totalprice"),
        )
        .select(
            "o_orderkey",
            _customer_with_orders(key, sizes["customer"]).alias("o_custkey"),
            pl.when(last_ship <= cutoff_days)
            .then(pl.lit("F"))
            .when(first_ship > cutoff_days)
            .then(pl.lit("O"))
            .otherwise(pl.lit("P"))
            .alias("o_orderstatus"),
            "o_totalprice",
            "o_orderdate",
            pick(key, 43, PRIORITIES).alias("o_orderpriority"),
            zero_padded("Clerk#", uniform(key, 44, 1, max(1, int(1_000 * scale)))).alias("o_clerk"),
            pl.lit(0, dtype=pl.Int64).alias("o_shippriority"),
            pooled_text(key, 45, _TEXT, 3, 19, 78).alias("o_comment"),
        )
    )


def _lineitem(scale: float, low: int, high: int) -> pl.LazyFrame:
    sizes = counts(scale)
    key = pl.col("_k")
    line = _Line(key, sizes["part"], sizes["supplier"])
    order_date = pl.col("_orderdate")
    ship_date = order_date + pl.duration(days=line.ship_days)
    receipt_date = ship_date + pl.duration(days=line.receipt_days)
    return (
        _index(low, high)
        .select(_order_key(pl.col("_i")).alias("l_orderkey"))
        .with_columns(
            _order_date(pl.col("l_orderkey")).alias("_orderdate"),
            pl.int_ranges(1, _line_count(pl.col("l_orderkey")) + 1, dtype=pl.Int64).alias("l_linenumber"),
        )
        .explode("l_linenumber")
        .with_columns((pl.col("l_orderkey") * 8 + pl.col("l_linenumber")).alias("_k"))
        .select(
            "l_orderkey",
            line.partkey.alias("l_partkey"),
            line.suppkey.alias("l_suppkey"),
            "l_linenumber",
            line.quantity.cast(pl.Float64).alias("l_quantity"),
            line.extended_price.alias("l_extendedprice"),
            line.discount.alias("l_discount"),
            line.tax.alias("l_tax"),
            pl.when(receipt_date <= pl.lit(CURRENT_DATE))
            .then(pick(key, 58, ["R", "A"]))
            .otherwise(pl.lit("N"))
            .alias("l_returnflag"),
            pl.when(ship_date > pl.lit(CURRENT_DATE)).then(pl.lit("O")).otherwise(pl.lit("F")).alias("l_linestatus"),
            ship_date.alias("l_shipdate"),
            (order_date + pl.duration(days=line.commit_days)).alias("l_commitdate"),
            receipt_date.alias("l_receiptdate"),
            pick(key, 59, INSTRUCTIONS).alias("l_shipinstruct"),
            pick(key, 63, SHIP_MODES).alias("l_shipmode"),
            pooled_text(key, 64, _TEXT, 2, 10, 43).alias("l_comment"),
        )
    )


@dataclass(frozen=True)
class SampleTable:
    """One table of a sample dataset.

    Attributes:
        name: The table's name in the catalog.
        description: One line for the catalog's description field.
        driver: The table in ``counts`` whose key drives the chunks (``lineitem`` is driven by ``orders``).
        rows_per_driver: How many rows one driving key yields, for chunk sizing and estimates.
        build: ``build(scale, low, high)`` plans the rows of driving keys ``[low, high)``.
        bytes_per_row: A rough stored size, for the disk estimate before a load.
    """

    name: str
    description: str
    driver: str
    rows_per_driver: float
    build: Callable[[float, int, int], pl.LazyFrame]
    bytes_per_row: float

    def chunks(self, scale: float, rows_per_chunk: int = 500_000) -> list[tuple[int, int]]:
        """The ``[low, high)`` ranges of driving keys, each yielding about ``rows_per_chunk`` rows."""
        total = counts(scale)[self.driver]
        step = max(1, int(rows_per_chunk / self.rows_per_driver))
        return [(low, min(low + step, total)) for low in range(0, total, step)]

    def estimated_rows(self, scale: float) -> int:
        return int(counts(scale)[self.driver] * self.rows_per_driver)


TABLES: list[SampleTable] = [
    SampleTable("region", "The five regions of the world.", "region", 1, _region, 150),
    SampleTable("nation", "The 25 nations, each in one region.", "nation", 1, _nation, 150),
    SampleTable("supplier", "Suppliers, 10,000 per scale factor.", "supplier", 1, _supplier, 52),
    SampleTable("customer", "Customers, 150,000 per scale factor; a third never order.", "customer", 1, _customer, 52),
    SampleTable("part", "Parts, 200,000 per scale factor.", "part", 1, _part, 14),
    SampleTable("partsupp", "Four suppliers for every part, with stock and cost.", "part", 4, _partsupp, 45),
    SampleTable("orders", "Orders, 1.5 million per scale factor, 1992 to 1998.", "orders", 1, _orders, 32),
    SampleTable(
        "lineitem", "One to seven lines per order, about 6 million per scale factor.", "orders", 4, _lineitem, 33
    ),
]


def estimated_bytes(scale: float) -> int:
    """A rough on-disk size of the whole dataset at ``scale``."""
    return int(sum(table.estimated_rows(scale) * table.bytes_per_row for table in TABLES))


def scale_label(scale: float) -> str:
    """``1`` for 1.0, ``0.01`` for 0.01."""
    return f"{scale:g}"


def schema_name(scale: float) -> str:
    """The catalog schema a scale is loaded into: ``tpch_sf1``, ``tpch_sf0_01``."""
    return "tpch_sf" + scale_label(scale).replace(".", "_")


def is_valid_scale(scale: float) -> bool:
    return math.isfinite(scale) and 0.001 <= scale <= 1_000
