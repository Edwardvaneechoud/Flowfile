"""The renderer over a few hundred generated results: every number in a sentence is a cell, a count or a difference
of the result, at the place its fact says."""

import math
import random
import re
from collections import Counter
from datetime import date, datetime, timedelta

import polars as pl

from flowfile_core.assistant import contract
from flowfile_core.assistant.render import format_cell, render

NODE = 7
NUMBER = re.compile(r"\d(?:[\d,]*\d)?(?:\.\d+)?")
NAMES = ["amount", "q1", "2024 sales", "region_3", "label", "n", "day", "name 7", "total", "x9y"]
WORDS = ["West", "East", "12", "1,234", "3.5", "a-7", "", "multi\nline", "x" * 120, "Zürich", "0"]


def _column(rng: random.Random, kind: str, n: int) -> pl.Series:
    def maybe_null(value):
        return None if rng.random() < 0.1 else value

    if kind == "int":
        return pl.Series([maybe_null(rng.randint(-(10**6), 10**7)) for _ in range(n)], dtype=pl.Int64)
    if kind == "float":
        pool = [lambda: rng.uniform(-1e6, 1e6), lambda: float(rng.randint(0, 50)), lambda: rng.random()]
        special = [math.nan, math.inf, -math.inf]
        values = [rng.choice(special) if rng.random() < 0.03 else rng.choice(pool)() for _ in range(n)]
        return pl.Series([maybe_null(v) for v in values], dtype=pl.Float64)
    if kind == "text":
        return pl.Series([maybe_null(rng.choice(WORDS) + rng.choice(["", str(rng.randint(0, 999))])) for _ in range(n)])
    if kind == "date":
        return pl.Series([maybe_null(date(2020, 1, 1) + timedelta(days=rng.randint(0, 2000))) for _ in range(n)])
    if kind == "datetime":
        start = datetime(2021, 3, 1)
        return pl.Series([maybe_null(start + timedelta(minutes=rng.choice([0, 1440, 61]) * rng.randint(0, 900)))
                          for _ in range(n)])  # fmt: skip
    if kind == "bool":
        return pl.Series([maybe_null(rng.random() < 0.5) for _ in range(n)], dtype=pl.Boolean)
    if kind == "list":
        return pl.Series([[rng.randint(0, 9)] for _ in range(n)], dtype=pl.List(pl.Int64))
    if kind == "binary":
        return pl.Series([b"\x00\x01" for _ in range(n)], dtype=pl.Binary)
    return pl.Series([None] * n, dtype=pl.Null)


def _frame(rng: random.Random) -> pl.DataFrame:
    mode = rng.choice(["random", "random", "measure", "measure", "trend", "names", "single"])
    n = rng.choice([0, 1, 2, 3, 5, 6, 7, 12, 25, 40, 41, 60])
    if mode == "single":
        n = 1
    if mode == "random":
        kinds = [rng.choice(["int", "float", "text", "date", "datetime", "bool", "list", "binary", "null"])
                 for _ in range(rng.randint(0, 8))]  # fmt: skip
    elif mode == "measure":
        kinds = [rng.choice(["text", "bool", "date"]) for _ in range(rng.randint(1, 3))]
        kinds.insert(rng.randint(0, len(kinds)), rng.choice(["int", "float"]))
    elif mode == "trend":
        kinds = ["date", rng.choice(["int", "float"])]
    elif mode == "names":
        kinds = ["text"]
    else:
        kinds = [rng.choice(["int", "float", "text", "date", "list"]) for _ in range(rng.randint(1, 7))]
    names = rng.sample(NAMES, len(kinds))
    frame = pl.DataFrame([_column(rng, kind, n).alias(name) for kind, name in zip(kinds, names, strict=True)])
    if mode == "trend" and n:
        days = sorted(rng.sample(range(3000), n))
        frame = frame.with_columns(pl.Series(names[0], [date(2019, 1, 1) + timedelta(days=d) for d in days]))
    if mode == "measure" and n and rng.random() < 0.5:
        measure = next(c for c in frame.columns if frame.schema[c].is_numeric())
        frame = frame.fill_nan(0.0).fill_null(0).sort(measure, descending=rng.random() < 0.5)
    return frame


def _spans(sentence: str, facts: list[dict], columns: list[str]) -> list[tuple[int, int]]:
    spans = [(f["at"], f["at"] + len(f["text"])) for f in facts]
    for name in columns:
        start = sentence.find(name)
        while name and start != -1:
            spans.append((start, start + len(name)))
            start = sentence.find(name, start + 1)
    return spans


def _parsed(text: str) -> float:
    return float(text.replace(",", ""))


def test_every_number_in_a_sentence_is_a_cell_count_or_difference_of_the_result():
    rng = random.Random(20261208)
    shapes, reasons = Counter(), Counter()
    for _ in range(600):
        rows = _frame(rng)
        truncated = rng.random() < 0.2
        result = render(rows, truncated=truncated, node=NODE)
        if result.sentence is None:
            assert result.reason in contract.RENDER_REASONS and result.reason in contract.REASONS
            assert result.facts == []
            reasons[result.reason] += 1
            continue
        sentence = result.sentence
        assert result.shape in contract.SHAPES
        shapes[result.shape] += 1
        for fact in result.facts:
            assert fact["kind"] in contract.FACT_KINDS and fact["node"] == NODE
            assert sentence[fact["at"] : fact["at"] + len(fact["text"])] == fact["text"]
            if fact["kind"] == "cell":
                value = rows[fact["column"]][fact["row"]]
                assert fact["text"] == format_cell(value)
                if isinstance(value, int) and not isinstance(value, bool):
                    assert int(fact["text"].replace(",", "")) == value
                elif isinstance(value, float):
                    assert abs(_parsed(fact["text"]) - value) <= 0.005 + 1e-9 * abs(value)
            elif fact["kind"] == "count":
                assert fact["counts"] in contract.COUNTS
                expected = {"rows": rows.height, "columns": rows.width}.get(fact["counts"])
                if fact["counts"] == "groups" and fact["column"] is not None:
                    column = rows[fact["column"]]
                    expected = (column == column[fact["row"]]).sum()
                elif fact["counts"] == "groups":
                    expected = rows.select(fact["of"]).unique().height
                    assert result.shape != "grouping" or expected == rows.height, ("labels repeat", sentence)
                assert int(fact["text"].replace(",", "")) == expected
            else:
                column = rows[fact["column"]]
                change = column[fact["row"]] - column[fact["minus_row"]]
                assert abs(_parsed(fact["text"]) - change) <= 0.005 + 1e-9 * abs(change)
        spans = _spans(sentence, result.facts, rows.columns)
        for token in NUMBER.finditer(sentence):
            assert any(a <= token.start() and token.end() <= b for a, b in spans), (token.group(), sentence)
    print("shapes:", dict(sorted(shapes.items())), "refusals:", dict(sorted(reasons.items())))
    assert set(shapes) == contract.SHAPES
    assert set(reasons) == contract.RENDER_REASONS


def test_a_small_share_is_not_written_as_zero():
    share = render(pl.DataFrame({"refunded_share": [57 / 5000]}), truncated=False, node=NODE)
    assert share.sentence == "refunded_share is 0.0114."
    assert format_cell(0.0042) == "0.00420"
    assert format_cell(-0.0000004) == "-0.000000400"


def test_groups_that_share_the_highest_or_lowest_value_are_counted():
    labels = [f"cat_{i}" for i in range(12)]
    all_tied = render(pl.DataFrame({"category": labels, "n": [5] * 12}), truncated=False, node=NODE)
    assert all_tied.sentence == "n by category across 12 groups: every group has 5."
    values = [9, 1, 9, 2, 9, 3, 4, 5, 6, 7, 8, 1]
    some_tied = render(pl.DataFrame({"category": labels, "n": values}), truncated=False, node=NODE)
    assert some_tied.sentence == (
        "n by category across 12 groups: the highest is cat_0: 9 (3 groups share it), "
        "the lowest is cat_1: 1 (2 groups share it)."
    )


def test_a_metric_by_month_names_the_month():
    rows = pl.DataFrame(
        {"order_date_month": [date(2025, 1, 1), date(2025, 2, 1), date(2025, 3, 1)], "revenue": [100, 120, 150]}
    )
    monthly = render(rows, truncated=False, node=NODE, grain="month")
    assert monthly.sentence == (
        "revenue by order_date_month went from 100 in January 2025 to 150 in March 2025, a change of +50, over 3 rows."
    )


def test_a_share_below_one_noise_a_year_and_an_id_are_written_as_they_are():
    assert format_cell(4998 / 5000) == "0.9996"
    days = [date(2025, 1, 1), date(2025, 2, 1)]
    noise = render(pl.DataFrame({"day": days, "share": [0.3, 0.1 + 0.2]}), truncated=False, node=NODE)
    assert noise.sentence.endswith(", a change of 0, over 2 rows.")
    dated = render(pl.DataFrame({"year": [2025], "revenue": [1234.0]}), truncated=False, node=NODE)
    assert dated.sentence == "year is 2025 and revenue is 1,234.00."
    order = render(pl.DataFrame({"order_id": [4711]}), truncated=False, node=NODE)
    assert order.sentence == "order_id is 4711."
