"""What a data question is shown of each source's sample rows: text row by row, numbers and dates as one line each.
Read from the function that writes the section, with no model and no worker."""

import datetime as dt

import polars as pl

from flowfile_core.assistant import ask
from shared.dtype_utils import dtype_text


def _source(frame: pl.DataFrame, var: str = "orders") -> ask._Source:
    source = ask._Source(var=var, line=f'{var} = ff.read_csv("/data/{var}.csv")', shown={})
    source.columns = [(name, dtype_text(kind)) for name, kind in frame.schema.items()]
    source.sample = frame
    return source


def _frame(rows: int = 20) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "order_id": list(range(1, rows + 1)),
            "customer_id": [i % 7 for i in range(rows)],
            "region": ["North", "south"] * (rows // 2),
            "discount": [0.05, None] * (rows // 2),
            "day": [dt.date(2024, 1, 1) + dt.timedelta(days=i * 40) for i in range(rows)],
            "paid": [True, False] * (rows // 2),
            "unused": pl.Series([None] * rows, dtype=pl.Float64),
        }
    )


def test_a_column_of_numbers_or_dates_goes_as_its_lowest_and_highest_value_and_text_goes_row_by_row():
    text = ask._sample_text(_source(_frame()))
    lines = text.splitlines()

    assert lines[:2] == ["### orders", "In these 20 rows:"]
    assert lines[2:7] == [
        "- order_id (Int64): lowest 1, highest 20; 20 different values",
        # a key that repeats in the rows still shows that it does
        "- customer_id (Int64): lowest 0, highest 6; 7 different values",
        # how a rate is written, 0.05 and not 5, and that half its rows are empty
        "- discount (Float64): lowest 0.05, highest 0.05; 1 different value, 10 empty",
        "- day (Date): lowest 2024-01-01, highest 2026-01-30; 20 different values",
        "- unused (Float64): empty in every row",
    ]
    # text is read for case and spelling, so every row of it goes; a yes-or-no column goes with it
    assert lines[7] == "region | paid" and lines[8:10] == ["North | True", "south | False"]
    assert len(lines) == 8 + 20
    # no cell of a number or date column goes row by row
    assert "2024-02-10" not in text and " | 0.05" not in text


def test_a_source_with_no_number_or_date_column_is_shown_as_before_and_one_with_no_other_column_has_no_rows():
    text_only = _frame(4).select("region", "paid")
    numbers_only = _frame(4).select("order_id", "day")

    assert ask._sample_text(_source(text_only, "t")) == (
        "### t\nregion | paid\nNorth | True\nsouth | False\nNorth | True\nsouth | False"
    )
    assert ask._sample_text(_source(numbers_only, "n")) == (
        "### n\nIn these 4 rows:\n"
        "- order_id (Int64): lowest 1, highest 4; 4 different values\n"
        "- day (Date): lowest 2024-01-01, highest 2024-04-30; 4 different values"
    )


def test_a_value_in_a_range_line_is_masked_as_a_cell_is():
    cards = pl.DataFrame({"card": [4111111111111111, 4111111111111111], "note": ["a", "b"]})

    text = ask._sample_text(_source(cards))

    assert "4111111111111111" not in text and "- card (Int64): lowest " in text and "1 different value" in text


def test_the_section_goes_only_when_values_may_go_and_the_prompt_says_how_to_read_it():
    source = _source(_frame())
    block = ask._data_block([source])

    with_values = ask._user_message("How many orders?", block, [source], ask._About(), True)
    without = ask._user_message("How many orders?", block, [source], ask._About(), False)

    assert "## Sample rows\n### orders\nIn these 20 rows:" in with_values
    assert "## Sample rows" not in without and "lowest" not in without
    # the columns and their types are in ## Data either way
    assert "order_id (Int64)" in without and "discount (Float64)" in without
    prompt = ask.system_prompt()
    assert "A column of numbers or dates is not shown row by row: one line gives its lowest and highest value" in prompt
    assert "how many different values they hold and how many are empty" in prompt
    # the whole sample is still what an offered option is checked against
    assert "North" in ask._sample_values([source]) and "south" in ask._sample_values([source])
