"""Build Flowfile's synthetic .yxdb fixtures with flowfile-yxdb's own test builders.

Usage: python make_fixtures.py <dir holding e1_builder.py and e2_builder.py> <output dir>
"""

import datetime as dt
import sys
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, sys.argv[1])
out = Path(sys.argv[2])

import e1_builder as e1  # noqa: E402
import e2_builder as e2  # noqa: E402

FIELDS = [
    ("id", "Int32"),
    ("name", "V_WString", 64),
    ("city", "String", 12),
    ("visits", "Byte"),
    ("level", "Int16"),
    ("total", "Int64"),
    ("ratio", "Float"),
    ("score", "Double"),
    ("active", "Bool"),
    ("joined", "Date"),
    ("seen", "DateTime"),
    ("amount", "FixedDecimal", 12, 2),
    ("payload", "Blob"),
]
ROWS = [
    [1, "Amélie", "Utrecht", 3, -12, 9_000_000_000, 0.5, 12.25, True, dt.date(2024, 1, 15),
     dt.datetime(2024, 1, 15, 8, 30), Decimal("19.99"), b"\x00\x01\x02\xff"],
    [2, "Bram", "Den Haag", 0, 300, -42, 1.5, -3.5, False, dt.date(2023, 12, 31),
     dt.datetime(2023, 12, 31, 23, 59, 59), Decimal("-5.00"), b"abc"],
    [3, None, None, None, None, None, None, None, None, None, None, None, None],
    [4, "Chiara Østergaard-Vandenberg", "Groningen", 255, 32767, 0, 0.0, 0.0, True, dt.date(1999, 7, 4),
     dt.datetime(1999, 7, 4), Decimal("1234567.80"), bytes(range(40))],
]

e1.write_e1(out / "synthetic_classic.yxdb", FIELDS, ROWS)


def e2_record(row: list) -> bytes:
    id_, name, city, visits, level, total, ratio, score, active, joined, seen, amount, payload = row
    return b"".join([
        e2.enc_int(id_, "Int32"),
        e2.enc_str(name),
        e2.enc_str(city),
        e2.enc_int(visits, "Byte"),
        e2.enc_int(level, "Int16"),
        e2.enc_int(total, "Int64"),
        e2.enc_float(ratio),
        e2.enc_double(score),
        e2.enc_bool(active),
        e2.enc_date(joined),
        e2.enc_datetime(seen),
        e2.enc_fixed_decimal(amount, 2),
        e2.enc_binary_inline(payload, 0x02),
    ])


e2.write_e2(out / "synthetic_amp.yxdb", FIELDS, [[e2_record(r) for r in ROWS]])

# A Time column and a spatial one, the two types the thirteen above leave out.
EXTRA_FIELDS = [("id", "Int32"), ("opens", "Time"), ("outline", "SpatialObj")]
EXTRA_ROWS = [[1, dt.time(8, 30, 0), b"\x01\x00\x00\x00synthetic-shape"], [2, None, None]]
e1.write_e1(out / "synthetic_classic_extras.yxdb", EXTRA_FIELDS, EXTRA_ROWS)
