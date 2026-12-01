"""Deterministic pseudo-random values as Polars expressions.

Every value a sample table holds is a pure function of a row key and a stream number, computed with the splitmix64
finaliser in wrapping ``UInt64`` arithmetic. A plan built from these expressions holds no data and no Python
function, so it serialises small and runs on any compute backend, and the same scale gives the same rows on every
machine and every Polars version (``Expr.hash`` promises neither).
"""

import random

import polars as pl

_U64 = pl.UInt64
_GOLDEN = 0x9E3779B97F4A7C15
_MIX_1 = 0xBF58476D1CE4E5B9
_MIX_2 = 0x94D049BB133111EB


def _u(value: int) -> pl.Expr:
    return pl.lit(value, dtype=_U64)


def _shift_right(expr: pl.Expr, bits: int) -> pl.Expr:
    return expr // _u(1 << bits)


def mix(key: pl.Expr, stream: int) -> pl.Expr:
    """A well-spread 64-bit value for ``key`` in ``stream``."""
    z = key.cast(_U64) * _u(_GOLDEN) + _u((stream * _MIX_2 + _GOLDEN) % (1 << 64))
    z = z.xor(_shift_right(z, 30)) * _u(_MIX_1)
    z = z.xor(_shift_right(z, 27)) * _u(_MIX_2)
    return z.xor(_shift_right(z, 31))


def uniform(key: pl.Expr, stream: int, low: int, high: int) -> pl.Expr:
    """An integer in ``[low, high]``, as ``Int64``."""
    span = high - low + 1
    return (mix(key, stream) % _u(span)).cast(pl.Int64) + low


def money(key: pl.Expr, stream: int, low_cents: int, high_cents: int) -> pl.Expr:
    """An amount in ``[low_cents, high_cents] / 100``, as ``Float64`` with two decimals."""
    return (uniform(key, stream, low_cents, high_cents) / 100).round(2)


def pick(key: pl.Expr, stream: int, values: list[str]) -> pl.Expr:
    """One of ``values``, chosen uniformly."""
    return pl.lit(pl.Series(values, dtype=pl.String)).gather(uniform(key, stream, 0, len(values) - 1))


def text_pool(seed: int, size: int, build) -> list[str]:
    """``size`` strings from ``build(rng)``, the same for one ``seed`` on every machine."""
    rng = random.Random(seed)
    return [build(rng) for _ in range(size)]


def pooled_text(
    key: pl.Expr,
    stream: int,
    pool: list[str],
    pieces: int,
    min_len: int,
    max_len: int,
    separator: str = " ",
) -> pl.Expr:
    """Text of ``min_len`` to ``max_len`` characters: ``pieces`` pool entries joined, cut at a random length.

    The pool entries must together be at least ``max_len`` long for the longest texts to reach it.
    """
    base = 1_000_000 + stream * 32
    parts = [pick(key, base + i, pool) for i in range(pieces)]
    length = uniform(key, base + 31, min_len, max_len)
    return pl.concat_str(parts, separator=separator).str.slice(0, length).str.strip_chars_end()


def zero_padded(prefix: str, number: pl.Expr, width: int = 9) -> pl.Expr:
    """``prefix`` followed by ``number`` padded with zeros, as in ``Customer#000000042``."""
    return pl.lit(prefix) + number.cast(pl.String).str.zfill(width)
