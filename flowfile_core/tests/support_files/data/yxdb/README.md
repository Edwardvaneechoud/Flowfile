# Synthetic `.yxdb` files

Two files holding the same four rows across thirteen Alteryx field types (row 3 is null in every
column but `id`), one in each layout Alteryx writes:

| File | Layout |
|---|---|
| `synthetic_classic.yxdb` | classic engine (E1, header `Alteryx Database File`) |
| `synthetic_amp.yxdb` | AMP engine (E2, header `Alteryx e2 Database file`) |

A third, `synthetic_classic_extras.yxdb` (classic engine, two rows), holds the two types those leave
out: a `Time` column and a `SpatialObj` one whose bytes are a made-up string, not a real shape.

None was written by Alteryx. `make_fixtures.py` builds all three with the test builders of
[flowfile-yxdb](https://github.com/Edwardvaneechoud/flowfile-yxdb) (`tests/e1_builder.py` and
`tests/e2_builder.py`, at commit `2c7940de`), which are not part of the installed package:

```bash
python make_fixtures.py <flowfile-yxdb checkout>/tests .
```

These are the only `.yxdb` files the repository holds. `.gitignore` ignores every other one, and
`flowfile_core/tests/flowfile/converters/test_fixture_provenance.py` pins each by SHA-256, so a
rebuild that changes a byte has to update the digests there.
