"""How a table's Delta schema is written into the parquet response format."""

import json

from flowfile_core.delta_sharing.log_reader import parquet_schema_string


def test_timestamp_ntz_becomes_timestamp_at_any_depth_and_nothing_else_changes():
    schema = {
        "type": "struct",
        "fields": [
            {"name": "at", "type": "timestamp_ntz", "nullable": True, "metadata": {}},
            {"name": "n", "type": "long", "nullable": False, "metadata": {"comment": "x"}},
            {"name": "xs", "type": {"type": "array", "elementType": "timestamp_ntz", "containsNull": True}},
            {
                "name": "m",
                "type": {"type": "map", "keyType": "string", "valueType": "timestamp_ntz", "valueContainsNull": True},
            },
        ],
    }
    out = json.loads(parquet_schema_string(json.dumps(schema)))
    fields = {f["name"]: f for f in out["fields"]}
    assert fields["at"]["type"] == "timestamp"
    assert fields["n"] == schema["fields"][1]
    assert fields["xs"]["type"]["elementType"] == "timestamp"
    assert fields["m"]["type"]["valueType"] == "timestamp"
    assert fields["m"]["type"]["keyType"] == "string"
    assert "timestamp_ntz" not in json.dumps(out)
