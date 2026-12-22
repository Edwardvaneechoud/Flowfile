"""Tests for CatalogReference / SchemaReference and the schema= integration."""

from __future__ import annotations

import inspect
import pickle
from datetime import UTC, datetime

import polars as pl
import pytest

from flowfile_core.catalog import (
    AmbiguousFlowError,
    CatalogService,
    FlowNotFoundError,
    NamespaceNotFoundError,
    SQLAlchemyCatalogRepository,
)
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import (
    CatalogNamespace,
    CatalogTable,
    FlowFavorite,
    FlowFollow,
    FlowRegistration,
    FlowRun,
)
from flowfile_core.schemas.catalog_schema import CatalogTableOut
from flowfile_frame import (
    CatalogReference,
    FlowInput,
    FlowRef,
    NativeNodeError,
    RunFlow,
    SchemaReference,
    default_schema,
    from_dict,
    get_catalog,
    list_catalogs,
    register_flow,
)
from flowfile_frame.catalog_reference import _resolve_namespace_id


def _cleanup_catalog() -> None:
    with get_db_context() as db:
        db.query(CatalogTable).delete()
        db.query(FlowFollow).delete()
        db.query(FlowFavorite).delete()
        db.query(FlowRun).delete()
        db.query(FlowRegistration).delete()
        db.query(CatalogNamespace).delete()
        db.commit()


@pytest.fixture(autouse=True)
def _clean_catalog():
    _cleanup_catalog()
    yield
    _cleanup_catalog()


def _seed_catalog(name: str = "TestCat") -> int:
    """Seed a catalog directly via the service; return its id."""
    with get_db_context() as db:
        service = CatalogService(SQLAlchemyCatalogRepository(db))
        ns = service.create_namespace(name=name, owner_id=1, parent_id=None)
        return ns.id


def _seed_schema(catalog_id: int, name: str = "raw") -> int:
    with get_db_context() as db:
        service = CatalogService(SQLAlchemyCatalogRepository(db))
        ns = service.create_namespace(name=name, owner_id=1, parent_id=catalog_id)
        return ns.id


class TestCatalogReferenceConstruction:
    def test_existing_catalog_resolves_to_id(self):
        cat_id = _seed_catalog("Sales")
        ref = CatalogReference("Sales")
        assert ref.name == "Sales"
        assert ref.id == cat_id

    def test_missing_catalog_raises(self):
        with pytest.raises(NamespaceNotFoundError):
            CatalogReference("NonExistent")

    def test_auto_create_creates_when_missing(self):
        ref = CatalogReference("Brand New", auto_create=True)
        assert ref.name == "Brand New"
        assert ref.id > 0

    def test_auto_create_is_idempotent(self):
        first = CatalogReference("Idem", auto_create=True)
        second = CatalogReference("Idem", auto_create=True)
        assert first == second
        assert first.id == second.id

    def test_auto_create_with_description_only_on_create(self):
        first = CatalogReference("Desc", auto_create=True, description="initial")
        second = CatalogReference("Desc", auto_create=True, description="ignored on hit")
        assert first.id == second.id
        with get_db_context() as db:
            ns = db.query(CatalogNamespace).filter_by(id=first.id).first()
            assert ns is not None
            assert ns.description == "initial"

    def test_dot_in_name_rejected(self):
        with pytest.raises(ValueError, match="cannot contain"):
            CatalogReference("bad.name", auto_create=True)


class TestCatalogReferenceImmutability:
    def test_setattr_raises(self):
        _seed_catalog("Frozen")
        ref = CatalogReference("Frozen")
        with pytest.raises(AttributeError):
            ref.name = "Other"  # type: ignore[misc]
        with pytest.raises(AttributeError):
            ref.id = 999  # type: ignore[misc]

    def test_delattr_raises(self):
        _seed_catalog("Frozen2")
        ref = CatalogReference("Frozen2")
        with pytest.raises(AttributeError):
            del ref.name  # type: ignore[misc]

    def test_hashable_and_eq(self):
        cat_id = _seed_catalog("Hash")
        a = CatalogReference("Hash")
        b = CatalogReference("Hash")
        assert a == b
        assert hash(a) == hash(b)
        assert {a, b} == {a}
        assert a.id == cat_id

    def test_repr_includes_name_and_id(self):
        _seed_catalog("ReprMe")
        ref = CatalogReference("ReprMe")
        text = repr(ref)
        assert "ReprMe" in text
        assert f"id={ref.id}" in text

    def test_pickle_roundtrip(self):
        _seed_catalog("Pickle")
        ref = CatalogReference("Pickle")
        revived = pickle.loads(pickle.dumps(ref))
        assert revived == ref
        assert revived.name == "Pickle"
        assert revived.id == ref.id


class TestSchemaReferenceConstruction:
    def test_via_catalog_method(self):
        cat = CatalogReference("CatA", auto_create=True)
        schema = cat.schema("raw", auto_create=True)
        assert isinstance(schema, SchemaReference)
        assert schema.catalog == cat
        assert schema.name == "raw"
        assert schema.id > 0

    def test_via_direct_constructor(self):
        cat = CatalogReference("CatB", auto_create=True)
        schema = SchemaReference(cat, "raw", auto_create=True)
        assert schema.catalog == cat
        assert schema.name == "raw"

    def test_missing_schema_raises(self):
        cat = CatalogReference("CatC", auto_create=True)
        with pytest.raises(NamespaceNotFoundError):
            cat.schema("missing")

    def test_two_catalogs_can_have_same_schema_name(self):
        cat1 = CatalogReference("Cat1", auto_create=True)
        cat2 = CatalogReference("Cat2", auto_create=True)
        s1 = cat1.schema("raw", auto_create=True)
        s2 = cat2.schema("raw", auto_create=True)
        assert s1.id != s2.id
        assert s1 != s2

    def test_pickle_roundtrip(self):
        cat = CatalogReference("PickCat", auto_create=True)
        schema = cat.schema("ps", auto_create=True)
        revived = pickle.loads(pickle.dumps(schema))
        assert revived == schema
        assert revived.catalog == cat
        assert revived.name == "ps"


class TestListOperations:
    def test_list_catalogs(self):
        _seed_catalog("Alpha")
        _seed_catalog("Beta")
        catalogs = list_catalogs()
        names = {c.name for c in catalogs}
        assert {"Alpha", "Beta"} <= names
        assert all(isinstance(c, CatalogReference) for c in catalogs)

    def test_list_schemas(self):
        cat_id = _seed_catalog("Listy")
        _seed_schema(cat_id, "s1")
        _seed_schema(cat_id, "s2")
        cat = CatalogReference("Listy")
        schemas = cat.list_schemas()
        names = {s.name for s in schemas}
        assert names == {"s1", "s2"}
        assert all(isinstance(s, SchemaReference) for s in schemas)
        assert all(s.catalog == cat for s in schemas)

    def test_catalog_list_tables_is_flat_across_schemas(self):
        cat = CatalogReference("FlatCat", auto_create=True)
        cat.schema("s1", auto_create=True)
        cat.schema("s2", auto_create=True)
        tables = cat.list_tables()
        assert tables == []

    def test_schema_list_tables_empty_when_none(self):
        cat = CatalogReference("EmptyCat", auto_create=True)
        schema = cat.schema("only", auto_create=True)
        assert schema.list_tables() == []


class TestNamespaceIdResolution:
    def test_schema_resolves_to_id(self):
        cat = CatalogReference("ResCat", auto_create=True)
        schema = cat.schema("res", auto_create=True)
        assert _resolve_namespace_id(schema, None) == schema.id

    def test_explicit_namespace_id_passes_through(self):
        assert _resolve_namespace_id(None, 42) == 42

    def test_neither_returns_none(self):
        assert _resolve_namespace_id(None, None) is None

    def test_both_raises(self):
        cat = CatalogReference("ConflictCat", auto_create=True)
        schema = cat.schema("c", auto_create=True)
        with pytest.raises(ValueError, match="Pass either"):
            _resolve_namespace_id(schema, schema.id)


class TestDefaultSchema:
    def test_raises_when_not_initialized(self):
        with pytest.raises(LookupError):
            default_schema()

    def test_returns_general_default_when_seeded(self):
        general_id = _seed_catalog("General")
        default_id = _seed_schema(general_id, "default")
        schema = default_schema()
        assert schema.name == "default"
        assert schema.id == default_id
        assert schema.catalog.name == "General"
        assert schema.catalog.id == general_id


def _child_flow():
    """A registrable child flow: one input passed straight to one output."""
    frame = FlowInput("orders", schema={"id": pl.Int64})
    return frame.to_flow_output("orders_out")


class TestCatalogNavigation:
    def test_get_catalog_resolves_eagerly(self):
        cat_id = _seed_catalog("NavCat")
        assert get_catalog("NavCat") == CatalogReference("NavCat")
        assert get_catalog("NavCat").id == cat_id
        with pytest.raises(NamespaceNotFoundError):
            get_catalog("NoSuchCatalog")

    def test_get_schema_is_an_alias_of_schema(self):
        cat = CatalogReference("AliasCat", auto_create=True)
        created = cat.get_schema("s", auto_create=True)
        assert created == cat.schema("s")
        assert isinstance(created, SchemaReference)
        with pytest.raises(NamespaceNotFoundError):
            cat.get_schema("missing")

    def test_register_get_and_list_flows(self):
        schema = CatalogReference("FlowCat", auto_create=True).schema("sales", auto_create=True)
        first = schema.register_flow(_child_flow(), name="Clean orders")
        second = schema.register_flow(_child_flow(), name="Archive orders")
        assert isinstance(first, FlowRef)
        assert get_catalog("FlowCat").get_schema("sales").get_flow("Clean orders") == first
        assert schema.list_flows() == [second, first]
        assert CatalogReference("FlowCat").schema("sales", auto_create=True).list_flows() == [second, first]
        with pytest.raises(NativeNodeError, match="No flow named 'Missing flow' in 'FlowCat.sales'") as info:
            schema.get_flow("Missing flow")
        assert isinstance(info.value.__cause__, FlowNotFoundError)

    def test_flow_ref_keeps_its_schema_handle(self):
        schema = CatalogReference("HandleCat", auto_create=True).schema("raw", auto_create=True)
        ref = schema.get_flow(schema.register_flow(_child_flow(), name="Loader").name)
        assert ref.schema == schema
        assert ref.schema.catalog == schema.catalog
        assert ref.namespace_full_name == "HandleCat.raw"
        assert ref.schema.list_tables() == []
        revived = pickle.loads(pickle.dumps(ref))
        assert revived == ref and revived.schema == schema and revived.flow_path == ref.flow_path

    def test_duplicate_name_in_one_schema_is_ambiguous(self):
        schema = CatalogReference("DupCat", auto_create=True).schema("raw", auto_create=True)
        ref = schema.register_flow(_child_flow(), name="Twice")
        with get_db_context() as db:
            copy = FlowRegistration(name="Twice", flow_path=f"{ref.flow_path}.copy", namespace_id=schema.id, owner_id=1)
            db.add(copy)
            db.commit()
        with pytest.raises(NativeNodeError, match="pick one with registration_id= or uuid=") as info:
            schema.get_flow("Twice")
        assert f"DupCat.raw.Twice (id={ref.registration_id})" in str(info.value)
        assert isinstance(info.value.__cause__, AmbiguousFlowError)
        assert len(info.value.__cause__.candidates) == 2
        assert {c["namespace_name"] for c in info.value.__cause__.candidates} == {"DupCat.raw"}

    def test_the_default_schema_needs_a_general_catalog(self):
        with pytest.raises(NativeNodeError, match="no 'General' catalog to hold the default schema; pass schema="):
            register_flow(_child_flow(), name="Orphan")
        with pytest.raises(NativeNodeError, match="pass schema="):
            RunFlow(_child_flow(), name="Orphan")

    def test_a_deleted_schema_handle_is_a_native_error(self):
        schema = CatalogReference("GoneCat", auto_create=True).schema("raw", auto_create=True)
        with get_db_context() as db:
            db.query(CatalogNamespace).filter_by(id=schema.id).delete()
            db.commit()
        with pytest.raises(NativeNodeError, match="SchemaReference 'raw' .* no longer exists") as info:
            schema.list_flows()
        assert isinstance(info.value.__cause__, NamespaceNotFoundError)


@pytest.fixture
def table_schema():
    """A fresh schema whose tables are deleted with their Delta files afterwards."""
    schema = CatalogReference("ReadCat", auto_create=True).schema("raw", auto_create=True)
    yield schema
    with get_db_context() as db:
        service = CatalogService(SQLAlchemyCatalogRepository(db))
        for table in db.query(CatalogTable).filter_by(namespace_id=schema.id).all():
            service.delete_table(table.id, delete_file=True)


def _reader_ids(frame) -> tuple[int | None, int | None]:
    settings = frame.flow_graph.get_node(frame.node_id).setting_input
    return settings.catalog_table_id, settings.catalog_namespace_id


class TestSchemaReadCatalogTable:
    def test_reads_the_same_table_as_read_table(self, table_schema):
        table_schema.write_table(from_dict({"currency": ["EUR", "USD"], "amount": [1.5, 2.0]}), "fx_rates")
        aliased = table_schema.read_catalog_table("fx_rates")
        direct = table_schema.read_table("fx_rates")
        assert aliased.collect().equals(direct.collect())
        assert aliased.collect().columns == ["currency", "amount"]
        assert _reader_ids(aliased) == _reader_ids(direct)
        assert _reader_ids(aliased)[1] == table_schema.id

    def test_passes_keywords_through(self, table_schema):
        table_schema.write_table(from_dict({"v": [1, 2]}), "versions")
        table_schema.write_table(from_dict({"v": [3, 4, 5]}), "versions")
        assert table_schema.read_catalog_table("versions", delta_version=0).collect()["v"].to_list() == [1, 2]
        assert table_schema.read_catalog_table("versions").collect()["v"].to_list() == [3, 4, 5]

    def test_signature_matches_read_table(self):
        assert inspect.signature(SchemaReference.read_catalog_table) == inspect.signature(SchemaReference.read_table)

    def test_missing_table_fails_like_read_table(self, table_schema):
        with pytest.raises(Exception) as direct:
            table_schema.read_table("missing").collect()
        with pytest.raises(type(direct.value)) as aliased:
            table_schema.read_catalog_table("missing").collect()
        assert str(aliased.value) == str(direct.value)

    def test_handle_stays_immutable(self, table_schema):
        with pytest.raises(AttributeError, match="immutable"):
            table_schema.read_catalog_table = None
        assert pickle.loads(pickle.dumps(table_schema)) == table_schema


def test_a_table_of_a_remote_catalog_is_named_by_its_catalog_and_schema_only(table_schema):
    from flowfile_frame import read_catalog_table

    assert inspect.signature(read_catalog_table).parameters["source"].default == "local"
    for named in ({}, {"namespace_full_name": "shop.sales", "namespace_id": 3}, {"schema": table_schema}):
        with pytest.raises(ValueError, match="named by namespace_full_name"):
            read_catalog_table("orders", source="hub", **named)


def _table_row(name: str, **overrides) -> CatalogTableOut:
    now = datetime.now(UTC)
    fields = {
        "id": 42,
        "name": name,
        "owner_id": 1,
        "file_path": f"/tmp/{name}",
        "row_count": 2,
        "column_count": 2,
        "size_bytes": 80,
        "table_type": "physical",
        "created_at": now,
        "updated_at": now,
    }
    fields.update(overrides)
    return CatalogTableOut(**fields)


class TestSchemaGetTableRef:
    """`get_table_ref` is what notebook autocomplete offers on an ff schema handle."""

    def test_missing_name_is_a_lazy_handle(self, table_schema):
        ref = table_schema.get_table_ref("sales-data")
        from flowfile_frame import TableReference

        assert isinstance(ref, TableReference)
        assert ref.name == "sales-data"
        assert ref.schema == table_schema
        assert ref.id is None
        assert ref.exists() is False
        assert ref.file_path is None

    def test_existing_table_matches_the_catalog_row(self, table_schema, monkeypatch):
        from flowfile_frame import TableReference

        row = _table_row("sales-data")
        monkeypatch.setattr("flowfile_frame.catalog_reference._metadata.tables", lambda namespace_id: [row])
        seen = {}

        def fake_read(self, name, **kwargs):
            seen["name"] = name
            seen["delta_version"] = kwargs["delta_version"]
            return "frame"

        monkeypatch.setattr(SchemaReference, "read_table", fake_read)
        ref = table_schema.get_table_ref("sales-data")
        assert isinstance(ref, TableReference)
        assert ref.exists() is True
        assert ref.id == row.id
        assert ref.file_path == row.file_path
        assert ref.row_count == row.row_count
        assert ref.column_count == row.column_count
        assert ref.size_bytes == row.size_bytes
        assert ref.table_type == row.table_type
        assert ref.read(delta_version=3) == "frame"
        assert seen == {"name": "sales-data", "delta_version": 3}
        assert table_schema.get_table_ref("other").exists() is False

    def test_write_on_a_lazy_handle_creates_the_table(self, table_schema, monkeypatch):
        stored = {}

        def tables(namespace_id, *, fresh=False):
            return [stored["row"]] if "row" in stored else []

        def fake_write(self, df, name, **kwargs):
            stored["write"] = (df, name, kwargs["write_mode"], kwargs["description"])
            stored["row"] = _table_row(name)

        monkeypatch.setattr("flowfile_frame.catalog_reference._metadata.tables", tables)
        monkeypatch.setattr(SchemaReference, "write_table", fake_write)
        lazy = table_schema.get_table_ref("sales-data")
        frame = from_dict({"sku": ["a"]})
        written = lazy.write(frame, write_mode="append", description="rates")
        assert stored["write"] == (frame, "sales-data", "append", "rates")
        assert lazy.exists() is False
        assert lazy.id is None
        assert written is not lazy
        assert written.exists() is True
        assert written.name == "sales-data"
        assert written.schema == table_schema
        assert written.id == stored["row"].id

    def test_refresh_sees_a_table_created_afterwards(self, table_schema, monkeypatch):
        stored = {"rows": []}
        monkeypatch.setattr(
            "flowfile_frame.catalog_reference._metadata.tables", lambda namespace_id, *, fresh=False: stored["rows"]
        )
        lazy = table_schema.get_table_ref("sales-data")
        stored["rows"] = [_table_row("sales-data", id=9)]
        refreshed = lazy.refresh()
        assert lazy.exists() is False
        assert refreshed.exists() is True
        assert refreshed.id == 9
        assert refreshed.schema == table_schema

    def test_read_of_a_missing_table_matches_read_table(self, table_schema):
        ref = table_schema.get_table_ref("sales-data")
        with pytest.raises(Exception) as direct:
            table_schema.read_table("sales-data").collect()
        with pytest.raises(type(direct.value)) as via_ref:
            ref.read().collect()
        assert str(via_ref.value) == str(direct.value)

    def test_handle_stays_immutable(self, table_schema):
        from flowfile_frame import TableReference

        ref = table_schema.get_table_ref("sales-data")
        assert isinstance(ref, TableReference)
        with pytest.raises(AttributeError, match="immutable"):
            ref.name = "other"
        assert pickle.loads(pickle.dumps(ref)) == ref

    def test_write_and_read_real_catalog_table(self, table_schema):
        lazy = table_schema.get_table_ref("real_orders")
        assert lazy.exists() is False
        written = lazy.write(from_dict({"sku": ["a", "b"], "qty": [1, 2]}))
        assert lazy.exists() is False
        assert written.exists() is True
        assert written.id is not None
        assert written.read().collect().to_dict(as_series=False) == {"sku": ["a", "b"], "qty": [1, 2]}
        assert lazy.refresh() == written

    def test_write_materialises_deferred_input_in_script_mode(self, table_schema):
        from flowfile_core.flowfile.flow_graph import add_connection
        from flowfile_core.schemas import input_schema, transform_schema
        from flowfile_frame.flow_frame import FlowFrame
        from flowfile_frame.native import seed_deferred_node
        from flowfile_frame.utils import generate_node_id

        source = from_dict({"a": [1, 2, 3], "g": ["x", "x", "y"]})
        node_id = generate_node_id()
        graph = source.flow_graph
        graph.add_node_promise(
            input_schema.NodePromise(flow_id=graph.flow_id, node_id=node_id, node_type="polars_code")
        )
        add_connection(graph, input_schema.NodeConnection.create_from_simple_input(source.node_id, node_id))
        graph.add_polars_code(
            input_schema.NodePolarsCode(
                flow_id=graph.flow_id,
                node_id=node_id,
                polars_code_input=transform_schema.PolarsCodeInput(
                    polars_code="output_df = input_df.with_columns((pl.col('a') * 10).alias('a10'))"
                ),
                depending_on_ids=[source.node_id],
                is_setup=True,
            )
        )
        node = graph.get_node(node_id)
        seed_deferred_node(node, {"output-0": node.get_predicted_schema() or []})
        deferred_df = FlowFrame(
            node.results.resulting_data.data_frame,
            flow_graph=graph,
            node_id=node_id,
            parent_node_id=source.node_id,
            deferred=True,
        )

        lazy = table_schema.get_table_ref("deferred_orders")
        assert lazy.exists() is False
        orig_collect = FlowFrame.collect

        def fail_collect(self, *args, **kwargs):
            raise AssertionError("TableReference.write must not collect deferred writer rows")

        FlowFrame.collect = fail_collect
        try:
            written = lazy.write(deferred_df)
        finally:
            FlowFrame.collect = orig_collect
        assert written.exists() is True
        assert written.id is not None
        assert written.row_count == 3
        assert written.read().collect().sort("a").to_dict(as_series=False) == {
            "a": [1, 2, 3],
            "g": ["x", "x", "y"],
            "a10": [10, 20, 30],
        }

    def test_write_in_notebook_mode_keeps_writer_deferred(self, table_schema):
        from flowfile_frame import notebook

        with notebook.notebook_mode() as active:
            lazy = table_schema.get_table_ref("notebook_orders")
            result = lazy.write(from_dict({"sku": ["a"], "qty": [1]}))
            writers = [node for node in active.graph.nodes if node.node_type == "catalog_writer"]
            assert len(writers) == 1
            assert writers[0].deferred_until_run is True
            assert result.exists() is False
            assert table_schema.list_tables() == []

    def test_refresh_bypasses_session_metadata_cache(self, table_schema):
        from flowfile_frame import _metadata

        state: dict[str, list[dict[str, object]]] = {"rows": []}
        calls = 0

        def transport(payload: dict[str, object]) -> dict[str, object]:
            nonlocal calls
            assert payload["kind"] == "tables"
            calls += 1
            return {"result": state["rows"]}

        with _metadata.installed(flow_id=1, transport=transport):
            ref = table_schema.get_table_ref("cached_orders")
            assert ref.exists() is False
            assert calls == 1

            # A second plain lookup uses the per-op SessionLookup cache.
            assert table_schema.get_table_ref("cached_orders").exists() is False
            assert calls == 1

            # Table created in Core during the same operation: refresh() bypasses cache.
            state["rows"] = [_table_row("cached_orders", id=11, row_count=3).model_dump(mode="json")]
            created = ref.refresh()
            assert calls == 2
            assert created.exists() is True
            assert created.id == 11
            assert created.row_count == 3

            # Table updated in Core: refresh() sees new metadata.
            state["rows"] = [_table_row("cached_orders", id=11, row_count=7).model_dump(mode="json")]
            updated = created.refresh()
            assert calls == 3
            assert updated.row_count == 7

            # Table deleted in Core: refresh() sees it disappear.
            state["rows"] = []
            deleted = updated.refresh()
            assert calls == 4
            assert deleted.exists() is False
            assert deleted.id is None
            assert deleted.row_count is None

    def test_get_table_ref_rejects_dotted_name(self, table_schema):
        with pytest.raises(ValueError, match=r"Table name 'a\.b' cannot contain '\.'"):
            table_schema.get_table_ref("a.b")

    def test_write_accepts_polars_dataframe_and_lazyframe(self, table_schema):
        eager_lazy = table_schema.get_table_ref("polars_df_orders")
        assert eager_lazy.exists() is False
        written_df = eager_lazy.write(pl.DataFrame({"sku": ["a", "b"], "qty": [1, 2]}))
        assert written_df.exists() is True
        assert written_df.id is not None
        assert written_df.read().collect().to_dict(as_series=False) == {"sku": ["a", "b"], "qty": [1, 2]}

        lazy_handle = table_schema.get_table_ref("polars_lf_orders")
        assert lazy_handle.exists() is False
        written_lf = lazy_handle.write(pl.LazyFrame({"sku": ["c", "d"], "qty": [3, 4]}))
        assert written_lf.exists() is True
        assert written_lf.id is not None
        assert written_lf.read().collect().to_dict(as_series=False) == {"sku": ["c", "d"], "qty": [3, 4]}

    def test_write_rejects_non_frame_with_type_error(self, table_schema):
        lazy = table_schema.get_table_ref("invalid_input_orders")
        with pytest.raises(TypeError, match="FlowFrame"):
            lazy.write({"sku": ["a"], "qty": [1]})
