"""A flow's description: one text in the flow file, a copy on its catalog registration, edited from either side.

The editor route sets it on the open flow as one undo step and saves nothing. A save copies it to the registration of
that very file; opening or saving a flow that never had one takes the registration's older text. A catalog edit goes
into the file and into the open flow without writing or losing what is unsaved on the canvas.
"""

import json
import os
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.assistant import flow_output
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogNamespace, FlowRegistration
from flowfile_core.flowfile import flow_description
from flowfile_core.flowfile.catalog_helpers import auto_register_flow, register_python_editor_flow
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.flowfile.manage.io_flowfile import open_flow
from flowfile_core.flowfile.share import build_share_link
from flowfile_core.schemas import input_schema, schemas
from flowfile_core.schemas.flow_description import MAX_DESCRIPTION_LENGTH, flow_summary
from tests.flowfile.conftest import create_test_namespace

TRICKY = "Sums \"sales\" per region: 50% & 'more'.\n\n## Notes\n\n- trailing space \n- tab\there\n- C:\\data\n\nÉén ☕ # end"


def _client() -> TestClient:
    with TestClient(main.app) as c:
        token = c.post("/auth/token").json()["access_token"]
    api_client = TestClient(main.app)
    api_client.headers = {"Authorization": f"Bearer {token}"}
    return api_client


client = _client()


@pytest.fixture(autouse=True)
def clean_up():
    """Close the flows and remove the registrations a test made."""
    open_before = {f.flow_id for f in flow_file_handler.flowfile_flows}
    with get_db_context() as db:
        rows_before = {r[0] for r in db.query(FlowRegistration.id)}
    yield
    for flow in list(flow_file_handler.flowfile_flows):
        if flow.flow_id not in open_before:
            flow_file_handler.delete_flow(flow.flow_id)
    with get_db_context() as db:
        for row in db.query(FlowRegistration).all():
            if row.id not in rows_before:
                db.delete(row)
        db.commit()


@pytest.fixture
def folder(tmp_path) -> Path:
    return tmp_path.resolve()


@pytest.fixture
def schema_id():
    with get_db_context() as db:
        catalog = CatalogNamespace(name="DescriptionTests", parent_id=None, level=0, owner_id=1)
        db.add(catalog)
        db.commit()
        schema = CatalogNamespace(name="described", parent_id=catalog.id, level=1, owner_id=1)
        db.add(schema)
        db.commit()
        ids = (schema.id, catalog.id)
    yield ids[0]
    with get_db_context() as db:
        db.query(FlowRegistration).filter_by(namespace_id=ids[0]).delete()
        for ns_id in ids:
            db.query(CatalogNamespace).filter_by(id=ns_id).delete()
        db.commit()


def write_flow(path: Path, description: str | None = None) -> Path:
    """A saved flow of one manual input that no session holds and no registration names."""
    graph = FlowGraph(flow_settings=schemas.FlowSettings(flow_id=1, name=path.stem, path=str(path)), name=path.stem)
    graph.add_node_promise(input_schema.NodePromise(flow_id=1, node_id=1, node_type="manual_input"))
    graph.add_manual_input(
        input_schema.NodeManualInput(flow_id=1, node_id=1, raw_data_format=input_schema.RawData.from_pylist([{"a": 1}]))
    )
    document = graph.get_flowfile_data().model_dump(mode="json")
    document["flowfile_id"] = abs(hash(str(path))) % 10**9
    document["flowfile_settings"]["description"] = description
    path.write_text(
        json.dumps(document, indent=2, ensure_ascii=False)
        if path.suffix == ".json"
        else yaml.dump(document, default_flow_style=False, sort_keys=False, allow_unicode=True),
        encoding="utf-8",
    )
    return path


def add_row(path: Path | str, description: str | None = None, name: str = "described flow") -> int:
    """A registration written straight to the database, as one from before descriptions were kept in step."""
    with get_db_context() as db:
        row = FlowRegistration(name=name, flow_path=str(path), owner_id=1, description=description)
        db.add(row)
        db.commit()
        return row.id


def row_text(reg_id: int) -> str | None:
    with get_db_context() as db:
        return db.get(FlowRegistration, reg_id).description


def document(path: Path) -> dict:
    text = Path(path).read_text(encoding="utf-8")
    return json.loads(text) if Path(path).suffix == ".json" else yaml.safe_load(text)


def file_text(path: Path) -> str | None:
    return document(path)["flowfile_settings"]["description"]


def open_in_editor(path: Path) -> SimpleNamespace:
    response = client.get("/import_flow/", params={"flow_path": str(path)})
    assert response.status_code == 200, response.text
    return session(response.json())


def session(flow_id: int) -> SimpleNamespace:
    def ok(response):
        assert response.status_code == 200, response.text
        return response.json()

    return SimpleNamespace(
        id=flow_id,
        flow=flow_file_handler.get_flow(flow_id),
        describe=lambda text: ok(
            client.post("/editor/flow_description/", json={"flow_id": flow_id, "description": text})
        ),
        settings=lambda: ok(client.get("/flow_settings", params={"flow_id": flow_id})),
        history=lambda: ok(client.get("/editor/history_status/", params={"flow_id": flow_id})),
        undo=lambda: ok(client.post("/editor/undo/", params={"flow_id": flow_id})),
        redo=lambda: ok(client.post("/editor/redo/", params={"flow_id": flow_id})),
        save=lambda **params: ok(client.post("/save_flow", params={"flow_id": flow_id, **params})),
        add_node=lambda node_id: ok(
            client.post(
                "/editor/add_node/",
                params={"flow_id": flow_id, "node_id": node_id, "node_type": "sample", "pos_x": 0, "pos_y": 0},
            )
        ),
    )


def state(editor) -> tuple[str | None, bool]:
    settings = editor.settings()
    return settings["description"], settings["has_unsaved_changes"]


class TestSummary:
    @pytest.mark.parametrize(
        ("text", "summary"),
        [
            (None, None),
            ("", None),
            (" \n\n\t", None),
            ("One line.", "One line."),
            ("Two\nlines  here.\n\nMore.", "Two lines here."),
            ("# Title\n\nWhat it does.", "What it does."),
            ("# Title\nWhat it does.\n\nMore.", "What it does."),
            ("Title\n=====\n\nWhat it does.", "What it does."),
            ("# Title ##\n\n## Second", "Title"),
            ("---\n\nAfter a rule.", "After a rule."),
            ("**Bold** and _it_ and `code_name` in [the docs](https://a.b/c_(d)).", "Bold and it and code_name in the docs."),
            ("Uses order_id, 2 * 3 and [amount] * [rate].", "Uses order_id, 2 * 3 and [amount] * [rate]."),
            (r"Costs \*about\* 5.", "Costs *about* 5."),
            ("Windows\r\nlines\r\n\r\nMore.", "Windows lines"),
            ("# C#", "C#"),
        ],
    )
    def test_the_first_paragraph_on_one_plain_line(self, text, summary):
        assert flow_summary(text) == summary

    def test_a_long_run_of_spaces_takes_no_time(self):
        started = time.perf_counter()
        assert flow_summary("# a" + " " * 9_000 + "b") == "a b"
        assert flow_summary("# a" + " " * 200_000 + "b") == "a"
        assert time.perf_counter() - started < 0.1

    def test_the_catalog_answers_it(self, folder):
        reg_id = add_row(write_flow(folder / "summary.yaml"), "# Sales\n\nSums **sales**\nper region.\n\nNotes.")
        assert client.get(f"/catalog/flows/{reg_id}").json()["summary"] == "Sums sales per region."
        listed = {f["id"]: f["summary"] for f in client.get("/catalog/flows").json()}
        assert listed[reg_id] == "Sums sales per region."


class TestEditorRoute:
    def test_one_undo_step_and_the_dirty_flag(self, folder):
        editor = open_in_editor(write_flow(folder / "steps.yaml"))
        revision = editor.history()["revision"]
        answer = editor.describe("  Sums sales.\n")
        assert (answer["description"], answer["has_unsaved_changes"]) == ("Sums sales.", True)
        history = editor.history()
        assert (history["undo_count"], history["undo_description"]) == (1, "Edit flow description")
        assert history["revision"] > revision

        editor.describe("Sums sales.")
        assert editor.history()["undo_count"] == 1, "the same text is no step"

        assert editor.undo()["success"]
        assert state(editor) == (None, False)
        assert editor.redo()["success"]
        assert state(editor) == ("Sums sales.", True)
        editor.save()
        assert state(editor) == ("Sums sales.", False)

    def test_undoing_an_unrelated_edit_leaves_the_description(self, folder):
        editor = open_in_editor(write_flow(folder / "unrelated.yaml", "Before."))
        editor.add_node(2)
        editor.describe("After.")
        editor.add_node(3)
        editor.undo()
        assert editor.settings()["description"] == "After."
        editor.undo()
        assert editor.settings()["description"] == "Before."
        editor.undo()
        assert editor.settings()["description"] == "Before."
        assert editor.flow.get_node(2) is None
        editor.redo()
        assert editor.settings()["description"] == "Before."
        editor.redo()
        assert editor.settings()["description"] == "After."

    def test_undoing_a_description_keeps_the_nodes(self, folder):
        editor = open_in_editor(write_flow(folder / "nodes.yaml"))
        node = editor.flow.get_node(1)
        editor.describe("Text.")
        editor.undo()
        assert editor.flow.get_node(1) is node, "the graph was rebuilt, which drops the results it holds"

    def test_an_answer_about_the_steps_outlives_a_new_description(self, folder):
        editor = open_in_editor(write_flow(folder / "answered.yaml"))
        signature = flow_output.snapshot(editor.flow, 1).source["signature"]
        editor.describe("Text.")
        assert flow_output.snapshot(editor.flow, 1, signature).source["signature"] == signature

    def test_clearing_is_not_the_same_as_never_set(self, folder):
        path = write_flow(folder / "cleared.yaml")
        editor = open_in_editor(path)
        editor.save()
        assert file_text(path) is None
        editor.describe("Text.")
        editor.describe("   ")
        editor.save()
        assert file_text(path) == ""
        assert open_in_editor(path).settings()["description"] == ""

    def test_the_length_limit_is_one_sentence(self, folder):
        editor = open_in_editor(write_flow(folder / "long.yaml"))
        assert editor.describe("x" * MAX_DESCRIPTION_LENGTH + "\n")["description"] == "x" * MAX_DESCRIPTION_LENGTH
        refused = client.post(
            "/editor/flow_description/",
            json={"flow_id": editor.id, "description": "x" * (MAX_DESCRIPTION_LENGTH + 1)},
        )
        assert refused.status_code == 422
        assert refused.json()["detail"] == "A flow description can hold at most 10,000 characters."

    def test_a_new_session_keeps_to_the_same_limit(self):
        def register(description):
            return client.post("/flow/register/", json={"name": "described", "description": description})

        refused = register("x" * (MAX_DESCRIPTION_LENGTH + 1))
        assert (refused.status_code, refused.json()["detail"]) == (
            422,
            "A flow description can hold at most 10,000 characters.",
        )
        for given, kept in ((None, None), ("", ""), ("  Sums sales.\n", "Sums sales.")):
            answer = register(given)
            assert answer.status_code == 200, answer.text
            assert session(answer.json()).settings()["description"] == kept

    def test_a_flow_that_is_not_open_is_a_404(self):
        assert client.post("/editor/flow_description/", json={"flow_id": 5, "description": "x"}).status_code == 404

    def test_a_stale_settings_form_keeps_the_newer_description(self, folder):
        editor = open_in_editor(write_flow(folder / "stale.yaml", "Old."))
        stale = editor.settings()
        editor.describe("New.")
        stale["show_detailed_progress"] = not stale["show_detailed_progress"]
        assert client.post("/flow_settings", json=stale).status_code == 200
        settings = editor.settings()
        assert settings["description"] == "New."
        assert settings["show_detailed_progress"] == stale["show_detailed_progress"]

    def test_a_failing_transaction_puts_it_back(self, folder):
        editor = open_in_editor(write_flow(folder / "failing.yaml", "Before."))
        with pytest.raises(RuntimeError):
            with editor.flow.transaction("fails"):
                editor.flow.flow_settings.description = "Half done."
                raise RuntimeError
        assert state(editor) == ("Before.", False)


class TestSaving:
    def test_a_save_copies_it_to_the_registration(self, folder):
        path = write_flow(folder / "saved.yaml")
        reg_id = add_row(path)
        editor = open_in_editor(path)
        editor.describe(TRICKY)
        assert row_text(reg_id) is None
        editor.save()
        assert (file_text(path), row_text(reg_id)) == (TRICKY, TRICKY)
        editor.describe("")
        editor.save()
        assert (file_text(path), row_text(reg_id)) == ("", None)

    def test_an_undone_description_is_not_taken_back_from_the_registration(self, folder):
        path = write_flow(folder / "undone.yaml")
        reg_id = add_row(path)
        editor = open_in_editor(path)
        editor.describe("Second thoughts.")
        editor.save()
        editor.undo()
        editor.save()
        assert (file_text(path), row_text(reg_id), state(editor)) == (None, None, (None, False))

    def test_a_flow_that_never_had_one_leaves_what_was_written_since_it_was_opened(self, folder):
        path = write_flow(folder / "two_windows.yaml")
        reg_id = add_row(path)
        older = open_flow(path)
        older.save_flow(str(path))
        newer = open_flow(path)
        newer.flow_settings.description = "Written since."
        newer.save_flow(str(path))
        older.save_flow(str(path))
        assert (file_text(path), row_text(reg_id)) == ("Written since.", "Written since.")
        assert client.put(f"/catalog/flows/{reg_id}", json={"description": "In the catalog."}).status_code == 200
        never = open_flow(write_flow(folder / "python.yaml"))
        never.flow_settings.path = str(path)
        never.save_flow(str(path))
        assert (file_text(path), row_text(reg_id)) == ("In the catalog.", "In the catalog.")

    def test_a_file_longer_than_the_limit_gives_the_catalog_its_first_part(self, folder):
        path = write_flow(folder / "by_hand.yaml", "x" * (MAX_DESCRIPTION_LENGTH + 5))
        created = client.post("/catalog/flows", json={"name": "by hand", "flow_path": str(path)}).json()
        assert created["description"] == "x" * MAX_DESCRIPTION_LENGTH
        graph = open_flow(path)
        graph.save_flow(str(path))
        assert row_text(created["id"]) == "x" * MAX_DESCRIPTION_LENGTH
        assert len(file_text(path)) == MAX_DESCRIPTION_LENGTH + 5

    def test_an_unregistered_flow_keeps_it_in_its_file(self, folder):
        path = write_flow(folder / "loose.yaml")
        editor = open_in_editor(path)
        editor.describe("Only in the file.")
        editor.save()
        assert editor.settings()["source_registration_id"] is None
        assert open_in_editor(path).settings()["description"] == "Only in the file."

    def test_save_as_describes_the_new_registration_and_leaves_the_old(self, folder, schema_id):
        path = write_flow(folder / "original.yaml", "Original.")
        reg_id = add_row(path, "Original.")
        editor = open_in_editor(path)
        editor.describe("The copy.")
        copy = folder / "copy.yaml"
        new_id = editor.save(flow_path=str(copy), namespace_id=schema_id)
        assert (file_text(path), row_text(reg_id)) == ("Original.", "Original.")
        settings = session(new_id).settings()
        assert (settings["description"], settings["has_unsaved_changes"]) == ("The copy.", False)
        assert (file_text(copy), row_text(settings["source_registration_id"])) == ("The copy.", "The copy.")

    def test_save_in_place_into_a_schema_describes_the_new_registration(self, folder, schema_id):
        path = write_flow(folder / "filed.yaml")
        editor = open_in_editor(path)
        editor.describe("Filed.")
        editor.save(namespace_id=schema_id)
        with get_db_context() as db:
            assert db.query(FlowRegistration).filter_by(flow_path=str(path)).one().description == "Filed."

    def test_save_to_catalog(self, folder, schema_id):
        editor = open_in_editor(write_flow(folder / "to_catalog.yaml"))
        editor.describe("In the catalog.")
        response = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": editor.id, "flow_name": "Described flow", "namespace_id": schema_id},
        )
        assert response.status_code == 200, response.text
        settings = session(response.json()).settings()
        try:
            assert row_text(settings["source_registration_id"]) == "In the catalog."
            assert file_text(settings["path"]) == "In the catalog."
        finally:
            Path(settings["path"]).unlink(missing_ok=True)

    def test_a_copied_file_never_touches_the_registration_it_names(self, folder):
        """A copied file carries the original's registration id; saving it must not describe the original."""
        original = write_flow(folder / "one.yaml", "One.")
        reg_id = add_row(original, "One.")
        copy = write_flow(folder / "two.yaml", "Two.")
        graph = open_flow(copy)
        graph.flow_settings.source_registration_id = reg_id
        graph.save_flow(str(copy))
        assert row_text(reg_id) == "One."

        undescribed = write_flow(folder / "three.yaml")
        graph = open_flow(undescribed)
        graph.flow_settings.source_registration_id = reg_id
        graph.save_flow(str(undescribed))
        assert (row_text(reg_id), file_text(undescribed)) == ("One.", None)

    def test_every_registration_of_the_file_follows(self, folder):
        path = write_flow(folder / "twice.yaml")
        rows = [add_row(path, name="first"), add_row(path, name="second")]
        graph = open_flow(path)
        graph.flow_settings.description = "Shared."
        graph.save_flow(str(path))
        assert [row_text(r) for r in rows] == ["Shared.", "Shared."]

    def test_a_catalog_failure_never_breaks_a_save(self, folder, monkeypatch):
        path = write_flow(folder / "db_down.yaml")
        reg_id = add_row(path, "Older text.")
        graph = open_flow(path)

        def broken(*_args):
            raise RuntimeError("no database")

        with monkeypatch.context() as patched:
            patched.setattr(flow_description, "_rows", broken)
            graph.save_flow(str(path))
            assert file_text(path) is None
        assert row_text(reg_id) == "Older text."
        graph.save_flow(str(path))
        assert (file_text(path), row_text(reg_id)) == ("Older text.", "Older text.")


class TestAdoptingOlderText:
    def test_on_open_without_opening_as_changed(self, folder):
        path = write_flow(folder / "older.yaml")
        reg_id = add_row(path, "Written in the catalog.")
        before = path.read_bytes()
        editor = open_in_editor(path)
        assert state(editor) == ("Written in the catalog.", False)
        assert (path.read_bytes(), editor.history()["undo_count"]) == (before, 0)
        editor.save()
        assert (file_text(path), row_text(reg_id)) == ("Written in the catalog.",) * 2

    def test_on_save(self, folder):
        path = write_flow(folder / "older_save.yaml")
        reg_id = add_row(path, "Written in the catalog.")
        graph = open_flow(path)
        assert graph.flow_settings.description is None
        graph.save_flow(str(path))
        assert (file_text(path), row_text(reg_id)) == ("Written in the catalog.",) * 2
        assert not graph.has_unsaved_changes()

    @pytest.mark.parametrize(("in_file", "in_row"), [("From the file.", "From the file."), ("", None)])
    def test_the_file_wins(self, folder, in_file, in_row):
        path = write_flow(folder / "file_wins.yaml", in_file)
        reg_id = add_row(path, "From the catalog.")
        editor = open_in_editor(path)
        assert state(editor) == (in_file, False)
        editor.save()
        assert (file_text(path), row_text(reg_id)) == (in_file, in_row)


class TestRegistering:
    def register(self, path: Path, **body) -> dict:
        response = client.post("/catalog/flows", json={"name": path.stem, "flow_path": str(path), **body})
        assert response.status_code == 201, response.text
        return response.json()

    def test_without_a_description_it_is_read_from_the_file(self, folder):
        assert self.register(write_flow(folder / "a.yaml", "In the file."))["description"] == "In the file."
        assert self.register(write_flow(folder / "b.json", "In the file."))["description"] == "In the file."
        assert self.register(write_flow(folder / "c.yaml"))["description"] is None
        assert self.register(folder / "missing.yaml")["description"] is None

    def test_a_typed_description_goes_into_a_file_that_has_none(self, folder):
        path = write_flow(folder / "typed.yaml")
        editor = open_in_editor(path)
        assert self.register(path, description=" Typed. ")["description"] == "Typed."
        assert (file_text(path), state(editor)) == ("Typed.", ("Typed.", False))

    def test_the_text_in_the_file_wins_over_a_typed_one(self, folder):
        path = write_flow(folder / "both.yaml", "In the file.")
        before = path.read_bytes()
        assert self.register(path, description="Typed.")["description"] == "In the file."
        assert path.read_bytes() == before

    def test_a_missing_file_leaves_the_typed_text_on_the_row(self, folder):
        assert self.register(folder / "later.yaml", description="Typed.")["description"] == "Typed."
        assert not (folder / "later.yaml").exists()

    def test_too_long_is_refused_before_a_row_exists(self, folder):
        path = write_flow(folder / "too_long.yaml")
        body = {"name": "x", "flow_path": str(path), "description": "x" * (MAX_DESCRIPTION_LENGTH + 1)}
        refused = client.post("/catalog/flows", json=body)
        assert (refused.status_code, refused.json()["detail"]) == (
            422,
            "A flow description can hold at most 10,000 characters.",
        )
        with get_db_context() as db:
            assert db.query(FlowRegistration).filter_by(flow_path=str(path)).count() == 0

    def test_auto_registration_and_a_flow_from_python(self, folder):
        path = write_flow(folder / "auto.yaml", "Auto.")
        auto_register_flow(str(path), "auto", 1)
        with get_db_context() as db:
            assert db.query(FlowRegistration).filter_by(flow_path=str(path)).one().description == "Auto."

        graph = open_flow(write_flow(folder / "python_source.yaml"))
        graph.flow_settings.description = "From Python."
        target = folder / "python.yaml"
        reg_id = register_python_editor_flow(
            graph, name="python", namespace_id=create_test_namespace(), flow_path=str(target), user_id=1
        )
        assert (row_text(reg_id), file_text(target)) == ("From Python.", "From Python.")


class TestEditingInTheCatalog:
    def put(self, reg_id: int, **body):
        return client.put(f"/catalog/flows/{reg_id}", json=body)

    @pytest.mark.parametrize("suffix", [".yaml", ".yml", ".json"])
    def test_a_closed_flow_changes_only_its_description(self, folder, suffix):
        path = folder / f"closed{suffix}"
        graph = open_flow(write_flow(folder / f"source{suffix}", "Before."))
        graph.save_flow(str(path))
        saved, before = path.read_bytes(), document(path)
        os.chmod(path, 0o640)
        mode = path.stat().st_mode
        reg_id = add_row(path, "Before.")

        response = self.put(reg_id, description=TRICKY)
        assert response.status_code == 200, response.text
        assert (response.json()["description"], row_text(reg_id)) == (TRICKY, TRICKY)
        after = document(path)
        assert after["flowfile_settings"].pop("description") == TRICKY
        before["flowfile_settings"].pop("description")
        assert after == before
        assert path.stat().st_mode == mode
        assert [p.name for p in folder.iterdir() if p.name.endswith(".tmp")] == []

        assert self.put(reg_id, description="Before.").status_code == 200
        assert path.read_bytes() == saved, "not the format save_flow writes"

        assert self.put(reg_id, description="").status_code == 200
        assert (file_text(path), row_text(reg_id)) == ("", None)

    def test_an_open_clean_flow_takes_it_and_stays_clean(self, folder):
        path = write_flow(folder / "clean.yaml")
        reg_id = add_row(path)
        editor = open_in_editor(path)
        revision = editor.history()["revision"]
        assert self.put(reg_id, description="From the catalog.").status_code == 200
        assert state(editor) == ("From the catalog.", False)
        assert editor.history()["revision"] > revision
        assert editor.history()["undo_count"] == 0

    def test_an_open_changed_flow_keeps_its_unsaved_changes_out_of_the_file(self, folder):
        path = write_flow(folder / "changed.yaml")
        reg_id = add_row(path)
        editor = open_in_editor(path)
        editor.add_node(2)
        assert self.put(reg_id, description="From the catalog.").status_code == 200
        assert [n["id"] for n in document(path)["nodes"]] == [1]
        assert file_text(path) == "From the catalog."
        assert editor.flow.get_node(2) is not None
        assert state(editor) == ("From the catalog.", True)
        editor.undo()
        assert state(editor) == ("From the catalog.", False), "the flow is again what its file holds"
        editor.redo()
        editor.save()
        assert (file_text(path), row_text(reg_id)) == ("From the catalog.",) * 2
        assert [n["id"] for n in document(path)["nodes"]] == [1, 2]

    def test_an_unsaved_description_it_replaces_comes_back_with_undo(self, folder):
        path = write_flow(folder / "unsaved.yaml", "Saved.")
        reg_id = add_row(path, "Saved.")
        editor = open_in_editor(path)
        editor.describe("Not saved yet.")
        assert self.put(reg_id, description="From the catalog.").status_code == 200
        assert state(editor) == ("From the catalog.", False)
        history = editor.history()
        assert (history["undo_count"], history["undo_description"]) == (2, "Edit flow description in the catalog")

        editor.undo()
        assert state(editor) == ("Not saved yet.", True)
        assert file_text(path) == "From the catalog."
        editor.redo()
        assert state(editor) == ("From the catalog.", False)
        editor.undo()
        editor.save()
        assert (file_text(path), row_text(reg_id)) == ("Not saved yet.",) * 2

    def test_an_unsaved_description_survives_an_edit_the_file_cannot_take(self, folder):
        path = write_flow(folder / "gone_unsaved.yaml", "Saved.")
        reg_id = add_row(path, "Saved.")
        editor = open_in_editor(path)
        editor.describe("Not saved yet.")
        path.unlink()
        for text in ("Row only.", "Row again."):
            assert self.put(reg_id, description=text).status_code == 200
            assert state(editor) == (text, True)
            assert editor.history()["undo_count"] == 2, "replacing the catalog's own text is no step"
        editor.undo()
        assert state(editor) == ("Not saved yet.", True)

    def test_a_failing_step_leaves_the_unsaved_description_unsaved(self, folder, monkeypatch):
        editor = open_in_editor(write_flow(folder / "failing_step.yaml", "Saved."))
        editor.describe("Not saved yet.")

        def fail(*args, **kwargs):
            raise RuntimeError("no step")

        with monkeypatch.context() as patched:
            patched.setattr(type(editor.flow._history_manager), "record", fail)
            with pytest.raises(RuntimeError):
                editor.flow.take_catalog_description("From the catalog.", in_file=True)
        assert state(editor) == ("Not saved yet.", True)

    def test_the_same_text_as_the_unsaved_one_is_no_step(self, folder):
        path = write_flow(folder / "same.yaml", "Saved.")
        reg_id = add_row(path, "Saved.")
        editor = open_in_editor(path)
        editor.describe("Both.")
        assert self.put(reg_id, description="Both.").status_code == 200
        assert state(editor) == ("Both.", False)
        assert editor.history()["undo_count"] == 1

    def test_a_missing_file_describes_the_row_and_the_open_flow(self, folder):
        path = write_flow(folder / "gone.yaml")
        reg_id = add_row(path)
        editor = open_in_editor(path)
        path.unlink()
        assert self.put(reg_id, description="Row only.").status_code == 200
        assert not path.exists()
        assert row_text(reg_id) == "Row only."
        assert state(editor) == ("Row only.", True)
        editor.save()
        assert (file_text(path), row_text(reg_id)) == ("Row only.", "Row only.")

    @pytest.mark.skipif(os.name == "nt" or os.geteuid() == 0, reason="needs file permissions")
    def test_a_read_only_file_describes_the_row(self, folder):
        path = write_flow(folder / "read_only.yaml", "Before.")
        reg_id = add_row(path)
        before = path.read_bytes()
        path.chmod(0o444)
        assert self.put(reg_id, description="Row only.").json()["description_in_file"] is False
        assert (path.read_bytes(), row_text(reg_id)) == (before, "Row only.")

        path.chmod(0o644)
        open_in_editor(path).save()
        assert (file_text(path), row_text(reg_id)) == ("Before.", "Before."), "the file is the truth"

    def test_the_answer_says_whether_the_file_took_the_description(self, folder):
        path = write_flow(folder / "answered.yaml")
        reg_id = add_row(path)
        assert self.put(reg_id, description="In both.").json()["description_in_file"] is True
        assert self.put(reg_id, name="answered again").json()["description_in_file"] is None
        path.unlink()
        assert self.put(reg_id, description="Row only.").json()["description_in_file"] is False

    @pytest.mark.parametrize(
        "name",
        [
            "legacy.flowfile",
            "broken.yaml",
            "no_flow.yaml",
            pytest.param("<kernel:abc>", marks=pytest.mark.skipif(os.name == "nt", reason="no file name on Windows")),
        ],
    )
    def test_a_file_that_is_no_flow_document_describes_the_row(self, folder, name):
        path = folder / name
        path.write_bytes(b"\x80\x04: [" if name != "no_flow.yaml" else b"just: text\n")
        before = path.read_bytes()
        reg_id = add_row(path)
        assert self.put(reg_id, description="Row only.").status_code == 200
        assert (path.read_bytes(), row_text(reg_id)) == (before, "Row only.")

    def test_a_rename_or_a_move_leaves_the_file_alone(self, folder, schema_id):
        path = write_flow(folder / "renamed.yaml")
        reg_id = add_row(path, "Older text.")
        before, stamp = path.read_bytes(), path.stat().st_mtime_ns
        assert self.put(reg_id, name="new name").status_code == 200
        assert self.put(reg_id, namespace_id=schema_id).json()["namespace_id"] == schema_id
        assert (path.read_bytes(), path.stat().st_mtime_ns, row_text(reg_id)) == (before, stamp, "Older text.")

    def test_too_long_or_a_taken_name_changes_nothing(self, folder, schema_id):
        path = write_flow(folder / "refused.yaml", "Before.")
        reg_id = add_row(path, "Before.")
        taken = write_flow(folder / "taken.yaml")
        client.post("/catalog/flows", json={"name": "taken", "flow_path": str(taken), "namespace_id": schema_id})
        before = path.read_bytes()
        too_long = self.put(reg_id, name="other", description="x" * (MAX_DESCRIPTION_LENGTH + 1))
        assert (too_long.status_code, too_long.json()["detail"]) == (
            422,
            "A flow description can hold at most 10,000 characters.",
        )
        assert self.put(reg_id, name="taken", namespace_id=schema_id, description="New.").status_code == 409
        assert (path.read_bytes(), row_text(reg_id)) == (before, "Before.")


def test_a_share_link_says_the_description_travels(folder):
    graph = open_flow(write_flow(folder / "shared.yaml", "Sums sales."))
    assert any("description travels in the link" in warning for warning in build_share_link(graph).warnings)
    graph.flow_settings.description = ""
    assert not any("description" in warning for warning in build_share_link(graph).warnings)
