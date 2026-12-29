"""Ask over a file and a catalog table, through the routes, on the session's worker, with a recorder at the provider:
the sentence comes from the result; no cell reaches a prompt with the data switch off; a restricted column never
does; an answer frame typed in by the model is refused; a run the clock stops is a timeout; Run again rewrites the
sentence from today's rows with no model call; approved metrics, other names and roles reach the prompt, a kept-back
column in none of them and no fact that names one, and what was sent and the metrics used are read back; an answer
column typed in goes back, also when a variable holds it; with values off a follow-up's earlier lines go with their
literals masked and its earlier assumptions not at all, and earlier lines naming a column kept back since are left
out; answers judged right over the same table are worked examples, never one naming a kept column; the same question
judged right is offered and asked again, never answered from it by itself; a share over a condition no row meets is
no number; a
count of a column with empty values goes back; a second try after no rows says what changed; code writes its own
notes; an assumption holding a number the code does not use goes back once, then is noted as left out; a reply in
words holding a number is not shown; the checks before the run; and the ask's call list offers no call it refuses.
Then each class the second review named: a zero over a value no row has however it is written, a script narrowed to
one name per step, the reader of the empty piece, the earliest empty step, the retry line after any refusal, a count
with empty values grouped or renamed, a join that repeats either side, a metric's aggregate and filter, the join
line's sides, Run again counting again, a head the answer is read from, a period relative to today, text of one
length, a pivot, the rows line, an example's source order, the notes' clock and a second try that only picks
columns after a grouping. The columns an answer used count for the sources its steps ran on, those a pivot, a top_k
or a unique names as text included."""

import ast
import functools
from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core.ai import record
from flowfile_core.assistant import ask, routes, sandbox
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantTask
from flowfile_core.flowfile.execution import registry
from tests.ai.fake_providers import LitellmRecorder, ScriptedProvider, fake_litellm
from tests.conftest import _client_as, closed_url
from tests.semantic.world import build_world, drop_world, say

SALES = pl.DataFrame(
    {
        "city": ["Qorvath", "Lindmere", "Qorvath", "Tessaly", "Lindmere"],
        "amount": [4817.25, 1296.5, 1000.0, 312.75, 7.5],
    }
)
CANARIES = ("Qorvath", "Lindmere", "Tessaly", "4817.25", "1296.5", "312.75")
REFERENCE = "Highest total first: Qorvath: 5,817.25, Lindmere: 1,304.00 and Tessaly: 312.75."
GOOD = (
    '```python\nanswer = sales.group_by(["city"]).agg(ff.col("amount").sum().alias("total"))'
    '.sort(["total"], descending=[True])\n```'
)
BAD_PART = 'typed = sales.with_columns(ff.col("city").cast(ff.Int64).alias("city_number"))\nanswer = typed'


@pytest.fixture(autouse=True)
def _setup(running_worker, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.delenv("FLOWFILE_AI_SEND_DATA", raising=False)


def _ask(client: TestClient, **body) -> dict:
    started = client.post("/ai/assistant/ask", json={"provider": "openai", **body})
    assert started.status_code == 200, started.text
    task = client.get(f"/ai/assistant/tasks/{started.json()['id']}")
    assert task.status_code == 200, task.text
    return task.json()


def test_a_question_over_a_file_is_answered_by_the_code_with_its_flow(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    recorder = fake_litellm(monkeypatch, [GOOD])

    task = _ask(client, question="Which city sold the most?", files=[str(path)], send_values=True)

    assert (task["status"], task["outcome"], task["label"]) == ("done", "answer", "new")
    assert task["sentence"] == REFERENCE
    totals = dict(SALES.group_by("city").agg(pl.col("amount").sum()).iter_rows())
    cells = [f for f in task["facts"] if f["kind"] == "cell" and f["column"] == "total"]
    assert len(cells) == 3
    for fact in cells:
        city, total = task["table"]["rows"][fact["row"]]
        assert total == pytest.approx(totals[city])
        assert fact["text"] == f"{totals[city]:,.2f}"
    [read] = task["tables"]
    assert read["path"].endswith("sales.csv") and repr(read["path"]) in task["code"] and "group_by" in task["code"]
    with get_db_context() as db:
        expires = db.query(AssistantTask).filter(AssistantTask.task_uuid == task["id"]).one().result_expires_at
    ahead = expires - datetime.now(UTC).replace(tzinfo=None)
    assert timedelta(hours=23, minutes=55) < ahead <= timedelta(hours=24)
    assert "Qorvath" in recorder.first_prompt() and "4817.25" in recorder.first_prompt()
    assert f"Today: {date.today().isoformat()}\n## Question" in recorder.first_prompt()


def test_with_the_data_switch_off_no_cell_reaches_a_prompt_even_through_a_failed_run(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    control = sandbox.run(f"import flowfile as ff\nsales = ff.read_csv({str(path)!r})\n{BAD_PART}\n", 1)
    assert control.error is not None and "Qorvath" in control.error

    for switch in ("left out", "person", "server"):
        recorder = fake_litellm(monkeypatch, [f"```python\n{BAD_PART}\n```", GOOD])
        if switch == "server":
            monkeypatch.setenv("FLOWFILE_AI_SEND_DATA", "0")
        said = {} if switch == "left out" else {"send_values": switch == "server"}
        task = _ask(client, question="Which city sold the most?", files=[str(path)], **said)

        assert len(recorder.calls) == 2
        assert not [canary for canary in CANARIES if canary in recorder.sent], switch
        assert task["sentence"] == REFERENCE


def test_a_file_reaches_the_prompt_by_its_name_only_while_the_script_reads_its_path(client, monkeypatch, tmp_path):
    folder = tmp_path / "Clients" / "AcmeCorp-confidential"
    folder.mkdir(parents=True)
    path = folder / "sales.csv"
    SALES.write_csv(path)
    echoed = "sales = ff.read_csv('sales.csv')"
    recorder = fake_litellm(monkeypatch, [f"```python\n{echoed}\n{BAD_PART}\n```", GOOD.replace("python\n", f"python\n{echoed}\n")])

    task = _ask(client, question="Which city sold the most?", files=[str(path)], send_values=False)

    assert len(recorder.calls) == 2 and task["sentence"] == REFERENCE
    assert f"{echoed}  # columns:" in recorder.first_prompt()
    assert "AcmeCorp" not in recorder.sent and "Clients" not in recorder.sent
    assert repr(str(path)) in task["code"] and task["code"].count("read_csv") == 1


def test_a_restricted_column_of_a_catalog_table_reaches_no_prompt(client, monkeypatch):
    world = build_world(owner_id=1)
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        reply = (
            '```python\nanswer = orders.group_by(["region"]).agg(ff.col("amount").sum().alias("total"))'
            '.sort(["total"], descending=[True])\n```'
        )
        recorder = fake_litellm(monkeypatch, [reply])

        task = _ask(client, question="Total amount per region?", table_ids=[world.orders_id], send_values=True)

        assert "West" in recorder.first_prompt()
        assert "CARDVAL" not in recorder.sent and "card_number" not in recorder.sent
        assert task["sentence"] == "Highest total first: West: 25.00, East: 12.00 and North: 3.00."
    finally:
        drop_world(world)


def test_a_follow_up_sends_the_earlier_question_and_code_never_its_result_and_says_what_changed(
    client, monkeypatch, tmp_path
):
    path = tmp_path / "orders.csv"
    pl.DataFrame(
        {
            "region": ["North", "South", "North", "South"],
            "month": ["2026-01", "2026-01", "2026-02", "2026-02"],
            "amount": [11.5, 22.25, 33.5, 44.25],
        }
    ).write_csv(path)
    by_region = (
        '```python\nanswer = orders.group_by(["region"]).agg(ff.col("amount").sum().alias("total"))'
        '.sort(["total"], descending=[True])\n```'
    )
    by_month = (
        '```python\nanswer = orders.group_by(["month"]).agg(ff.col("amount").sum().alias("total"))'
        '.sort(["total"], descending=[True])\n```'
    )
    recorder = fake_litellm(monkeypatch, [by_region, by_month])

    first = _ask(client, question="Total amount per region?", files=[str(path)], send_values=True)
    assert first["sentence"] == "Highest total first: South: 66.50 and North: 45.00."
    follow_up = _ask(client, question="now by month", files=[str(path)], follows=first["id"], send_values=True)

    prompt = next(m["content"] for m in recorder.calls[1] if m["role"] == "user")
    assert "Total amount per region?" in prompt and 'orders.group_by(["region"])' in prompt
    assert not [figure for figure in ("66.5", "45.0", "45.00") if figure in prompt]
    assert follow_up["follows"] == first["id"]
    assert follow_up["sentence"] == "Highest total first: 2026-02: 77.75 and 2026-01: 33.75."
    assert follow_up["changed"] == "Changed: grouped by month instead of region."


def _py(code: str) -> str:
    return f"```python\n{code}\n```"


def _repair_prompt(recorder: LitellmRecorder) -> str:
    return recorder.calls[1][-1]["content"]


def test_a_unique_over_some_columns_that_keeps_any_row_goes_back_to_the_model(client, monkeypatch, tmp_path):
    path = tmp_path / "products.csv"
    pl.DataFrame(
        {
            "category": ["Desk", "Desk", "Desk", "Lamp", "Lamp"],
            "product": ["Monitor arm", "Pen tray", "Desk mat", "Floor lamp", "Bulb"],
            "unit_price": [89.5, 4.25, 19.0, 120.0, 6.75],
        }
    ).write_csv(path)
    ranked = 'ranked = products.sort(["category", "unit_price"])\n'
    tail = '.sort(["category"]).select(["category", "product", "unit_price"])'
    recorder = fake_litellm(
        monkeypatch,
        [
            _py(f'{ranked}answer = ranked.unique(["category"]){tail}'),
            _py(f'{ranked}answer = ranked.unique(["category"], keep="first"){tail}'),
        ],
    )

    task = _ask(client, question="cheapest product in each category", files=[str(path)])

    assert len(recorder.calls) == 2
    assert 'keep="first"' in _repair_prompt(recorder)
    assert task["sentence"] == "Lowest unit_price first: Desk / Pen tray: 4.25 and Lamp / Bulb: 6.75."


def test_a_total_over_no_matching_rows_is_no_number_and_a_count_is_0_with_the_empty_step(
    client, monkeypatch, tmp_path
):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    big = 'big = sales.filter(ff.col("amount") > 100000)\n'
    step = "No rows left after `big = sales.filter(ff.col('amount') > 100000)`, so the count is 0."
    measures = ('ff.col("amount").sum().alias("revenue")', 'ff.col("city").count().alias("orders")')
    for measure, last_line in [(m, "") for m in measures] + [(measures[1], "\nanswer")]:
        reply = _py(f"{big}answer = big.group_by([]).agg({measure}){last_line}")
        recorder = fake_litellm(monkeypatch, [reply])

        task = _ask(client, question="What did we sell above 100,000?", files=[str(path)])

        assert len(recorder.calls) == 1 and "group_by" in task["code"]
        if measure == measures[0]:
            assert (task["outcome"], task["reason"], task["sentence"], task["table"]) == (
                "abstain",
                "no_rows_match",
                None,
                None,
            )
        else:
            assert (task["outcome"], task["sentence"], task["notes"]) == (
                "answer",
                "orders is 0.",
                [{"kind": "empty", "text": step}, {"kind": "filter", "text": "Only rows where amount is more than 100000."}],
            ), last_line


def test_rows_cut_by_head_and_then_grouped_need_an_assumption(client, monkeypatch, tmp_path):
    orders, customers = tmp_path / "orders.csv", tmp_path / "customers.csv"
    pl.DataFrame({"customer_id": [1, 2, 3, 3, 4, 5], "amount": [50.0, 40.0, 30.0, 35.0, 500.0, 300.0]}).write_csv(
        orders
    )
    pl.DataFrame({"customer_id": [1, 2, 3, 4, 5], "country": ["Peru", "Peru", "Chile", "Spain", "Japan"]}).write_csv(
        customers
    )
    top = (
        'by_customer = orders.group_by(["customer_id"]).agg(ff.col("amount").sum().alias("spend"))\n'
        'biggest = by_customer.sort(["spend"], descending=[True]).head(2)\n'
        'with_country = biggest.join(customers, left_on="customer_id", right_on="customer_id", how="left")\n'
    )
    grouped = (
        'answer = with_country.group_by(["country"]).agg(ff.col("spend").sum().alias("total_spent"))'
        '.sort(["total_spent"], descending=[True])'
    )
    said = "# Assumes: the biggest spenders are the 2 customers who spent the most\n"
    recorder = fake_litellm(monkeypatch, [_py(top + grouped), _py(top + said + grouped)])

    task = _ask(client, question="where do our biggest spenders come from?", files=[str(orders), str(customers)])

    assert len(recorder.calls) == 2 and "# Assumes:" in _repair_prompt(recorder)
    assert [a["text"] for a in task["assumptions"]] == ["the biggest spenders are the 2 customers who spent the most"]
    assert task["sentence"] == "Highest total_spent first: Spain: 500.00 and Japan: 300.00."


def test_a_column_of_another_frame_is_named_in_the_repair_with_the_join_it_needs(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    frames = (
        'top = sales.group_by([]).agg(ff.col("amount").max().alias("top_revenue"))\n'
        'total = sales.group_by([]).agg(ff.col("amount").sum().alias("total_revenue"))\n'
    )
    share = '.with_columns((ff.col("top_revenue") / ff.col("total_revenue") * 100).alias("top_share"))'
    recorder = fake_litellm(
        monkeypatch,
        [
            _py(f'{frames}answer = top{share}.select(["top_share"])'),
            _py(f'{frames}both = top.join(total, how="cross")\nanswer = both{share}.select(["top_share"])'),
        ],
    )

    task = _ask(client, question="what share of revenue is the biggest sale?", files=[str(path)])

    repair = _repair_prompt(recorder)
    assert "`total_revenue`" in repair and 'how="cross"' in repair
    assert task["sentence"] == "top_share is 64.80."


def test_an_answer_frame_the_model_types_in_is_refused(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    made_up = [_py(f'answer = ff.{name}({{"total_amount": [1234]}})') for name in ("DataFrame", "LazyFrame")]
    recorder = fake_litellm(monkeypatch, made_up)

    task = _ask(client, question="What is the total amount?", files=[str(path)])

    assert (task["outcome"], task["reason"], task["sentence"], task["table"]) == (
        "refused",
        "sandbox_refused",
        None,
        None,
    )
    assert "ff.LazyFrame" in task["detail"] and "ff.DataFrame" in _repair_prompt(recorder)


def test_a_run_the_sandbox_clock_stops_is_a_timeout_with_no_repair_round(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    recorder = fake_litellm(monkeypatch, [GOOD, GOOD])
    run = sandbox.run

    def stopped_once_the_model_writes(code, user_id, **kwargs):
        if "answer =" in code:
            monkeypatch.setattr(sandbox, "WALL_SECONDS", 0.0)
        return run(code, user_id, **kwargs)

    monkeypatch.setattr(sandbox, "run", stopped_once_the_model_writes)

    task = _ask(client, question="Which city sold the most?", files=[str(path)])

    assert (task["outcome"], task["reason"], task["sentence"]) == ("abstain", "timeout", None)
    assert "was stopped" in task["detail"] and len(recorder.calls) == 1


def test_a_worker_that_cannot_be_reached_ends_an_ask_and_a_profile_with_a_reason_of_its_own(
    client, monkeypatch, tmp_path
):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    recorder = fake_litellm(monkeypatch, [GOOD, GOOD])
    worker, run = registry.backend(registry.WORKER_BACKEND_ID), sandbox.run

    def worker_gone_once_the_model_writes(code, user_id, **kwargs):
        if "answer =" in code:
            monkeypatch.setattr(worker, "url", closed_url())
        return run(code, user_id, **kwargs)

    monkeypatch.setattr(sandbox, "run", worker_gone_once_the_model_writes)
    headline = "Flowfile's worker, which reads the data, could not be reached."

    # the first ask's model flow meets the closed worker, the second ask's source read before any model call
    asked = [_ask(client, question="Which city sold the most?", files=[str(path)]) for _ in range(2)]
    started = client.post("/ai/assistant/profile", json={"provider": "openai", "file": str(path)})
    profiled = client.get(f"/ai/assistant/tasks/{started.json()['id']}").json()

    for task in [*asked, profiled]:
        assert (task["outcome"], task["reason"], task["sentence"]) == ("abstain", "worker_unreachable", None)
        assert (task["message"], task["next_step"]) == (headline, "Check that it is running, then ask again.")
        assert "Could not reach the worker" in task["detail"]
    assert len(recorder.calls) == 1


def test_run_again_writes_the_sentence_from_todays_rows_without_a_model_call(client, monkeypatch, tmp_path, new_user):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    recorder = fake_litellm(monkeypatch, [GOOD])
    task = _ask(client, question="Which city sold the most?", files=[str(path)])
    assert task["sentence"] == REFERENCE
    pl.DataFrame({"city": ["Tessaly", "Qorvath"], "amount": [900.5, 100.25]}).write_csv(path)

    again = client.post(f"/ai/assistant/tasks/{task['id']}/rerun")

    assert again.status_code == 200, again.text
    assert again.json()["sentence"] == "Highest total first: Tessaly: 900.50 and Qorvath: 100.25."
    assert len(recorder.calls) == 1
    with get_db_context() as db:
        row = db.query(AssistantTask).filter_by(task_uuid=task["id"]).one()
        row.status = "running"
        db.commit()
    assert client.post(f"/ai/assistant/tasks/{task['id']}/rerun").status_code == 409
    with get_db_context() as db:
        row = db.query(AssistantTask).filter_by(task_uuid=task["id"]).one()
        row.status, row.owner_id = "done", new_user(db)
        db.commit()
    assert client.post(f"/ai/assistant/tasks/{task['id']}/rerun").status_code == 404


def _proposed(client: TestClient, namespace_id: int, *proposals: dict) -> None:
    stored = client.post(f"/catalog/namespaces/{namespace_id}/semantic-model/proposals", json={"proposals": proposals})
    assert stored.status_code == 200, stored.text


def test_approved_metrics_other_names_and_roles_reach_the_prompt_and_what_went_is_recorded(client, monkeypatch):
    world = build_world(owner_id=1)
    try:
        email_type = f"type:{world.catalog}_email"
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        say(world.field("orders", "amount"), "description", "Net amount in euros, never the card_number total")
        say(world.dataset("orders"), "description", "One row per order. card_number CARDVAL-0001 is the test card")
        say(world.field("orders", "region"), "role", "category")
        say(world.field("orders", "region"), "label", "Sales region")
        say(world.field("orders", "region"), "synonyms", ["territory"])
        say(world.dataset("orders"), "ai_instructions", "Leave out the North region unless it is asked for")
        say(email_type, "description", "An email address")
        say(email_type, "label", "E-mail")
        say(world.field("customers", "email"), "semantic_type", email_type.removeprefix("type:"))
        metric = {"kind": "metric", "table_id": world.orders_id}
        _proposed(
            client,
            world.sales_id,
            metric | {"name": "revenue", "expression": "SUM(amount)", "filter": "region <> 'North'",
                      "description": "Revenue of the regions we serve", "synonyms": ["turnover"]},
            metric | {"name": "cards_seen", "expression": "COUNT(card_number)"},
        )  # fmt: skip
        join = {"from_columns": ["customer_id"], "to_columns": ["customer_id"]}
        _proposed(
            client,
            world.catalog_id,
            {"kind": "join", "name": "orders_customers", "from_table_id": world.orders_id,
             "to_table_id": world.customers_id, **join},
        )  # fmt: skip
        served = 'served = orders.filter(ff.col("region") != "North")\n'
        total = 'answer = served.group_by([]).agg(ff.col("amount").sum().alias("revenue"))'
        declined = '{"no_metric": true, "why": "Not this time."}'
        recorder = fake_litellm(monkeypatch, [declined, _py(f"{served}# Uses: revenue, cards_seen\n{total}")])

        tables = [world.orders_id, world.customers_id]
        task = _ask(client, question="What is our turnover?", table_ids=tables, send_values=True)

        prompt = next(m["content"] for m in recorder.calls[1] if m["role"] == "user")
        assert (
            "- metric revenue on orders: Revenue of the regions we serve; expression: SUM(amount); "
            "filter: region <> 'North'; also called: turnover"
        ) in prompt
        assert "- orders.region: role: Group by (a label to split a number by); also called: Sales region, territory" in (
            prompt
        )
        assert "Net amount in euros" not in prompt and "One row per order" not in prompt
        assert "- orders: instructions: Leave out the North region unless it is asked for" in prompt
        assert "- customers.email: An email address; also called: E-mail" in prompt
        assert "- join: orders.customer_id = customers.customer_id" in prompt
        assert "card_number" not in recorder.sent and "cards_seen" not in recorder.sent
        assert "CARDVAL" not in recorder.sent and "<kept back>" not in recorder.sent
        assert task["sentence"] == "revenue is 37.00."
        # the columns the code read, not the "revenue" it made; the declined metric menu's facts still count
        assert task["sent"] == {
            "level": "values",
            "sources": [
                {"name": world.key("orders"), "kind": "table", "columns": 4, "rows_sampled": 6, "columns_kept_back": 1,
                 "used": ["amount", "region"]},
                {"name": world.key("customers"), "kind": "table", "columns": 3, "rows_sampled": 3, "columns_kept_back": 0},
            ],
            "facts": {
                "descriptions": 2,
                "roles": 1,
                "joins": [["orders", "customers"]],
                "metrics": ["revenue"],
                "instructions": 1,
                "other_names": 5,
                "kept_back": 4,
            },
            "calls": ["metric", "ask"],
            "on_device": False,
        }
        assert task["uses"] == ["revenue"]
    finally:
        drop_world(world)


def test_an_answer_column_made_from_no_column_goes_back_to_the_model(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    totals = 'totals = sales.group_by([]).agg(ff.col("amount").sum().alias("total"))\n'
    typed = 'answer = totals.with_columns(ff.lit(7432.0).alias("total")).select(["total"])'
    computed = 'answer = totals.with_columns((ff.col("total") / 100).alias("hundreds")).select(["hundreds"])'
    recorder = fake_litellm(monkeypatch, [_py(totals + typed), _py(totals + computed)])

    task = _ask(client, question="What is the total amount, in hundreds?", files=[str(path)])

    repair = _repair_prompt(recorder)
    assert len(recorder.calls) == 2 and "`total`" in repair and "ff.lit" in repair
    assert task["sentence"] == "hundreds is 74.34."
    named = 'keep = ["total"]\nanswer = totals.select(keep)'
    held = 'rev = ff.col("amount").sum().alias("total")\nanswer = sales.group_by([]).agg(rev)'
    assert ask._checked(totals + named) is None and ask._checked(held) is None


def test_a_value_typed_in_behind_a_variable_is_followed_and_refused():
    totals = 'totals = sales.group_by([]).agg(ff.col("amount").sum().alias("total"))\n'
    wrapped = 'v = ff.lit(7432.0)\ncols = [v.alias("total")]\nanswer = totals.select(cols)'
    twice = 'v = ff.col("amount").sum()\nv = ff.lit(7432.0)\nanswer = totals.with_columns(total=v).select(["total"])'

    refused = ask._TYPED_IN.format(name="total")
    assert ask._checked(totals + wrapped) == (refused, 3)
    assert ask._checked(totals + twice) == (refused, 4)


def test_a_used_column_counts_only_for_the_sources_its_step_ran_on():
    top = (
        'by_customer = sales.group_by(["customer_id"]).agg(ff.col("amount").sum().alias("total_amount"))\n'
        'answer = by_customer.sort("total_amount", descending=True).head(10)'
    )
    joined = 'answer = sales.join(customers, on="customer_id").group_by("segment").agg(ff.col("amount").sum())'
    shared = 'answer = sales.join(customers, on="customer_id"{how}).group_by("{by}").agg(ff.col("amount").sum())'
    cast_key = 'answer = sales.join(customers, left_on=ff.col("cust_id").cast(ff.Int64), right_on="customer_id")'
    mixed = (
        'answer = sales.join(customers, left_on=[ff.col("cust_id").cast(ff.Int64), "region"], '
        'right_on=["customer_id", "region"])'
    )
    sources = [
        ask._Source(
            "sales",
            "",
            {},
            columns=[("customer_id", "Int64"), ("cust_id", "String"), ("amount", "Float64"), ("region", "String")],
        ),
        ask._Source("customers", "", {}, columns=[("customer_id", "Int64"), ("segment", "String"), ("region", "String")]),
    ]
    expected = (
        (top, [["customer_id", "amount"], None]),
        (joined, [["customer_id", "amount"], ["customer_id", "segment"]]),
        (shared.format(how="", by="region"), [["customer_id", "amount", "region"], ["customer_id"]]),
        (shared.format(how=', how="semi"', by="region"), [["customer_id", "amount", "region"], ["customer_id"]]),
        (shared.format(how=', how="left"', by="region_right"), [["customer_id", "amount"], ["customer_id", "region"]]),
        (cast_key, [["cust_id"], ["customer_id"]]),
        (mixed, [["cust_id", "region"], ["customer_id", "region"]]),
    )
    for part, used in expected:
        sent = record.Sent(sources=[{"name": "sales"}, {"name": "customers"}])
        listed = {s.var: {name for name, _ in s.columns} for s in sources}
        ask._with_used(sent, sources, ask._columns_used(part, listed))
        assert [source.get("used") for source in sent.sources] == used


def test_a_select_drop_or_rename_before_a_join_decides_whose_column_a_name_is():
    listed = {"orders": {"store_id", "amount", "region"}, "stores": {"store_id", "region", "manager"}}
    grouped = '\nanswer = joined.group_by(["region"]).agg(ff.col("amount").sum().alias("total"))'
    joined = 'joined = slim.join(stores, on="store_id", how="left")'
    expected = {
        'slim = orders.select(["store_id", "amount"])': {"orders": ["store_id", "amount"]},
        'slim = orders.drop("region")': {"orders": ["store_id", "amount"]},
        'slim = orders.rename({"region": "area"})': {"orders": ["store_id", "amount"]},
        'slim = orders.select("store_id", "amount", ff.col("region").alias("zone"))': {
            "orders": ["store_id", "amount", "region"]
        },
        "slim = orders": {"orders": ["store_id", "region", "amount"]},
    }
    for step, used in expected.items():
        found = ask._columns_used(f"{step}\n{joined}{grouped}", listed)
        assert sorted(found["orders"]) == sorted(used["orders"]), step
        assert found["stores"] == (["store_id", "region"] if step != "slim = orders" else ["store_id"]), step


def test_columns_named_as_text_in_a_pivot_a_top_k_and_a_unique_are_used():
    part = (
        'wide = sales.pivot("region", index="month", values="amount", aggregate_function="sum")\n'
        'top = sales.top_k(3, by="price")\n'
        'answer = sales.unique(subset=["city"], keep="first")'
    )
    listed = {"sales": {"region", "month", "amount", "price", "city"}}
    assert ask._columns_used(part, listed) == {"sales": ["region", "month", "amount", "price", "city"]}


def test_with_values_off_a_follow_up_sends_the_earlier_lines_with_their_literals_masked(client, monkeypatch, tmp_path):
    path = tmp_path / "orders.csv"
    regions = {"region": ["Qorvath", "Lindmere", "Qorvath"], "month": ["2026-01", "2026-01", "2026-02"]}
    pl.DataFrame({**regions, "amount": [1.5, 2.0, 4.0]}).write_csv(path)
    one_region = (
        'kept = orders.filter(ff.col("region") == "Qorvath")\n'
        'answer = kept.group_by(["month"]).agg(ff.col("amount").sum().alias("total")).sort(["total"], descending=[True])'
    )
    every_region = 'answer = orders.group_by(["month"]).agg(ff.col("amount").sum().alias("total"))'
    recorder = fake_litellm(monkeypatch, [_py(one_region), _py(every_region)])
    first = _ask(client, question="Total per month for our biggest region?", files=[str(path)], send_values=True)

    _ask(client, question="now for every region", files=[str(path)], follows=first["id"], send_values=False)

    prompt = next(m["content"] for m in recorder.calls[1] if m["role"] == "user")
    assert "Total per month for our biggest region?" in prompt and "ff.col('region') == <value>" in prompt.replace('"', "'")
    assert "Qorvath" not in prompt


def test_with_values_off_a_follow_up_keeps_the_earlier_literals_for_the_on_device_model_only(
    client, monkeypatch, tmp_path
):
    path = tmp_path / "orders.csv"
    regions = {"region": ["Qorvath", "Lindmere", "Qorvath"], "month": ["2026-01", "2026-01", "2026-02"]}
    pl.DataFrame({**regions, "amount": [1.5, 2.0, 4.0]}).write_csv(path)
    one_region = (
        'kept = orders.filter(ff.col("region") == "Qorvath")\n'
        'answer = kept.group_by(["month"]).agg(ff.col("amount").sum().alias("total")).sort(["total"], descending=[True])'
    )
    every_region = 'answer = orders.group_by(["month"]).agg(ff.col("amount").sum().alias("total"))'
    prompts = {}
    for name in ("local", "openai"):
        model = ScriptedProvider([_py(one_region), _py(every_region)])
        model.name = name
        monkeypatch.setattr(routes, "resolve", lambda *_a, _model=model, **_k: _model)
        first = _ask(client, question="Total per month for our biggest region?", files=[str(path)], send_values=True)
        _ask(client, question="now for every region", files=[str(path)], follows=first["id"], send_values=False)
        prompts[name] = next(m.content for m in model.calls[1] if m.role == "user")
    assert "ff.col('region') == 'Qorvath'" in prompts["local"].replace('"', "'")
    assert "ff.col('region') == <value>" in prompts["openai"].replace('"', "'") and "Qorvath" not in prompts["openai"]


def test_a_follow_up_sends_no_earlier_assumption_with_values_off_nor_earlier_lines_naming_a_column_kept_back_since(
    client, monkeypatch
):
    world = build_world(owner_id=1)
    try:
        one_card = (
            "# Assumes: the biggest region is West\n"
            'one = orders.filter(ff.col("card_number") == "CARDVAL-0001")\n'
            'answer = one.group_by([]).agg(ff.col("amount").sum().alias("total"))'
        )
        every = 'answer = orders.group_by([]).agg(ff.col("amount").sum().alias("total"))'
        recorder = fake_litellm(monkeypatch, [_py(one_card), _py(every), _py(every)])
        tables = [world.orders_id]
        first = _ask(client, question="What did the first card spend?", table_ids=tables, send_values=True)
        assert first["outcome"] == "answer", first

        _ask(client, question="and every card?", table_ids=tables, follows=first["id"], send_values=False)
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        _ask(client, question="and every card?", table_ids=tables, follows=first["id"], send_values=True)

        values_off, kept_since = (next(m["content"] for m in recorder.calls[i] if m["role"] == "user") for i in (1, 2))
        assert "ff.col('card_number') == <value>" in values_off.replace('"', "'")
        assert "Earlier assumptions" not in values_off and "West" not in values_off
        assert "The earlier lines are left out." in kept_since
        assert "card_number" not in kept_since and "CARDVAL" not in kept_since and "biggest region" not in kept_since
    finally:
        drop_world(world)


def _signed_in(new_user):
    """A client signed in as a user of the test's own, so no other test's answers count as theirs."""
    with get_db_context() as db:
        owner = new_user(db)
        db.commit()
    return _client_as(owner, f"asker_{owner}", is_admin=False)


def _judged_right(client: TestClient, task: dict) -> None:
    given = client.post(f"/ai/assistant/tasks/{task['id']}/verdict", json={"verdict": "right"})
    assert given.status_code == 200, given.text


def test_answers_judged_right_over_the_same_table_are_worked_examples_never_one_naming_a_kept_column(
    monkeypatch, new_user
):
    world = build_world(owner_id=1)
    signed_in = _signed_in(new_user)
    client = next(signed_in)
    try:
        west = (
            'big = orders.filter(ff.col("region") == "West")\n'
            'answer = big.group_by([]).agg(ff.col("amount").sum().alias("total"))'
        )
        cards = 'answer = orders.group_by(["region"]).agg(ff.col("card_number").count().alias("cards")).sort(["cards"])'
        fake_litellm(monkeypatch, [_py(west), _py(cards)])
        for question in ("What did our biggest region sell?", "How many cards per region?"):
            task = _ask(client, question=question, table_ids=[world.orders_id], send_values=True)
            assert task["outcome"] == "answer", task
            _judged_right(client, task)
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        counted = 'answer = orders.group_by(["region"]).agg(ff.col("order_id").count().alias("orders"))'
        recorder = fake_litellm(monkeypatch, [_py(counted)])

        task = _ask(client, question="How many orders per region?", table_ids=[world.orders_id], send_values=False)

        prompt = recorder.first_prompt()
        assert "## Worked examples\nQuestion: What did our biggest region sell?" in prompt
        assert "ff.col('region') == <value>" in prompt.replace('"', "'") and "West" not in prompt
        assert "How many cards per region?" not in prompt and "card_number" not in recorder.sent
        assert (task["examples_used"], task["checked_before"]) == (1, None)
    finally:
        signed_in.close()
        drop_world(world)


def test_the_same_question_judged_right_is_offered_and_asked_again_never_answered_from_it(
    monkeypatch, tmp_path, new_user
):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    signed_in = _signed_in(new_user)
    client = next(signed_in)
    try:
        recorder = fake_litellm(monkeypatch, [GOOD, GOOD])
        first = _ask(client, question="Which city sold the most?", files=[str(path)], send_values=True)
        assert first["sentence"] == REFERENCE and first["checked_before"] is None
        _judged_right(client, first)
        judged_at = client.get(f"/ai/assistant/tasks/{first['id']}").json()["verdict"]["at"]
        pl.DataFrame({"city": ["Tessaly", "Qorvath"], "amount": [900.5, 100.25]}).write_csv(path)

        again = _ask(client, question="  which city SOLD the most? ", files=[str(path)], send_values=True)

        assert len(recorder.calls) == 2 and again["sent"]["calls"] == ["ask"] and "reused" not in again
        assert again["sentence"] == "Highest total first: Tessaly: 900.50 and Qorvath: 100.25."
        assert again["checked_before"] == {"task_id": first["id"], "judged_at": judged_at}
    finally:
        signed_in.close()


ORDERS = pl.DataFrame(
    {
        "city": ["Qorvath", "Lindmere", "Qorvath", "Tessaly"],
        "status": ["paid", "paid", "cancelled", "paid"],
        "amount": [40.0, 25.0, 10.0, 5.0],
    }
)


def test_a_share_or_a_total_over_a_condition_no_row_meets_is_no_number(client, monkeypatch, tmp_path):
    path = tmp_path / "orders.csv"
    ORDERS.write_csv(path)
    share = (
        'flagged = orders.with_columns(ff.when(ff.col("status") == "refunded").then(1).otherwise(0).alias("r"))\n'
        'answer = flagged.group_by([]).agg(ff.col("r").mean().alias("refunded_share"))'
    )
    of_total = (
        'part = orders.filter(ff.col("status") == "refunded").group_by([]).agg(ff.col("amount").sum().alias("part"))\n'
        'total = orders.group_by([]).agg(ff.col("amount").sum().alias("total"))\n'
        'both = total.join(part, how="cross")\n'
        'shared = both.with_columns((ff.col("part") / ff.col("total")).alias("refunded_share"))\n'
        'answer = shared.select(["refunded_share"])'
    )
    for reply in (share, of_total):
        recorder = fake_litellm(monkeypatch, [_py(reply)])

        task = _ask(client, question="What share of orders was refunded?", files=[str(path)])

        assert (task["outcome"], task["reason"], task["sentence"]) == ("abstain", "no_rows_match", None), reply
        assert len(recorder.calls) == 1


def test_a_count_of_a_column_with_empty_values_goes_back_to_the_model(client, monkeypatch, tmp_path):
    path = tmp_path / "customers.csv"
    pl.DataFrame({"customer_id": [1, 2, 3, 4], "email": ["a@x.org", None, "c@x.org", None]}).write_csv(path)
    missing = 'missing = customers.filter(ff.col("email").is_null())\n'
    recorder = fake_litellm(
        monkeypatch,
        [
            _py(f'{missing}answer = missing.group_by([]).agg(ff.col("email").count().alias("without_email"))'),
            _py(f'{missing}answer = missing.group_by([]).agg(ff.col("customer_id").count().alias("without_email"))'),
        ],
    )

    task = _ask(client, question="How many customers have no email?", files=[str(path)])

    repair = _repair_prompt(recorder)
    assert len(recorder.calls) == 2 and "`email`" in repair and "is_not_null" in repair
    assert task["sentence"] == "without_email is 2."


def test_an_answer_found_on_a_second_try_after_no_rows_says_what_changed(client, monkeypatch, tmp_path):
    path = tmp_path / "orders.csv"
    ORDERS.write_csv(path)
    per_city = 'group_by(["city"]).agg(ff.col("amount").sum().alias("revenue")).sort(["revenue"], descending=[True])'
    recorder = fake_litellm(
        monkeypatch,
        [
            _py(f'refunded = orders.filter(ff.col("status") == "refunded")\nanswer = refunded.{per_city}'),
            _py(f"answer = orders.{per_city}"),
        ],
    )

    task = _ask(client, question="Revenue per city for refunded orders?", files=[str(path)])

    assert len(recorder.calls) == 2 and task["outcome"] == "answer"
    assert task["notes"] == [{"kind": "retry", "text": "The first try matched no rows. Changed since: filter removed."}]


def test_code_notes_say_the_sheet_read_the_rows_covered_the_join_and_a_join_that_adds_rows(
    client, monkeypatch, tmp_path
):
    from xlsxwriter import Workbook

    workbook, items = tmp_path / "orders.xlsx", tmp_path / "items.csv"
    with Workbook(str(workbook)) as book:
        pl.DataFrame({"order_id": [1, 2, 3], "amount": [10.5, 20.25, 30.75]}).write_excel(book, worksheet="2024")
        pl.DataFrame({"order_id": [9], "amount": [99.0]}).write_excel(book, worksheet="2025")
    pl.DataFrame({"order_id": [1, 1, 2, 2, 3, 3], "sku": ["a", "b", "c", "d", "e", "f"]}).write_csv(items)
    reply = (
        "top = orders.head(2)\n"
        'joined = top.join(items, left_on="order_id", right_on="order_id", how="left")\n'
        "# Assumes: the answer covers the first 2 orders\n"
        'answer = joined.group_by([]).agg(ff.col("amount").sum().alias("total_amount"))'
    )
    fake_litellm(monkeypatch, [_py(reply)])

    task = _ask(client, question="What is the total amount?", files=[str(workbook), str(items)])

    assert task["sentence"] == "total_amount is 61.50."
    assert [(n["kind"], n["text"]) for n in task["notes"]] == [
        ("sheet", "Read the first sheet of orders.xlsx, '2024'."),
        ("rows", "Covers only the first 2 rows of orders."),
        ("join", "Joined orders to items on order_id = order_id (not an approved join)."),
        ("fan_out", "This join repeats rows of top: 4 rows for 2."),
    ]


def test_an_assumption_holding_a_number_the_code_does_not_use_goes_back_once_then_is_noted_as_left_out(
    client, monkeypatch, tmp_path
):
    path = tmp_path / "orders.csv"
    ORDERS.write_csv(path)
    reply = _py(
        'paid = orders.filter(ff.col("status") == "paid")\n'
        "# Assumes: only paid orders count, as over the last 30 days\n"
        'answer = paid.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    )
    recorder = fake_litellm(monkeypatch, [reply, reply])

    task = _ask(client, question="What did paid orders bring in?", files=[str(path)])

    repair = _repair_prompt(recorder)
    assert len(recorder.calls) == 2 and f"line 2 of your lines: {ask._ASSUMPTION_UNSHOWN}" in repair
    assert (task["sentence"], task["assumptions"]) == ("total is 70.00.", [])
    assert task["notes"] == [
        {"kind": "filter", "text": "Only rows where status is paid."},
        {"kind": "retry", "text": "The first try was sent back for its `# Assumes:` line. The steps are the same."},
        {"kind": "assumption", "text": ask._ASSUMPTION_LEFT_OUT},
    ]


def test_an_answer_in_words_holding_a_number_the_data_block_does_not_hold_is_not_shown(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    fake_litellm(monkeypatch, ['```json\n{"answer": "The total revenue is 1,234,567.89 across 5,000 orders."}\n```'])

    task = _ask(client, question="What is our revenue?", files=[str(path)])

    assert (task["outcome"], task["reason"], task["model_said"]) == ("abstain", "model_cannot", None)


def test_a_question_only_the_names_answer_ends_in_words_with_no_flow_and_is_never_an_example(
    monkeypatch, tmp_path, new_user
):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    named = "sales.csv has city (String) and amount (Float64)."
    signed_in = _signed_in(new_user)
    client = next(signed_in)
    try:
        recorder = fake_litellm(monkeypatch, [f'```json\n{{"names": "{named}"}}\n```', GOOD])
        task = _ask(client, question="What columns do I have?", files=[str(path)], send_values=True)

        assert (task["status"], task["outcome"], task["reason"], task["message"]) == ("done", "explanation", None, None)
        assert task["model_said"] == {"text": named, "model_written": True}
        assert (task["code"], task["table"], task["sentence"], task["notes"]) == (None, None, None, [])
        assert len(recorder.calls) == 1 and task["sent"]["calls"] == ["ask"]
        assert client.post(f"/ai/assistant/tasks/{task['id']}/open").status_code == 404
        assert client.post(f"/ai/assistant/tasks/{task['id']}/rerun").status_code == 404
        listed = client.get("/ai/records").json()["records"]
        assert [(r["outcome"], r["sentence"], r["message"]) for r in listed if r["id"] == task["id"]] == [
            ("explanation", None, None)
        ]
        _judged_right(client, task)

        again = _ask(client, question="What columns do I have?", files=[str(path)], send_values=True)

        assert (again["checked_before"], again["examples_used"]) == (None, 0)
        assert "## Worked examples" not in recorder.calls[1][-1]["content"]
    finally:
        signed_in.close()


def test_a_names_reply_may_count_the_columns_and_one_holding_another_number_is_no_answer(client, monkeypatch, tmp_path):
    taken = ask._numbers_in(str(tmp_path))
    width = next(n for n in range(3, 26) if n not in taken)
    path = tmp_path / "wide.csv"
    pl.DataFrame({f"col_{chr(97 + i)}": [1] for i in range(width)}).write_csv(path)
    counted = f"wide.csv has {width} columns, col_a to col_{chr(96 + width)}, each Int64."
    fake_litellm(monkeypatch, [f'{{"names": "{counted}"}}', '{"names": "col_a holds values up to 9876.5."}'])

    shown = _ask(client, question="How many columns are there?", files=[str(path)])
    held = _ask(client, question="How many columns are there?", files=[str(path)])

    assert (shown["outcome"], shown["reason"], shown["model_said"]["text"]) == ("explanation", None, counted)
    assert (held["outcome"], held["reason"], held["model_said"]) == ("abstain", "names_not_shown", None)
    assert held["message"] == ask.REASONS["names_not_shown"][0]


def test_a_frame_assigned_after_answer_is_refused():
    totals = 'x = sales.group_by([]).agg(ff.col("amount").sum().alias("s"))\n'

    assert ask._checked(totals + 'result = x.with_columns(ff.lit(42).alias("total")).select(["total"])') == (
        ask._ANSWER_LAST,
        2,
    )


def test_rows_taken_at_random_are_a_row_cut_and_the_ask_offers_no_call_it_refuses():
    sampled = 'some = orders.sample(100)\nanswer = some.group_by([]).agg(ff.col("amount").sum().alias("total"))'

    assert ask._checked(sampled) == (ask._CUT_UNSAID, 2)
    calls = ask.system_prompt().split("## Available calls", 1)[1]
    for refused in ("- .sample(", "ff.read_csv", "ff.read_excel", "ff.scan_parquet", "ff.from_raw_data", "ff.len,"):
        assert refused not in calls, refused
    assert '- .unique(["a"], keep="first")\n' in calls and '- .unique(["a"])\n' not in calls
    assert "ff.col, ff.lit, ff.when" in calls


def test_a_text_column_compared_by_order_with_text_is_refused():
    recent = (
        'recent = customers.filter(ff.col("signup") >= "2025-1-1")\n'
        'answer = recent.group_by([]).agg(ff.col("customer_id").count().alias("signups"))'
    )
    refused = (ask._TEXT_ORDER.format(name="signup", op=">="), 1)

    assert ask._checked(recent, frozenset({"signup"})) == refused
    assert ask._checked(recent.replace('"2025-1-1"', 'ff.lit("2025-1-1")'), frozenset({"signup"})) == refused
    assert ask._checked(recent) is None


def test_a_first_or_last_row_kept_from_a_frame_not_sorted_first_is_refused():
    kept = 'answer = products.unique(["category"], keep="first")'
    latest = 'answer = customers.group_by(["segment"]).agg(ff.col("signup").last().alias("latest_signup"))'
    joined = 'ranked = products.sort(["price"]).join(stock, on="sku")\n' + kept.replace("products", "ranked")

    assert ask._checked(kept) == (ask._UNSORTED.format(call="unique"), 1)
    assert ask._checked(latest) == (ask._UNSORTED.format(call="last"), 1)
    assert ask._checked(joined) == (ask._UNSORTED.format(call="unique"), 2)
    assert ask._checked(f'ranked = products.sort(["price"])\n{kept.replace("products", "ranked")}') is None


def test_a_value_typed_into_a_frame_the_answer_is_not_built_from_is_not_refused():
    totals = 'totals = sales.group_by([]).agg(ff.col("amount").sum().alias("total"))\n'
    other = 'other = sales.with_columns(ff.lit(1).alias("total"))\n'

    assert ask._checked(totals + other + 'answer = totals.select(["total"])') is None


def test_a_number_in_a_column_name_does_not_back_an_assumption():
    named = 'top = orders.with_columns(ff.col("amount").alias("top_99"))\n# Assumes: the top 99 customers\nanswer = top'

    assert ask._assumptions(named) == []


SHOP = {
    "orders": pl.DataFrame(
        {
            "order_id": [1, 2, 3, 4, 5, 6],
            "customer_id": [1, 1, 2, 3, 3, 4],
            "city": ["Qorvath", "Lindmere", "Qorvath", "Tessaly", "Kelth", "Lindmere"],
            "amount": [40.0, 25.0, 10.0, 5.0, 12.5, 7.5],
            "status": ["P", "P", "C", "R", "P", "R"],
        }
    ),
    "items": pl.DataFrame({"order_id": [1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6], "sku": [f"s{i}" for i in range(12)]}),
    "customers": pl.DataFrame(
        {
            "customer_id": [1, 2, 3, 4],
            "email": ["a@x.org", None, "c@x.org", None],
            "segment": ["K", "K", "S", "S"],
        }
    ),
}


def _shop(tmp_path, *names: str) -> dict[str, str]:
    """The shop's files, written as CSV, by the variable each source line gives them."""
    paths = {}
    for name in names or tuple(SHOP):
        paths[name] = str(tmp_path / f"{name}.csv")
        SHOP[name].write_csv(paths[name])
    return paths


def _script(paths: dict[str, str], part: str) -> str:
    return "\n".join(["import flowfile as ff", *(f"{n} = ff.read_csv({p!r})" for n, p in paths.items()), part])


def _judged(script: str, question: str | None = None):
    return ask._judge(sandbox.run(script, 1), script, 1, question)


def _sources(paths: dict[str, str]) -> list:
    return [
        ask._Source(var=n, line="", shown={"path": p}, columns=[(c, str(t)) for c, t in SHOP[n].schema.items()])
        for n, p in paths.items()
    ]


def test_a_share_or_a_conditional_sum_over_a_value_no_row_has_is_no_number_grouped_or_written_another_way(tmp_path):
    paths = _shop(tmp_path, "orders")
    when = 'ff.when(ff.col("status") == "refunded").then(1).otherwise(0).alias("is_refunded")'
    scripts = [
        f"flagged = orders.with_columns({when})\n"
        'answer = flagged.group_by(["city"]).agg(ff.col("is_refunded").mean().alias("refunded_share"))',
        'f = orders.with_columns((ff.col("status") == "refunded").cast(ff.Int64).alias("is_ref"))\n'
        'answer = f.group_by([]).agg(ff.col("is_ref").sum().alias("refunded_orders"))',
        f"f = orders.with_columns({when})\n"
        'g = f.with_columns((ff.col("is_refunded") * ff.col("amount")).alias("ref_amount"))\n'
        'answer = g.group_by([]).agg(ff.col("ref_amount").sum().alias("refunded_amount"))',
    ]
    for part in scripts:
        reason, detail, rendered, _notes = _judged(_script(paths, part))

        assert (reason, detail, rendered) == ("no_rows_match", "No row of orders has status 'refunded'.", None), part


def test_a_script_that_unpacks_frames_or_keeps_a_grouping_in_a_variable_goes_back_to_the_model():
    total = '.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    unpacked = [
        f'x, y = orders.with_columns(ff.lit(42).alias("total")), orders\nanswer = x.select(["total"]).head(1)',
        f"[top] = [orders.head(50)]\nanswer = top{total}",
        f"top = also = orders.head(50)\nanswer = top{total}",
    ]
    for part in unpacked:
        assert ask._checked(part) == (ask._ONE_NAME, 1), part
    grouped = 'g = customers.group_by(["segment"])\nanswer = g.agg(ff.col("country").last().alias("country"))'
    assert ask._checked(grouped) == (ask._GROUP_THEN_AGG, 1)


def test_a_sum_over_nothing_is_no_number_when_a_count_stands_on_the_other_side_of_the_join(tmp_path):
    paths = _shop(tmp_path, "orders")
    none = 'none = orders.filter((ff.col("status") == "R") & (ff.col("city") == "Kelth"))\n'
    total = 'total = orders.group_by([]).agg(ff.col("order_id").count().alias("orders"))\n'

    def script(measure: str, name: str) -> str:
        return _script(
            paths,
            f"{none}part = none.group_by([]).agg({measure}.alias({name!r}))\n{total}"
            f'both = total.join(part, how="cross")\nanswer = both.select([{name!r}])',
        )

    summed = _judged(script('ff.col("amount").sum()', "refunded_amount"))
    counted = _judged(script('ff.col("order_id").count()', "refunded_orders"))

    assert summed[:3] == ("no_rows_match", None, None)
    assert counted[2].sentence == "refunded_orders is 0."
    step = "No rows left after `none = orders.filter((ff.col('status') == 'R') & (ff.col('city') == 'Kelth'))`"
    assert counted[3] == [{"kind": "empty", "text": f"{step}, so the count is 0."}]


def test_a_count_of_0_names_the_earliest_empty_step_and_a_value_no_row_has_is_no_number(tmp_path):
    paths = _shop(tmp_path, "orders")
    refunded = (
        'refunded = orders.filter(ff.col("status") == "refunded")\n'
        'by_city = refunded.group_by(["city"]).agg(ff.col("amount").sum().alias("rev"))\n'
        'big = by_city.filter(ff.col("rev") > 1000)\n'
        'answer = big.group_by([]).agg(ff.col("city").count().alias("cities"))'
    )
    none = (
        'big = orders.filter((ff.col("city") == "Qorvath") & (ff.col("amount") > 10000))\n'
        'answer = big.group_by([]).agg(ff.col("order_id").count().alias("big_orders"))'
    )

    assert _judged(_script(paths, refunded))[:2] == ("no_rows_match", "No row of orders has status 'refunded'.")
    reason, _detail, rendered, notes = _judged(_script(paths, none))
    assert (reason, rendered.sentence) == (None, "big_orders is 0.")
    step = "after `big = orders.filter((ff.col('city') == 'Qorvath') & (ff.col('amount') > 10000))`"
    assert notes == [{"kind": "empty", "text": f"No rows left {step}, so the count is 0."}]


def test_an_answer_found_after_any_refusal_says_why_the_first_try_gave_none_and_what_changed(
    client, monkeypatch, tmp_path
):
    paths = _shop(tmp_path, "orders")
    total = '.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    fake_litellm(
        monkeypatch,
        [
            _py(f'paid = orders.filter(ff.col("status") == "P")\nanswer = paid.unique(["customer_id"]){total}'),
            _py(f"answer = orders{total}"),
        ],
    )

    task = _ask(client, question="What did paid orders bring in?", files=[paths["orders"]])

    said = (
        "The first try kept any one row per group, which can change between runs. "
        "Changed since: filter removed, duplicate removal removed."
    )
    assert (task["sentence"], task["notes"]) == ("total is 100.00.", [{"kind": "retry", "text": said}])


def test_a_second_try_that_only_picks_columns_after_a_grouping_is_no_answer_and_one_that_filters_is_kept(
    client, monkeypatch, tmp_path
):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    grouped = _py('answer = ff.read_csv("other.csv").group_by(["city"]).agg(ff.col("amount").sum().alias("total"))')
    fake_litellm(monkeypatch, [grouped, _py('answer = sales.select(["city", "amount"])')])

    task = _ask(client, question="Which city sold the most?", files=[str(path)])

    assert (task["outcome"], task["reason"], task["sentence"], task["table"]) == (
        "refused",
        "sandbox_refused",
        None,
        None,
    )

    filtered = _py('answer = sales.filter(ff.col("amount") > 1000).select(["city", "amount"])')
    fake_litellm(monkeypatch, [grouped, filtered])

    task = _ask(client, question="Which cities sold above 1000?", files=[str(path)])

    assert task["outcome"] == "answer" and task["table"] is not None


def test_a_grouped_count_of_a_column_with_empty_values_and_a_count_renamed_later_go_back_to_the_model(tmp_path):
    paths = _shop(tmp_path, "customers")
    grouped = (
        'answer = customers.group_by(["segment"]).agg(ff.col("email").count().alias("customers"))'
        '.sort(["customers"], descending=[True])'
    )
    renamed = (
        'c = customers.group_by([]).agg(ff.col("email").count().alias("n"))\n'
        'answer = c.select([ff.col("n").alias("customers")])'
    )
    for part in (grouped, renamed):
        reason, detail, _rendered, _notes = _judged(_script(paths, part))

        assert reason == "count_skips_empty" and "`email`" in detail, part


def test_a_join_that_repeats_the_rows_of_either_side_is_said_whichever_way_it_is_written(tmp_path):
    paths = _shop(tmp_path, "orders", "items")
    total = 'answer = j.group_by([]).agg(ff.col("amount").sum().alias("total_amount"))'
    scripts = [
        f'j = items.join(orders, left_on="order_id", right_on="order_id", how="left")\n{total}',
        f'j = orders.join(other=items, on="order_id", how="left")\n{total}',
    ]
    said = "This join repeats rows of orders: 12 rows for 6."
    for part in scripts:
        notes = ask._code_notes(_script(paths, part), 1, [], None)

        assert {"kind": "fan_out", "text": said} in notes, (part, notes)


def test_a_metric_is_used_only_when_the_code_applies_its_aggregate_and_its_filter():
    columns = {"amount", "status", "order_date"}
    sorted_by = 'o = kept.sort(["order_date"])\n'
    mean_not_paid = f'kept = orders.filter(ff.col("status") != "P")\n{sorted_by}answer = o.group_by([]).agg(ff.col("amount").mean().alias("revenue"))'
    other_value = f'kept = orders.filter(ff.col("status") == "C")\n{sorted_by}answer = o.group_by([]).agg(ff.col("amount").sum().alias("revenue"))'
    paid = other_value.replace('"C"', '"P"')

    assert not ask._does_metric(mean_not_paid, columns, "SUM(amount)", "status = 'P'")
    assert not ask._does_metric(other_value, columns, "SUM(amount)", "status = 'P'")
    assert ask._does_metric(paid, columns, "SUM(amount)", "status = 'P'")


def test_the_join_line_names_the_table_that_holds_the_key_and_says_nothing_of_approval_for_a_key_made_on_the_way(
    tmp_path,
):
    paths = _shop(tmp_path)
    about = ask._About(approved=[("orders", "customers", frozenset({("customer_id", "customer_id")}))])
    total = 'answer = j.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    through = f'io = items.join(orders, on="order_id", how="inner")\nj = io.join(customers, on="customer_id", how="left")\n{total}'
    renamed = (
        'r = orders.rename({"customer_id": "buyer", "order_id": "customer_id"})\n'
        f'j = r.join(customers, on="customer_id", how="left")\n{total}'
    )

    joins = [n["text"] for n in ask._code_notes(_script(paths, through), 1, _sources(paths), about) if n["kind"] == "join"]
    assert "Joined orders to customers on customer_id = customer_id (an approved join)." in joins
    joins = [n["text"] for n in ask._code_notes(_script(paths, renamed), 1, _sources(paths), about) if n["kind"] == "join"]
    assert joins == ["Joined orders to customers on customer_id = customer_id."]


def test_run_again_counts_again_and_writes_the_join_that_now_repeats_rows(client, monkeypatch, tmp_path):
    paths = _shop(tmp_path, "orders")
    items = tmp_path / "items.csv"
    pl.DataFrame({"order_id": [1, 2, 3, 4, 5, 6], "sku": ["a", "b", "c", "d", "e", "f"]}).write_csv(items)
    part = (
        'j = orders.join(items, left_on="order_id", right_on="order_id", how="left")\n'
        'answer = j.group_by([]).agg(ff.col("amount").sum().alias("total_amount"))'
    )
    fake_litellm(monkeypatch, [_py(part)])
    task = _ask(client, question="What is the total amount?", files=[paths["orders"], str(items)])
    assert task["sentence"] == "total_amount is 100.00." and [n["kind"] for n in task["notes"]] == ["join"]
    SHOP["items"].write_csv(items)

    again = client.post(f"/ai/assistant/tasks/{task['id']}/rerun").json()

    assert again["sentence"] == "total_amount is 200.00."
    said = "This join repeats rows of orders: 12 rows for 6."
    assert {"kind": "fan_out", "text": said} in again["notes"] and task["notes"][0] in again["notes"]


def test_a_head_the_answer_is_read_from_needs_a_sort_and_a_sorted_one_says_how_many_it_shows_and_the_ties(tmp_path):
    tied = tmp_path / "tied.csv"
    pl.DataFrame({"category": [f"cat_{i}" for i in range(12)], "n": [5] * 12}).write_csv(tied)

    assert ask._checked('answer = orders.filter(ff.col("amount") > 1).head(1)') == (ask._UNSORTED_HEAD, 1)
    assert ask._checked('answer = orders.select(["city"]).unique().head(3)') == (ask._UNSORTED_HEAD, 1)
    script = _script({"tied": str(tied)}, 'answer = tied.sort(["n"], descending=[True]).head(3)')
    assert ask._code_notes(script, 1, [], None) == [
        {"kind": "shown", "text": "Shows 3 of 12 rows."},
        {"kind": "ties", "text": "9 more rows tie with the last one shown."},
    ]


def test_a_question_about_a_period_relative_to_today_goes_back_once_then_the_code_says_its_period(
    client, monkeypatch, tmp_path
):
    paths = _shop(tmp_path, "orders")
    reply = _py('answer = orders.group_by([]).agg(ff.col("amount").sum().alias("revenue"))')
    recorder = fake_litellm(monkeypatch, [reply, reply])

    task = _ask(client, question="What is our revenue this year?", files=[paths["orders"]])

    assert len(recorder.calls) == 2 and ask._PERIOD_UNSAID in _repair_prompt(recorder)
    period = f"No row filter (asked on {date.today().isoformat()})."
    assert task["sentence"] == "revenue is 100.00." and {"kind": "period", "text": period} in task["notes"]


def test_text_of_one_length_compares_by_order_and_a_count_of_the_column_asked_about_runs(tmp_path):
    members = tmp_path / "members.parquet"
    pl.DataFrame({"id": [1, 2, 3, 4], "joined": ["2024-11-30", "2025-03-07", "2025-07-01", "2025-12-01"]}).write_parquet(
        members
    )
    header = f"import flowfile as ff\nmembers = ff.scan_parquet({str(members)!r})"
    count = '\nanswer = recent.group_by([]).agg(ff.col("id").count().alias("signups"))'
    padded = 'day = members.with_columns(ff.col("joined").alias("day"))\nrecent = day.filter(ff.col("day") >= "2025-01-01")'
    unpadded = 'cutoff = "2025-1-1"\nrecent = members.filter(ff.col("joined") >= cutoff)'
    text = frozenset({"joined"})

    def checked(part: str):
        return ask._checked(part, text, functools.partial(ask._lengths_match, header, part, 1))

    assert checked(padded + count) is None
    assert checked(unpadded + count) == (ask._TEXT_ORDER.format(name="joined", op=">="), 2)
    paths = _shop(tmp_path, "customers")
    with_email = _script(paths, 'answer = customers.group_by([]).agg(ff.col("email").count().alias("with_email"))')
    reason, _detail, rendered, notes = _judged(with_email, "How many customers have an email?")
    assert (reason, rendered.sentence) == (None, "with_email is 2.")
    assert notes == [{"kind": "rows", "text": "Counts only rows with a value in `email`; 2 of 4 are empty."}]


def test_a_pivot_with_an_aggregate_function_is_an_aggregate_for_the_row_cut_and_the_join_that_repeats_rows(tmp_path):
    paths = _shop(tmp_path, "orders", "items")
    pivot = 'answer = paid.pivot(on="status", index=["city"], values="amount", aggregate_function="sum")'
    cut = f'top = orders.head(3)\npaid = top.filter(ff.col("status") == "P")\n{pivot}'
    joined = f'j = orders.join(items, on="order_id", how="inner")\npaid = j.filter(ff.col("status") == "P")\n{pivot}'

    assert ask._checked(cut) == (ask._CUT_UNSAID, 3)
    notes = ask._code_notes(_script(paths, joined), 1, [], None)
    said = "This join repeats rows of orders: 12 rows for 6."
    assert {"kind": "fan_out", "text": said} in notes


def test_the_rows_line_is_left_out_for_a_cut_that_keeps_every_row_and_says_what_a_cut_on_a_lookup_or_a_join_covers(
    tmp_path,
):
    paths = _shop(tmp_path, "orders", "customers")
    total = '\nanswer = j.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    every = 'j = orders.head(100000)'
    lookup = 'few = customers.head(2)\nj = orders.join(few, on="customer_id", how="left")'
    joined = 'j = orders.join(customers, on="customer_id", how="left").head(3)'

    def rows(part: str) -> list[str]:
        return [n["text"] for n in ask._code_notes(_script(paths, part + total), 1, [], None) if n["kind"] == "rows"]

    assert rows(every) == []
    assert rows(lookup) == ["Joins on only the first 2 rows of customers."]
    assert rows(joined) == ["Covers only the first 3 rows of `orders.join(customers, on='customer_id', how='left')`."]


def test_an_example_is_used_only_when_its_source_lines_are_the_questions_in_the_same_order(
    monkeypatch, tmp_path, new_user
):
    first, second = tmp_path / "first.csv", tmp_path / "second.csv"
    SALES.write_csv(first)
    SALES.write_csv(second)
    signed_in = _signed_in(new_user)
    client = next(signed_in)
    try:
        reply = _py('answer = first.group_by([]).agg(ff.col("amount").sum().alias("total"))')
        recorder = fake_litellm(monkeypatch, [reply, reply, reply])
        task = _ask(client, question="What did the first file sell?", files=[str(first), str(second)])
        _judged_right(client, task)

        _ask(client, question="And in total?", files=[str(second), str(first)])
        _ask(client, question="And in total?", files=[str(first), str(second)])

        prompts = [next(m["content"] for m in call if m["role"] == "user") for call in recorder.calls[1:]]
        assert "## Worked examples" not in prompts[0] and "## Worked examples" in prompts[1]
    finally:
        signed_in.close()


def test_the_notes_stop_counting_when_their_clock_runs_out_and_the_answer_keeps_its_other_notes(monkeypatch, tmp_path):
    paths = _shop(tmp_path, "orders", "items")
    part = (
        'j = orders.join(items, on="order_id", how="left")\n'
        'answer = j.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    )
    about = ask._About()
    monkeypatch.setattr(ask, "NOTES_SECONDS", 0.0)

    notes = ask._code_notes(_script(paths, part), 1, _sources(paths), about)

    assert notes == [{"kind": "join", "text": "Joined orders to items on order_id = order_id (not an approved join)."}]


def test_a_count_of_the_other_tables_id_after_a_left_join_runs_with_the_rows_line_and_counts_no_match_as_0(tmp_path):
    paths = _shop(tmp_path, "orders", "customers")
    part = (
        'paid = orders.filter(ff.col("status") == "P")\n'
        'j = customers.join(paid, on="customer_id", how="left")\n'
        'answer = j.group_by(["customer_id"]).agg(ff.col("order_id").count().alias("paid_orders"))'
    )

    reason, _detail, rendered, notes = _judged(_script(paths, part), "How many paid orders per customer?")

    assert reason is None and rendered is not None
    assert [n["kind"] for n in notes] == ["rows"] and "a value in `order_id`" in notes[0]["text"]


def test_a_count_that_is_truly_0_through_filters_written_one_per_line_says_0_and_a_text_no_row_has_still_stops(tmp_path):
    paths = _shop(tmp_path, "orders")
    count = 'answer = {last}.group_by([]).agg(ff.col("order_id").count().alias("n"))'
    chained = (
        'a = orders.filter(ff.col("city") == "Qorvath")\n'
        'b = a.filter(ff.col("status") == "R")\n'
        'c = b.filter(ff.col("amount") > 1000)\n' + count.format(last="c")
    )
    typed = 'a = orders.filter(ff.col("status") == "refunded")\nb = a.filter(ff.col("amount") > 1)\n' + count.format(last="b")

    reason, _detail, rendered, _notes = _judged(_script(paths, chained))
    assert (reason, rendered.sentence) == (None, "n is 0.")
    assert _judged(_script(paths, typed))[:2] == ("no_rows_match", "No row of orders has status 'refunded'.")


def test_a_text_match_and_a_filter_written_with_a_keyword_are_comparisons_with_a_value_no_row_has(tmp_path):
    paths = _shop(tmp_path, "orders")
    total = '\nanswer = f.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    starts = ('f = orders.filter(ff.col("city").str.starts_with("Zz"))' + total, "city starting with 'Zz'")
    keyword = ('f = orders.filter(status="refunded")' + total, "status 'refunded'")
    for part, said in (starts, keyword):
        reason, detail, rendered, _notes = _judged(_script(paths, part))

        assert (reason, detail, rendered) == ("no_rows_match", f"No row of orders has {said}.", None), part
    for method in ("contains", "ends_with"):
        written = ask._written_comparison(ast.parse(f'ff.col("city").str.{method}("Zz")').body[0].value)
        assert written is not None and written[1] == ["Zz"] and written[2]


def test_a_unique_over_every_column_of_its_select_is_not_kept_by_order_and_one_over_some_still_is():
    whole = 'answer = orders.select(["city", "status"]).unique(["city", "status"])'
    some = 'answer = orders.select(["city", "status"]).unique(["city"])'
    named = 'cols = orders.select(["city", "status"])\nanswer = cols.unique(subset=["status", "city"])'

    assert ask._checked(whole) is None and ask._checked(named) is None
    assert ask._checked(some) == (ask._UNIQUE_ANY, 1)


def test_the_retry_line_says_what_the_check_that_sent_the_first_try_back_found():
    first = ("answer = orders.head(3)", "code_check", ask._UNSORTED_HEAD)

    said = ask._retried(first, "answer = orders.sort(['amount']).head(3)")

    assert said.startswith("The first try took rows from a frame it had not sorted.")
    shape = ask._retried(("x", "code_check", ask._GROUP_THEN_AGG), "y")
    assert shape.startswith("The first try was sent back for how its steps were written.")


def test_the_fan_out_line_is_written_only_for_a_side_an_aggregate_reads_and_a_unique_after_the_join_resets_it(tmp_path):
    paths = _shop(tmp_path, "orders", "customers", "items")
    total = '\nanswer = j.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    lookup = 'j = orders.join(customers, on="customer_id", how="left")'
    reset = 'j = orders.join(items, on="order_id", how="inner").unique(["order_id", "amount"])'
    reads = 'j = orders.join(items, on="order_id", how="inner")'

    def fan_out(part: str) -> list[str]:
        return [n["text"] for n in ask._code_notes(_script(paths, part + total), 1, [], None) if n["kind"] == "fan_out"]

    assert fan_out(lookup) == [] and fan_out(reset) == []
    assert fan_out(reads) == ["This join repeats rows of orders: 12 rows for 6."]


def test_a_join_that_also_leaves_rows_out_still_says_that_it_repeats_the_ones_it_keeps(tmp_path):
    orders, customers = tmp_path / "orders.csv", tmp_path / "customers.csv"
    pl.DataFrame({"order_id": list(range(8)), "customer_id": [1, 1, 2, 2, 3, 4, 5, 6], "amount": [10.0] * 8}).write_csv(orders)
    pl.DataFrame({"id": [1, 1, 2, 3], "country": ["NL", "NL", "NL", "DE"]}).write_csv(customers)
    paths = {"orders": str(orders), "customers": str(customers)}
    total = '\nanswer = j.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    dutch = 'nl = customers.filter(ff.col("country") == "NL")\n'

    def fan_out(join: str) -> list[str]:
        notes = ask._code_notes(_script(paths, dutch + join + total), 1, [], None)
        return [n["text"] for n in notes if n["kind"] == "fan_out"]

    said = ["This join repeats rows of orders: 6 rows for 4."]
    assert fan_out('j = orders.join(nl, left_on="customer_id", right_on="id", how="inner")') == said
    assert fan_out('j = nl.join(orders, left_on="id", right_on="customer_id", how="left")') == said
    assert fan_out('j = orders.join(nl.unique(["id"], keep="first"), left_on="customer_id", right_on="id")') == []


def test_the_app_writes_what_the_codes_filters_keep_and_leave_out(tmp_path):
    paths = _shop(tmp_path, "orders", "customers")

    def said(part: str, *only: str) -> list[str]:
        read = {name: paths[name] for name in only} or paths
        notes = ask._code_notes(_script(read, part), 1, [], None)
        return [n["text"] for n in notes if n["kind"] == "filter"]

    count = '\nanswer = f.group_by(["segment"]).agg(ff.col("customer_id").count().alias("customers"))'
    assert said(f'f = customers.filter(ff.col("email").is_not_null()){count}', "customers") == [
        "Leaves out 2 rows with no email."
    ]
    assert said(f'f = customers.filter(ff.col("customer_id").is_not_null()){count}', "customers") == []
    assert said(f'f = customers.filter(~ff.col("email").is_not_null()){count}', "customers") == [
        "Only rows with no email."
    ]
    total = '\nanswer = f.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    several = (
        'f = orders.filter((ff.col("status").is_in(["P", "R"])) & (ff.col("amount") >= 10), ff.col("city") != "Lindmere")'
    )
    assert said(several + total, "orders") == [
        "Leaves out rows where city is Lindmere or has no value.",
        "Only rows where status is P or R and amount is at least 10.",
    ]
    looked_up = (
        'known = customers.filter(ff.col("segment") == "K")\n'
        'j = orders.join(known, on="customer_id", how="left")\n'
        'f = j.filter(ff.col("amount") > ff.col("customer_id"))'
    )
    assert said(looked_up + total) == [
        "Only rows of customers where segment is K.",
        "Only rows where `ff.col('amount') > ff.col('customer_id')` holds.",
    ]


def test_a_filters_condition_in_words():
    def words(code: str) -> tuple[str, bool]:
        return ask._condition_words(ast.parse(code, mode="eval").body)

    assert words('ff.col("d").dt.year() == 2025') == ("the year of d is 2025", False)
    assert words('100 < ff.col("amount")') == ("amount is more than 100", False)
    assert words('ff.col("d") >= "2025-01-01"') == ("d is on or after 2025-01-01", False)
    assert words('~ff.col("s").is_in(["a", "b"])') == ("s is a or b", True)
    assert words('ff.col("s").str.to_lowercase() == "nl"') == ("s is nl", False)
    assert words('(ff.col("s") == "a") | (ff.col("n") <= 3)') == ("s is a or n is at most 3", False)
    assert words('ff.col("s").str.starts_with("Zz")') == ("s starts with Zz", False)


def test_a_result_cut_to_the_sandboxs_limit_says_how_many_rows_it_has_in_all_also_after_a_rerun(
    client, monkeypatch, tmp_path
):
    path = tmp_path / "orders.csv"
    pl.DataFrame({"order_id": range(341), "status": ["paid"] * 341}).write_csv(path)
    fake_litellm(monkeypatch, [_py('answer = orders.filter(ff.col("status") == "paid")')])

    task = _ask(client, question="Show only the paid orders", files=[str(path)])
    again = client.post(f"/ai/assistant/tasks/{task['id']}/rerun").json()

    for found in (task, again):
        table = found["table"]
        assert (len(table["rows"]), table["truncated"], table["total_rows"]) == (sandbox.DEFAULT_ROWS, True, 341)
        assert [n["text"] for n in found["notes"] if n["kind"] == "filter"] == ["Only rows where status is paid."]
    fake_litellm(monkeypatch, [GOOD])
    SALES.write_csv(tmp_path / "sales.csv")
    whole = _ask(client, question="Which city sold the most?", files=[str(tmp_path / "sales.csv")])
    assert whole["table"]["total_rows"] == 3


def test_an_ask_is_told_what_was_done_in_another_flow_what_was_taken_back_and_what_is_left_out(
    client, monkeypatch, tmp_path
):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    staged = "I staged a change to the flow for you to accept or reject."
    ideas = "Ideas:\n1. Total per city\n2. Top cities\n3. " + "w" * 1500
    turns = [
        *({"role": "assistant", "content": "x" * 900} for _ in range(100)),
        {"role": "assistant", "content": staged, "values": False, "elsewhere": "Old flow"},
        {"role": "assistant", "content": staged, "values": False, "undone": True},
        {"role": "user", "content": "give me ideas"},
        {"role": "assistant", "content": ideas},
        *({"role": "user", "content": f"question {i}"} for i in range(4)),
    ]
    recorder = fake_litellm(monkeypatch, [GOOD, GOOD])

    _ask(client, question="Which city sold the most?", files=[str(path)], turns=turns, send_values=True)
    _ask(client, question="Which city sold the most?", files=[str(path)], turns=turns)

    first, second = (next(m["content"] for m in call if m["role"] == "user") for call in recorder.calls)
    chat = first.split("## The chat so far\n", 1)[1].split("\nToday: ", 1)[0]
    assert chat.splitlines()[0].endswith("earlier messages are left out.)")
    assert 'another flow, "Old flow"' in chat and "took it back; it is not in the flow" in chat
    assert "w" * 1500 in chat and len(chat) < ask.TURNS_CHARS + 2_000
    assert 'another flow, "Old flow"' in second and "Ideas:" not in second
    # messages are left out, so the ask is told under its chat not to guess what the question points at
    assert chat.splitlines()[-1] == ask.NOT_SHOWN


def test_the_period_line_says_when_it_was_asked_and_lists_the_filters_the_code_has(tmp_path):
    today = date.today().isoformat()
    plain = 'answer = orders.group_by([]).agg(ff.col("amount").sum().alias("total"))'
    filtered = 'p = orders.filter(ff.col("status") == "P")\nanswer = p.group_by([]).agg(ff.col("amount").sum().alias("t"))'
    flagged = 'f = orders.with_columns(ff.when(ff.col("status") == "P").then(1).otherwise(0).alias("paid"))\nanswer = f'

    assert ask._period_line(plain, frozenset()) == f"No row filter (asked on {today})."
    said = ask._period_line(filtered, frozenset())
    assert "status" in said and "No date filter" in said and f"asked on {today}" in said
    assert "ff.when" in ask._period_line(flagged, frozenset()) and "today is" not in said


def test_a_period_is_said_only_for_the_words_of_its_own_pattern_not_the_examples_wider_list():
    part = 'answer = orders.group_by([]).agg(ff.col("amount").sum().alias("total"))'

    assert ask._period_unsaid("What did we sell in the last 3 months?", part)
    assert ask._period_unsaid("Revenue year to date?", part)
    assert not ask._period_unsaid("What are the latest orders?", part)
    assert not ask._period_unsaid("How much did we sell recently?", part)


def test_a_head_straight_on_a_source_runs_with_a_line_saying_these_are_the_first_rows_in_the_files_order(tmp_path):
    paths = _shop(tmp_path, "orders")

    assert ask._checked("answer = orders.head(5)") is None
    notes = ask._code_notes(_script(paths, "answer = orders.head(5)"), 1, [], None)

    assert notes == [{"kind": "shown", "text": "The first 5 of 6 rows, in file order."}]


def test_an_ask_reads_the_chat_so_far_and_with_values_off_only_the_persons_turns_and_the_apps_lines(
    client, monkeypatch, tmp_path
):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    reply = "Group the rows by city and add up the amount."
    turns = [
        {"role": "user", "content": "Hello there"},
        {"role": "assistant", "content": "z" * 800},
        {"role": "user", "content": "y" * 3000},
        {"role": "user", "content": "How do I total the sales per city?"},
        {"role": "assistant", "content": reply},
        {"role": "assistant", "content": "I answered that from the data."},
        {"role": "user", "content": "Thanks"},
        {"role": "assistant", "content": "You are welcome."},
    ]

    def asked(**said) -> tuple[str, dict]:
        recorder = fake_litellm(monkeypatch, [GOOD])
        task = _ask(client, question="Which city sold the most?", files=[str(path)], turns=turns, **said)
        assert task["sentence"] == REFERENCE
        return recorder.first_prompt(), task

    prompt, task = asked(send_values=True)

    chat = prompt.split("## The chat so far\n", 1)[1].split("\nToday: ", 1)[0].splitlines()
    assert chat == [
        "- The person: Hello there",
        # an older reply goes short also in a chat that fits
        f"- The assistant: {'z' * 237}...",
        f"- The person: {'y' * 997}...",
        "- The person: How do I total the sales per city?",
        f"- The assistant: {reply}",
        "- The assistant: I answered that from the data.",
        "- The person: Thanks",
        "- The assistant: You are welcome.",
        # the long message is cut short, so the ask is told not to guess what it cannot see
        ask.NOT_SHOWN,
    ]
    assert prompt.index("## The chat so far") < prompt.index("## Question")
    assert task["sent"]["turns"] == 8
    with get_db_context() as db:
        row = db.query(AssistantTask).filter(AssistantTask.task_uuid == task["id"]).one()
        assert "turns" not in row.request_json and "How do I total" not in f"{row.request_json}{row.state_json}"

    prompt, task = asked()

    assert "- The person: How do I total the sales per city?" in prompt
    assert "- The assistant: I answered that from the data." in prompt
    assert reply not in prompt and "You are welcome." not in prompt
    # the data rule kept three replies back: the ask is told so
    assert ask.NOT_SHOWN in prompt
    assert task["sent"]["turns"] == 5


CUSTOMER_SALES = pl.DataFrame(
    {"order_id": [1, 2, 3, 4], "customer_id": [7, 8, 7, 9], "amount": [10.0, 50.0, 30.0, 5.0]}
)
CANNOT_SAY = "Best could mean the highest total amount or the most orders."


def test_or_lines_are_the_answers_options_kept_on_a_rerun_and_sent_to_no_model_again(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    CUSTOMER_SALES.write_csv(path)
    best = _py(
        'by_customer = sales.group_by(["customer_id"]).agg(ff.col("amount").sum().alias("total_amount"))\n'
        'best = by_customer.sort(["total_amount"], descending=[True]).head(1)\n'
        "# Assumes: the best customer is the one with the highest total amount\n"
        "# Or: list customers by how often they ordered\n"
        "# Or:   list customers by their   biggest single order\n"
        'answer = best.with_columns(ff.col("customer_id").cast(ff.String).alias("customer_id"))'
    )
    options = ["list customers by how often they ordered", "list customers by their biggest single order"]
    recorder = fake_litellm(monkeypatch, [best, best, best])

    task = _ask(client, question="Who is our best customer?", files=[str(path)], send_values=True)

    assert (task["outcome"], task["reason"], task["options"]) == ("answer", None, options)
    assert task["sentence"] and [a["text"] for a in task["assumptions"]] == [
        "the best customer is the one with the highest total amount"
    ]
    assert client.post(f"/ai/assistant/tasks/{task['id']}/rerun").json()["options"] == options

    _ask(client, question="and the second best?", files=[str(path)], follows=task["id"], send_values=True)
    _judged_right(client, task)
    _ask(client, question="Which customer spent the most?", files=[str(path)], send_values=True)

    follow_up, example = (next(m["content"] for m in call if m["role"] == "user") for call in recorder.calls[1:])
    assert "Earlier lines:" in follow_up and "by_customer" in follow_up
    assert "## Worked examples\nQuestion: Who is our best customer?" in example and "by_customer" in example
    for prompt in (follow_up, example):
        assert "# Or:" not in prompt and not [o for o in options if o in prompt]


def test_a_cannot_answer_block_with_options_abstains_and_lists_them(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    CUSTOMER_SALES.write_csv(path)
    options = ["Rank customers by total amount", "Rank customers by number of orders"]
    block = f'{{"answer": "{CANNOT_SAY}", "options": ["{options[0]}", "{options[1]}"]}}'
    fake_litellm(monkeypatch, [f"```json\n{block}\n```"])

    task = _ask(client, question="Who is our best customer?", files=[str(path)])

    assert (task["outcome"], task["reason"], task["options"]) == ("abstain", "model_cannot", options)
    assert task["model_said"] == {"text": CANNOT_SAY, "model_written": True}


def test_malformed_options_are_dropped_without_failing_the_ask(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    CUSTOMER_SALES.write_csv(path)
    taken = ask._numbers_in(f"{tmp_path} Int64 Float64")
    worked_out = next(n for n in range(3, 99) if n not in taken)
    too_long = "Rank customers " + "by amount " * 12
    listed = [
        "42", "null", '"Rank customers by total amount"', '"rank customers  by TOTAL amount."', f'"{too_long}"',
        f'"Rank the {worked_out} biggest customers"', '"Who is our best customer"',
    ]  # fmt: skip
    fake_litellm(
        monkeypatch,
        [
            f'{{"answer": "{CANNOT_SAY}", "options": "Rank customers by total amount"}}',
            f'{{"answer": "{CANNOT_SAY}", "options": [{", ".join(listed)}]}}',
        ],
    )

    not_a_list = _ask(client, question="Who is our best customer?", files=[str(path)])
    mixed = _ask(client, question="Who is our best customer?", files=[str(path)])

    assert (not_a_list["status"], not_a_list["reason"], not_a_list["options"]) == ("done", "model_cannot", [])
    assert (mixed["status"], mixed["reason"], mixed["options"]) == (
        "done",
        "model_cannot",
        ["Rank customers by total amount"],
    )


def test_an_option_holding_a_value_of_the_sample_rows_is_dropped(client, monkeypatch, tmp_path):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    kept = "Rank cities by number of sales"
    block = f'{{"answer": "{CANNOT_SAY}", "options": ["Rank Qorvath against the other cities", "{kept}"]}}'
    recorder = fake_litellm(monkeypatch, [block])

    task = _ask(client, question="Which city is best?", files=[str(path)], send_values=True)

    assert "Qorvath" in recorder.first_prompt()
    assert (task["reason"], task["options"]) == ("model_cannot", [kept])


def test_earlier_lines_shown_without_values_mask_literals_as_the_data_rule_does():
    from flowfile_core.ai.data_rule import VALUE_PLACEHOLDER
    from flowfile_core.assistant.ask import without_literals

    code = 'x = df.filter(ff.col("city") == "Oslo")  # Oslo only\nz = df.select(ff.col(f"a_{1}"))'
    shown = without_literals(code)
    assert shown == f'x = df.filter(ff.col("city") == {VALUE_PLACEHOLDER})\nz = df.select(ff.col(f"a_{{1}}"))'
    assert without_literals("x = (") is None
