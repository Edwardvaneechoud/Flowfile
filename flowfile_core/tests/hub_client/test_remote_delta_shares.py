"""Delta Sharing shares and API consumers kept on a remote catalog, managed through this install's own routes.

A request naming a remote row (a negative id) goes to the remote's same route as the signed-in person, with the ids
its own, and its answer comes back with them negative again and the rows marked ``source: "hub"``. The lists hold
this install's rows, then the remote's. A create names no row, so ``?source=`` says which catalog keeps it. A remote
share holds only the remote's tables and consumers; a local id in a request for it is refused before it is sent.
"""

import json
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.catalog import table_sources
from flowfile_core.hub_client import client
from tests.hub_client.conftest import HUB_URL, FakeHubWithCatalog

CONNECT = {"hub_url": HUB_URL, "username": "ana", "password": "s3cret", "device_name": "ana-laptop"}
STAMP = "2026-11-01T12:00:00Z"
PROFILE = {
    "shareCredentialsVersion": 1,
    "endpoint": f"{HUB_URL}/delta-sharing",
    "bearerToken": "ffk_remote",
    "expirationTime": "2027-03-01T12:00:00Z",
    "id": 7,
}


class RemoteSharingCatalog(FakeHubWithCatalog):
    """The catalog fake plus core's Delta Sharing management and API consumer routes as a remote mounts them.

    ``shares``, ``consumers`` and ``eligible`` hold its rows as core dumps them; each request on these routes is kept
    in ``sharing_calls`` as ``(method, path, query string, body)``.
    """

    def __init__(self):
        super().__init__()
        self.consumers = [{"id": 21, "name": "bi", "owner_id": 1, "enabled": True, "created_at": STAMP}]
        self.eligible = [
            {
                "table_id": 101,
                "catalog_name": "sales.raw.orders",
                "default_schema_name": "raw",
                "default_table_name": "orders",
                "refusal": None,
            }
        ]
        self.shares = [self._share(11, "partners")]
        self.sharing_calls: list[tuple[str, str, str, object]] = []

    @staticmethod
    def _share(share_id: int, name: str) -> dict:
        return {
            "id": share_id,
            "name": name,
            "description": None,
            "owner_id": 1,
            "uuid": f"uuid-{share_id}",
            "created_at": STAMP,
            "can_manage": True,
            "tables": [],
            "recipients": [],
        }

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if not path.startswith(("/delta-sharing", "/api-consumers")):
            return super().handle(request)
        body = json.loads(request.content) if request.content else None
        self.sharing_calls.append((request.method, path, request.url.query.decode(), body))
        if self.down:
            raise httpx.ConnectError("connection refused", request=request)
        if self._bearer_user(request) is None:
            return httpx.Response(401, json={"detail": "Could not validate credentials"})
        method, parts = request.method, path.strip("/").split("/")
        if path == "/api-consumers":
            if method == "GET":
                return httpx.Response(200, json=self.consumers)
            self.consumers.append({**body, "id": 22, "owner_id": 1, "created_at": STAMP})
            return httpx.Response(201, json=self.consumers[-1])
        if parts[0] == "api-consumers" and parts[2:] == ["keys"]:
            key = {
                "id": 41,
                "consumer_id": int(parts[1]),
                "endpoint_id": None,
                "key_prefix": "ffk_rem",
                "enabled": True,
            }
            return httpx.Response(201, json={**key, **body, "created_at": STAMP, "api_key": "ffk_remote"})
        if path == "/delta-sharing/manage/eligible-tables":
            return httpx.Response(200, json=self.eligible)
        if path == "/delta-sharing/manage/shares":
            if method == "GET":
                return httpx.Response(200, json=self.shares)
            self.shares.append({**self._share(12, body["name"]), "description": body.get("description")})
            return httpx.Response(201, json=self.shares[-1])
        share = next(s for s in self.shares if s["id"] == int(parts[3]))
        if parts[4] == "tables":
            share["tables"].append(
                {
                    "id": 31,
                    "table_id": body["table_id"],
                    "catalog_name": "sales.raw.orders",
                    "schema_name": "raw",
                    "table_name": "orders",
                    "share_history": True,
                    "served": True,
                }
            )
        elif parts[4] == "recipients" and method == "POST":
            share["recipients"].append({"consumer_id": body["consumer_id"], "name": "bi", "enabled": True})
        elif parts[4] == "recipients":
            share["recipients"] = [r for r in share["recipients"] if r["consumer_id"] != int(parts[5])]
        elif parts[4] == "profile":
            return httpx.Response(
                200, json={"profile": PROFILE, "file_name": "partners.share", "key_prefix": "ffk_rem", "table_urls": []}
            )
        return httpx.Response(200, json=share)


@pytest.fixture
def hub(monkeypatch) -> RemoteSharingCatalog:
    fake = RemoteSharingCatalog()
    monkeypatch.setattr(client, "_module_http", fake.http())
    return fake


@pytest.fixture
def connected(store, hub) -> TestClient:
    c = TestClient(main.app)
    c.headers["Authorization"] = f"Bearer {c.post('/auth/token').json()['access_token']}"
    assert c.post("/hub_client/connection", json=CONNECT).status_code == 200
    return c


def _name() -> str:
    return f"own_{uuid4().hex[:8]}"


def test_the_lists_hold_this_installs_rows_then_the_remotes_with_their_ids_negated(connected, hub):
    connected.post("/delta-sharing/manage/shares/-11/tables", json={"table_id": -101})
    connected.post("/delta-sharing/manage/shares/-11/recipients", json={"consumer_id": -21})
    own_share = connected.post("/delta-sharing/manage/shares", json={"name": _name()})
    own_consumer = connected.post("/api-consumers", json={"name": _name()})
    assert own_share.status_code == own_consumer.status_code == 201

    shares = connected.get("/delta-sharing/manage/shares").json()
    assert shares[-1]["id"] == -11 and shares[-1]["source"] == "hub"
    assert (shares[-1]["tables"][0]["id"], shares[-1]["tables"][0]["table_id"]) == (-31, -101)
    assert shares[-1]["recipients"][0]["consumer_id"] == -21
    assert own_share.json()["id"] in [s["id"] for s in shares if s["source"] == "local"]

    eligible = connected.get("/delta-sharing/manage/eligible-tables").json()
    assert eligible[-1]["table_id"] == -101 and all(t["table_id"] > 0 for t in eligible[:-1])

    consumers = connected.get("/api-consumers").json()
    assert (consumers[-1]["id"], consumers[-1]["source"]) == (-21, "hub")
    assert own_consumer.json()["id"] in [c["id"] for c in consumers if c["source"] == "local"]


def test_adding_granting_a_profile_revoking_and_a_key_reach_the_remote_with_its_own_ids(connected, hub):
    added = connected.post("/delta-sharing/manage/shares/-11/tables", json={"table_id": -101})
    assert added.status_code == 200, added.text
    assert hub.sharing_calls[-1][1:] == ("/delta-sharing/manage/shares/11/tables", "", {"table_id": 101})
    assert added.json()["tables"][0]["table_id"] == -101

    granted = connected.post("/delta-sharing/manage/shares/-11/recipients", json={"consumer_id": -21})
    assert hub.sharing_calls[-1][3] == {"consumer_id": 21}
    assert granted.json()["recipients"] == [{"consumer_id": -21, "name": "bi", "enabled": True}]

    profile = connected.post(
        "/delta-sharing/manage/shares/-11/profile", json={"consumer_id": -21, "expires_in_days": 90}
    )
    assert profile.status_code == 200 and profile.json()["profile"] == PROFILE
    assert hub.sharing_calls[-1][3] == {"consumer_id": 21, "expires_in_days": 90}

    revoked = connected.delete("/delta-sharing/manage/shares/-11/recipients/-21")
    assert revoked.status_code == 200 and revoked.json()["recipients"] == []
    assert hub.sharing_calls[-1][:2] == ("DELETE", "/delta-sharing/manage/shares/11/recipients/21")

    key = connected.post("/api-consumers/-21/keys", json={"name": "partner", "expires_at": "2027-03-01T12:00:00Z"})
    assert key.status_code == 201 and (key.json()["id"], key.json()["consumer_id"]) == (-41, -21)
    assert hub.sharing_calls[-1][1:] == (
        "/api-consumers/21/keys",
        "",
        {"name": "partner", "expires_at": "2027-03-01T12:00:00Z"},
    )


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("POST", "/delta-sharing/manage/shares/-11/tables", {"table_id": 5}),
        ("POST", "/delta-sharing/manage/shares/-11/recipients", {"consumer_id": 5}),
        ("POST", "/delta-sharing/manage/shares/-11/profile", {"consumer_id": 5}),
        ("DELETE", "/delta-sharing/manage/shares/-11/recipients/5", None),
        ("POST", "/delta-sharing/manage/shares/5/tables", {"table_id": -101}),
        ("POST", "/delta-sharing/manage/shares/5/recipients", {"consumer_id": -21}),
        ("POST", "/api-consumers/-21/endpoints", {"endpoint_id": 5}),
    ],
)
def test_a_share_holds_only_rows_of_its_own_catalog_and_a_mix_is_refused_before_the_remote_is_asked(
    connected, hub, method, path, body
):
    refused = connected.request(method, path, json=body)
    assert refused.status_code == 422, refused.text
    assert hub.sharing_calls == []
    if "/-" in path:
        assert refused.json()["detail"].startswith(
            "A share or consumer kept by a remote catalog can use only that catalog's own tables and consumers;"
        )
    else:
        assert refused.json()["detail"] == table_sources.MIXED_ROWS


def test_the_source_parameter_never_reaches_the_remote(connected, hub):
    added = connected.post("/delta-sharing/manage/shares/-11/tables", params={"source": "hub"}, json={"table_id": -101})
    assert added.status_code == 200, added.text
    assert hub.sharing_calls[-1][1:3] == ("/delta-sharing/manage/shares/11/tables", "")


@pytest.mark.parametrize("source", ["other", "hub"])
def test_a_create_for_a_catalog_not_registered_is_refused_and_makes_nothing_here(connected, hub, monkeypatch, source):
    if source == "hub":
        monkeypatch.setattr(table_sources, "_remote", None)
        monkeypatch.setattr(table_sources, "_source", None)
    name = _name()
    share = connected.post("/delta-sharing/manage/shares", params={"source": source}, json={"name": name})
    consumer = connected.post("/api-consumers", params={"source": source}, json={"name": name})
    assert share.status_code == consumer.status_code == 422, (share.text, consumer.text)
    assert name not in [s["name"] for s in connected.get("/delta-sharing/manage/shares").json()]
    assert name not in [c["name"] for c in connected.get("/api-consumers").json()]
    assert all(call[0] == "GET" for call in hub.sharing_calls)


def test_a_new_share_and_consumer_are_made_on_the_catalog_source_names(connected, hub):
    share = connected.post("/delta-sharing/manage/shares", params={"source": "hub"}, json={"name": "retail"})
    assert share.status_code == 201, share.text
    assert (share.json()["id"], share.json()["source"]) == (-12, "hub")
    assert hub.sharing_calls[-1] == ("POST", "/delta-sharing/manage/shares", "", {"name": "retail"})

    consumer = connected.post("/api-consumers", params={"source": "hub"}, json={"name": "partner"})
    assert consumer.status_code == 201 and (consumer.json()["id"], consumer.json()["source"]) == (-22, "hub")
    assert hub.sharing_calls[-1][:3] == ("POST", "/api-consumers", "")

    hub.sharing_calls.clear()
    own = connected.post("/delta-sharing/manage/shares", params={"source": "local"}, json={"name": _name()})
    assert own.status_code == 201 and own.json()["id"] > 0 and own.json()["source"] == "local"
    assert hub.sharing_calls == []


def test_the_status_describes_this_install_and_never_asks_the_remote(connected, hub):
    assert connected.get("/delta-sharing/manage/status").json()["enabled"] is True
    assert hub.sharing_calls == []


def test_with_this_installs_sharing_off_the_remotes_rows_are_listed_alone_and_still_act(connected, hub, monkeypatch):
    monkeypatch.setenv("FLOWFILE_DELTA_SHARING", "0")

    shares = connected.get("/delta-sharing/manage/shares")
    assert shares.status_code == 200 and [(s["id"], s["source"]) for s in shares.json()] == [(-11, "hub")]
    assert [t["table_id"] for t in connected.get("/delta-sharing/manage/eligible-tables").json()] == [-101]
    assert connected.post("/delta-sharing/manage/shares/-11/tables", json={"table_id": -101}).status_code == 200
    assert connected.post("/delta-sharing/manage/shares", json={"name": _name()}).status_code == 404

    hub.down = True
    assert connected.get("/delta-sharing/manage/shares").status_code == 404
    assert connected.get("/delta-sharing/manage/eligible-tables").status_code == 404
