"""Sample data on a multi-user server: everyone sees the gallery, only an administrator loads, cancels or removes."""

from flowfile_core.catalog.samples import installer


def test_a_regular_user_sees_the_gallery_but_may_not_change_it(client_for):
    alice = client_for("alice")

    overview = alice.get("/catalog/samples")

    assert overview.status_code == 200
    assert overview.json()["can_manage"] is False
    assert alice.post("/catalog/samples/retail/load", json={"scale": None}).status_code == 403
    assert alice.post("/catalog/samples/tpch/load", json={"scale": 0.001}).status_code == 403
    assert alice.delete("/catalog/samples/retail").status_code == 403
    assert alice.post("/catalog/samples/jobs/anything/cancel").status_code == 403
    assert not any(job.status == "running" for job in installer.jobs())


def test_an_administrator_may_manage_the_gallery(client_for):
    admin = client_for("admin")

    assert admin.get("/catalog/samples").json()["can_manage"] is True
    assert admin.post("/catalog/samples/jobs/unknown/cancel").status_code == 404
