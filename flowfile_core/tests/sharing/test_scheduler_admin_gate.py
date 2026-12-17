"""On a shared server only an admin starts or stops the embedded scheduler, which runs every user's schedules."""

from flowfile_core.scheduler import get_scheduler


def test_only_an_admin_starts_or_stops_the_scheduler(client_for):
    assert get_scheduler() is None
    alice = client_for("alice")
    try:
        for action in ("start", "stop"):
            refused = alice.post(f"/catalog/scheduler/{action}")
            assert refused.status_code == 403, refused.text
            assert get_scheduler() is None
    finally:
        stopped = client_for("admin").post("/catalog/scheduler/stop")
    assert stopped.status_code == 200, stopped.text
