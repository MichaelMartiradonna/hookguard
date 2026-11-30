"""Replay: a dead event goes back in the queue, once the cause is fixed, by an operator."""

import httpx

from conftest import ADMIN, Downstream, post
from hookguard.__main__ import main
from hookguard.delivery import Deliverer, Policy

ADMIN_HEADERS = {"Authorization": f"Bearer {ADMIN}"}


def dead_event(api, store, clock):
    post(api, {"email": "avery@example.com"}, clock=clock)
    worker = Deliverer(store, "https://crm.example/import", httpx.Client(transport=httpx.MockTransport(Downstream(422))),
                       Policy(), clock=clock, rng=lambda: 0.0)
    worker.run_once()
    assert store.get(1).status == "dead"


def test_replay_through_the_api_delivers_after_the_fix(api, store, clock):
    dead_event(api, store, clock)
    response = api.post("/events/1/replay", headers=ADMIN_HEADERS)
    assert response.status_code == 200
    assert response.json()["event"]["status"] == "pending"
    downstream = Downstream(201)  # the bad field was fixed on the CRM side
    worker = Deliverer(store, "https://crm.example/import", httpx.Client(transport=httpx.MockTransport(downstream)),
                       Policy(), clock=clock)
    assert worker.run_once() == [(1, "delivered")]
    event = store.get(1)
    assert (event.replays, event.attempts) == (1, 1)
    # The attempt log keeps the history: the rejection, then the delivery after replay.
    assert [row["outcome"] for row in store.attempts(1)] == ["reject", "delivered"]
    detail = api.get("/events/1", headers=ADMIN_HEADERS).json()
    assert [row["outcome"] for row in detail["attempt_log"]] == ["reject", "delivered"]


def test_only_dead_events_can_be_replayed(api, store, clock):
    post(api, {"email": "avery@example.com"}, clock=clock)
    response = api.post("/events/1/replay", headers=ADMIN_HEADERS)
    assert response.status_code == 409
    assert "pending" in response.json()["detail"]
    assert api.post("/events/99/replay", headers=ADMIN_HEADERS).status_code == 404


def test_replay_command_line(api, store, clock, tmp_path, monkeypatch, capsys):
    dead_event(api, store, clock)
    monkeypatch.setenv("HOOKGUARD_DB", str(tmp_path / "events.db"))
    assert main(["replay", "1"]) == 0
    assert "requeued" in capsys.readouterr().out
    assert main(["replay", "1"]) == 1  # now pending, not dead
    assert store.get(1).status == "pending"
