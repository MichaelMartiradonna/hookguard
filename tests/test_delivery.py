"""Delivery: retries with exponential backoff, a dead-letter queue, and processing each event once."""

import httpx
import pytest

from conftest import Downstream, post
from hookguard.delivery import Deliverer, Policy, backoff

POLICY = Policy(max_attempts=5, base_delay=1.0, factor=2.0, max_delay=300.0)


def deliverer(store, clock, downstream, policy=POLICY):
    return Deliverer(store, "https://crm.example/import", httpx.Client(transport=httpx.MockTransport(downstream)),
                     policy, clock=clock, rng=lambda: 0.0)


def run_until_settled(worker, store, clock, step=0.5, limit=1000):
    """Advance the fake clock in small steps, running the worker each time, until nothing is due."""
    for _ in range(limit):
        worker.run_once()
        if all(event.status in ("delivered", "dead") for event in store.events()):
            return
        clock.advance(step)
    raise AssertionError("events never settled")


def test_healthy_downstream_gets_it_once_with_the_key(api, store, clock):
    post(api, {"email": "avery@example.com"}, key="contact-1", clock=clock)
    downstream = Downstream(201)
    assert deliverer(store, clock, downstream).run_once() == [(1, "delivered")]
    [request] = downstream.requests
    assert request.headers["Idempotency-Key"] == "contact-1"
    assert request.headers["X-HookGuard-Attempt"] == "1"
    assert request.content == b'{"email": "avery@example.com"}'
    assert store.get(1).delivered_at == clock()


def test_failed_delivery_retries_with_exponential_backoff(api, store, clock):
    post(api, {"email": "avery@example.com"}, clock=clock)
    start = clock()
    worker = deliverer(store, clock, Downstream(503, 500, httpx.ConnectError("refused"), 201))
    run_until_settled(worker, store, clock, step=0.25)
    event = store.get(1)
    assert (event.status, event.attempts) == ("delivered", 4)
    attempts = store.attempts(1)
    assert [row["outcome"] for row in attempts] == ["retry", "retry", "retry", "delivered"]
    # Waits of 1, 2 and 4 seconds between the four attempts.
    times = [row["at"] - start for row in attempts]
    assert [round(later - earlier, 2) for earlier, later in zip(times, times[1:])] == [1.0, 2.0, 4.0]


def test_backoff_doubles_is_capped_and_jitter_only_shortens():
    assert [backoff(POLICY, n, lambda: 0.0) for n in range(1, 6)] == [1.0, 2.0, 4.0, 8.0, 16.0]
    assert backoff(Policy(base_delay=1, max_delay=60), 20, lambda: 0.0) == 60.0
    jittery = Policy(jitter=0.2)
    assert backoff(jittery, 3, lambda: 1.0) == pytest.approx(3.2)
    assert backoff(jittery, 3, lambda: 0.0) == 4.0


def test_retry_after_from_the_downstream_is_honoured(api, store, clock):
    post(api, {"email": "avery@example.com"}, clock=clock)
    worker = deliverer(store, clock, Downstream((429, {"Retry-After": "30"}), 201))
    worker.run_once()
    assert store.get(1).next_attempt_at == clock() + 30  # not the 1 s backoff
    clock.advance(29)
    assert worker.run_once() == []                       # not due yet
    clock.advance(1)
    assert worker.run_once() == [(1, "delivered")]


def test_persistent_failure_lands_in_dead_letter(api, store, clock):
    post(api, {"email": "avery@example.com"}, clock=clock)
    worker = deliverer(store, clock, Downstream(*[503] * 10))
    run_until_settled(worker, store, clock)
    event = store.get(1)
    assert (event.status, event.attempts) == ("dead", 5)
    assert event.last_error == "Gave up after 5 attempts; last: HTTP 503"
    assert [row["outcome"] for row in store.attempts(1)] == ["retry"] * 4 + ["gave_up"]
    assert [event.id for event in store.events("dead")] == [1]


@pytest.mark.parametrize("code", [400, 401, 404, 422])
def test_non_retryable_rejection_goes_straight_to_dead_letter(api, store, clock, code):
    post(api, {"email": "avery@example.com"}, clock=clock)
    downstream = Downstream(code)
    assert deliverer(store, clock, downstream).run_once() == [(1, "dead")]
    assert len(downstream.requests) == 1
    assert store.get(1).last_error == f"HTTP {code} (not retryable)"


@pytest.mark.parametrize("code", [408, 425, 429, 500, 502, 503, 504])
def test_temporary_errors_are_retried(api, store, clock, code):
    post(api, {"email": "avery@example.com"}, clock=clock)
    assert deliverer(store, clock, Downstream(code)).run_once() == [(1, "retrying")]


def test_timeout_is_retried(api, store, clock):
    post(api, {"email": "avery@example.com"}, clock=clock)
    worker = deliverer(store, clock, Downstream(httpx.ReadTimeout("slow"), 201))
    assert worker.run_once() == [(1, "retrying")]
    assert "ReadTimeout" in store.get(1).last_error


def test_duplicate_webhook_is_delivered_once(api, store, clock):
    for _ in range(3):  # the sender sends the same event three times
        post(api, {"email": "avery@example.com"}, key="contact-7", clock=clock)
    downstream = Downstream()
    run_until_settled(deliverer(store, clock, downstream), store, clock)
    assert len(downstream.requests) == 1


def test_a_crashed_workers_claim_expires_and_the_event_is_not_lost(api, store, clock):
    post(api, {"email": "avery@example.com"}, clock=clock)
    assert [event.id for event in store.claim_due(clock(), lease_seconds=60)] == [1]  # a worker claims it, then dies
    worker = deliverer(store, clock, Downstream(201))
    assert worker.run_once() == []          # still leased: nobody delivers it twice meanwhile
    clock.advance(61)
    assert worker.run_once() == [(1, "delivered")]
