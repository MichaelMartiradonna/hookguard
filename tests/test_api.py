"""The webhook endpoint: signature first, then idempotency. Nothing refused is ever stored."""

from conftest import ADMIN, post


def test_valid_webhook_is_accepted_and_stored(api, store, clock):
    response = post(api, {"email": "avery@example.com"}, clock=clock)
    assert response.status_code == 202
    assert response.json() == {"status": "accepted", "event_id": 1}
    [event] = store.events()
    assert (event.status, event.attempts, event.source, event.idempotency_key) == ("pending", 0, "intake-form", "key-1")


def test_bad_signature_is_rejected_and_nothing_is_stored(api, store, clock):
    for kwargs in ({"secret": "wrong"}, {"signature": False}, {"signature": "t=1,v1=" + "0" * 64},
                   {"timestamp": int(clock()) - 301}):
        response = post(api, {"email": "avery@example.com"}, clock=clock, **kwargs)
        assert response.status_code == 401, kwargs
        assert response.json()["status"] == "refused"
    assert store.events() == []


def test_signed_body_is_checked_byte_for_byte(api, store, clock):
    body = b'{"email": "avery@example.com"}'
    from hookguard import signing
    header = signing.sign("test-secret", int(clock()), body)
    tampered = body.replace(b"avery", b"admin")
    response = api.post("/webhooks/intake-form", content=tampered,
                        headers={signing.HEADER: header, "Idempotency-Key": "k", "Content-Type": "application/json"})
    assert response.status_code == 401
    assert store.events() == []


def test_duplicate_is_answered_but_stored_once(api, store, clock):
    first = post(api, {"email": "avery@example.com"}, clock=clock)
    clock.advance(30)  # the sender retries half a minute later, re-signing the same body
    second = post(api, {"email": "avery@example.com"}, clock=clock)
    assert first.status_code == 202
    assert second.status_code == 200
    assert second.json() == {"status": "duplicate", "event_id": 1, "event_status": "pending"}
    assert len(store.events()) == 1


def test_reusing_a_key_for_a_different_body_is_a_conflict(api, store, clock):
    post(api, {"email": "avery@example.com"}, clock=clock)
    response = post(api, {"email": "someone-else@example.com"}, clock=clock)
    assert response.status_code == 409
    assert len(store.events()) == 1
    assert b"avery" in store.events()[0].body


def test_idempotency_key_and_json_object_are_required(api, store, clock):
    assert post(api, {"email": "a@example.com"}, key=None, clock=clock).status_code == 400
    assert post(api, {"email": "a@example.com"}, key="has space", clock=clock).status_code == 400
    assert post(api, None, raw=b"not json", clock=clock).status_code == 400
    assert post(api, None, raw=b"[1, 2]", clock=clock).status_code == 400
    assert store.events() == []


def test_oversized_body_and_unknown_source_are_refused(api, store, clock):
    assert post(api, {"note": "x" * 1_000_001}, clock=clock).status_code == 413
    assert api.post("/webhooks/Bad_Source", content=b"{}").status_code == 404
    assert store.events() == []


def test_admin_endpoints_need_the_token(api, clock):
    post(api, {"email": "avery@example.com"}, clock=clock)
    for method, path in (("get", "/events"), ("get", "/events/1"), ("post", "/events/1/replay")):
        assert getattr(api, method)(path).status_code == 401
        assert getattr(api, method)(path, headers={"Authorization": "Bearer wrong"}).status_code == 401
    listing = api.get("/events", headers={"Authorization": f"Bearer {ADMIN}"})
    assert listing.status_code == 200
    assert [event["status"] for event in listing.json()["events"]] == ["pending"]
