"""The HTTP side: accept signed webhooks fast, and let an operator inspect and replay events.

POST /webhooks/{source}   signed webhook in; 202 accepted, 200 duplicate, 401/400/409/413 refused
GET  /events              list events (optional ?status=dead)          admin token required
GET  /events/{id}         one event with its delivery attempts         admin token required
POST /events/{id}/replay  requeue a dead event                         admin token required
GET  /healthz             liveness

The webhook endpoint only verifies and stores; delivery happens in the worker. A sender gets
its answer in milliseconds whatever the downstream system is doing, and nothing accepted is
lost if the downstream system is down.
"""

import hashlib
import hmac
import json
import re
import time
from collections.abc import Callable

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from hookguard import signing
from hookguard.store import Event, Store

MAX_BODY_BYTES = 1_000_000
SOURCE = re.compile(r"[a-z0-9][a-z0-9-]{0,39}")
KEY = re.compile(r"[\x21-\x7e]{1,200}")  # printable ASCII, no spaces


def summary(event: Event) -> dict:
    return {"id": event.id, "source": event.source, "idempotency_key": event.idempotency_key,
            "status": event.status, "attempts": event.attempts, "replays": event.replays,
            "last_error": event.last_error, "received_at": event.received_at, "delivered_at": event.delivered_at}


def create_app(store: Store, secret: str, admin_token: str, clock: Callable[[], float] = time.time,
               tolerance: int = signing.DEFAULT_TOLERANCE_SECONDS) -> FastAPI:
    if not secret or not admin_token:
        raise ValueError("Both a signing secret and an admin token are required.")
    app = FastAPI(title="HookGuard", docs_url=None, redoc_url=None, openapi_url=None)

    def refuse(status: int, message: str) -> JSONResponse:
        return JSONResponse({"status": "refused", "error": message}, status_code=status)

    def require_admin(authorization: str | None) -> None:
        supplied = (authorization or "").removeprefix("Bearer ")
        if not hmac.compare_digest(supplied.encode(), admin_token.encode()):
            raise HTTPException(status_code=401, detail="Admin token required.")

    @app.post("/webhooks/{source}")
    async def receive(source: str, request: Request):
        if not SOURCE.fullmatch(source):
            return refuse(404, "Unknown source.")
        declared = request.headers.get("content-length", "")
        if declared.isdigit() and int(declared) > MAX_BODY_BYTES:
            return refuse(413, "Body too large.")
        body = await request.body()
        if len(body) > MAX_BODY_BYTES:
            return refuse(413, "Body too large.")
        # 1. Authenticity first: nothing unsigned is parsed or stored.
        try:
            signing.verify(secret, request.headers.get(signing.HEADER), body, clock(), tolerance)
        except signing.SignatureError as error:
            return refuse(401, str(error))
        # 2. Idempotency key: the sender's promise that a retry carries the same key.
        key = request.headers.get("Idempotency-Key", "")
        if not KEY.fullmatch(key):
            return refuse(400, "Idempotency-Key header is required (1-200 printable characters, no spaces).")
        try:
            if not isinstance(json.loads(body), dict):
                raise ValueError
        except ValueError:
            return refuse(400, "Body must be a JSON object.")
        digest = hashlib.sha256(body).hexdigest()
        event, created = store.accept(key, source, body, digest, clock())
        if created:
            return JSONResponse({"status": "accepted", "event_id": event.id}, status_code=202)
        # 3. Same key again: the same body is a duplicate (answered, never processed twice);
        #    a different body under a used key is a sender bug, refused loudly.
        if event.body_sha256 != digest:
            return refuse(409, "Idempotency-Key was already used with a different body.")
        return JSONResponse({"status": "duplicate", "event_id": event.id, "event_status": event.status}, status_code=200)

    @app.get("/events")
    def list_events(status: str | None = None, authorization: str | None = Header(default=None)):
        require_admin(authorization)
        return {"events": [summary(event) for event in store.events(status)]}

    @app.get("/events/{event_id}")
    def show_event(event_id: int, authorization: str | None = Header(default=None)):
        require_admin(authorization)
        event = store.get(event_id)
        if event is None:
            raise HTTPException(status_code=404, detail="No such event.")
        attempts = [{"attempt": row["attempt"], "at": row["at"], "outcome": row["outcome"], "detail": row["detail"]}
                    for row in store.attempts(event_id)]
        return {**summary(event), "attempt_log": attempts}

    @app.post("/events/{event_id}/replay")
    def replay(event_id: int, authorization: str | None = Header(default=None)):
        require_admin(authorization)
        event = store.replay(event_id, clock())
        if event is None:
            current = store.get(event_id)
            if current is None:
                raise HTTPException(status_code=404, detail="No such event.")
            raise HTTPException(status_code=409, detail=f"Only dead events can be replayed; this one is {current.status}.")
        return {"status": "requeued", "event": summary(event)}

    @app.get("/healthz")
    def health():
        return {"status": "ok"}

    return app
