"""End-to-end demo over real HTTP: HookGuard in front of a deliberately unreliable "CRM".

Two local servers run in background threads: HookGuard on 127.0.0.1:8710 and a fake CRM import
endpoint on 127.0.0.1:8711. The CRM misbehaves on purpose, by contact email:
    *.ok@     accepts the record (201)
    *.flaky@  answers 503 on the first two tries of each record, then accepts
    *.bad@    rejects it as invalid (422): retrying won't help
    *.down@   the CRM is "in an outage" (503) until the demo ends the outage
The CRM also counts how many times it imported each idempotency key, which shows nothing is
imported twice. Delays are shortened (0.2 s base) so the run takes seconds, not minutes.
All data is invented; the database is a temporary file that is deleted afterwards.
"""

import json
import tempfile
import threading
import time
from pathlib import Path

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from hookguard import signing
from hookguard.app import create_app
from hookguard.delivery import Deliverer, Policy
from hookguard.store import Store

SECRET = "demo-signing-secret-not-real"
ADMIN = "demo-admin-token-not-real"
HOOK, CRM = "http://127.0.0.1:8710", "http://127.0.0.1:8711"


def fake_crm() -> tuple[FastAPI, dict]:
    state = {"outage": True, "tries": {}, "imported": {}}
    app = FastAPI()

    @app.post("/import")
    async def import_contact(request: Request):
        key = request.headers["Idempotency-Key"]
        email = json.loads(await request.body())["email"]
        state["tries"][key] = state["tries"].get(key, 0) + 1
        if key in state["imported"]:  # the CRM honours Idempotency-Key: a repeat is not imported again
            return JSONResponse({"status": "already imported"}, status_code=200)
        if ".bad@" in email:
            return JSONResponse({"error": "invalid record: missing company"}, status_code=422)
        if ".down@" in email and state["outage"]:
            return JSONResponse({"error": "maintenance"}, status_code=503)
        if ".flaky@" in email and state["tries"][key] <= 2:
            return JSONResponse({"error": "temporarily unavailable"}, status_code=503)
        state["imported"][key] = state["imported"].get(key, 0) + 1
        return JSONResponse({"status": "imported"}, status_code=201)

    return app, state


def serve(app: FastAPI, port: int) -> uvicorn.Server:
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    threading.Thread(target=server.run, daemon=True).start()
    while not server.started:
        time.sleep(0.05)
    return server


def send(key: str, payload: dict, signature: str | None = None, timestamp: int | None = None) -> httpx.Response:
    body = json.dumps(payload).encode()
    header = signature or signing.sign(SECRET, timestamp or int(time.time()), body)
    return httpx.post(f"{HOOK}/webhooks/intake-form", content=body,
                      headers={signing.HEADER: header, "Idempotency-Key": key, "Content-Type": "application/json"})


def drain(deliverer: Deliverer, store: Store, limit: float = 20.0) -> None:
    """Run the worker until nothing is pending or retrying."""
    start = time.time()
    while time.time() - start < limit:
        deliverer.run_once()
        if not any(event.status in ("pending", "retrying", "delivering") for event in store.events()):
            return
        time.sleep(0.05)


def table(store: Store, crm_state: dict) -> None:
    print(f"  {'id':>2}  {'idempotency key':<18} {'status':<10} {'attempts':>8}  {'CRM imports':>11}  last error")
    for event in store.events():
        imports = crm_state["imported"].get(event.idempotency_key, 0)
        print(f"  {event.id:>2}  {event.idempotency_key:<18} {event.status:<10} {event.attempts:>8}  {imports:>11}  {event.last_error or ''}")


def run() -> int:
    crm_app, crm_state = fake_crm()
    with tempfile.TemporaryDirectory() as folder:
        store = Store(Path(folder) / "demo.db")
        servers = [serve(create_app(store, SECRET, ADMIN), 8710), serve(crm_app, 8711)]
        policy = Policy(max_attempts=4, base_delay=0.2, factor=2.0, max_delay=2.0)
        deliverer = Deliverer(store, f"{CRM}/import", httpx.Client(), policy)
        try:
            print("1. Senders post webhooks (HMAC-signed, each with an Idempotency-Key)")
            sends = [
                ("contact-1001", {"email": "avery.ok@example.com"}, None, None, "valid"),
                ("contact-1001", {"email": "avery.ok@example.com"}, None, None, "same key again (a sender retry)"),
                ("contact-1002", {"email": "jordan.flaky@example.com"}, None, None, "valid; CRM hiccups twice"),
                ("contact-1003", {"email": "riley.bad@example.com"}, None, None, "valid; CRM rejects the record"),
                ("contact-1004", {"email": "casey.down@example.com"}, None, None, "valid; CRM in an outage"),
                ("contact-1005", {"email": "morgan.ok@example.com"}, "t=1,v1=" + "0" * 64, None, "forged signature"),
                ("contact-1006", {"email": "quinn.ok@example.com"}, None, int(time.time()) - 3600, "signed an hour ago"),
            ]
            for key, payload, signature, timestamp, label in sends:
                response = send(key, payload, signature, timestamp)
                print(f"   {label:<34} -> {response.status_code} {response.json()}")

            print("\n2. Worker delivers to the CRM, retrying with backoff (0.2 s, 0.4 s, 0.8 s; 4 attempts max)")
            drain(deliverer, store)
            table(store, crm_state)
            dead = store.events("dead")
            print(f"\n   Dead-letter queue: {[event.id for event in dead]}")
            for event in dead:
                log = [(row["attempt"], row["outcome"], row["detail"]) for row in store.attempts(event.id)]
                print(f"   event {event.id} attempts: {log}")

            print("\n3. The CRM outage ends; an operator replays the dead outage event through the admin API")
            crm_state["outage"] = False
            outage = next(event for event in dead if event.idempotency_key == "contact-1004")
            denied = httpx.post(f"{HOOK}/events/{outage.id}/replay")
            print(f"   replay without the admin token -> {denied.status_code}")
            replay = httpx.post(f"{HOOK}/events/{outage.id}/replay", headers={"Authorization": f"Bearer {ADMIN}"})
            print(f"   replay with the admin token    -> {replay.status_code} {replay.json()['status']}")
            drain(deliverer, store)
            table(store, crm_state)
            imported = sum(crm_state["imported"].values())
            print(f"\n   Records imported by the CRM: {imported} (each once); CRM requests received: {sum(crm_state['tries'].values())}")
        finally:
            for server in servers:
                server.should_exit = True
            time.sleep(0.3)
            deliverer.client.close()
            store.close()
    return 0
