"""Command line.

    python -m hookguard serve               run the webhook API (127.0.0.1:8710)
    python -m hookguard worker              deliver due events in a loop
    python -m hookguard send SOURCE FILE --key KEY [--url URL]   sign and send a JSON file (testing)
    python -m hookguard events [--status dead]                   list events from the database
    python -m hookguard replay EVENT_ID                          requeue a dead event
    python -m hookguard demo                end-to-end run against a deliberately flaky local "CRM"

Configuration comes from the environment (see .env.example): HOOKGUARD_SECRET, HOOKGUARD_ADMIN_TOKEN,
HOOKGUARD_DB (default hookguard.db) and HOOKGUARD_TARGET (the downstream URL, for the worker).
"""

import argparse
import json
import os
import sys
import time
from pathlib import Path

import httpx


def env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if not value:
        sys.exit(f"Set {name} first (see .env.example).")
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="hookguard", description="Receive webhooks reliably.")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--port", type=int, default=8710)
    worker = commands.add_parser("worker")
    worker.add_argument("--interval", type=float, default=1.0)
    send = commands.add_parser("send")
    send.add_argument("source")
    send.add_argument("file", type=Path)
    send.add_argument("--key", required=True)
    send.add_argument("--url", default="http://127.0.0.1:8710")
    events = commands.add_parser("events")
    events.add_argument("--status")
    replay = commands.add_parser("replay")
    replay.add_argument("event_id", type=int)
    commands.add_parser("demo")
    args = parser.parse_args(argv)

    from hookguard.store import Store

    if args.command == "serve":
        import uvicorn
        from hookguard.app import create_app
        app = create_app(Store(env("HOOKGUARD_DB", "hookguard.db")), env("HOOKGUARD_SECRET"), env("HOOKGUARD_ADMIN_TOKEN"))
        uvicorn.run(app, host="127.0.0.1", port=args.port)
    elif args.command == "worker":
        from hookguard.delivery import Deliverer
        deliverer = Deliverer(Store(env("HOOKGUARD_DB", "hookguard.db")), env("HOOKGUARD_TARGET"), httpx.Client())
        print(f"Delivering to {deliverer.target_url}; Ctrl+C to stop.")
        while True:
            for event_id, status in deliverer.run_once():
                print(f"event {event_id}: {status}")
            time.sleep(args.interval)
    elif args.command == "send":
        from hookguard import signing
        body = args.file.read_bytes()
        header = signing.sign(env("HOOKGUARD_SECRET"), int(time.time()), body)
        response = httpx.post(f"{args.url}/webhooks/{args.source}", content=body,
                              headers={signing.HEADER: header, "Idempotency-Key": args.key, "Content-Type": "application/json"})
        print(response.status_code, response.text)
    elif args.command == "events":
        for event in Store(env("HOOKGUARD_DB", "hookguard.db")).events(args.status):
            print(json.dumps({"id": event.id, "key": event.idempotency_key, "status": event.status,
                              "attempts": event.attempts, "last_error": event.last_error}))
    elif args.command == "replay":
        event = Store(env("HOOKGUARD_DB", "hookguard.db")).replay(args.event_id, time.time())
        if event is None:
            print(f"Event {args.event_id} is not dead (or does not exist); nothing replayed.", file=sys.stderr)
            return 1
        print(f"Event {event.id} requeued for delivery.")
    elif args.command == "demo":
        from hookguard.demo import run
        return run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
