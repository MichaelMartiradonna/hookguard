# HookGuard

[![tests](https://github.com/MichaelMartiradonna/hookguard/actions/workflows/tests.yml/badge.svg)](https://github.com/MichaelMartiradonna/hookguard/actions/workflows/tests.yml)

A small service that receives webhooks the way integrations need: it checks that each one really came from the sender, processes each event once even when the sender repeats it, keeps retrying a delivery the downstream system can't take right now, and parks what keeps failing where an operator can see it and replay it.

Python, FastAPI and SQLite. No cloud services; runs on one machine.

![Captured terminal output of the end-to-end demo](docs/demo-run.png)

## Why it matters for integrations

Webhooks are how most SaaS tools tell each other that something happened: a form was submitted, a deal closed, a payment cleared. They fail in four ordinary ways, and each one quietly corrupts data if nobody handles it:

| What goes wrong | What it costs | What HookGuard does |
|---|---|---|
| Anyone can POST to a public URL | Fake records in the CRM | Verifies an **HMAC-SHA256 signature** over the exact bytes, with a timestamp so an old signature can't be reused |
| Senders retry when they don't hear back in time | The same contact imported twice | Requires an **Idempotency-Key**; a repeat is answered but never processed again |
| The downstream system has a hiccup or an outage | Events lost | Stores first, answers `202` at once, then delivers with **retries and exponential backoff** |
| A record can never be accepted, or retries run out | Silent loss, or retrying forever | Moves it to a **dead-letter queue** with its full attempt log, and **replays** it after a fix |

## How it works

```text
 sender ──POST /webhooks/{source}──► HookGuard API ──► SQLite (events, attempts)
          X-HookGuard-Signature        1. signature valid and fresh?       401 if not, nothing stored
          Idempotency-Key              2. key seen before?                 200 duplicate (409 if the body differs)
                                       3. store, answer 202 at once
                                                       │
                              worker (python -m hookguard worker)
                                       claims due events with a lease ──► POST downstream (same Idempotency-Key)
                                         2xx                → delivered
                                         5xx/408/425/429, network error, timeout
                                                            → retrying: wait 1, 2, 4, 8 ... s (capped, honours Retry-After)
                                         other 4xx, or out of attempts
                                                            → dead (dead-letter queue)
                                       operator: POST /events/{id}/replay or python -m hookguard replay ID → pending again
```

- **Signatures** (`hookguard/signing.py`): `X-HookGuard-Signature: t=<unix time>,v1=<hex HMAC-SHA256 of "t.body">`, compared in constant time, valid for 5 minutes. It's the same `t=…,v1=…` scheme Stripe uses for its webhooks.
- **Idempotency** (`app.py`, `store.py`): the key is unique in the database, so two concurrent copies can't both be stored. The same key with a different body is refused (409): that's a sender bug, not a retry.
- **Delivery** (`delivery.py`): retryable failures wait `base x factor^(n-1)` seconds, capped (defaults: 1 s, doubling, 300 s cap, 5 attempts, 10 s timeout), with optional jitter. Each delivery carries the original Idempotency-Key, so a downstream system that honours it also stays clean if a response gets lost and a retry follows.
- **Crash safety** (`store.py`): a worker claims events with a lease inside one SQLite transaction. If it dies mid-delivery, the lease expires and the event is picked up again; nothing accepted is lost.
- **Admin** (`app.py`, `__main__.py`): list, inspect (with the attempt log) and replay events, behind a bearer token, or from the command line on the server.

## Run it

Windows PowerShell. Needs Python 3.11+ (the pinned FastAPI and Uvicorn require it) and SQLite 3.35+ (for `RETURNING`). Tested on Python 3.14.2; GitHub Actions runs the tests on 3.12 and 3.13.

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.venv\Scripts\python.exe -m hookguard demo      # the end-to-end run in the screenshot
.venv\Scripts\python.exe -m pytest              # the test suite
```

For a real setup, set the variables listed in `.env.example` as environment variables in each terminal (for example `$env:HOOKGUARD_SECRET = "..."`; HookGuard doesn't read a `.env` file, and real values never go in the repository). Then, in three terminals:

```powershell
.venv\Scripts\python.exe -m hookguard serve                               # API on 127.0.0.1:8710
.venv\Scripts\python.exe -m hookguard worker                              # delivers to HOOKGUARD_TARGET
.venv\Scripts\python.exe -m hookguard send intake-form examples\contact.json --key contact-1001
.venv\Scripts\python.exe -m hookguard events --status dead
.venv\Scripts\python.exe -m hookguard replay 4
```

## Results (run on 2026-12-01)

**Tests:** `pytest`: **43 passed**. Signing 13, API 8, delivery 19, replay 3. Each behavior has its own test: a bad, forged, stale or tampered signature is rejected and nothing is stored; a duplicate is answered and delivered once; temporary failures retry at exactly 1, 2 and 4 s; `Retry-After` is honoured; persistent failure (logged as `gave_up` on the last attempt) and non-retryable 4xx land in dead-letter; a crashed worker's claim expires; replay works through the API and the command line. The tests use a mock downstream and a hand-moved clock, so they need no network and take under 2 s.

**Demo** (`python -m hookguard demo`): HookGuard and a deliberately unreliable "CRM" running as two real local HTTP servers, with shortened delays (0.2 s base, 4 attempts):

| Sent | HookGuard's answer | Outcome |
|---|---|---|
| Valid contact | 202 accepted | Delivered on attempt 1 |
| Same Idempotency-Key again | 200 duplicate | Not processed again |
| Valid; CRM answers 503 twice | 202 accepted | Delivered on attempt 3 |
| Valid; CRM rejects the record (422) | 202 accepted | Dead after 1 attempt (not retryable) |
| Valid; CRM in an outage (503) | 202 accepted | Dead after 4 attempts; replayed after the outage, delivered |
| Forged signature | 401 | Never stored |
| Signed an hour ago | 401 | Never stored |

Replay without the admin token: 401. The CRM imported **3 records, each once**, from 10 requests. The demo's data is invented and its database is a temporary file.

## Limits and next steps

- One SQLite file means one host. For several API or worker processes on different machines, the same design moves to PostgreSQL (`SELECT ... FOR UPDATE SKIP LOCKED` for claims) or a managed queue.
- Delivery is at-least-once. "Exactly once" in the CRM depends on it honouring the Idempotency-Key, as the demo's CRM does.
- One shared secret per deployment. Per-sender secrets and key rotation (accepting two secrets during a changeover) are the next step for several senders.
- No web dashboard: operators use the admin API or the command line.

It pairs with [intake-webhook](https://github.com/MichaelMartiradonna/intake-webhook), which validates form submissions in n8n: HookGuard is the reliability layer in front of a system like that.
