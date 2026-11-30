import json

import httpx
import pytest
from fastapi.testclient import TestClient

from hookguard import signing
from hookguard.app import create_app
from hookguard.store import Store

SECRET = "test-secret"
ADMIN = "test-admin-token"


class Clock:
    """A clock the test moves by hand, so backoff timing can be checked exactly."""

    def __init__(self, now: float = 1_800_000_000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class Downstream:
    """A scripted downstream system: answers from a list of status codes (or exceptions), then 201."""

    def __init__(self, *answers):
        self.answers, self.requests = list(answers), []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        answer = self.answers.pop(0) if self.answers else 201
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, tuple):
            code, headers = answer
            return httpx.Response(code, headers=headers)
        return httpx.Response(answer)


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path / "events.db")
    yield store
    store.close()


@pytest.fixture
def api(store, clock):
    return TestClient(create_app(store, SECRET, ADMIN, clock=clock))


def post(api, payload, key="key-1", secret=SECRET, timestamp=None, signature=None, clock=None, raw=None):
    body = raw if raw is not None else json.dumps(payload).encode()
    stamp = timestamp if timestamp is not None else int(clock() if clock else 1_800_000_000)
    headers = {"Content-Type": "application/json"}
    if signature is not False:
        headers[signing.HEADER] = signature or signing.sign(secret, stamp, body)
    if key is not None:
        headers["Idempotency-Key"] = key
    return api.post("/webhooks/intake-form", content=body, headers=headers)
