"""Deliver accepted events downstream, with retries, exponential backoff and a dead-letter queue.

What counts as worth retrying:
    network error or timeout, 5xx, 408, 425, 429   -> retry later (the problem may clear)
    any other 4xx                                  -> dead at once (resending the same request won't help)
    2xx                                            -> delivered
Every delivery carries the event's Idempotency-Key, so the downstream system can drop a repeat
if a retry follows a response that was lost on the way back.
"""

import random
import time
from collections.abc import Callable
from dataclasses import dataclass

import httpx

from hookguard.store import Event, Store

RETRYABLE_STATUS = {408, 425, 429}


@dataclass(frozen=True)
class Policy:
    max_attempts: int = 5
    base_delay: float = 1.0      # seconds before the 2nd attempt
    factor: float = 2.0          # each wait is this many times the previous one
    max_delay: float = 300.0     # no single wait is longer than this
    jitter: float = 0.0          # 0.2 = shorten each wait by up to 20%, so retries don't arrive in lockstep
    timeout: float = 10.0        # seconds to wait for the downstream system


def backoff(policy: Policy, attempt: int, rng: Callable[[], float] = random.random) -> float:
    """Seconds to wait after failed attempt number `attempt` (1-based): base, base*f, base*f^2 ..., capped."""
    delay = min(policy.max_delay, policy.base_delay * policy.factor ** (attempt - 1))
    return delay * (1 - policy.jitter * rng())


def classify(response: httpx.Response | None, error: Exception | None) -> tuple[str, str, float | None]:
    """Return (outcome, detail, retry_after_seconds). Outcome is 'delivered', 'retry' or 'reject'.

    A 'retry' on the last allowed attempt is logged as 'gave_up' by the caller.
    """
    if error is not None:
        return "retry", f"{type(error).__name__}: {error}"[:300], None
    code = response.status_code
    if 200 <= code < 300:
        return "delivered", f"HTTP {code}", None
    retry_after = None
    if response.headers.get("Retry-After", "").isdigit():
        retry_after = float(response.headers["Retry-After"])
    if code >= 500 or code in RETRYABLE_STATUS:
        return "retry", f"HTTP {code}", retry_after
    return "reject", f"HTTP {code} (not retryable)", None


class Deliverer:
    def __init__(self, store: Store, target_url: str, client: httpx.Client, policy: Policy = Policy(),
                 clock: Callable[[], float] = time.time, rng: Callable[[], float] = random.random,
                 lease_seconds: float = 60.0):
        self.store, self.target_url, self.client, self.policy = store, target_url, client, policy
        self.clock, self.rng, self.lease_seconds = clock, rng, lease_seconds

    def run_once(self) -> list[tuple[int, str]]:
        """Attempt every event that is due now, once each. Returns (event id, new status) pairs."""
        results = []
        for event in self.store.claim_due(self.clock(), self.lease_seconds):
            results.append((event.id, self._attempt(event)))
        return results

    def _attempt(self, event: Event) -> str:
        attempt = event.attempts + 1
        response = error = None
        try:
            response = self.client.post(self.target_url, content=event.body, timeout=self.policy.timeout, headers={
                "Content-Type": "application/json",
                "Idempotency-Key": event.idempotency_key,
                "X-HookGuard-Event": str(event.id),
                "X-HookGuard-Attempt": str(attempt),
            })
        except httpx.HTTPError as exc:
            error = exc
        outcome, detail, retry_after = classify(response, error)
        now = self.clock()
        if outcome == "delivered":
            status, next_at = "delivered", None
        elif outcome == "retry" and attempt < self.policy.max_attempts:
            wait = backoff(self.policy, attempt, self.rng)
            if retry_after is not None:
                wait = max(wait, min(retry_after, self.policy.max_delay))
            status, next_at = "retrying", now + wait
        else:
            status, next_at = "dead", None
            if outcome == "retry":
                outcome = "gave_up"
                detail = f"Gave up after {attempt} attempts; last: {detail}"
        self.store.finish(event.id, attempt, now, outcome, detail, status, next_at)
        return status
