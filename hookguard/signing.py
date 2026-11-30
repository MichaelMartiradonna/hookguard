"""HMAC-SHA256 webhook signatures with a timestamp, in the style Stripe and others use.

The sender computes HMAC-SHA256(secret, f"{timestamp}.{raw body}") and sends
    X-HookGuard-Signature: t=<unix seconds>,v1=<hex digest>
The receiver recomputes it over the exact bytes it received. The timestamp is inside the
signed text, so an attacker can't reuse an old signature with a fresh timestamp, and a
signature older than the tolerance window is refused (replay protection).
"""

import hashlib
import hmac

HEADER = "X-HookGuard-Signature"
DEFAULT_TOLERANCE_SECONDS = 300


class SignatureError(ValueError):
    """The signature is missing, malformed, wrong, or too old. The message is safe to return."""


def sign(secret: str, timestamp: int, body: bytes) -> str:
    digest = hmac.new(secret.encode("utf-8"), f"{timestamp}.".encode("ascii") + body, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={digest}"


def verify(secret: str, header: str | None, body: bytes, now: float,
           tolerance: int = DEFAULT_TOLERANCE_SECONDS) -> int:
    """Return the signed timestamp, or raise SignatureError. Never compares digests with ==."""
    if not header:
        raise SignatureError("Missing signature header.")
    parts = dict(item.split("=", 1) for item in header.split(",") if "=" in item)
    timestamp, digest = parts.get("t", ""), parts.get("v1", "")
    if not timestamp.isdigit() or len(digest) != 64:
        raise SignatureError("Malformed signature header.")
    expected = sign(secret, int(timestamp), body).split("v1=", 1)[1]
    # compare_digest takes the same time whether the first or the last character differs.
    if not hmac.compare_digest(expected, digest):
        raise SignatureError("Signature does not match.")
    if abs(now - int(timestamp)) > tolerance:
        raise SignatureError("Signature timestamp is outside the allowed window.")
    return int(timestamp)
