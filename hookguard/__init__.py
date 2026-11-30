"""HookGuard: receive webhooks reliably.

Verify the sender's HMAC signature, process each idempotency key once, deliver to the
downstream system with retries and exponential backoff, park what keeps failing in a
dead-letter queue, and replay it once the cause is fixed.
"""
