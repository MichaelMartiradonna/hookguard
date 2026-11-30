import pytest

from hookguard import signing

BODY = b'{"email":"avery@example.com"}'
NOW = 1_800_000_000


def test_valid_signature_returns_its_timestamp():
    assert signing.verify("s3cret", signing.sign("s3cret", NOW, BODY), BODY, NOW) == NOW


@pytest.mark.parametrize("header, body, secret, message", [
    (None, BODY, "s3cret", "Missing"),
    ("", BODY, "s3cret", "Missing"),
    ("v1=abc", BODY, "s3cret", "Malformed"),
    ("t=abc,v1=" + "0" * 64, BODY, "s3cret", "Malformed"),
    (signing.sign("s3cret", NOW, BODY), BODY + b" ", "s3cret", "does not match"),           # one byte added
    (signing.sign("s3cret", NOW, BODY), BODY.replace(b"avery", b"avera"), "s3cret", "does not match"),  # one byte changed
    (signing.sign("other", NOW, BODY), BODY, "s3cret", "does not match"),                   # wrong secret
])
def test_bad_signatures_are_refused(header, body, secret, message):
    with pytest.raises(signing.SignatureError, match=message):
        signing.verify(secret, header, body, NOW)


def test_the_timestamp_is_signed_so_it_cannot_be_swapped():
    old = signing.sign("s3cret", NOW - 3600, BODY)
    forged = old.replace(f"t={NOW - 3600}", f"t={NOW}")  # fresh timestamp, old digest
    with pytest.raises(signing.SignatureError, match="does not match"):
        signing.verify("s3cret", forged, BODY, NOW)


@pytest.mark.parametrize("age, ok", [(0, True), (300, True), (301, False), (-301, False)])
def test_signatures_expire_after_five_minutes(age, ok):
    header = signing.sign("s3cret", NOW - age, BODY)
    if ok:
        signing.verify("s3cret", header, BODY, NOW)
    else:
        with pytest.raises(signing.SignatureError, match="outside the allowed window"):
            signing.verify("s3cret", header, BODY, NOW)
