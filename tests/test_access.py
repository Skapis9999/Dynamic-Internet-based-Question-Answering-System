"""Access control: client IP, region, Google tokens, daily quotas."""
import importlib
import time

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

CLIENT_ID = "test-client.apps.googleusercontent.com"


@pytest.fixture
def access(monkeypatch):
    monkeypatch.setenv("ACCESS_CONTROL", "on")
    monkeypatch.setenv("GEO_ALLOW_COUNTRIES", "NL,GR")
    monkeypatch.setenv("QUOTA_ANONYMOUS", "1")
    monkeypatch.setenv("QUOTA_SIGNED_IN", "3")
    monkeypatch.setenv("GOOGLE_CLIENT_ID", CLIENT_ID)
    monkeypatch.setenv("XFF_HOPS", "0")
    monkeypatch.delenv("REDIS_URL", raising=False)
    from services.api import access as mod
    return importlib.reload(mod)


# Addresses from the shipped DB-IP ranges (checked when the data was extracted).
NL_IP = "2.16.6.1"          # 2.16.6.0-2.16.7.255 is NL
NOT_NL_IP = "8.8.8.8"


def test_client_ip_takes_entry_appended_by_google(access):
    # The client may send its own X-Forwarded-For; Google appends the real address last.
    assert access.client_ip("10.0.0.5", "1.2.3.4, 9.9.9.9") == "9.9.9.9"
    assert access.client_ip("10.0.0.5", None) is None


def test_client_ip_without_proxy(access, monkeypatch):
    monkeypatch.setattr(access, "XFF_HOPS", -1)
    assert access.client_ip("10.0.0.5", "1.2.3.4") == "10.0.0.5"


def test_ipv6_shares_quota_per_64(access):
    assert access.ip_bucket("2001:db8:1:2::1") == access.ip_bucket("2001:db8:1:2:ffff::9")
    assert access.ip_bucket("2001:db8:1:3::1") != access.ip_bucket("2001:db8:1:2::1")
    assert access.ip_bucket("::ffff:1.2.3.4") == "1.2.3.4"


def test_region(access):
    assert access.region_ok(NL_IP)
    assert not access.region_ok(NOT_NL_IP)
    assert not access.region_ok("10.0.0.1")       # private addresses are not in any country
    assert not access.region_ok(None)
    assert not access.region_ok("not-an-ip")
    assert access.region_names() == "the Netherlands and Greece"


def test_greek_ranges_loaded(access):
    import gzip
    with gzip.open(access.DATA / "geo-gr.csv.gz", "rt") as f:
        start = next(line for line in f if not line.startswith("#")).split(",")[0]
    assert access.region_ok(start)


def test_anonymous_quota_one_per_day(access):
    c = access.admit(access.identify("p", NL_IP, None))
    assert c.remaining == 0
    with pytest.raises(access.Denied) as e:
        access.admit(access.identify("p", NL_IP, None))
    assert e.value.status == 429 and "Sign in" in e.value.message


def test_outside_region_denied(access):
    with pytest.raises(access.Denied) as e:
        access.admit(access.identify("p", NOT_NL_IP, None))
    assert e.value.status == 403 and "Greece" in e.value.message


# ---- Google ID tokens, signed with a test key -------------------------------------------------

@pytest.fixture
def signer(access, monkeypatch):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    class Key:
        def __init__(self, k): self.key = k
    monkeypatch.setattr(access._jwks, "get_signing_key_from_jwt", lambda t: Key(key.public_key()))

    def make(**over):
        claims = {"iss": "https://accounts.google.com", "aud": CLIENT_ID, "sub": "user-1",
                  "exp": int(time.time()) + 3600, "iat": int(time.time())}
        claims.update(over)
        return "Bearer " + jwt.encode(claims, key, algorithm="RS256")
    return make


def test_signed_in_quota_three_per_day(access, signer):
    for left in (2, 1, 0):
        assert access.admit(access.identify("p", NL_IP, signer())).remaining == left
    with pytest.raises(access.Denied) as e:
        access.admit(access.identify("p", NL_IP, signer()))
    assert e.value.status == 429
    # A different account from the same address still has its own questions.
    assert access.admit(access.identify("p", NL_IP, signer(sub="user-2"))).remaining == 2


def test_signed_in_still_needs_region(access, signer):
    with pytest.raises(access.Denied) as e:
        access.admit(access.identify("p", NOT_NL_IP, signer()))
    assert e.value.status == 403


@pytest.mark.parametrize("bad", [
    {"aud": "someone-elses-client"},
    {"iss": "https://evil.example"},
    {"exp": int(time.time()) - 10},
])
def test_bad_tokens_rejected(access, signer, bad):
    with pytest.raises(access.Denied) as e:
        access.identify("p", NL_IP, signer(**bad))
    assert e.value.status == 401


def test_forged_signature_rejected(access, signer):
    other = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    forged = jwt.encode({"iss": "accounts.google.com", "aud": CLIENT_ID, "sub": "x",
                         "exp": int(time.time()) + 60}, other, algorithm="RS256")
    with pytest.raises(access.Denied):
        access.identify("p", NL_IP, "Bearer " + forged)


def test_off_means_unlimited(monkeypatch):
    monkeypatch.setenv("ACCESS_CONTROL", "off")
    from services.api import access as mod
    mod = importlib.reload(mod)
    c = mod.admit(mod.identify("1.2.3.4", None, None))
    assert c.limit is None and c.region_ok
