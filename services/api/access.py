"""Who may ask, and how often: region check, Google sign-in, daily question quotas.

Off by default (local and thesis runs). With ACCESS_CONTROL=on:
  * only clients whose IP is in GEO_ALLOW_COUNTRIES may ask (DB-IP Lite ranges, data/geo-*.csv.gz),
  * anonymous clients get QUOTA_ANONYMOUS questions per day per IP (per /64 for IPv6, which a single
    household usually gets whole),
  * clients signed in with Google get QUOTA_SIGNED_IN per day per Google account,
  * "day" is the calendar day in QUOTA_TZ.
Counters live in Redis (REDIS_URL) so every API instance shares them, or in memory for local tests.
"""
import bisect
import csv
import gzip
import ipaddress
import os
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import jwt

ENABLED = os.getenv("ACCESS_CONTROL", "off") == "on"
GEO_ALLOW = [c.strip().upper() for c in os.getenv("GEO_ALLOW_COUNTRIES", "").split(",") if c.strip()]
QUOTA_ANONYMOUS = int(os.getenv("QUOTA_ANONYMOUS", "1"))
QUOTA_SIGNED_IN = int(os.getenv("QUOTA_SIGNED_IN", "3"))
QUOTA_TZ = ZoneInfo(os.getenv("QUOTA_TZ", "Europe/Amsterdam"))
GOOGLE_CLIENT_ID = os.getenv("GOOGLE_CLIENT_ID", "")
REDIS_URL = os.getenv("REDIS_URL", "")
# How to find the client's IP. -1: the TCP peer (no proxy, e.g. kubectl port-forward).
# N >= 0: the X-Forwarded-For entry N places from the right. Google's front end *appends* the
# address it saw, so on Cloud Run the last entry (0) is the real client; anything to its left was
# sent by the client and can be forged. Behind an extra load balancer it would be 1.
XFF_HOPS = int(os.getenv("XFF_HOPS", "-1"))

DATA = Path(__file__).parent / "data"
GOOGLE_ISSUERS = ["accounts.google.com", "https://accounts.google.com"]
GOOGLE_JWKS = "https://www.googleapis.com/oauth2/v3/certs"


# ---- client address -------------------------------------------------------------------------

def client_ip(peer: str | None, forwarded_for: str | None) -> str | None:
    if XFF_HOPS < 0 or not forwarded_for:
        return peer if XFF_HOPS < 0 else None
    parts = [p.strip() for p in forwarded_for.split(",") if p.strip()]
    return parts[-1 - XFF_HOPS] if len(parts) > XFF_HOPS else None


def ip_bucket(ip: str) -> str:
    """Quota key for an address: the address itself, or its /64 for IPv6."""
    addr = ipaddress.ip_address(ip)
    if isinstance(addr, ipaddress.IPv6Address):
        if addr.ipv4_mapped:
            return str(addr.ipv4_mapped)
        return str(ipaddress.IPv6Network(f"{addr}/64", strict=False))
    return str(addr)


# ---- region -----------------------------------------------------------------------------------

class Ranges:
    """Sorted, non-overlapping IP ranges with O(log n) lookup, per IP version."""

    def __init__(self, pairs):
        by_version: dict[int, list[tuple[int, int]]] = {4: [], 6: []}
        for start, end in pairs:
            a, b = ipaddress.ip_address(start), ipaddress.ip_address(end)
            by_version[a.version].append((int(a), int(b)))
        self.starts, self.ends = {}, {}
        for v, rs in by_version.items():
            rs.sort()
            self.starts[v] = [s for s, _ in rs]
            self.ends[v] = [e for _, e in rs]

    def __contains__(self, ip: str) -> bool:
        addr = ipaddress.ip_address(ip)
        if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped:
            addr = addr.ipv4_mapped
        n, v = int(addr), addr.version
        i = bisect.bisect_right(self.starts[v], n) - 1
        return i >= 0 and n <= self.ends[v][i]


def load_ranges(countries: list[str]) -> Ranges:
    pairs = []
    for cc in countries:
        with gzip.open(DATA / f"geo-{cc.lower()}.csv.gz", "rt", encoding="utf-8") as f:
            pairs += [(r[0], r[1]) for r in csv.reader(line for line in f if not line.startswith("#"))]
    return Ranges(pairs)


_allowed = load_ranges(GEO_ALLOW) if ENABLED and GEO_ALLOW else None


COUNTRY_NAMES = {"NL": "the Netherlands", "GR": "Greece", "BE": "Belgium", "DE": "Germany"}


def region_names() -> str:
    names = [COUNTRY_NAMES.get(c, c) for c in GEO_ALLOW]
    return " and ".join(names) if len(names) < 3 else ", ".join(names[:-1]) + " and " + names[-1]


def region_ok(ip: str | None) -> bool:
    if _allowed is None:
        return True
    try:
        return ip is not None and ip in _allowed
    except ValueError:  # not an IP address at all
        return False


# ---- Google sign-in ---------------------------------------------------------------------------

class InvalidToken(Exception):
    pass


_jwks = jwt.PyJWKClient(GOOGLE_JWKS, cache_keys=True, lifespan=3600)


def google_user(id_token: str) -> str:
    """Stable Google account id ("sub") from a Sign-in-with-Google ID token, verified."""
    if not GOOGLE_CLIENT_ID:
        raise InvalidToken("sign-in is not configured")
    try:
        key = _jwks.get_signing_key_from_jwt(id_token).key
        claims = jwt.decode(id_token, key, algorithms=["RS256"], audience=GOOGLE_CLIENT_ID,
                            issuer=GOOGLE_ISSUERS, options={"require": ["exp", "sub", "aud", "iss"]})
    except jwt.PyJWTError as e:
        raise InvalidToken(str(e)) from e
    return claims["sub"]


# ---- daily counters ---------------------------------------------------------------------------

class MemoryCounter:
    def __init__(self):
        self._n: dict[str, int] = {}
        self._lock = threading.Lock()

    def get(self, key: str) -> int:
        return self._n.get(key, 0)

    def incr(self, key: str) -> int:
        with self._lock:
            self._n[key] = self._n.get(key, 0) + 1
            return self._n[key]


class RedisCounter:
    TTL_S = 2 * 24 * 3600  # keys carry the date, so they only need to outlive their day

    def __init__(self, url: str):
        import redis
        self._r = redis.Redis.from_url(url, socket_timeout=2, socket_connect_timeout=2)

    def get(self, key: str) -> int:
        return int(self._r.get(key) or 0)

    def incr(self, key: str) -> int:
        pipe = self._r.pipeline()
        pipe.incr(key)
        pipe.expire(key, self.TTL_S)
        return pipe.execute()[0]


counter = RedisCounter(REDIS_URL) if REDIS_URL else MemoryCounter()


def today() -> str:
    return datetime.now(QUOTA_TZ).strftime("%Y-%m-%d")


# ---- the decision -----------------------------------------------------------------------------

@dataclass
class Caller:
    ip: str | None
    user: str | None       # Google "sub" when signed in
    region_ok: bool
    limit: int | None      # None = unlimited (access control off)
    used: int

    @property
    def key(self) -> str:
        who = f"user:{self.user}" if self.user else f"ip:{ip_bucket(self.ip)}"
        return f"quota:{today()}:{who}"

    @property
    def remaining(self) -> int | None:
        return None if self.limit is None else max(0, self.limit - self.used)

    def public(self) -> dict:
        return {"access_control": ENABLED, "region_ok": self.region_ok, "signed_in": bool(self.user),
                "limit": self.limit, "used": self.used, "remaining": self.remaining,
                "limit_anonymous": QUOTA_ANONYMOUS, "limit_signed_in": QUOTA_SIGNED_IN,
                "google_client_id": GOOGLE_CLIENT_ID or None, "regions": region_names() or None}


class Denied(Exception):
    def __init__(self, status: int, reason: str, message: str):
        super().__init__(message)
        self.status, self.reason, self.message = status, reason, message


def identify(peer: str | None, forwarded_for: str | None, authorization: str | None) -> Caller:
    """Who is calling. Raises Denied(401) for a bad or expired sign-in token."""
    ip = client_ip(peer, forwarded_for)
    if not ENABLED:
        return Caller(ip, None, True, None, 0)
    user = None
    if authorization and authorization.lower().startswith("bearer "):
        try:
            user = google_user(authorization[7:].strip())
        except InvalidToken as e:
            raise Denied(401, "bad_token", "Your Google sign-in has expired. Please sign in again.") from e
    caller = Caller(ip, user, region_ok(ip), QUOTA_SIGNED_IN if user else QUOTA_ANONYMOUS, 0)
    if caller.ip is None and not user:
        raise Denied(400, "no_ip", "Could not determine your address.")
    caller.used = counter.get(caller.key)
    return caller


def admit(caller: Caller) -> Caller:
    """Spend one question of the caller's quota, or raise Denied."""
    if not ENABLED:
        return caller
    if not caller.region_ok:
        raise Denied(403, "region", f"Sorry, this service is only available in {region_names()}.")
    if caller.used >= caller.limit:
        if caller.user:
            msg = f"You've used your {caller.limit} questions for today. Come back tomorrow!"
        else:
            msg = (f"You've used your free question for today. Sign in with Google for "
                   f"{QUOTA_SIGNED_IN} questions a day.")
        raise Denied(429, "quota", msg)
    caller.used = counter.incr(caller.key)
    if caller.used > caller.limit:  # lost a race with a parallel request
        raise Denied(429, "quota", "You've reached today's limit.")
    return caller
