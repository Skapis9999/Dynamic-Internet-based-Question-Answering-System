"""Hibernation, API side (cloud only; see services/sleeper).

The page calls POST /api/wake when it opens, so the workers start while the visitor is still typing.
The API forwards that to the sleeper as a message on the "wake" topic (at most once per WAKE_EVERY_S
per instance) and tells the page the system's state, read from Redis: asleep | waking | awake.
Off (always "awake", nothing sent) unless HIBERNATION=on and REDIS_URL are set.
"""
import os
import time

from services.common import bus, config

ENABLED = os.getenv("HIBERNATION", "off") == "on" and bool(os.getenv("REDIS_URL"))
WAKE_EVERY_S = 20.0
WAKE_ETA_S = int(os.getenv("WAKE_ETA_S", "150"))   # shown to the visitor while the workers start
STATE_CACHE_S = 3.0

_last_sent = 0.0
_cached: tuple[float, str] = (0.0, "awake")
_redis = None


def state() -> str:
    """asleep | waking | awake ("awake" when hibernation is off or the state is unknown)."""
    global _cached, _redis
    if not ENABLED:
        return "awake"
    now = time.time()
    if now - _cached[0] < STATE_CACHE_S:
        return _cached[1]
    try:
        if _redis is None:
            import redis
            _redis = redis.Redis.from_url(os.environ["REDIS_URL"], socket_timeout=2, socket_connect_timeout=2)
        raw = _redis.get(config.STATE_KEY)
        value = raw.decode() if raw else "awake"   # key expired: the sleeper is gone, don't claim "asleep"
    except Exception:
        value = "awake"
    _cached = (now, value)
    return value


def nudge(producer) -> None:
    """Ask the sleeper to wake the workers (or to stay awake)."""
    global _last_sent
    if not ENABLED or time.time() - _last_sent < WAKE_EVERY_S:
        return
    _last_sent = time.time()
    bus.send(producer, config.T_WAKE, "wake", {"ts": _last_sent})
    producer.poll(0)
