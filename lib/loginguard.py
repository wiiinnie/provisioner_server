"""
loginguard.py — [login_guard] slows down password guessing on the dashboard.

Three different wrong logins from one address block that address; every further
block lasts longer (BLOCK_MINUTES). While blocked, even the right password is
refused, otherwise guessing could simply go on.

- The same wrong login repeated counts once: an open tab polls with the old
  password after a password change and must not lock its owner out. A guesser
  gains nothing from repeating a guess.
- Blocks are per address, not per user name: a stranger could otherwise lock
  the operator out. IPv6 counts per /64, the block one line usually gets.
- State is in memory: `systemctl restart sozu-dashboard` lifts every block.
"""
import hashlib
import ipaddress
import os
import threading
import time

from .config import _log

MAX_FAILURES  = 3
BLOCK_MINUTES = (5, 15, 60, 240, 1440)   # 1st, 2nd, … block; the last one repeats
FORGET_SECS   = 24 * 3600                # quiet this long after a block → clean slate
ALERT_SECS    = 1800                     # at most one Telegram message in this time
MAX_CLIENTS   = 10_000

_lock = threading.Lock()
_salt = os.urandom(16)
_clients: dict = {}      # client → {"tries": set, "level": int, "until": ts, "seen": ts}
_last_alert: float = 0.0


def _client(ip: str | None) -> str:
    try:
        addr = ipaddress.ip_address((ip or "").split("%")[0])
        if addr.version == 6:
            if addr.ipv4_mapped:
                return str(addr.ipv4_mapped)
            return str(ipaddress.ip_network((addr, 64), strict=False))
        return str(addr)
    except ValueError:
        return ip or "unknown"


def _prune(now: float) -> None:
    for key in [k for k, c in _clients.items() if now - max(c["seen"], c["until"]) > FORGET_SECS]:
        del _clients[key]
    while len(_clients) >= MAX_CLIENTS:
        del _clients[min(_clients, key=lambda k: max(_clients[k]["seen"], _clients[k]["until"]))]


def blocked_for(ip: str | None) -> int:
    """Seconds until this address may log in again, 0 = not blocked."""
    with _lock:
        c = _clients.get(_client(ip))
        return max(0, int(c["until"] - time.time() + 0.999)) if c else 0


def failed(ip: str | None, username: str, password: str) -> int:
    """Record a wrong login. Returns the block in seconds if this one caused it."""
    global _last_alert
    key  = _client(ip)
    now  = time.time()
    mark = hashlib.sha256(_salt + repr((username, password)).encode("utf-8", "replace")).digest()
    with _lock:
        c = _clients.get(key)
        if c and now - max(c["seen"], c["until"]) > FORGET_SECS:
            c = None
        if c is None:
            if key not in _clients:
                _prune(now)
            c = _clients[key] = {"tries": set(), "known": None, "level": 0, "until": 0.0, "seen": now}
        c["seen"] = now
        if c["until"] > now or mark in c["tries"] or mark == c["known"]:
            return 0
        c["tries"].add(mark)
        if len(c["tries"]) < MAX_FAILURES:
            return 0
        secs = BLOCK_MINUTES[min(c["level"], len(BLOCK_MINUTES) - 1)] * 60
        c["level"] += 1
        c["until"]  = now + secs
        c["tries"]  = set()
        c["known"]  = mark      # a tab polling with the last guess must not start the next round
        alert = now - _last_alert > ALERT_SECS
        if alert:
            _last_alert = now
        level = c["level"]
    _log(f"[login_guard] {key} blocked for {secs // 60} min (block {level})")
    if alert:
        try:
            from .telegram import alert_login_blocked
            alert_login_blocked(key, secs // 60, level)
        except Exception as e:
            _log(f"[login_guard] alert error: {e}")
    return secs


def succeeded(ip: str | None) -> None:
    with _lock:
        _clients.pop(_client(ip), None)
