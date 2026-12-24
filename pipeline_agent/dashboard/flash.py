"""What a button did, shown once on the page it leads back to.

The text is kept in this process under a random token; the browser holds only the token, in a cookie
for the length of its session. No message is ever part of a web address: an address is kept in the
history, can be shared and bookmarked, and anybody can write one (brief X6, stage 2).

    put(msg, err)   -> the Set-Cookie value that names the kept message
    take(cookie)    -> (msg, err) of the request's cookie, once; None when there is none
"""
from __future__ import annotations

import secrets
import threading
import time
from http.cookies import CookieError, SimpleCookie

NAME = "pa_said"
KEEP_S, KEEP_N = 600, 200
_KEPT: dict = {}
_LOCK = threading.Lock()


def put(msg: str, err: bool = False) -> str:
    token = secrets.token_urlsafe(12)
    with _LOCK:
        now = time.monotonic()
        for k in [k for k, v in _KEPT.items() if now - v[2] > KEEP_S] + list(_KEPT)[:max(0, len(_KEPT) - KEEP_N)]:
            _KEPT.pop(k, None)
        _KEPT[token] = (str(msg), bool(err), now)
    return f"{NAME}={token}; Path=/; HttpOnly; SameSite=Strict"


def take(cookie: str | None) -> tuple | None:
    try:
        got = SimpleCookie(cookie or "").get(NAME)
    except CookieError:
        return None
    if got is None:
        return None
    with _LOCK:
        v = _KEPT.pop(got.value, None)
    return (v[0], v[1]) if v and time.monotonic() - v[2] <= KEEP_S else None


def cookie_of(headers) -> str:
    """The Cookie header a browser would send back after a response with these headers."""
    for v in headers.get_all("Set-Cookie") or []:
        if v.startswith(f"{NAME}="):
            return v.split(";", 1)[0]
    return ""
