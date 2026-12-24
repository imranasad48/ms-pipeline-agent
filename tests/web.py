"""What the pages answer to a pressed button, for tests that press one: the message is kept by the
server and named by a cookie (dashboard/flash.py); it is never in the address."""
import urllib.error
import urllib.parse
import urllib.request

from pipeline_agent.dashboard import flash as FL


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


def told(location: str, cookie: str) -> str:
    """The address a button leads to and what it said, as one text: "<address>?msg=<said>[&err=1]".
    Asserts that nothing of it is in the address itself."""
    assert "msg=" not in location and "err=" not in location, location
    token = cookie.split("=", 1)[1] if cookie.startswith(f"{FL.NAME}=") else ""
    kept = FL._KEPT.get(token)
    return location + (f"?msg={kept[0]}" + ("&err=1" if kept[1] else "") if kept else "")


def press(url: str, form: dict, headers: dict | None = None) -> str:
    """Send a form as a button does; where it leads and what it said (``told``)."""
    req = urllib.request.Request(url, method="POST", data=urllib.parse.urlencode(form, doseq=True).encode(),
                                 headers=headers or {})
    try:
        with urllib.request.build_opener(NoRedirect).open(req, timeout=600) as r:
            return r.read().decode()
    except urllib.error.HTTPError as ex:
        return told(ex.headers.get("Location") or "", FL.cookie_of(ex.headers))
