"""An approval that takes longer than a person waits for a page (brief AC2, stage 3).

Mostly an approval is answered at once: the test that was shown stands. When something came since, every table is loaded
again first, which can take minutes. Then the page is answered after ``AT_ONCE_S`` seconds, says what is being done, and
shows how it ended. One approval of a change runs at a time; a press while it runs starts nothing."""
from __future__ import annotations

import threading
import time

AT_ONCE_S = 8.0                                  # as long as a person waits for a page without wondering
_LOCK, _KNOWN = threading.Lock(), {}


def start(proposal_id: str, work, wait_s: float = AT_ONCE_S) -> dict:
    """``work()`` in the background. {"state": "done", "got"} or {"state": "refused", "error"} when it ended within
    ``wait_s``, else {"state": "running"}."""
    with _LOCK:
        rec = _KNOWN.get(proposal_id)
        if rec is None or rec["state"] != "running":
            rec = _KNOWN[proposal_id] = {"state": "running", "began": time.time(), "ended": threading.Event()}

            def go():
                try:
                    end = {"got": work(), "state": "done"}
                except BaseException as ex:                    # noqa: BLE001  (kept, and said on the page)
                    end = {"error": ex, "state": "refused"}
                with _LOCK:
                    rec.update(end)
                rec["ended"].set()
            threading.Thread(target=go, name=f"approve-{proposal_id}", daemon=True).start()
    rec["ended"].wait(wait_s)
    with _LOCK:
        return dict(rec)


def running(proposal_id: str) -> bool:
    return (_KNOWN.get(proposal_id) or {}).get("state") == "running"


def refusal(proposal_id: str) -> str:
    """Why the last approval of this change was not carried out ("" when it was, or there was none)."""
    rec = _KNOWN.get(proposal_id) or {}
    return str(rec["error"]) if rec.get("state") == "refused" and isinstance(rec.get("error"), SystemExit) else (
        "something went wrong; it is written down in the service's log" if rec.get("state") == "refused" else "")
