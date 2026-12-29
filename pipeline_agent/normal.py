"""What somebody said is normal (brief X8, D2). A finding closed as "no change needed" -- by a person, by the
agent, by the comparison that needs no agent, or by a rule that only records -- says its delivery was right,
so that check takes it in: a limit reaches as far as the delivery (detection/limits.py, ``accepted``), and every
other kind of check leaves out what the answer covers and no more (detection/kinds.py, ``fine``). One line each in
``<workspace>/policy/normal.jsonl``, never changed: taking one back is a line of its own. The Rules page
lists them with the way to undo each; the decision record shows both."""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

FILE = "normal.jsonl"


# how a file is laid out (the order of its columns, its header row, its sheet): one answer for all three
LAYOUT = "schema.layout"
LAYOUTS = ("schema.column_order", "schema.header_row_shift", "schema.sheet_renamed")


CHANGE = "an approved change"               # who an answer is by when a change a person approved gave it


def subject(check_id: str) -> str:
    """The check id an answer is written under."""
    return LAYOUT if str(check_id) in LAYOUTS else str(check_id)


def covers(inc: dict, only=None) -> dict | None:
    """What "this is fine" about a finding would cover: {} when the check's own limit moves, a bound otherwise, and
    None when no answer can hold for later deliveries (kinds.py). ``only``: the values a person named."""
    from .detection import kinds as KD
    if subject(inc.get("check_id") or "") == LAYOUT:
        return {}
    got = KD.bound_of(inc)
    if got and only is not None and "values" in got:
        named = {str(v) for v in only}
        got = {"values": [v for v in got["values"] if str(v) in named]}
        return got if got["values"] else None
    return got


def words(inc: dict) -> str:
    """What a close makes of later deliveries, for the person about to close it ("" when nothing)."""
    from .detection import kinds as KD
    got = covers(inc)
    if got is None:
        return ""
    if subject(inc.get("check_id") or "") == LAYOUT:
        return "From now on the file's layout is the expected one"
    return KD.says(inc.get("check_id") or "", got).rstrip(".") or "From now on this much counts as normal for this check"


def path(root) -> Path:
    return Path(root) / "policy" / FILE


def _read(root) -> list:
    out = []
    try:
        lines = path(root).read_text().splitlines()
    except OSError:
        return out
    for ln in lines:
        try:
            out.append(json.loads(ln))
        except ValueError:
            continue                                     # a line cut off while it was written
    return out


def _add(root, rec: dict) -> dict:
    p = path(root)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
    return rec


def key(source: str, check_id: str, period: str) -> str:
    return f"{source}|{check_id}|{period}"


def moved(inc: dict) -> dict:
    """What the answer moves, for the Rules page: {"was": [low, high], "seen": [smallest, largest value outside]};
    {} for a check without two limits."""
    def doc(k):
        v = inc.get(k)
        try:
            return v if isinstance(v, dict) else json.loads(v or "{}")
        except ValueError:
            return {}
    exp, obs = doc("expected_json") or doc("expected"), doc("observed_json") or doc("observed")
    exp = exp.get("rows_per_file") or exp
    lo, hi = exp.get("min"), exp.get("max")
    if not isinstance(lo, (int, float)) and not isinstance(hi, (int, float)):
        return {}
    seen = list((obs.get("per_file_rows") or {}).values())
    for d in (obs.get("per_file") or {}).values():
        seen += (d.get("examples") or []) if isinstance(d, dict) else []
    seen = [x for x in seen if isinstance(x, (int, float))]
    out = [x for x in seen if (isinstance(lo, (int, float)) and x < lo) or (isinstance(hi, (int, float)) and x > hi)]
    return {"was": [lo, hi], "seen": [min(out), max(out)]} if out else {}


def says(rec: dict) -> str:
    """What one answer covers, in a sentence ("" when the record does not say)."""
    if rec.get("fine"):
        from .detection import kinds as KD
        return KD.says(rec["check_id"], rec["fine"])
    if not rec.get("was") or not rec.get("seen"):
        return ""
    num = lambda x: f"{x:,.0f}" if float(x) == int(x) else f"{x:,.4f}".rstrip("0")      # noqa: E731
    (lo, hi), (a, b) = rec["was"], rec["seen"]
    out = []
    if isinstance(lo, (int, float)) and a < lo:
        out.append(f"the lower limit was {num(lo)} and reaches down to {num(a)}, no further")
    if isinstance(hi, (int, float)) and b > hi:
        out.append(f"the upper limit was {num(hi)} and reaches up to {num(b)}, no further")
    if len(out) == 1:
        out.append("the other limit is not moved by it")
    text = "; ".join(out)
    return text[:1].upper() + text[1:] + "." if text else ""


def accept(root, inc: dict, by: str, how: str, shas: dict | None = None, only=None) -> dict | None:
    """One finding's delivery is normal for its check. Said once: a second time changes nothing. ``shas``: what
    was in its files, so that another file of the same name is not covered by the answer. ``only``: the values
    that are fine, when not all of them are."""
    got = covers(inc, only) if root is not None else None
    if got is None:
        return None
    inc = {**inc, "check_id": subject(inc["check_id"])}
    k = key(inc["source_id"], inc["check_id"], inc["period"])
    files = inc.get("files") or json.loads(inc.get("affected_files_json") or "[]")
    old = active(root).get(k)
    if old is not None and old.get("shas") == {f: s for f, s in (shas or {}).items() if s} and (old.get("fine") or {}) == got:
        return None
    return _add(root, {"op": "accept", "key": k, "source": inc["source_id"], "check_id": inc["check_id"],
                       "period": inc["period"], "files": files, "shas": {f: s for f, s in (shas or {}).items() if s},
                       "incident": inc.get("incident_id"), **moved(inc),
                       **({"fine": got} if got else {}),
                       "by": by, "how": how, "at": dt.datetime.now().isoformat(timespec="seconds")})


def undo(root, k: str, by: str) -> dict:
    rec = active(root).get(k)
    if rec is None:
        raise ValueError("this is not in the list of what is normal any more")
    return _add(root, {"op": "undo", "key": k, "source": rec["source"], "check_id": rec["check_id"],
                       "period": rec["period"], "by": by, "at": dt.datetime.now().isoformat(timespec="seconds")})


def _now(root, op: str) -> dict:
    out: dict = {}
    for r in _read(root):
        if r.get("op") == op:
            out[r["key"]] = r
        elif r.get("op") == "undo":
            out.pop(r.get("key"), None)
    return out


def active(root) -> dict:
    """{key: record} of what counts as normal now, oldest first."""
    return _now(root, "accept")


def explain(root, inc: dict, how: str, proposal_id: str | None = None) -> dict | None:
    """The agent looked at a finding and had nothing to change, and the check is one only a person's word holds for
    (detection/kinds.py, ``itself``). It is written down with what it covers: the same thing in a later delivery is
    told and closed with this explanation, without asking the agent again, until somebody says that it is fine."""
    got = covers(inc) if root is not None else None
    if not got:
        return None
    k = key(inc["source_id"], inc["check_id"], inc["period"])
    if (_now(root, "explain").get(k) or {}).get("fine") == got:
        return None
    return _add(root, {"op": "explain", "key": k, "source": inc["source_id"], "check_id": inc["check_id"], "period": inc["period"],
                       "incident": inc.get("incident_id"), "fine": got, "proposal": proposal_id, "how": how,
                       "at": dt.datetime.now().isoformat(timespec="seconds")})


def explained(root) -> list:
    """The explanations nobody has answered yet, oldest first: what an answer covers by now is left out."""
    from .detection import kinds as KD
    said: dict = {}
    for r in active(root).values():
        said.setdefault((r["source"], r["check_id"]), []).append(r.get("fine") or {})
    out = []
    for r in _now(root, "explain").values():
        mine = said.get((r["source"], r["check_id"]), [])
        if not any(b == r["fine"] for b in mine) and not ("values" in r["fine"] and {str(v) for v in r["fine"]["values"]}
                                                          <= {str(v) for b in mine for v in b.get("values") or ()}):
            out.append(r)
    return out


def explained_before(root, inc: dict) -> dict | None:
    """The explanation a new finding is covered by, from an earlier delivery."""
    from .detection import kinds as KD
    same = [r for r in (explained(root) if root is not None else ()) if (r["source"], r["check_id"]) == (inc["source_id"], inc["check_id"])
            and r["period"] != inc["period"]]
    return same[-1] if same and KD.covered(inc, [r["fine"] for r in same]) else None


def history(root) -> list:
    return _read(root)


def by_source(root) -> dict:
    """{source: {check id: {file: [period, what was in it | None]}}} for detection."""
    out: dict = {}
    for r in active(root).values():
        if "values" in (r.get("fine") or {}):
            continue                                     # the values themselves are what is fine, not all of the file's (fine)
        d = out.setdefault(r["source"], {}).setdefault(r["check_id"], {})
        for f in r.get("files") or []:
            f = f.split("#", 1)[0]
            d[f] = [r["period"], (r.get("shas") or {}).get(f)]
    return out


def fine(root) -> dict:
    """{source: [{"check_id", "fine", "day", "how"}]} of the answers that cover something (kinds.py). ``day``: the
    first day the answer holds for; None for a source without periods."""
    out: dict = {}
    for r in active(root).values():
        if r.get("fine"):
            out.setdefault(r["source"], []).append({"check_id": r["check_id"], "fine": r["fine"], "day": first_day(r["period"]),
                                                    "how": r.get("how")})
    return out


def first_day(period: str) -> str | None:
    p = str(period or "")
    try:
        if "-W" in p:
            g, w = p.split("-W")
            return dt.date.fromisocalendar(int(g), int(w), 1).isoformat()
        return dt.date.fromisoformat(p[:10]).isoformat()
    except ValueError:
        return None
