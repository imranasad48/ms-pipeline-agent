"""Values that do not fit the type their column is declared with (brief AC, stage 6).

The raw layer holds what was delivered, as text. Where the cleaned layer cannot read a value as the declared type,
the cell is empty there and the load goes on: one such value in a file is no reason for the other rows to stay out.
It is never silent. The check of the file tells it (``schema.type_change``, detection), and the test on the cleaned
layer (``cleaned.<source>.types_hold``) counts the rows in the engine that did the reading. What the test counted
is kept with the cleaned table, delivery by delivery added up, so it stays known while the rows are there.

``finding`` is for what only the engine saw: a value the reader of the files took and the engine did not."""
from __future__ import annotations

from ..contracts import kinds as K
from ..runtime import metadata as M
from . import cleaned as CL
from . import project as P

CHECK, FAMILY = "run_health.values_unfit", "run_health"


def is_unfit(check_id: str) -> bool:
    return str(check_id).startswith("cleaned.") and str(check_id).endswith("." + P.CLEANED_TEST)


def source_of(check_id: str) -> str:
    return str(check_id)[len("cleaned."):-len("." + P.CLEANED_TEST)]


def words(n: int, source: str) -> str:
    from ..dashboard.ui.words import count
    return (f"{count(n, 'row')} of {source} {'has' if n == 1 else 'have'} a value that cannot be read as the type its column "
            f"is declared with. The rest of {'the row is' if n == 1 else 'these rows is'} loaded, and the value is empty in the table")


def add_up(tests: dict, before: dict) -> dict:
    """The tests of a cleaned table that only took in new rows: what was found in the earlier ones is still there."""
    out = {}
    for k, t in tests.items():
        old = before.get(k) or {}
        if is_unfit(k) and int(old.get("failing_rows") or 0) and not str(old.get("message") or "").startswith("could not run"):
            n = int(t.get("failing_rows") or 0) + int(old["failing_rows"])
            t = {**t, "passed": False, "failing_rows": n, "rows_checked": int(t.get("rows_checked") or 0),
                 "sample": [*(t.get("sample") or []), *(old.get("sample") or [])][:5], "message": words(n, source_of(k))}
        out[k] = t
    return out


def as_before(before: dict, after: dict, was: list, now: list, about) -> None:
    """Values that could not be read before a change and cannot be read after it are not what the change is judged
    by, unless it is about them (``about``: the sources whose types it repairs). More of them than before is worse,
    and is held against it. ``before`` and ``after`` ({check: pass or fail}) are changed in place."""
    rows = lambda checks: {f"validate:{c.get('check_id')}": int(c.get("failing_rows") or 0) for c in checks}      # noqa: E731
    b, a = rows(was), rows(now)
    for k in [k for k, v in after.items() if k.startswith("validate:") and is_unfit(k[len("validate:"):]) and v == before.get(k) == "fail"]:
        if a.get(k, 0) > b.get(k, 0):
            before[k] = "pass"
        elif source_of(k[len("validate:"):]) not in about:
            before.pop(k), after.pop(k)


def finding(warehouse, pipeline_id: str, table: str, sources: list, told=()) -> dict | None:
    """What the cleaned tables this table reads hold of such values. ``told``: the sources whose own finding about it
    is open or was answered: they are not told twice."""
    store, found = M.storage(warehouse).sibling(K.CLEANED), {}
    for sid in sorted(set(sources) - set(told)):
        t = CL.tests_of(store, sid).get(f"cleaned.{sid}.{P.CLEANED_TEST}") or {}
        n = int(t.get("failing_rows") or 0)
        if n and not t.get("passed") and not str(t.get("message") or "").startswith("could not run"):
            found[sid] = {"rows": n, "files": sorted({str(x.get("_source_file")) for x in t.get("sample") or []
                                                      if isinstance(x, dict) and x.get("_source_file")})}
    if not found:
        return None
    text = " ".join(words(x["rows"], sid) + (f" (e.g. in {x['files'][0]})." if x["files"] else ".") for sid, x in found.items())
    return {"source_id": f"warehouse.{table}", "check_id": CHECK, "family": FAMILY, "severity": "warn",
            "expected": {"unfit_values": 0}, "observed": {"text": text, "sources": found}, "files": [table],
            "fingerprint": "unfit:" + ",".join(f"{s}={x['rows']}" for s, x in found.items())}
