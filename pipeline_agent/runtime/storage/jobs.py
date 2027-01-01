"""What a load asks of a warehouse, counted where it is asked (brief AC2, stage 6).

Every query and every upload of this program is counted here, with the bytes the warehouse says it billed for it.
A step of a load is a program of its own (runtime/child.py), so what is counted when the step ends is what the step
did; the sum over the steps is the load (runtime/metadata.py keeps it, the table's page and the list of activity
show it). dbt is another program: what its results say is added to the same count."""
from __future__ import annotations

import threading

_LOCK = threading.Lock()
_NOW = {"queries": 0, "uploads": 0, "bytes_billed": 0}
UNIT = 1024 ** 2


def start() -> None:
    with _LOCK:
        _NOW.update(queries=0, uploads=0, bytes_billed=0)


def add(queries: int = 0, uploads: int = 0, bytes_billed: int = 0) -> None:
    with _LOCK:
        _NOW["queries"] += int(queries)
        _NOW["uploads"] += int(uploads)
        _NOW["bytes_billed"] += int(bytes_billed or 0)


def count(call: str, asked: dict, got) -> None:
    """One finished call of a warehouse's API. A dry run asks nothing; a table made without a row is no upload."""
    got = got if isinstance(got, dict) else {}
    if call in ("run", "into") or call == "select" and not asked.get("dry_run"):
        add(queries=1, bytes_billed=got.get("bytes_billed") or 0)
    elif call == "load" and got.get("bytes"):
        add(uploads=1)


def so_far() -> dict:
    with _LOCK:
        return dict(_NOW)


def words(doc: dict | None, where: str = "the warehouse") -> str:
    """"" when nothing was asked of a warehouse."""
    if not doc or not (doc["queries"] or doc["uploads"]):
        return ""
    q, u = int(doc["queries"]), int(doc["uploads"])
    said = " and ".join(x for x in (f"{q:,} quer{'y' if q == 1 else 'ies'}" if q else "", f"{u:,} upload{'' if u == 1 else 's'}" if u else "") if x)
    return f"{said} in {where}, {doc['bytes_billed'] / UNIT:,.0f} MB billed"
