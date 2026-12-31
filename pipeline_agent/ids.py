"""Which ids a table (and the pipeline that builds it) may have, decided by one rule (brief AC2, stage 1).

An id is used in many places at once: a folder and a Python module the scheduler imports, a dbt model, a table in each
storage, a word in people's queries. One that means something else in any of them builds nothing, or something wrong,
and nobody who only chose a name can see why. So a proposed id is made usable BEFORE anybody is shown it (``usable``),
and one a person types is refused with the reason and one that works (``why_not``, ``suggestion``).
"""
from __future__ import annotations

import importlib.util
import re
import sys
from functools import lru_cache

FORM = re.compile(r"^[a-z][a-z0-9_]{1,47}$")
LONGEST = 40                        # room for what the system puts beside it (a version, a backup), within FORM's 48
OWN = {                             # folders, schemas and programs of this system and of what it runs on
    "airflow", "pandas", "numpy", "yaml", "pytest", "dags", "agent", "detection", "healing", "orchestrator", "alerts",
    "dashboard", "evaluation", "pipeline", "tests", "test", "smoke_test", "pipeline_agent", "pipelines", "system",
    "detection_watch", "raw", "cleaned", "ready", "aside", "seen", "base", "part", "will", "moved", "kept", "main", "temp"}
# the reserved words of the engines a table can live in or be asked in: DuckDB (duckdb_keywords(), "reserved" and
# "type_function"), BigQuery (GoogleSQL, "Reserved keywords") and SQLite ("SQLite Keywords")
WORDS = frozenset("""
abort action add after all alter always analyse analyze and anti any array as asc asof assert_rows_modified asymmetric at
attach authorization autoincrement before begin between binary both by cascade case cast check collate collation column
commit concurrently conflict constraint contains create cross cube current current_date current_time current_timestamp
database default deferrable deferred define delete desc describe detach distinct do drop each else end enum escape except
exclude exclusive exists explain extract fail false fetch filter first following for foreign freeze from full generated
glob group grouping groups hash having if ignore ilike immediate in index indexed initially inner insert instead intersect
interval into is isnull join key lambda last lateral leading left like limit lookup map match materialized merge natural
new no not nothing notnull null nulls of offset on only or order others outer over overlaps partition pivot pivot_longer
pivot_wider placing plan positional pragma preceding primary proto qualify query raise range recursive references regexp
reindex release rename replace respect restrict returning right rollback rollup row rows savepoint select semi set show
similar some struct summarize symmetric table tablesample temp temporary then ties to trailing transaction treat trigger
true tuple unbounded union unique unnest unpack unpivot update using vacuum values variadic verbose view virtual when
where window with within without""".split())


@lru_cache(maxsize=4096)
def _library(name: str) -> bool:
    """Is there an installed Python library (or a part of Python) of this name? The scheduler would import that one."""
    if name in getattr(sys, "stdlib_module_names", ()):
        return True
    try:
        spec = importlib.util.find_spec(name)
    except (ImportError, ValueError, AttributeError):
        return False
    from pathlib import Path
    places = [spec.origin] if spec and spec.origin else list(getattr(spec, "submodule_search_locations", None) or [])
    return any("site-packages" in Path(str(p)).parts for p in places)


def why_not(name: str, sources=(), taken=()) -> str:
    """Why this cannot be the id of a table ("" = it can), in words that end a sentence begun with the id."""
    if not FORM.match(name or ""):
        return "must be 2-48 characters: lowercase letters, digits and underscores, starting with a letter"
    if name in WORDS:
        return "is a word the database keeps for itself"
    if name in OWN or name.startswith("pa_"):
        return "is a name this system uses itself"
    if _library(name):
        return "would shadow a Python module (an installed library has that name)"
    if name in set(sources):
        return "is the name of a source"
    if name.startswith("cleaned_") and name[len("cleaned_"):] in set(sources):
        return "is the name of a cleaned table"
    if name in set(taken):
        return "is a table that exists already"
    return ""


def formed(text: str) -> str:
    """Words as an id: what of them may stand in one."""
    out = re.sub(r"_+", "_", re.sub(r"[^a-z0-9]+", "_", str(text or "").lower())).strip("_")
    if out and not out[0].isalpha():
        out = "t_" + out
    return out[:LONGEST].strip("_")


def usable(name: str, sources=(), taken=(), instead: str = "") -> str:
    """The id itself when it can be one; else the nearest that can. ``instead``: the table's name in words, for an id
    that has no usable letter."""
    start = formed(name) or formed(instead) or "table_1"
    if len(start) < 2:
        start += "_table"
    if not why_not(start, sources, taken):
        return start
    stem = start[:LONGEST - 9].strip("_")
    for n in range(1, 1000):
        out = f"{stem}_table" + (f"_{n}" if n > 1 else "")
        if not why_not(out, sources, taken):
            return out
    raise ValueError(f"no usable id near {name!r}")
