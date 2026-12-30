"""Is every model of a dbt pipeline, and every check an agent wrote for it, SQL the warehouse accepts, before
anything is built (docs/dbt.md).

What an agent writes is tried on this computer's own engine. A warehouse that builds the tables itself reads
the same text by its own rules, and may refuse what the other took (a column and a named query of one name, a
function's arguments). The warehouse is therefore asked to CHECK each query without running it: a dry run reads
no data and is not billed. The queries stand alone: the cleaned tables are empty stand-ins with the declared
columns, and every table of the pipeline is written into the query that reads it, so nothing needs to be there.
Of the platform's own checks only what the contract itself words is asked (the ``equals`` and ``where`` of a total): the rest
looks up the columns of the finished table, which is not there yet."""
from __future__ import annotations

import json
import shutil
from pathlib import Path

from . import project as P
from .checking import compiled

MAX_SAID = 5


def stand_in(schema: dict) -> str:
    """An empty table with the columns and types a cleaned table has (pa_layers.sql, pa_cleaned)."""
    cols = [f"cast(null as {{{{ pa_type({json.dumps('string' if t in ('date', 'datetime') else t)}) }}}}) as {{{{ adapter.quote({json.dumps(c)}) }}}}"
            for c, t in schema.items()]
    cols += [f"cast(null as {{{{ pa_type('string') }}}}) as {c}" for c in ("_source_file", "_period")]
    cols += ["cast(null as {{ pa_type('int64') }}) as _row"]
    return "{{ config(materialized='ephemeral') }}\nselect " + ",\n  ".join(cols) + "\nlimit 0\n"


def worded(raw: dict) -> dict:
    """{check id: a query with the words the contract gives for a total}, on the source's stand-in."""
    out = {}
    for c in raw.get("validation_checks") or []:
        p = c.get("params") or {}
        if c.get("type") == "reconcile" and p.get("source") and p.get("equals"):
            out[str(c["id"])] = (
                "{{ config(materialized='ephemeral') }}\nselect sum(cast((" + str(p["equals"]) + ") as {{ pa_type('float64') }})) as v from "
                "{{ ref('" + P.cleaned_name(str(p["source"])) + "') }} as {{ adapter.quote(" + json.dumps(str(p["source"])) + ") }}"
                + (" where " + str(p["where"]) if p.get("where") else "") + "\n")
    return out


def queries(project: Path, pid: str, raw: dict, folder: Path, env: dict, variables: dict, log=print) -> dict:
    """{"models/<name>.sql" or "check <id>": the query, standing alone}. Raises engine.DbtFailed."""
    from ..columns import stored
    from . import engine as E
    shutil.rmtree(project, ignore_errors=True)
    project.mkdir(parents=True)
    made = P.assemble(project, {pid: raw}, {pid: folder})
    for s in raw.get("sources") or []:
        names = stored(s)
        schema = {names[c]: str(t) for c, t in (s.get("expected_schema") or {}).items()}
        (project / "models" / "cleaned" / f"{P.cleaned_name(str(s['id']))}.sql").write_text(stand_in(schema))
    ready = sorted((project / "models" / "ready" / pid).glob("*.sql"))
    for p in ready:
        p.write_text("{{ config(materialized='ephemeral') }}\n" + p.read_text())
    words = {}
    for i, (cid, sql) in enumerate(worded(raw).items()):
        words[f"{pid}__words_{i}"] = cid
        (project / "models" / "ready" / pid / f"{pid}__words_{i}.sql").write_text(sql)
    checks = {n: c for n, c in made["checks"].items() if c["pipeline_id"] == pid and c["type"] == "custom"}
    got = E.run_dbt(project, ["compile", "--indirect-selection", "empty", "--select", f"path:models/ready/{pid},resource_type:model",
                              *checks, "--quiet"], env, variables, log, timeout=600)
    if got["code"]:
        raise E.DbtFailed("the models could not be put together: " + got["output"].strip()[-600:])
    out = {f"models/{n}.sql": q for n, q in compiled(project, [p.stem for p in ready]).items()}
    out.update({f"check {words[n]}": q for n, q in compiled(project, sorted(words)).items()})
    out.update({f"check {checks[n]['check_id']}": q for n, q in compiled(project, sorted(checks)).items()})
    return out


def refused(found: dict, ask) -> list:
    """What the warehouse says of the queries it does not accept. ``ask(sql)`` raises for such a query."""
    out = []
    for name, sql in sorted(found.items(), key=lambda kv: (not kv[0].startswith("models/"), kv[0])):
        try:
            ask(sql)
        except Exception as ex:                                # noqa: BLE001  (the warehouse's own words)
            from ..runtime.storage.bigquery import is_transient, plain_error
            if is_transient(ex):
                raise
            out.append(f"{name}: {plain_error(ex)}")
    return out


def problems(staging: Path, pid: str, raw: dict, trial, log=print) -> tuple:
    """(what the warehouse refuses, a line for the report). Nothing to ask where this computer builds the
    tables: the test run is then on the same engine. A warehouse that cannot be asked right now is said and
    refuses nothing: the test run that follows builds there."""
    from ..runtime.storage import open_storage
    store = open_storage(trial)
    target = store.sql_target()
    if not target:
        return [], ""
    from . import engine as E
    from ..contracts import kinds as K
    stores = {K.RAW: store.sibling(K.RAW), K.CLEANED: store.sibling(K.CLEANED), K.READY: store}
    scratch = Path(staging) / "scratch" / "dry_run"
    shutil.rmtree(scratch, ignore_errors=True)
    scratch.mkdir(parents=True)
    try:
        eng = E.engine_for(stores, pid, scratch)
        found = queries(scratch / "project", pid, raw, Path(staging) / "pipelines" / pid, eng.env(), eng.variables(), log)
        bad = refused(found, lambda sql: store.api.select(sql, [], dry_run=True))
    except Exception as ex:                                    # noqa: BLE001
        return [], f"dry run on {target['name']}: could not be made ({type(ex).__name__}: {str(ex)[:300]})"
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    said = [f"{target['name']} does not accept {b}" for b in bad[:MAX_SAID]]
    if len(bad) > MAX_SAID:
        said.append(f"{target['name']} does not accept {len(bad) - MAX_SAID} more")
    return said, f"dry run on {target['name']}: {len(found)} quer{'y' if len(found) == 1 else 'ies'}, {len(bad)} refused (nothing read, nothing billed)"
