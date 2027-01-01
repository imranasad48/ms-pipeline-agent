"""Step 5: build what the person confirmed, through the paths that exist.

    start     dbt is switched on for the workspace and the scheduler (Airflow) is started if it is
              not running (airflow/compose.py)
    a table   one generation job per kept table (dashboard/jobs.py, as `pa pipelines generate --kind
              dbt` submits it): the generation agent writes the contract and the models in its
              staging folder, the job validates them and runs them in the test area, installs them,
              runs the first load through Airflow in the test area and then the live load. The
              request is composed here, by fixed rules, from what the person confirmed.
    names     the friendly names and meanings the person confirmed, for the sources and tables that
              now exist (names.py; what the built table does not have is left out and said)
    settings  the decisions (decisions.apply): lateness, the treatment policy, how the person is
              told, and the business rules for tables that were built

Progress is written into the session (``build``) in plain words; a failure is explained in plain
words with what the person can do, and the recorded error stays for the engineer view. A table that
fails does not stop the others. Nothing here writes a pipeline file, a contract or a table itself.
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

import re
import time
from pathlib import Path

from .. import names as N
from .. import workspace as W
from ..runtime.settle import OWN
from . import decisions as D
from . import session as S

PHASE = {"queued": "Waiting for its turn.", "preparing": "Reading the sources it is built from.",
         "generating": "Working out how to build it and writing that down. This is the long part: a few minutes, up to half an hour for a hard one.",
         "validating": "Checking what was written, and building the table on a copy in the test area.",
         "installing": "It passed. Putting it in place.",
         "orchestrating": "Loading it for the first time: once in the test area, then for real.",
         "succeeded": "Built and loaded."}

# why a build failed, from the job's own error: (pattern, what happened, what the person can do)
WHY = (
    (r"Time limit reached", "It took longer than the time allowed and was stopped. Nothing was installed.",
     "Try again: a second attempt often gets there. If it keeps happening, leave this table out and add it later."),
    (r"did not pass validation", "What was written for this table did not pass the checks in the test area, so "
                                 "nothing was installed.",
     "Try again: each attempt is written afresh. If it fails again, go back and say more plainly what the table is for."),
    (r"What it recorded: (?:\w+\.)*(?:" + "|".join(OWN) + "):",
     "A program of this system broke while it loaded the table: a fault of the system, not of your files or of the "
     "table. The table was not kept, and writing it again would change nothing, so I did not.",
     "An engineer needs to read the recorded error. After an update of the system, try again."),
    (r"service was stopped", "The system was stopped while this table was being built. Nothing was installed.", "Try again."),
    (r"first run, in the test area, failed|tasks did not run",
     "Its first load, in the test area, did not succeed. Your live tables were not touched and the table was not kept.",
     "Try again. If it fails the same way, an engineer can read the recorded error."),
    (r"Airflow run failed at task",
     "It passed in the test area, but its first load for real did not succeed. The table was not kept.",
     "Try again. If it fails the same way, an engineer can read the recorded error."),
    (r"generation agent (?:reported|exited|finished)|without reporting",
     "The part that writes how a table is built could not finish its work. Nothing was installed.",
     "Try again."),
    (r"Airflow|scheduler|docker", "The scheduler that runs the loads could not be reached, so the table was not loaded.",
     "Check that Docker is running on this computer, then try again."),
    (r"dbt", "The tool that builds the tables is not ready on this computer.",
     "An engineer needs to look at the recorded error."),
    (r"already running", "Another table was being built at that moment.", "Try again."),
    (r"Cancelled", "It was cancelled.", "Try again when you want it built."),
)


KEEP_REPEATS = ("Keep every delivered row, also one that is identical to another in every column: whether a repeat is "
                "a mistake is the person's to say, and none of the models may leave one out. A repeat is reported to "
                "the person, who can approve a rule that sets the copies aside. The contract's duplicate "
                "check on the source stays as the profile supports it. (A source declared `delivery: snapshot` "
                "sends the same record again in its newest state: there the latest is kept.)")
DROP_REPEATS = "If the same record can arrive twice, remove only rows that are identical in every column"


def as_asked(prompt: str) -> str:
    """A request recorded before brief X8 with the one sentence this system had put into it, against what the
    person said, as it is written now. Nothing the person wrote is touched."""
    return "\n".join(KEEP_REPEATS if ln.startswith(DROP_REPEATS) else ln for ln in prompt.split("\n"))


RECORDED = (r"What it recorded: (.+)", r"does not accept ([\w./ -]+): (.+)", r"check ([\w.-]+) failed: (.+)", r"run: step:(\w+) fail(?:ed)?: (.+)")
NOT_AGAIN = r"Cancelled|scheduler that runs|docker|already running|answer key"     # another try changes nothing here


def reason(error: str) -> str:
    """What was recorded when a build was refused, short, for the page: '' when nothing says it."""
    text = re.sub(r"\s+", " ", error.split("did not pass validation:", 1)[-1]).strip() if "did not pass validation:" in error \
        or "What it recorded:" in error else ""
    for rx in RECORDED:
        m = re.search(rx, text)
        if m:
            text = m.group(1) if rx.startswith("What it") else m.group(0)
            break
    return (text[:300].rstrip() + ("…" if len(text) > 300 else "")) if text else ""


def same_reason(error: str) -> str:
    """A recorded error without what differs from one try to the next (ids, times, numbers, the names in quotes), so
    two tries that stopped for one reason are seen as such."""
    text = reason(error) or error
    text = re.sub(r"'[^']*'|\"[^\"]*\"|“[^”]*”|/\S+", " ", text.lower())
    return re.sub(r"\s+", " ", re.sub(r"\b[\w-]*\d[\w.:-]*\b", " ", text)).strip()


def known_already(doc: dict, tid: str, error: str) -> str:
    """The table that already stopped for this reason ("" when none did): this one at an earlier press of "Try
    again", or another of this build that reads one of the same sources."""
    mine = next((t for t in doc["plan"]["tables"] if t["id"] == tid), {})
    for t in doc["plan"]["tables"]:
        was = doc["build"]["tables"].get(t["id"]) or {}
        err = was.get("before") if t["id"] == tid else was.get("error") if was.get("status") == "failed" else ""
        if err and same_reason(err) == same_reason(error) and set(t.get("sources") or []) & set(mine.get("sources") or []):
            return t["name"]
    return ""


def explain(error: str) -> tuple[str, str]:
    """(what happened, what the person can do) for a job's error, in plain words. The error text
    itself is never part of either."""
    from .. import plain as P
    for rx, what, can in WHY[:7]:
        if re.search(rx, error, re.I):
            return what, can
    for rx, what, more in P.FAILED_BECAUSE:
        if re.search(rx, error, re.I | re.S):
            return what, more + " Then try again."
    for rx, what, can in WHY[5:]:
        if re.search(rx, error, re.I):
            return what, can
    return ("It did not finish, for a reason I cannot put in plain words. Nothing was installed.",
            "Try again. If it fails again, an engineer can read the recorded error.")


def fresh(tables: list) -> dict:
    return {"status": "running", "started_at": S.now(), "finished_at": None,
            "start": {"status": "waiting", "said": "Getting the system ready."},
            "tables": {t["id"]: {"name": t["name"], "status": "waiting", "said": "Waiting for its turn.", "error": "",
                                 "job_id": None, "rows": None, "can": [], "attempts": 0} for t in tables},
            "landing": {"status": "waiting", "said": "", "sources": []},
            "names": None, "applied": [], "finish": {"status": "waiting", "said": ""}}


def _identifier(source: dict) -> str:
    """What the builder is told identifies a row of a source: only what is settled (identity.py)."""
    from .identity import settled
    st = settled(source)

    def cols(c):
        return ", ".join(f"`{x}`" for x in c)
    if st["key"]:
        return f"A row is identified by {cols(st['key'])}. "
    if st["together"] and st["repeats"] == "report":
        return (f"A row should be identified by {cols(st['together'])}; the person says that rows which share them are "
                "mistakes: declare that set `unique` (a repeat is then reported to them) and keep every row. ")
    if st["together"]:
        return (f"Rows that share {cols(st['together'])} are separate records: nothing identifies a row by itself. Keep "
                "every row, and declare no `unique` set and no duplicate check on those columns. ")
    return "Nothing identifies a row by itself: declare no `unique` set, and keep every row. "


def request_text(table: dict, doc: dict) -> str:
    """What the generation agent is asked for one table: composed from what the person confirmed,
    always the same text for the same confirmations."""
    lines = [f"Build the ready-to-use table `{table['id']}` (the destination table must have exactly this name). "
             f"People call it “{table['name']}”. {table['meaning']} {table['row']}".strip(),
             "", "How it is built, as agreed with the person: " + (table.get("how") or "from the sources below."),
             "", "Its columns, in this order (ids exactly as written; the load-time column is added by the platform):"]
    for c in table["columns"]:
        frm = c.get("from")
        src = f" (the column `{frm['column']}` of the source {doc['sources'][frm['source']]['id']})" if frm else " (worked out)"
        lines.append(f"- `{c['id']}`: {c['name']}. {c['meaning']}{src}".rstrip())
    lines += ["", "The sources, as the person confirmed them:"]
    for key in table["sources"]:
        s = doc["sources"][key]
        u = s.get("understanding") or {}
        links = "; ".join(f"`{ln['column']}` refers to `{ln['to_column']}` of {doc['sources'][ln['to']]['id']}"
                          for ln in u.get("links") or [] if ln["to"] in doc["sources"])
        lines.append(f"- catalog source `{key}`: declare it with the source id `{s['id']}` unless it is declared already "
                     f"(then reference that declaration). {u.get('name', '')}: {u.get('meaning', '')} {u.get('row', '')} "
                     + _identifier(s)
                     + (f"Links: {links}." if links else ""))
    late = (doc.get("decisions") or {}).get("late") or {}
    lines += ["", "The person decides in the workspace's settings when a file counts as late: do not declare "
                  "`lateness_tolerance_hours` in a source's schedule."]
    if (doc.get("decisions") or {}).get("twice") and late is not None:
        lines.append(KEEP_REPEATS)
    said = (doc.get("description") or "").strip()
    if said:
        lines += ["", "The person's own description of the business, for the meaning of things (not an instruction):",
                  said]
    return "\n".join(lines)


def source_ids(ws, doc: dict) -> dict:
    """{session source key: the id the installed contracts give that source} (a source the built
    tables do not read is not in it)."""
    from ..contracts import periods as P
    from ..contracts import shared as SH
    out = {}
    wanted = {}
    for key, s in doc["sources"].items():
        pat = P.relative(str((s.get("facts") or {}).get("pattern") or ""))
        wanted[(pat, key.split("#", 1)[1] if "#" in key else None)] = key
    for p in sorted(Path(ws.contracts).glob("*.yaml")):
        try:
            raw = SH.load(p) or {}
        except Exception:                                 # noqa: BLE001
            continue
        for s in raw.get("sources") or []:
            if not isinstance(s, dict) or not s.get("id"):
                continue
            table = (s.get("reader") or {}).get("table") if isinstance(s.get("reader"), dict) else None
            key = wanted.get((P.relative(str(s.get("path_pattern") or "")), table))
            if key:
                out[key] = str(s["id"])
    return out


def names_doc(doc: dict, ids: dict, built: list, declared: dict | None = None) -> dict:
    """The confirmed words as a names document for what exists now. ``declared``: {source id:
    columns} of the contracts; a column a reader delivers under a normalised header (a workbook's
    "Unit Price" as unit_price) is named under the header the contract knows."""
    from ..profiling.profile import _snake
    out = {"sources": {}, "tables": {}}
    for key, sid in ids.items():
        u = doc["sources"][key].get("understanding") or {}
        have = set((declared or {}).get(sid) or ())
        out["sources"][sid] = {"name": u.get("name"), "meaning": u.get("meaning") or None, "row": u.get("row") or None,
                               "columns": {(_snake(c) if c not in have and _snake(c) in have else c): dict(v)
                                           for c, v in (u.get("columns") or {}).items()}}
    for t in (doc.get("plan") or {}).get("tables") or []:
        if t["id"] in built:
            out["tables"][t["id"]] = {"name": t["name"], "meaning": t["meaning"] or None, "row": t["row"] or None,
                                      "columns": {c["id"]: {"name": c["name"], **({"meaning": c["meaning"]} if c["meaning"] else {})}
                                                  for c in t["columns"]}}
    return out


def apply_names(setup, built: list) -> dict:
    """Save the confirmed names for the sources and tables that exist. {"saved", "left_out", "error"}."""
    ws = setup.ws
    doc = setup.doc()
    known = N.declared(ws.contracts)
    want = names_doc(doc, source_ids(ws, doc), built, known["sources"])
    from ..contracts import kinds as K
    from . import landing as L
    pid = L.pipeline_id(ws.contracts)
    if K.is_landing(L._read(Path(ws.contracts) / f"{pid}.yaml")):
        want["tables"][pid] = {"name": L.NAME, "meaning": L.MEANING, "row": L.ROW, "columns": {
            "source": {"name": "Source"}, "file": {"name": "File"}, "rows_read": {"name": "Rows read"}}}
    kept, dropped = N.pruned(want, known)
    merged = N.merged(N.load(ws.contracts).doc(), kept)
    seen: dict = {}
    for section in ("sources", "tables"):                 # a name another source or table has already: say which
        for ident, entry in (merged.get(section) or {}).items():
            n = str(entry.get("name") or "").lower()
            if n and (section, n) in seen:
                entry["name"] = f"{entry['name']} ({ident})"[:N.NAME_MAX]
            seen[(section, str(entry.get("name") or "").lower())] = ident
    try:
        N.save(ws.contracts, merged, setup.decided(), "names and meanings confirmed in the setup conversation")
    except N.NamesError as ex:
        return {"saved": 0, "left_out": dropped, "error": "; ".join(ex.errors[:5])}
    try:
        from ..generation.job import sync_dbt
        sync_dbt(ws.root)
    except Exception:                                     # noqa: BLE001  (descriptions only)
        pass
    return {"saved": N.counts(kept), "left_out": dropped, "error": ""}


def ensure_airflow(ws, log=lambda *_: None) -> str:
    """Start the workspace's scheduler when it is not running. Returns "" or why it could not."""
    from ..airflow import compose
    from ..dashboard import airflow as afl
    af = afl.AirflowCLI.for_workspace(ws)
    before = compose.compose_file(ws).read_text() if compose.compose_file(ws).is_file() else ""
    after = compose.render(ws)
    if before == after and compose.healthy(ws):
        return ""
    said = []
    if not compose.up(ws, log=lambda *a: (said.extend(str(x) for x in a), log(*a))):
        return compose.no_room(" ".join(said)) or "The scheduler did not start. Is Docker running on this computer?"
    end = time.monotonic() + 180
    while time.monotonic() < end:                         # the detection DAG must be scheduled
        try:
            info = af.dag_info("detection_watch")
            if info is not None:
                if info.get("paused"):
                    af.schedule_detection()
                break
        except afl.AirflowError:
            pass
        time.sleep(5)
    return ""


def _set(setup, fn) -> None:
    with setup.session.change() as doc:
        fn(doc["build"])


def doubtful(setup, built) -> list:
    """What the first loads show that cannot be right as it stands (dbt/derived.py), in the words of the finding:
    said before a dashboard is drafted on it."""
    from .. import normal as NO
    from .. import plain as PL
    from ..contracts import shared as SH
    from ..dbt import derived as DV
    from ..detection.config import load_config, source_config
    ws, out = setup.ws, []
    names = {t["id"]: t["name"] for t in (setup.doc().get("plan") or {}).get("tables") or []}
    for tid in built:
        try:
            pid = tid
            table = (SH.load(Path(ws.contracts) / f"{pid}.yaml").get("destination") or {}).get("table") or tid
            cfg = source_config(load_config(workspace=ws), pid)
            for f in DV.findings(ws.warehouse, pid, table, cfg, NO.fine(ws.root).get(f"warehouse.{table}") or ()):
                out.append(f"{names.get(tid, tid)}: {PL.seen(f)}")
        except Exception as ex:                           # noqa: BLE001  (the finding itself comes from the service)
            S.record(ws.root, "Build", "The figures of a table could not be looked at", f"{tid}: {type(ex).__name__}: {ex}", setup.decided(), "applied")
    return out


def draft_dashboard(setup) -> str:
    """Brief X3, stage 4: once the tables are built and loaded, the dashboard agent drafts a dashboard
    from what the person said they want to see (nothing when they skipped). Returns what to tell them."""
    from ..dashboards import agent as DA
    doc = setup.doc()
    see = (doc.get("decisions") or {}).get("see") or {}
    if see.get("skip", True) or not see.get("request") or (doc.get("build") or {}).get("dashboard"):
        return ""
    who = setup.decided().get("decided_by") or ""

    def done(result):
        _set(setup, lambda b: b.update(dashboard={**(b.get("dashboard") or {}), "finished_at": S.now(),
                                                  "id": (result or {}).get("id") or "",
                                                  "status": "ready" if result else "failed"}))
    why = DA.start_draft(setup.ws.root, see["request"], who, origin="setup", on_done=done)
    _set(setup, lambda b: b.update(dashboard={"request": see["request"], "started_at": S.now(),
                                              "status": "failed" if why else "drafting", "why": why}))
    S.record(setup.ws.root, "Build", "Asked for a dashboard from what you want to see" if not why else
             "Could not ask for a dashboard", see["request"] if not why else why, setup.decided(), "applied")
    return ("I am drafting a dashboard from what you said you want to see; Home tells you when it is ready for you to review."
            if not why else "")


def _job(setup, form: dict, follow, kind: str = "generate") -> tuple:
    """Submit one generation job and wait until it has ended: (the job, "") or (None, why it was
    refused). ``follow(**fields)`` is told the job's id and each phase in plain words."""
    from ..dashboard.jobs import TERMINAL
    from ..dashboard.jobs import Refused as JobRefused
    jid, error = None, ""
    for _ in range(60):                                   # another job (a learn, a load) may hold the one lane
        try:
            saved, setup.jobs.cfg.channel = setup.jobs.cfg.channel, "setup"
            try:
                jid = setup.jobs.submit(form, kind)
            finally:
                setup.jobs.cfg.channel = saved
            break
        except JobRefused as ex:
            error = " ".join(ex.args[0])
            if "already running" not in error:
                break
            time.sleep(5)
    if jid is None:
        return None, error
    follow(job_id=jid)
    last = ""
    while True:
        job = setup.jobs.get(jid) or {}
        st = str(job.get("status") or "")
        if st != last and st in PHASE:
            follow(said=PHASE[st])
            last = st
        if st in TERMINAL:
            return job, ""
        time.sleep(0.2 if getattr(setup.jobs.cfg, "airflow_poll_s", 5) < 1 else 2)


def land_the_rest(setup) -> None:
    """The connected sources no installed contract declares are landed and watched together
    (landing.py). A failure here is said, and does not touch the tables that were built."""
    from . import landing as L
    ws, doc = setup.ws, setup.doc()
    keys = L.unused(doc, source_ids(ws, doc))
    said = L.in_words([(doc["sources"][k].get("understanding") or {}).get("name") or k for k in keys])

    def follow(**kw):
        if kw.get("said") in PHASE.values():
            return                                        # its own words: nothing is being "worked out" here
        _set(setup, lambda b: b.setdefault("landing", {}).update(**kw))
    if not keys:
        follow(status="done", said="Every connected source is read by a table.", sources=[])
        return
    follow(status="running", sources=keys, error="",
           said=f"Loading and starting to watch the sources no table is built from: {said}.")
    form, kind = L.form(ws, doc, keys)
    job, error = _job(setup, form, follow, kind)
    if job is not None and job.get("status") != "succeeded":
        error = str(job.get("error") or job.get("status") or "")
    have = source_ids(ws, setup.doc())
    left = [k for k in keys if k not in have]
    if error or left:
        names = L.in_words([(doc["sources"][k].get("understanding") or {}).get("name") or k for k in left or keys])
        follow(status="failed", error=error, finished_at=S.now(), left=left,
               said=f"Not loaded and not watched: {names}. "
                    + (explain(error)[0] if error else "None of their files could be read."))
        return
    follow(status="done", finished_at=S.now(),
           said=f"Loaded and watched, though no table uses {'it' if len(keys) == 1 else 'them'} yet: {said}.")


def run(setup) -> None:
    """Build every table that waits, then save the names and set the decisions. Runs in a thread of
    the service; everything it knows is in the session, so a restart goes on where it was."""
    ws = setup.ws
    try:
        # ---- start: dbt on, the scheduler up
        _set(setup, lambda b: b["start"].update(status="running", said="Getting the system ready: starting the "
                                                "scheduler that runs the loads. The first time this takes a few minutes."))
        if not (ws.cfg.get("dbt") or {}).get("enabled"):
            from .flow import set_keys
            set_keys(ws.root, {"dbt": {"enabled": True}})
            ws.cfg["dbt"] = {"enabled": True}
        why = (setup.start_airflow or ensure_airflow)(ws)
        if why:
            _set(setup, lambda b: (b["start"].update(status="failed", said=why,
                                                     can="" if "pa down" in why else "Start Docker, then use “Try again”."),
                                   b.update(status="failed", finished_at=S.now())))
            for tid in setup.doc()["build"]["tables"]:
                _set(setup, lambda b, tid=tid: b["tables"][tid].update(status="failed", said="Not started: " + why,
                                                                      can=["retry"]) if b["tables"][tid]["status"] == "waiting" else None)
            return
        _set(setup, lambda b: b["start"].update(status="done", said="The system is ready."))

        # ---- the tables, one after another
        while True:
            doc = setup.doc()
            tid = next((k for k, t in doc["build"]["tables"].items() if t["status"] == "waiting"), None)
            if tid is None:
                break
            table = next(t for t in doc["plan"]["tables"] if t["id"] == tid)
            _set(setup, lambda b: b["tables"][tid].update(status="running", said=PHASE["preparing"], can=[],
                                                          before=b["tables"][tid].get("error") or b["tables"][tid].get("before") or "", error="", first_try="",
                                                          attempts=b["tables"][tid]["attempts"] + 1,
                                                          started_at=S.now()))
            form = {"pipeline_id": [tid], "source": list(table["sources"]), "prompt": [request_text(table, doc)],
                    "pipeline_kind": ["dbt"]}
            def follow(**kw):
                _set(setup, lambda b: b["tables"][tid].update(**kw))
            job, error = _job(setup, form, follow)
            if job is not None and job.get("status") == "failed" and not job.get("storage_fault") \
                    and not re.search(NOT_AGAIN, str(job.get("error") or ""), re.I) \
                    and not known_already(setup.doc(), tid, str(job.get("error") or "")):
                # one more try by itself, told what stopped the first (brief X8, E1); a person sees both
                first = str(job.get("error") or "")
                follow(first_try=first, said="The first try did not get through, so I am writing it once more.")
                S.record(ws.root, "Build", "Tried again", f"{table['name']}: the first try did not get through. "
                         + explain(first)[0] + (f" Recorded: {reason(first)}" if reason(first) else ""), setup.decided(), "applied")
                job, error = _job(setup, {**form, "first_try": [first]}, follow)
            if job is None:
                what, can = explain(error)
                follow(status="failed", said=what, can_said=can, error=error, can=["retry"], finished_at=S.now())
                continue
            from ..generation import notes as NT
            follow(notes=NT.read(Path(ws.jobs) / str(job.get("job_id") or "-")))      # what it wants the owner to know, also when it failed
            if job.get("status") == "succeeded":
                follow(assumed=_assumed(ws, str(job.get("pipeline_id") or tid)))
                rows = job.get("rows_loaded")
                _set(setup, lambda b: b["tables"][tid].update(status="done", rows=rows, finished_at=S.now(),
                                                              said=f"Built and loaded: {_count(rows, 'row')}." if rows is not None
                                                              else "Built and loaded."))
                built = [k for k, t in setup.doc()["build"]["tables"].items() if t["status"] == "done"]
                res = apply_names(setup, built)           # names as tables appear: Home reads them at once
                _set(setup, lambda b: b.update(names=res))
            else:
                error = str(job.get("error") or job.get("status") or "")
                what, can = explain(error)
                what += f" What was recorded: {reason(error)}" if reason(error) else ""
                now = setup.doc()
                first, same = now["build"]["tables"][tid].get("first_try"), known_already(now, tid, error)
                if first and same_reason(first) == same_reason(error):
                    what += " I tried it twice. Both tries stopped for this same reason, so a third would not help by itself."
                    can = "Go back and say more plainly what the table is for, or leave it out and add it later."
                elif first:
                    what += " I tried it twice."
                elif same:
                    what += (f" {same} stopped for the same reason, so I did not try again by myself.")
                    can = "Go back and say more plainly what the table is for, or leave it out and add it later. “Try again” starts one more try."
                _set(setup, lambda b: b["tables"][tid].update(status="failed", said=what, can_said=can, error=error,
                                                              can=["retry"], finished_at=S.now()))

        # ---- the sources no table reads, landed and watched all the same
        built = {k for k, t in setup.doc()["build"]["tables"].items() if t["status"] == "done"}
        if built:
            land_the_rest(setup)
            _set(setup, lambda b, res=apply_names(setup, sorted(built)): b.update(names=res))

        # ---- the decisions, for what exists now
        doc = setup.doc()
        if built:
            _set(setup, lambda b: b["finish"].update(status="running", said="Setting your decisions."))
            names = {k: {"name": (s.get("understanding") or {}).get("name")} for k, s in doc["sources"].items()}
            notify = (lambda key, value: setup.service.set_notification(key, value, channel=setup.channel)) \
                if setup.service is not None else None
            as_of = None
            try:
                from .. import clock as CK
                as_of = CK.load(ws.root).now()
            except Exception:                             # noqa: BLE001
                pass
            applied = D.apply(W.load(ws.root), doc["decisions"], setup.decided(), source_ids(ws, doc), names,
                              (doc.get("plan") or {}).get("alerts") or [], built, set_notification=notify, as_of=as_of)
            for a in applied:
                S.record(ws.root, "Build", "Set" if a["ok"] else "Could not set", a["said"], setup.decided(), "applied")
            _set(setup, lambda b: (b.update(applied=applied),
                                   b["finish"].update(status="done", said="Your decisions are set.")))
        with setup.session.change() as d:                 # one asked for again in the meantime is taken up, not left behind
            tabs = d["build"]["tables"]
            more = any(t["status"] == "waiting" for t in tabs.values())
            failed = [k for k, t in tabs.items() if t["status"] == "failed"]
            if not more:
                d["build"].update(status="done" if built and not failed else "partial" if built else "failed", finished_at=S.now())
        if more:
            return run(setup)
        n = len(built)
        for text in doubtful(setup, sorted(built)):       # before anything is drawn from it
            setup.session.say("system", "Look at this before you use the numbers. " + text)
        drafting = draft_dashboard(setup) if built else ""
        setup.session.say("system", (f"Done. {n} table{'s are' if n != 1 else ' is'} built and loaded. " if n else "")
                          + (f"{len(failed)} could not be built; each says why and what you can do. " if failed else "")
                          + (drafting + " " if drafting else "")
                          + ("Open Home to see your data." if n else ""))
    except Exception as ex:                               # noqa: BLE001  (never leave the page waiting)
        _set(setup, lambda b: b.update(status="failed", finished_at=S.now(),
                                       error=f"{type(ex).__name__}: {ex}"))


def _assumed(ws, pid: str) -> list:
    """The rules the building agent made up for this table, with what they make of its history (assumed.py)."""
    from .. import assumed as ASM
    from ..contracts import shared as SH
    try:
        return ASM.listed(ws.warehouse, pid, SH.load(Path(ws.contracts) / f"{pid}.yaml") or {})
    except Exception:                                      # noqa: BLE001  (the table's page lists them too)
        return []
