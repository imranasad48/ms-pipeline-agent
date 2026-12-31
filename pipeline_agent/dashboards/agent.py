"""Making, accepting, changing and removing dashboards (brief X3, stage 3).

``draft(ws, request, who)`` runs the dashboard agent (__main__.py: Agent SDK, subscription, read-only
tools) on a person's request in their own words. Its definition goes through the fixed checks
(checks.py); when charts fail, the agent is told why and may revise, at most MAX_TRIES times in all.
The result is saved as a DRAFT: nothing appears in Grafana until a person accepts it. Every run is
recorded in <workspace>/dashboards/record.jsonl.

``accept`` / ``discard`` / ``remove`` are a person's decisions, recorded under their name. Accept
writes the dashboard's Grafana file (grafana.py); a change accepted later writes it again; remove
takes it away. A person's own copy in Grafana ("Save as") is never touched.

``ARGV`` starts the agent's process; a test replaces it with a stand-in.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import threading
import time
import types
from pathlib import Path

from . import checks as CK
from . import definition as D

ARGV = [sys.executable, "-m", "pipeline_agent.dashboards", "agent"]
MAX_TRIES = 3                                      # the first definition and at most two revisions
TIME_LIMIT_S = 900.0
NO_KEY = ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_API_KEY")     # the subscription sign-in only
_lock = threading.Lock()


class DraftError(RuntimeError):
    pass


def work_dir(root) -> Path:
    p = D.folder(root) / "agent"
    p.mkdir(parents=True, exist_ok=True)
    return p


def context(root):
    """The tools' context: the pages' World, the live ready storage, the chart catalog."""
    from .. import workspace as W
    from ..dashboard import health_data as HD
    from ..dashboard.data import Paths
    from ..dashboard.ui import model as M
    from ..runtime.storage import workspace as SW
    from . import catalog as DC
    from . import tools as TL
    ws = W.load(root)
    HD.clear_cache()
    w = M.world(Paths.from_workspace(ws))
    live = SW.live(ws)
    return TL.Context(w, live, DC.build(w, live))


# ------------------------------------------------------------------ the agent's process
class Session:
    def __init__(self, root: Path):
        repo = str(Path(__file__).resolve().parents[2])
        env = {k: v for k, v in os.environ.items() if k not in NO_KEY}
        env.update(PYTHONUNBUFFERED="1", PYTHONPATH=os.pathsep.join([repo] + [x for x in env.get("PYTHONPATH", "").split(os.pathsep) if x]))
        self.proc = subprocess.Popen(list(ARGV) + ["--workspace", str(root)], cwd=str(work_dir(root)),
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                     text=True, env=env, start_new_session=True)

    def _line(self, limit: float) -> dict | None:
        box: list = []

        def rd():
            box.append(self.proc.stdout.readline())
        t = threading.Thread(target=rd, daemon=True)
        t.start()
        t.join(limit)
        if not box or not box[0]:
            return None
        try:
            return json.loads(box[0])
        except ValueError:
            return None

    def ask(self, q: str, limit: float = TIME_LIMIT_S) -> dict:
        if self.proc.poll() is not None:
            return {"error": "the agent's process ended"}
        try:
            self.proc.stdin.write(json.dumps({"q": q}) + "\n")
            self.proc.stdin.flush()
        except OSError as ex:
            return {"error": f"the agent could not be asked: {ex}"}
        while True:
            got = self._line(limit)
            if got is None:
                return {"error": "the agent did not answer in time"}
            if not got.get("ready"):
                return got

    def close(self) -> None:
        try:
            self.proc.stdin.close()
        except OSError:
            pass
        try:
            self.proc.wait(10)
        except subprocess.TimeoutExpired:
            self.proc.kill()


def _first_message(request: str, replaces: dict | None, revises: dict | None = None, today: str = "") -> str:
    out = f"The person asks, in their own words:\n<request>\n{request}\n</request>\n"
    if today:
        out += (f"\nToday, in this workspace, is {today}. Write \"today\" in a condition, never this date: it is worked out "
                "each time a chart is read.\n")
    base = revises or replaces
    if base:
        spec = {k: base.get(k) for k in ("title", "sentence")}
        spec["charts"] = [{k: v for k, v in c.items() if k != "checks"} for c in base.get("charts") or []]
        what = ("a DRAFT they have not accepted yet" if revises else "a dashboard which is live now")
        out += (f"\nThey want to CHANGE this dashboard, {what}. Hand back the whole dashboard as it "
                f"should be after the change:\n{json.dumps(spec, ensure_ascii=False)}\n")
    return out


def _revise_message(errors: list, dropped: list) -> str:
    lines = [f"- the dashboard: {x}" for x in errors]
    lines += [f"- chart {d['chart'].get('id')} ({d['chart'].get('title')}): {d['reason']}" for d in dropped]
    return ("These did not pass the checks, so they would not be shown:\n" + "\n".join(lines)
            + "\nRevise them (try_chart first) or leave them out, and submit the whole dashboard again.")


# ------------------------------------------------------------------ drafting
def drafting_file(root) -> Path:
    return D.folder(root) / "drafting.json"


def drafting(root) -> dict | None:
    """The draft being made now ({request, who, started_at}), or None."""
    try:
        d = json.loads(drafting_file(root).read_text())
    except (OSError, ValueError):
        return None
    pid = d.get("pid")
    if pid and pid != os.getpid():
        try:
            os.kill(int(pid), 0)
        except OSError:
            return None                                 # the service that was making it is gone
    return d


def check_request(text: str) -> str:
    """A request in a person's words: what is wrong with it ("" when it may be sent)."""
    t = " ".join(str(text or "").split())
    if len(t) < 8:
        return "Say in a few words what you want to see."
    if len(t) > 600:
        return "Keep it under 600 characters."
    return ""


def draft(root, request: str, who: str, replaces: str | None = None, origin: str = "page", ctx=None,
          revises: str | None = None) -> dict:
    """Run the agent, check its charts, save the draft. Returns the draft (with "dropped").
    ``revises``: the id of a DRAFT to change in place (same id, the next version); ``replaces``: the id
    of a LIVE dashboard the new draft would change when accepted."""
    root = Path(root)
    started = time.time()                       # wall clock: the Mac may sleep during a run
    at = dt.datetime.now().isoformat(timespec="seconds")
    base = D.load(root, replaces) if replaces else None
    if replaces and (base is None or base.get("status") != "live"):
        raise DraftError("Only a live dashboard can be changed.")
    prev = D.load(root, revises) if revises else None
    if revises and (prev is None or prev.get("status") != "draft"):
        raise DraftError("There is no draft with this address to change.")
    if prev is not None:
        replaces, base = prev.get("replaces") or None, None
    ctx = ctx or context(root)
    entry = {"kind": "agent_run", "request": request, "by": who, "origin": origin, "replaces": replaces or "",
             "started_at": at}
    if revises:
        entry["revises"] = revises
    if not ctx.catalog["tables"]:
        D.record(root, {**entry, "error": "no table is loaded yet", "seconds": 0})
        raise DraftError("No table is loaded yet, so there is nothing to show.")
    sess = Session(root)
    tries, doc, checked, errors, err, turns, used = 0, None, None, [], "", 0, []
    proposed = 0
    try:
        msg = _first_message(request, base, prev, str(ctx.catalog.get("today") or ""))
        while tries < MAX_TRIES:
            tries += 1
            got = sess.ask(msg)
            turns += int(got.get("turns") or 0)
            used += list(got.get("tools_used") or [])
            if got.get("error") and not got.get("definition"):
                err = str(got["error"])
                break
            doc = got.get("definition") or {}
            proposed = max(proposed, len(doc.get("charts") or []))
            errors = D.errors(doc, ctx.catalog)
            charts = (doc.get("charts") or [])[:D.MAX_CHARTS]
            for i, ch in enumerate(charts):
                if isinstance(ch, dict):
                    ch.setdefault("id", f"c{i + 1}")
            checked = CK.try_dashboard({**doc, "charts": [c for c in charts if isinstance(c, dict)]}, ctx.catalog, ctx.live)
            if not errors and not checked["dropped"]:
                break
            if not checked["charts"] and tries >= MAX_TRIES:
                break
            msg = _revise_message(errors, checked["dropped"])
    finally:
        sess.close()
    seconds = round(time.time() - started, 1)
    run = {**entry, "seconds": seconds, "tries": tries, "turns": turns, "tools_used": used, "proposed": proposed,
           "passed": len((checked or {}).get("charts") or []), "dropped": [
               {"title": d["chart"].get("title"), "reason": d["reason"]} for d in (checked or {}).get("dropped") or []],
           "error": err, "bytes_scanned": sum(int(c["checks"].get("bytes_scanned") or 0)
                                              for c in (checked or {}).get("charts") or [])}
    if err or not checked or not checked["charts"]:
        D.record(root, {**run, "error": err or "no chart passed its checks"})
        raise DraftError(("The dashboard could not be drafted: " + err) if err else
                         "No chart passed its checks, so there is nothing to show. Try asking in other words.")
    did = prev["id"] if prev is not None else D.new_id(checked.get("title") or "dashboard")
    out = {"id": did, "title": str(checked.get("title") or "Dashboard")[:120], "sentence": str(checked.get("sentence") or "")[:300],
           "charts": checked["charts"], "dropped": checked["dropped"], "status": "draft", "request": request,
           "made_by": who, "made_at": at, "origin": origin, "replaces": replaces or "", "seconds": seconds,
           "tries": tries, "version": 1}
    if prev is not None:                         # the same draft, its next version: what was first asked stays
        n = int(prev.get("version") or 1) + 1
        out.update(request=prev.get("request") or request, made_by=prev.get("made_by") or who,
                   made_at=prev.get("made_at") or at, origin=prev.get("origin") or origin, version=n,
                   revised_at=at, revised_by=who,
                   revisions=list(prev.get("revisions") or []) + [{"version": n, "request": request, "by": who, "at": at}])
    D.save(root, out)
    D.record(root, {**run, "dashboard": did})
    return out


def start_draft(root, request: str, who: str, replaces: str | None = None, origin: str = "page", on_done=None,
                revises: str | None = None) -> str:
    """Start ``draft`` in the background (one at a time). "" when started, else why not."""
    why = check_request(request)
    if why:
        return why
    with _lock:
        if drafting(root):
            return "A dashboard is being drafted already. Wait for it, then ask again."
        f = drafting_file(root)
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(json.dumps({"request": request, "who": who, "replaces": replaces or "", "pid": os.getpid(),
                                 "revises": revises or "", "origin": origin,
                                 "started_at": dt.datetime.now().isoformat(timespec="seconds")}))

    def go():
        result = None
        try:
            result = draft(root, request, who, replaces=replaces, origin=origin, revises=revises)
        except Exception as ex:                                        # noqa: BLE001
            last = {"kind": "draft_failed", "request": request, "by": who, "why": str(ex)[:400]}
            if revises:
                last["dashboard"] = revises
            D.record(root, last)
        finally:
            try:
                drafting_file(root).unlink()
            except OSError:
                pass
            if on_done:
                on_done(result)
    threading.Thread(target=go, daemon=True, name="dashboard-draft").start()
    return ""


def revising(root, did: str) -> dict | None:
    """The change being made to draft ``did`` now ({request, who, started_at}), or None."""
    d = drafting(root)
    return d if d and d.get("revises") == did else None


def request_change(root, did: str, request: str, who: str, on_done=None) -> str:
    """A person asks for a dashboard to be different (the page's Change, and the assistant's "Make or
    change a dashboard"): ONE function for both. A draft is revised in place (the same draft, its next
    version, every chart through the checks again); a live dashboard gets a draft of the change, and
    stays as it is until that is accepted. The request goes in the decision record under the person's
    name. Returns "" when started, else why not."""
    doc = D.load(root, did)
    if doc is None or doc.get("status") not in D.STATES:
        return "There is no dashboard with this address."
    why = check_request(request)
    if why:
        return why
    draft_ = doc.get("status") == "draft"
    why = start_draft(root, request, who, replaces=None if draft_ else did, origin="change", on_done=on_done,
                      revises=did if draft_ else None)
    if not why:
        D.record(root, {"kind": "change_asked", "dashboard": did, "title": doc.get("title"), "request": request,
                        "by": who, "of": "draft" if draft_ else "live", "version": int(doc.get("version") or 1)})
    return why


# ------------------------------------------------------------------ a person's decisions
def _grafana_json(root, doc: dict, ctx=None) -> dict:
    from .. import clock as CK_
    from .. import workspace as W
    from . import grafana as GF
    ws = W.load(root)
    cat = (ctx.catalog if ctx else context(root).catalog)
    return GF.render(doc, cat, f"http://localhost:{ws.dashboard_port}", CK_.load(root).now().date(), ws.timezone)


def accept(root, did: str, who: str, ctx=None) -> dict:
    """A draft goes live: its Grafana file is written. A change replaces the live dashboard it changes
    (same address in Grafana)."""
    from . import grafana as GF
    doc = D.load(root, did)
    if doc is None or doc.get("status") != "draft":
        raise DraftError("There is no draft with this address.")
    if revising(root, did):
        raise DraftError("This draft is being changed now. Accept it when the new version is shown.")
    at = dt.datetime.now().isoformat(timespec="seconds")
    target = doc.get("replaces") or ""
    if target:
        live = D.load(root, target)
        if live is None or live.get("status") != "live":
            raise DraftError("The dashboard this draft changes is no longer there.")
        new = {**live, "title": doc["title"], "sentence": doc["sentence"], "charts": doc["charts"],
               "dropped": doc.get("dropped") or [], "changed_by": who, "changed_at": at,
               "history": list(live.get("history") or []) + [{"at": at, "by": who, "request": doc.get("request"),
                                                             "draft": did}]}
        _publish(root, new, _grafana_json(root, new, ctx))
        D.save(root, new)
        D.path_of(root, did).unlink()
        _keep_state(root, {k: v for k, v in state(root).items() if k != target})      # its charts were just checked
        D.record(root, {"kind": "changed", "dashboard": target, "title": new["title"], "by": who, "draft": did})
        return new
    doc = {**doc, "status": "live", "accepted_by": who, "accepted_at": at}
    _publish(root, doc, _grafana_json(root, doc, ctx))
    D.save(root, doc)
    D.record(root, {"kind": "accepted", "dashboard": did, "title": doc["title"], "by": who})
    return doc


def discard(root, did: str, who: str) -> None:
    doc = D.load(root, did)
    if doc is None or doc.get("status") != "draft":
        raise DraftError("There is no draft with this address.")
    if revising(root, did):
        raise DraftError("This draft is being changed now. Discard it when the new version is shown.")
    D.remove(root, did)
    D.record(root, {"kind": "discarded", "dashboard": did, "title": doc.get("title"), "by": who})


def remove(root, did: str, who: str) -> None:
    from . import grafana as GF
    doc = D.load(root, did)
    if doc is None or doc.get("status") != "live":
        raise DraftError("There is no live dashboard with this address.")
    GF.unpublish(root, did)
    _drawn(root, did).unlink(missing_ok=True)
    D.remove(root, did)
    for d in D.all_(root):                              # a waiting change of it has nothing left to change
        if d.get("status") == "draft" and d.get("replaces") == did:
            D.remove(root, d["id"])
    D.record(root, {"kind": "removed", "dashboard": did, "title": doc.get("title"), "by": who})


def _drawn(root, did: str) -> Path:
    return D.folder(root) / "drawn" / f"{did}.json"


def _publish(root, doc: dict, drawn: dict) -> None:
    """Write an accepted dashboard for Grafana, and keep the drawing as it was accepted."""
    from . import grafana as GF
    GF.publish(root, doc, drawn)
    p = _drawn(root, doc["id"])
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(drawn, ensure_ascii=False, sort_keys=True))


def follow(root) -> list:
    """After a load: every chart of every accepted dashboard goes through its checks again (brief AC2, stage 2: a chart can
    be right with the first file and wrong with the second). One that fails is not shown: a note stands in its place in
    Grafana until it is right again, and it is told as a finding (``findings``). And the time range ends on the newest day
    the charts over time show (brief X9, E1); only the end moves, and only forwards; its start, its charts and a person's own
    copy in Grafana stay as they are. Returns the ids whose range moved."""
    from . import catalog as DC, serve as SV
    from .again import for_reader
    from .. import workspace as W
    from ..dashboard.data import Paths
    from ..dashboard.ui import model as M
    from ..runtime.storage import workspace as SW
    docs = [d for d in D.all_(root) if d.get("status") == "live"]
    if not docs:
        _keep_state(root, {})
        return []
    ws = W.load(root)
    w = M.world(Paths.from_workspace(ws))
    live, cat = DC.for_world(w, lambda: SW.live(ws))
    moved, was, now = [], state(root), {}
    for d in docs:
        charts = []
        for c in d["charts"]:
            before = (was.get(d["id"]) or {}).get(c["id"])
            try:
                rows = SV.chart_rows(root, live, cat, d["id"], c["id"])["rows"]
                if rows and (c.get("group") or {}).get("by") == "time":
                    c = {**c, "checks": {**(c.get("checks") or {}), "span": [str(rows[0][0]), str(rows[-1][0])]}}
            except SV.NotRight as ex:
                now.setdefault(d["id"], {})[c["id"]] = {
                    "check": ex.check, "why": for_reader(ex.reason), "title": c.get("title"), "table": c.get("table"), "dashboard": d.get("title"),
                    "since": (before or {}).get("since") or dt.datetime.now().isoformat(timespec="seconds")}
            except Exception as ex:                              # noqa: BLE001  (not read now: what is known of it stays)
                print(f"[charts] {c.get('title')!r} could not be read after the load: {type(ex).__name__}: {str(ex)[:200]}")
                if before:
                    now.setdefault(d["id"], {})[c["id"]] = before
            charts.append(c)
        if _redraw(root, {**d, "charts": charts}, types.SimpleNamespace(catalog=cat, world=w), now.get(d["id"]) or {}):
            moved.append(d["id"])
    _keep_state(root, now)
    return moved


def _redraw(root, doc: dict, ctx, wrong: dict) -> bool:
    """The Grafana file of a live dashboard as its owner accepted it, its end on the newest day, a note in the place of every
    chart in ``wrong``. True when the end moved."""
    from . import grafana as GF
    shown, kept = GF.dashboards_dir(root) / f"{doc['id']}.json", _drawn(root, doc["id"])
    try:
        out = json.loads(shown.read_text())
    except (OSError, ValueError):
        return False
    try:
        whole = json.loads(kept.read_text())
    except (OSError, ValueError):
        whole = json.loads(json.dumps(out))              # drawn before the accepted drawing was kept
    done, moved = json.dumps(out, sort_keys=True), False
    if any((c.get("group") or {}).get("by") == "time" for c in doc.get("charts") or []):
        fresh = _grafana_json(root, doc, ctx)["time"]["to"]
        for have in (out, whole):
            if str(have["time"]["to"]) < str(fresh):
                have["time"]["to"], moved = fresh, True
    if moved or wrong or not kept.is_file():
        kept.parent.mkdir(parents=True, exist_ok=True)
        kept.write_text(json.dumps(whole, ensure_ascii=False, sort_keys=True))
    out["panels"] = GF.with_notes(whole["panels"], doc, wrong)
    if json.dumps(out, sort_keys=True) != done:
        GF.publish(root, doc, out)
    return moved


def _state_file(root) -> Path:
    return D.folder(root) / "state.json.now"


def state(root) -> dict:
    """{dashboard: {chart: {"check", "why", "title", "table", "dashboard", "since"}}}: the accepted charts that do not pass
    their checks on the data of now, as the last load left it."""
    try:
        got = json.loads(_state_file(root).read_text())
    except (OSError, ValueError):
        return {}
    return got if isinstance(got, dict) else {}


def _keep_state(root, now: dict) -> None:
    f = _state_file(root)
    if now or f.is_file():
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(json.dumps(now, ensure_ascii=False, indent=1))


NOT_RIGHT = "run_health.chart_not_right"


def findings(root, table: str) -> list:
    """The charts over ``table`` that are not shown now, as findings (told at once, over when the chart is right again, was
    changed, or is gone)."""
    live = {d["id"]: {c["id"] for c in d.get("charts") or []} for d in D.all_(root) if d.get("status") == "live"}
    out = []
    for did, charts in sorted(state(root).items()):
        for cid, x in sorted(charts.items()):
            if x.get("table") == table and cid in live.get(did, ()):
                out.append({"source_id": f"warehouse.{table}", "check_id": f"{NOT_RIGHT}:{did}/{cid}", "family": "run_health", "severity": "warn",
                            "expected": {}, "observed": {"dashboard": did, "chart": cid, **{k: x.get(k) for k in ("title", "why", "check", "since")},
                                                         "dashboard_title": x.get("dashboard")},
                            "files": [], "fingerprint": f"{did}/{cid}:{x.get('check')}:{x.get('since')}"})
    return out


def republish_all(root) -> int:
    """After `pa up`: every live dashboard has its Grafana file, drawn as it was when a person accepted it. A
    newer version of the system that would draw it otherwise changes nothing here: that comes as a draft to
    accept (brief X7; a restart used to draw accepted dashboards anew, unasked). Only a lost file is written
    again, and the address of this app in its link is kept right. Nothing a person made in Grafana is touched.
    No query is run. Returns how many files were written."""
    from . import grafana as GF
    from .. import workspace as W
    n, ctx = 0, None
    for d in D.all_(root):
        if d.get("status") != "live":
            continue
        have = None
        for f in (GF.dashboards_dir(root) / f"{d['id']}.json", _drawn(root, d["id"])):
            try:
                have = have or json.loads(f.read_text())
            except (OSError, ValueError):
                continue
        try:
            if not have:                                  # neither is there: drawn from what was accepted
                ctx = ctx or context(root)
                if not D.tables_read(d) <= set(ctx.catalog["tables"]):
                    continue
                have = _grafana_json(root, d, ctx)
        except Exception:                                              # noqa: BLE001  (one dashboard does not stop the others)
            continue
        for ln in have.get("links") or []:
            if ln.get("title") == "Open in datAutonomic":
                ln["url"] = f"http://localhost:{W.load(root).dashboard_port}/dashboards/{d['id']}"
        if (D.load(root, d["id"]) or {}).get("status") == "live":      # not removed meanwhile
            _publish(root, d, have)
            n += 1
    return n


WHOLE_REQUEST = "Leave out the first and last week, month or day of a chart over time when the data does not cover it whole."


def offer_whole_periods(root, ctx=None, who: str = "datAutonomic") -> list:
    """For each live dashboard accepted before charts over time left out incomplete periods: a draft of the
    same dashboard that does (brief X7, 1.2). No AI: the definition is the accepted one with that one mark,
    put through every check. The live dashboard stays as it is until a person accepts the draft; one that has a
    draft waiting, or whose owner discarded this one, is not offered again. Returns the drafts made."""
    root, out = Path(root), []
    asked = {r.get("replaces") for r in D.read_record(root, 10 ** 6) if r.get("kind") == "whole_offered"}
    waiting = {d.get("replaces") for d in D.all_(root) if d.get("status") == "draft"}
    for live in D.all_(root):
        did = live["id"]
        if live.get("status") != "live" or did in asked | waiting or all(D.whole_periods(c) == c for c in live["charts"]):
            continue
        ctx = ctx or context(root)
        at, started = dt.datetime.now().isoformat(timespec="seconds"), time.time()
        charts = []
        for c in live["charts"]:
            new = D.whole_periods(c)
            if new == c:                                      # not over time: exactly as it was accepted
                charts.append(c)
                continue
            r = CK.run({k: v for k, v in new.items() if k != "checks"}, ctx.catalog, ctx.live)
            if not r["passed"]:
                raise DraftError(f"“{c.get('title')}” did not pass its checks: {r['reason']}")
            charts.append({**new, "checks": CK.kept_checks(new, r)})
        doc = {"id": D.new_id(live["title"]), "title": live["title"], "sentence": live["sentence"], "charts": charts,
               "dropped": live.get("dropped") or [], "status": "draft", "request": WHOLE_REQUEST, "made_by": who, "made_at": at,
               "origin": "system", "replaces": did, "seconds": round(time.time() - started, 1), "tries": 0, "version": 1}
        D.save(root, doc)
        D.record(root, {"kind": "whole_offered", "dashboard": doc["id"], "replaces": did, "title": live["title"], "by": who})
        out.append(doc)
    return out


# ------------------------------------------------------------------ what to suggest
def suggestions(catalog: dict, n: int = 5) -> list:
    """Questions a person might ask, written from this workspace's own tables (no AI): plain words
    from the tables' friendly names and their time and number columns."""
    from . import questions as Q
    out = []
    tables = sorted(catalog.get("tables", {}).items(), key=lambda kv: -(kv[1].get("rows") or 0))
    for t, info in tables:
        name = info["name"]
        cols = info["columns"]
        times = [c for c, v in cols.items() if v["kind"] == "time"]
        nums = [v["name"] for c, v in cols.items() if v["kind"] == "number"]
        texts = [v["name"] for c, v in cols.items() if v["kind"] == "text" and not c.endswith(("_id", "_ref", "id"))]
        if times:
            out.append(Q.per_week(name))
        if nums:
            out.append(Q.average_of(nums[0], name))
        if texts:
            out.append(Q.most_often(texts[0], name))
        if len(out) >= n * 2:
            break
    return Q.unique(out)[:n]
