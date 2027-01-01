"""The steps of the setup conversation: what each button and each message does.

``Setup`` holds no state of its own: everything is in the session document (session.py), so a
person can leave and come back, and the page, the background work and a restarted service all read
the same thing. Every action records the person's answer or confirmation in the decision record
before it does anything else.

What an action may change, and when:

    step 1  connect_data      workspace.yaml `data_root` (only while the workspace has no pipeline)
            choose_storage    workspace.yaml `storage` through runtime/storage (the storage test
                              runs first; a key is named by its file path and stored in the Keychain
                              by the existing command's code; nothing of it is kept or shown)
    step 2  describe/correct  nothing in the workspace: the profile is read, the agent proposes
    step 3  decide            nothing: the answers are kept in the session
    step 4  edit a table      nothing: the plan in the session
    step 5  confirm_build     everything, in build.py, through the existing paths

A change of the folder or of the storage is read by a fresh service only (the running one holds
the old values in many places), so those two actions ask for a restart of the service
(``restart``); the page says so and comes back by itself.
"""
from __future__ import annotations

import re
import threading
from pathlib import Path

import yaml

from .. import workspace as W
from ..healing.proposals import decision_record
from . import agent as A
from . import changes as CH
from . import decisions as D
from . import figures as FG
from . import identity as ID
from . import session as S
from . import survey as SV

SAID_MAX = 4000
REPLY_MAX = 600


class Refused(ValueError):
    """The action was not done; the message says why, in plain words, for the person."""


def has_pipelines(ws) -> bool:
    return any(Path(ws.contracts).glob("*.yaml")) if Path(ws.contracts).is_dir() else False


def pending(ws) -> bool:
    """Is this a workspace whose data is not connected yet (created without a data folder)?"""
    return bool((ws.cfg.get("setup") or {}).get("pending")) if isinstance(ws.cfg.get("setup"), dict) else False


def unfinished(ws) -> bool:
    """Was a setup begun here and not finished: nothing is built yet (brief X7: leaving it asks whether to keep it)?"""
    return not has_pipelines(ws) and (pending(ws) or S.Session(ws).exists())


def before_build(ws) -> bool:
    """A setup in which nothing is being built yet: it needs no scheduler (the build starts it, build.ensure_airflow)."""
    return pending(ws) or (unfinished(ws) and not (S.Session(ws).read().get("build") or {}).get("status"))


def reached(doc: dict) -> int:
    """The furthest step the person has been on (sessions from before it was kept: the step they are on)."""
    return max(int(doc.get("reached") or 1), int(doc.get("step") or 1))


def wanted(ws) -> bool:
    """Does this workspace open on the setup conversation instead of Home?"""
    return not has_pipelines(ws)


def set_keys(root, changes: dict) -> None:
    """Set (or, with None, remove) top-level keys of workspace.yaml, written in place."""
    f = Path(root) / W.WORKSPACE_FILE
    text = f.read_text()
    cfg = yaml.safe_load(text) or {}
    for k, v in changes.items():
        if v is None:
            cfg.pop(k, None)
        else:
            cfg[k] = v
    head = "".join(ln + "\n" for ln in text.splitlines() if ln.startswith("#"))
    W.write_settings(root, head + yaml.safe_dump(cfg, sort_keys=False))


class Setup:
    def __init__(self, ws, jobs=None, service=None, agent_argv=None, restart=None, start_airflow=None,
                 background: bool = True, channel: str = "dashboard"):
        self.ws, self.jobs, self.service = ws, jobs, service
        self.session = S.Session(ws)
        self.agent = A.AgentConfig(ws, agent_argv)
        self.restart = restart                     # called after a change only a fresh service reads
        self.start_airflow = start_airflow
        self.background = background
        self.channel = channel
        self.threads: list = []

    # ------------------------------------------------------------------ small things
    def decided(self) -> dict:
        return decision_record(self.channel, self.ws.user)

    def doc(self) -> dict:
        return self.session.read()

    def note(self, step: str, what: str, value, kind: str = "answer") -> None:
        S.record(self.ws.root, step, what, value, self.decided(), kind)

    def has_pipelines(self) -> bool:
        return has_pipelines(self.ws)

    def busy(self) -> bool:
        return (self.doc().get("work") or {}).get("status") == "running"

    def _need_free(self) -> None:
        if self.busy():
            raise Refused("I am still reading. This takes a minute or two; the page shows when I am done.")
        if (self.doc().get("build") or {}).get("status") == "running":
            raise Refused("The tables are being built. Changes can be made when that has finished.")

    def open(self, add: bool = False) -> dict:
        """The session as the page opens it. ``add``: "start again" from Settings, to add more data
        to a workspace that has some."""
        doc = self.doc()
        fresh = not self.session.exists()
        done = (doc.get("build") or {}).get("status") in ("done", "partial")
        if fresh or (add and (done or doc["step"] == S.CONNECT)):
            if add and not fresh:
                self.note("Connect", "Opened the setup conversation again to add more data", "", "confirmation")
            doc = self.session.reset("add" if has_pipelines(self.ws) else "new")
            self.session.say("system", "Welcome. Here you tell me about your business and your data, and I tell you what I "
                                       "understood."
                             if doc["mode"] == "new" else
                             "Welcome back. I will look for data in your folder that no table is built from yet.")
            if not pending(self.ws):
                self._survey()
        return self.doc()

    def go(self, step: int) -> None:
        """To any step the person has been on (never past what was confirmed)."""
        with self.session.change() as doc:
            if 1 <= step <= reached(doc):
                doc["reached"], doc["step"] = reached(doc), step

    def to_explain(self) -> None:
        """Connect is done: on to the conversation."""
        self._need_free()
        doc = self.doc()
        if not doc.get("sources"):
            raise Refused("Connect a folder with your data first.")
        if not (doc.get("storage") or {}).get("chosen"):
            raise Refused("Choose where the tables are kept first.")
        with self.session.change() as d:
            d["step"], d["reached"] = S.EXPLAIN, max(reached(d), S.EXPLAIN)

    @staticmethod
    def _replan(doc: dict) -> None:
        """What was understood changed: the tables are proposed again. The last proposal, as the person
        left it, is kept for the next one (brief X6: a new proposal knows the one before it)."""
        if (doc.get("plan") or {}).get("tables"):
            doc["previous"] = {k: doc["plan"].get(k) for k in ("tables", "alerts", "questions")}
        doc["plan"] = {}
        doc["reached"] = min(reached(doc), S.EXPLAIN)

    # ------------------------------------------------------------------ what is typed, kept as it is typed
    def draft(self, form: str, fields: dict) -> None:
        """The fields of one form as they stand (nothing is confirmed, checked or recorded): shown again
        after a reload, a restart and any other button. A key file is never named here."""
        if not re.fullmatch(r"[a-z]{1,12}(:.{1,300})?", form or ""):
            return
        kept = {str(k)[:80]: [str(v)[:SAID_MAX] for v in vs][:40] for k, vs in list(fields.items())[:300]
                if k not in ("_form", "key_file")}
        with self.session.change() as doc:
            last = next((m["text"] for m in reversed(doc.get("messages") or []) if m["who"] == "me"), "")
            text = (kept.get("text") or [""])[0].strip()
            if text and last.endswith(text):               # the very words that were just sent
                kept["text"] = [""]
            doc.setdefault("draft", {})[form] = kept

    def refused(self, action: str, fields: dict) -> None:
        """A button could not do its work now: what was typed for it is still there afterwards."""
        key = (fields.get("key") or [""])[0]
        form = {"say": "say", "data": "data", "storage": "storage", "plan": "missing",
                "correct": f"fix:{key}"}.get(action)
        if form and any(str(v).strip() for k, vs in fields.items() if k not in ("key", "source", "backend") for v in vs):
            self.draft(form, fields)

    def sent(self, *forms) -> None:
        """These forms were taken in: nothing of them is still being typed."""
        if any(f in (self.doc().get("draft") or {}) for f in forms):
            with self.session.change() as doc:
                for f in forms:
                    doc["draft"].pop(f, None)

    # ------------------------------------------------------------------ step 1: connect
    def _survey(self) -> dict:
        ws = self.ws
        data = self.doc().get("data") or {}
        sig = SV.signature(ws.data_root, ws.restricted_files)
        found = SV.survey(ws.data_root, ws.contracts, ws.restricted_files, only=data.get("only"), apart=data.get("apart") or ())
        with self.session.change() as doc:
            old = doc.get("sources") or {}
            doc["sources"] = {s["key"]: {**s, **{k: v for k, v in (old.get(s["key"]) or {}).items()
                                                 if k in ("facts", "understanding", "sample", "changed")}} for s in found["sources"]}
            doc["unreadable"], doc["covered"] = found["unreadable"], [c["key"] for c in found["covered"]]
            doc["data"] = {**(doc.get("data") or {}), "path": str(ws.data_root), "surveyed_at": S.now(), "sig": sig}
        return found

    def look_again(self) -> bool:
        """The folder is looked at again when what it holds has changed since (called whenever the page is opened, until
        something is built). What was understood stays; a source that is new is shown as the files describe it, to be
        put into words when the person asks for it. Returns whether something had changed."""
        doc = self.doc()
        if not doc.get("sources") and not (doc.get("data") or {}).get("sig") or doc["step"] >= S.BUILD or self.busy() \
                or (doc.get("build") or {}).get("status") == "running":
            return False
        if (doc.get("data") or {}).get("sig") in (None, SV.signature(self.ws.data_root, self.ws.restricted_files)):
            return False
        before = {k: s.get("files") or 0 for k, s in (doc.get("sources") or {}).items()}
        self._survey()
        now = self.doc()
        after = {k: s.get("files") or 0 for k, s in now["sources"].items()}
        new, gone = [k for k in after if k not in before], [k for k in before if k not in after]
        more = [k for k in after if k in before and after[k] != before[k]]

        def named(d, k):
            s = (d.get("sources") or {}).get(k) or {}
            return (s.get("understanding") or {}).get("name") or str(s.get("id") or k).replace("_", " ")
        said = ([f"new here: {', '.join(named(now, k) for k in new)}"] if new else []) + \
               ([f"not here any more: {', '.join(named(doc, k) for k in gone)}"] if gone else []) + \
               [f"{named(now, k)} has {after[k]:,} files now (it had {before[k]:,})" for k in more[:6]] + \
               ([f"and {len(more) - 6} more sources have another number of files"] if len(more) > 6 else [])
        self.session.say("system", "The folder has changed since I looked, so I looked again: " + ("; ".join(said) or "some files were written anew") + ".")
        self.note("Connect", "Looked at the folder again because it had changed", "; ".join(said))
        if doc.get("understood_at") and now["sources"]:
            if new or gone:
                with self.session.change() as d:
                    d["confirmed"].pop("explain", None)
                    self._replan(d)
                    d["step"] = min(d["step"], S.EXPLAIN)
            self._work("look", self._measure_again)
        return True

    def _measure_again(self) -> str:
        """The facts of every source, measured anew; a source nobody put into words yet is shown by what it is called."""
        self._facts()
        with self.session.change() as d:
            for s in d["sources"].values():
                if not s.get("understanding"):
                    s["understanding"] = {**A.default_understanding(s), "new": True}
        return ""

    def read_new(self) -> None:
        """Put the sources that came later into words (one agent session, asked for with a button)."""
        self._need_free()
        self._work("understand", self._understand)

    def folders(self, key: str, together: bool) -> None:
        """Whether folders with the same columns are one source or one source each."""
        self._need_free()
        doc = self.doc()
        if doc["step"] >= S.BUILD:
            raise Refused("The tables are built from these sources already.")
        data = doc.get("data") or {}
        apart = [k for k in data.get("apart") or [] if k != key] + ([] if together else [key])
        if not together and not (doc["sources"].get(key) or {}).get("parts"):
            raise Refused("There is no such source.")
        self.note("Connect", "Folders with the same layout: " + ("one source, with the folder as a column" if together else "one source each"), key)
        with self.session.change() as d:
            d["data"]["apart"] = apart
            d.get("confirmed", {}).pop("explain", None)
            self._replan(d)
            d["step"] = min(d["step"], S.EXPLAIN)
        self._survey()
        if doc.get("understood_at"):
            self._work("look", self._measure_again)
        self.session.say("system", "These folders are one source now, and the folder is one of its columns." if together else
                         "Each of these folders is a source of its own now.")

    def set_zone(self, key: str, zone: str, everywhere: bool = False) -> None:
        """Whose clock the times of a source are, said by the person ("unknown" when they cannot say it either)."""
        from .. import moments as MO
        if zone != MO.UNKNOWN and not MO.known(zone):
            raise Refused("Choose a time zone from the list, or say that you do not know it.")
        doc = self.doc()
        keys = [key] + ([k for k, s in doc["sources"].items() if k != key and s.get("understanding") and ID.clock_columns(s)
                         and not s["understanding"].get("zone_confirmed")] if everywhere else [])

        def fn(u):
            u.update(time_zone=zone, zone_confirmed=True)
            u.pop("zone_why", None)
        for k in keys:
            self._settle(k, "You said that nobody knows whose clock the times are" if zone == MO.UNKNOWN else
                         f"You said the times are the clock of {zone.replace('_', ' ')}", fn)

    def connect_data(self, text: str) -> str:
        """The folder (or database file) the data is in. Returns what to tell the person."""
        self._need_free()
        if has_pipelines(self.ws):
            raise Refused("This workspace already builds tables from its folder. More data is added by putting it in "
                          "that folder; another folder needs a workspace of its own.")
        try:
            at = SV.locate(text)
        except SV.ConnectError as ex:
            raise Refused(str(ex)) from None
        self.note("Connect", "Where the data comes from", at["root"] + (f" ({at['only']})" if at["only"] else ""))
        changed = Path(at["root"]) != Path(self.ws.data_root).resolve() or pending(self.ws)
        if changed:
            set_keys(self.ws.root, {"data_root": at["root"], "setup": None})
            self.ws = W.load(self.ws.root)
            self.agent.ws = self.ws
        with self.session.change() as doc:
            doc["data"] = {"path": at["root"], "only": at["only"], "said": at["said"], "connected_at": S.now()}
            doc["sources"], doc["confirmed"], doc["plan"], doc["reached"] = {}, {}, {}, 1
            (doc.get("draft") or {}).pop("data", None)
        found = self._survey()
        n, bad = len(found["sources"]), len(found["unreadable"])
        said = (f"I looked in {at['said']} and found {n} source{'s' if n != 1 else ''} I can read"
                + (f", and {bad} thing{'s' if bad != 1 else ''} I cannot read yet (the Connect step lists them, with the reason)" if bad else "")
                + ".")
        if not n:
            said = (f"I looked in {at['said']} and found nothing I can read yet"
                    + (" (the Connect step lists what is there, with the reason)." if bad else ": it is empty."))
        self.session.say("system", said)
        if changed and self.restart:
            self.restart()
        return said

    def choose_storage(self, backend: str, project: str = "", location: str = "", key_file: str = "") -> str:
        """Where the tables are kept. BigQuery: the project, its location and the path of a key file
        (stored in the Keychain by the existing code; its contents are never kept, logged or shown),
        then the existing storage test. Returns the test in plain words."""
        from ..runtime.storage import connect as CN
        from ..runtime.storage import workspace as SW
        self._need_free()
        if backend not in SW.BACKENDS:
            raise Refused("Choose where the tables are kept: on this computer, or BigQuery.")
        now = SW.config(self.ws)
        if has_pipelines(self.ws) and backend != now["backend"]:
            raise Refused("This workspace already keeps tables. Moving them to another storage is done with the "
                          "storage commands while the system is stopped, not from here.")
        try:
            self.ws, lines, project, where = CN.settle(self.ws, backend, project, location, key_file)
        except ValueError as ex:
            raise Refused(str(ex)) from None
        self.note("Connect", "Where the tables are kept", where)
        test = CN.check(self.ws, backend)
        from ..dashboard.ui import words as UW
        said = [UW.scrub(ln["text"]) for ln in test["lines"] if not ln["ok"]][:4]
        if not test["ok"]:
            with self.session.change() as doc:
                doc["storage"] = {"backend": now["backend"], "tested": False, "wanted": backend,
                                  "problems": said, "tested_at": S.now()}
            raise Refused("The storage test did not pass, so nothing was switched. " + " ".join(said))
        changed = backend != now["backend"]
        if changed:
            self.ws = SW.save(self.ws, backend=backend)
        self.ws = W.load(self.ws.root)
        self.agent.ws = self.ws
        with self.session.change() as doc:
            doc["storage"] = {"backend": backend, "tested": True, "tested_at": S.now(), "chosen": True,
                              "project": project,
                              "lines": [UW.scrub(ln["text"]) for ln in test["lines"]][:12]}
        said = ("The storage test passed: I can create, load, read and remove a table "
                + (f"in project {project}." if project else "on this computer.") + " " + " ".join(lines)).strip()
        self.session.say("system", said)
        if changed and self.restart:
            self.restart()
        return said

    def to_explain(self, quiet: bool = False) -> None:
        doc = self.doc()
        if not doc.get("sources"):
            raise Refused("Connect a folder with data I can read first.")
        if not (doc.get("storage") or {}).get("chosen"):
            raise Refused("Choose where the tables are kept first.")
        self.note("Connect", "Confirmed: this data, kept in this storage",
                  {"sources": len(doc["sources"]), "storage": doc["storage"]["backend"]}, "confirmation")
        with self.session.change() as d:
            d["step"], d["reached"] = S.EXPLAIN, max(reached(d), S.EXPLAIN)
        if not doc.get("description") and not quiet:
            self.session.say("system", "Now tell me about your business and this data, in your own words: what you do, "
                                       "where each of these comes from, and what you call things.")

    # ------------------------------------------------------------------ step 2: explain
    def _work(self, task: str, fn) -> None:
        with self.session.change() as doc:
            doc["work"] = {"task": task, "status": "running", "started_at": S.now()}

        def run():
            error = ""
            try:
                error = fn() or ""
            except Exception as ex:                       # noqa: BLE001  (never leave the page waiting)
                error = f"{type(ex).__name__}: {ex}"
                self.session.say("system", "Something went wrong on my side while I was working on that. Nothing was "
                                           "changed. Please try once more.")
            with self.session.change() as doc:
                doc["work"] = {**doc.get("work", {}), "status": "failed" if error else "done", "error": error,
                               "finished_at": S.now()}
        if not self.background:
            return run()
        t = threading.Thread(target=run, name=f"setup-{task}", daemon=True)
        self.threads.append(t)
        t.start()

    def _facts(self) -> tuple[str, dict]:
        """Profile the surveyed sources (once per survey) and keep each source's facts."""
        from ..profiling.profile import render_markdown
        doc = self.doc()
        srcs = list(doc["sources"].values())
        prof, facts = SV.profile(self.ws.data_root, self.ws.contracts, self.ws.restricted_files, srcs)
        text = render_markdown(prof)
        with self.session.change() as d:
            for k, f in facts.items():
                f = SV.as_told(f, (u := d["sources"][k].get("understanding") or {}).get("arrives"), bool(u.get("rhythm_open")))
                d["sources"][k]["facts"] = f
                d["sources"][k]["sample"] = SV.sample(self.ws.data_root, {**d["sources"][k], "facts": f},
                                                      self.ws.restricted_files)
            d["profiled_at"] = S.now()
            d["profiled_sig"] = SV.signature(self.ws.data_root, self.ws.restricted_files)
        (S.folder(self.ws) / "profile.md").write_text(text)
        return text, facts

    def _context(self, text: str, doc: dict) -> dict:
        facts = {k: {"id": s["id"], "format": s["format_words"], "arrives": s["facts"]["arrives"],
                     "files": s["files"], "rows_per_file": s["facts"]["rows_per_file"],
                     "columns": [{k2: c[k2] for k2 in ("name", "type", "examples")} for c in s["facts"]["columns"]],
                     **({"says_no_zone": z} if (z := [c["name"] for c in s["facts"]["columns"] if c.get("says_no_zone")]) else {}),
                     **({"one_folder_for_each": s["facts"]["parts"]} if s["facts"].get("parts") else {}),
                     "keys": s["facts"]["keys"], "links": [{k2: ln[k2] for k2 in ("column", "to", "to_column")}
                                                           for ln in s["facts"]["links"]]}
                 for k, s in doc["sources"].items() if s.get("facts")}
        current = {k: s["understanding"] for k, s in doc["sources"].items() if s.get("understanding")}
        return {"profile.md": text, "facts.json": facts, "said.txt": doc.get("description") or "(nothing yet)",
                "current.json": current}

    def _understand(self, correction: dict | None = None) -> str:
        same = self.doc().get("profiled_sig") == SV.signature(self.ws.data_root, self.ws.restricted_files)
        text = (S.folder(self.ws) / "profile.md").read_text() if self.doc().get("profiled_at") and correction and same \
            else self._facts()[0]                         # the files changed since they were read: read again
        doc = self.doc()
        ctx = self._context(text, doc)
        if correction:
            ctx["task.json"] = {"correction": correction}
        with self.session.change() as d:
            d["agent_sessions"] = int(d.get("agent_sessions") or 0) + 1
        res = A.run(self.agent, "understand", ctx)
        previous = {k: s["understanding"] for k, s in doc["sources"].items() if s.get("understanding")}
        srcs = {k: s for k, s in self.doc()["sources"].items()}
        about = (correction or {}).get("source")
        checked, dropped = A.check_understanding(res["answer"] or {}, srcs, previous, correction, doc.get("description") or "")
        for u in checked.values() if res["ok"] and not correction else ():
            u.pop("new", None)
        measured = []
        if correction and res["ok"]:
            measured = self._identifiers(correction, res["answer"] or {}, srcs, previous, checked)
        elif res["ok"]:
            measured = self._found(srcs, checked, dropped)
        for u in checked.values():
            u.pop("counted_now", None)
            u.pop("identified_said", None)
        reply, left = "", []
        if res["ok"]:
            known = FG.Counts({k: {**s, "understanding": checked.get(k) or {}} for k, s in srcs.items()}, about=about,
                              measured=measured, said=(doc.get("description") or "") + " " + (correction or {}).get("text", ""),
                              corpus=text)
            reply, left = FG.checked(A._one_line((res["answer"] or {}).get("reply"), REPLY_MAX), known)
            dropped += [f"left out of the reply, a figure in it is not what was counted: {x}" for x in left]
        names = {k: u["name"] for k, u in checked.items()}
        changed = {k: CH.between(previous[k], u, names) for k, u in checked.items() if k in previous}
        changed = {k: v for k, v in changed.items() if v}
        with self.session.change() as d:
            for k, u in checked.items():
                d["sources"][k]["understanding"] = u
                d["sources"][k]["facts"] = SV.as_told(d["sources"][k].get("facts") or {}, u.get("arrives"), bool(u.get("rhythm_open")))
                if changed.get(k):
                    self._mark(d, k, previous[k], changed[k])
            d["understood_at"] = S.now()
            if not correction or changed:
                d["confirmed"].pop("explain", None)
                self._replan(d)
            d.setdefault("dropped", {})["understand"] = dropped
            d["last_agent"] = {"task": "understand", "dir": res["dir"], "ok": res["ok"], "error": res["error"],
                               "seconds": round(res["seconds"], 1)}
        if not res["ok"]:
            why = (res["error"] if "too long" in res["error"] or "stopped" in res["error"]
                   else "the part that writes the words did not finish")
            self.session.say("system", (f"Nothing was changed: I could not work through your correction this time ({why}). "
                                        "Please send it again.") if correction else
                             f"I could not put what I read into words this time ({why}). On the right is what the files "
                             "themselves show. You can correct each line, or send your description again.")
            return ""
        n = len(checked)
        if correction:
            self.session.say("system", self._outcome(about, changed, checked, measured, reply, left))
        else:
            self.session.say("system", reply or (f"Thank you. I read {'the source' if n == 1 else f'all {n} sources'}. On the "
                                                 "right is what I understood. Correct anything that is wrong."))
        return ""

    @staticmethod
    def _mark(doc: dict, key: str, before: dict, changes: list) -> None:
        """Keep what a source's line said before its last change, for "Changed: … (was …)" and Undo."""
        doc["sources"][key]["changed"] = {"was": before, "lines": changes, "at": S.now()}

    def _found(self, srcs: dict, checked: dict, dropped: list) -> list:
        """Identifiers of three columns and more in the first reading, which the profile does not look for: every row is counted
        for them (brief AC2, stage 5). One the person's own words name and the data contradicts is asked about, with the rows;
        one that is only a guess is not kept."""
        measured = []
        for k, u in checked.items():
            columns, said = u.pop("wanted", None), u.pop("identified_said", "")
            if not columns:
                if said and u.get("key") and not u.get("asked"):
                    u["key_confirmed"] = True            # the profile found it, and the person's own words name it
                continue
            m = ID.measure(self.ws.data_root, srcs[k], columns, self.ws.restricted_files)
            measured.append(m)
            for f in ("asked", "key_confirmed", "repeats"):
                u.pop(f, None)
            if not m["error"] and not m["shared"]:
                u["key"] = columns
                if said:
                    u["key_confirmed"] = True
                continue
            u["key"] = []
            if said and not m["error"]:
                u["asked"] = m
            dropped.append(f"{k}: {columns!r} does not identify a row: {m['error'] or ID.finding(m)}")
        return measured

    def _identifiers(self, correction: dict, answer: dict, srcs: dict, previous: dict, checked: dict) -> list:
        """What the person says identifies a row, measured on every row of the source. Changes
        ``checked`` and returns the measurements. An identifier they rejected is never kept; one the
        data contradicts is asked about, with the rows."""
        said = str(answer.get("identifier") or "").strip().lower()
        measured = []
        for k, u in checked.items():
            if k not in previous or correction.get("source") not in (None, k) or u.get("counted_now"):
                continue                                 # (counted_now: they said that every row of it counts)
            before, wanted = previous[k], u.pop("wanted", None)
            columns = wanted or list(u.get("key") or [])
            unchanged = columns == list(before.get("key") or []) and not wanted
            told = said
            if told not in ("named", "rejected", "not mentioned") and unchanged and correction.get("source") \
                    and re.search(r"\b(not|never|wrong|isn't|doesn't|don't)\b.{0,60}\b(identif|unique)", correction.get("text") or "", re.I | re.S):
                told = "rejected"
            if told == "named" and correction.get("source"):
                raw = ((answer.get("sources") or {}).get(k) or {}).get("key")
                if raw != columns or (unchanged and not all(ID.mentioned(c, CH.col(before, c), correction["text"]) for c in columns)):
                    told = "rejected"                    # what they named is not what came back: ask, never keep the old one
            if told == "not mentioned" or (unchanged and told != "rejected" and not (told == "named" and correction.get("source"))):
                for f in ("key", "asked", "key_confirmed", "repeats"):       # nothing was said about it: as it was
                    u.pop(f, None)
                    if f in before:
                        u[f] = before[f]
                if said == "named" and unchanged and columns and u.get("identified_said") and not u.get("asked"):
                    u["key_confirmed"] = True            # their sentence says that it is right as it stands
                continue
            for f in ("asked", "key_confirmed", "repeats"):
                u.pop(f, None)
            if told == "rejected" and not correction.get("source") and before.get("key") and not ID.speaks_of(before, correction.get("text")):
                for f in ("key", "asked", "key_confirmed", "repeats"):       # a sentence about other sources: this one keeps its own
                    u.pop(f, None)
                    if f in before:
                        u[f] = before[f]
                continue
            if told == "rejected":
                if correction.get("source") or not unchanged:
                    u["key"], u["asked"] = [], {"columns": []}
                continue
            if not columns:
                u["key"] = []
                continue
            m = ID.measure(self.ws.data_root, srcs[k], columns, self.ws.restricted_files)
            measured.append(m)
            if m["error"]:                               # not measured: nothing is claimed, and nothing kept that was rejected
                u["key"], u["asked"] = [], {"columns": []}
            elif m["shared"]:
                u["key"], u["asked"] = [], m
            else:
                u["key"], u["key_confirmed"] = columns, True      # the person's own words, and the data agrees
        return measured

    def _outcome(self, about, changed: dict, now: dict, measured: list, reply: str, left: list) -> str:
        """What a correction did, from what is really different now; then what is still asked."""
        parts = [f"Changed {now[k]['name']}: {CH.short(v)}." for k, v in changed.items()]      # what it was: its panel (X7)
        asked = [k for k, u in now.items() if (u.get("asked") or {}) and not u["asked"].get("answer")
                 and (k in changed or k == about)]
        if not changed:
            parts.append(f"Nothing was changed for {now[about]['name']}." if about in now else
                         "Nothing was changed on the right.")
            why = reply or (f"The reason I was given, whose figures I could not confirm: “{' '.join(left)}”" if left else "")
            if not asked:
                parts.append(why or "I found nothing in your words that the lines on the right do not say already. Say it in "
                                    "other words if something is still wrong.")
        for k in asked:
            u = now[k]
            a = u["asked"]
            if a.get("columns"):
                parts.append(f"You said {ID.in_words(a['columns'], lambda c: CH.col(u, c))} identifies a row of {u['name']}. "
                             + ID.finding(a, lambda c: CH.col(u, c))
                             + " Those rows are shown beside it: tell me what they are. Until then I build on no identifier "
                               "there, and every row is kept.")
            else:
                parts.append(f"Which columns identify a row of {u['name']}? Until you say so I build on no identifier there, and "
                             "every row is kept.")
        return " ".join(parts)

    def _settle(self, key: str, what: str, fn) -> None:
        """One answer about a source's identifier, given with a button: said, recorded, shown."""
        self._need_free()
        doc = self.doc()
        s = doc.get("sources", {}).get(key) or {}
        if not s.get("understanding"):
            raise Refused("There is no such source.")
        import copy
        before, u = s["understanding"], copy.deepcopy(s["understanding"])
        fn(u)
        names = {k: (x.get("understanding") or {}).get("name") for k, x in doc["sources"].items()}
        lines = CH.between(before, u, names)
        self.note("Explain", f"{what} ({before['name']})", CH.told(lines))
        with self.session.change() as d:
            d["sources"][key]["understanding"] = u
            d["sources"][key]["facts"] = SV.as_told(d["sources"][key].get("facts") or {}, u.get("arrives"), bool(u.get("rhythm_open")))
            if lines:
                self._mark(d, key, before, lines)
            d["confirmed"].pop("explain", None)
            self._replan(d)
        self.session.say("system", f"{what} for {u['name']}.")

    def answer_repeats(self, key: str, answer: str) -> None:
        """What the rows are that share the identifier the person named: "keep" (separate records)
        or "report" (mistakes)."""
        if answer not in ("keep", "report"):
            raise Refused("Say what these rows are: separate records, or mistakes.")

        def fn(u):
            if not (u.get("asked") or {}).get("columns"):
                raise Refused("There is nothing to answer there any more.")
            u["asked"] = {**u["asked"], "answer": answer}
        self._settle(key, "You said these rows are " + ("separate records" if answer == "keep" else "mistakes"), fn)

    def _others(self, key: str, kind: str) -> list:
        """The other sources that wait for the answer to the same question."""
        return [k for k, s in self.doc()["sources"].items() if k != key and s.get("understanding") and any(d["kind"] == kind for d in ID.doubts(s))]

    def set_rhythm(self, key: str, cadence: str, everywhere: bool = False) -> None:
        """How often a source comes of which there is one file, said by the person with the form beside the question."""
        from .. import rhythm as R
        doc = self.doc()
        asked = [key] + (self._others(key, "alone") if everywhere else [])
        why = {k: "choose one from the list" if cadence not in R.STATED or cadence == "weekly" and not self._weekday(doc, k) else
               R.fits({"cadence": cadence, "weekday": self._weekday(doc, k)}, ((doc["sources"].get(k) or {}).get("facts") or {}).get("days") or {}) for k in asked}
        if why[key]:
            raise Refused(f"That cannot be: {why[key]}.")

        def fn(u):
            u["arrives"] = told
            u.pop("rhythm_open", None)
            u.pop("rhythm_not", None)
        for k in asked:
            if not why[k]:
                told = {"cadence": cadence, "weekday": self._weekday(doc, k) if cadence == "weekly" else None}
                self._settle(k, f"You said it comes {R.arrives(cadence, told['weekday'])}", fn)
        if left := [doc["sources"][k]["understanding"]["name"] for k in asked if why[k]]:
            self.session.say("system", f"That cannot be so for {', '.join(left)}: the names of their files do not fit it. I still ask about them.")

    @staticmethod
    def _weekday(doc: dict, key: str) -> str | None:
        """The one weekday the dates in a source's names fall on."""
        days = (((doc["sources"].get(key) or {}).get("facts") or {}).get("days") or {}).get("weekdays") or []
        return days[0] if len(days) == 1 else None

    def keep_identifier(self, key: str, everywhere: bool = False) -> None:
        """The person says an identifier that holds a quantity does identify a row, or, where none was
        found, that nothing does (``everywhere``: for every other source that is asked the same)."""
        if everywhere:
            for k in self._others(key, "none"):
                self.keep_identifier(k)
        u = ((self.doc().get("sources") or {}).get(key) or {}).get("understanding") or {}

        def fn(u):
            if not u.get("key") and u.get("asked"):
                raise Refused("There is no identifier to confirm there.")
            u["key_confirmed"] = True
        self._settle(key, "You confirmed what identifies a row" if u.get("key") else "You said nothing identifies a row", fn)

    def undo(self, key: str) -> None:
        """Take the last change of a source's line back."""
        self._need_free()
        s = self.doc().get("sources", {}).get(key) or {}
        if not s.get("changed"):
            raise Refused("There is no change to undo there.")
        before = s["changed"]["was"]
        self.note("Explain", f"Undid the last change of {s['understanding']['name']}", CH.told(s["changed"]["lines"]))
        with self.session.change() as d:
            d["sources"][key]["understanding"] = before
            d["sources"][key]["facts"] = SV.as_told(d["sources"][key].get("facts") or {}, before.get("arrives"), bool(before.get("rhythm_open")))
            d["sources"][key].pop("changed", None)
            d["confirmed"].pop("explain", None)
            self._replan(d)
        self.session.say("system", f"Undone. {before['name']} reads as it did before that change.")

    def describe(self, text: str) -> None:
        """The person's own words about the business (the first time: the data is profiled and read
        back; later messages are added to what they said and read again)."""
        self._need_free()
        text = str(text or "").strip()
        if not text:
            raise Refused("Type a few words about your business and this data first.")
        if len(text) > SAID_MAX:
            raise Refused(f"That is long ({len(text):,} characters). Keep it under {SAID_MAX:,}.")
        doc = self.doc()
        if not doc.get("sources"):
            raise Refused("Connect a folder with data I can read first.")
        if doc["step"] == S.CONNECT:
            self.to_explain(quiet=True)
        self.session.say("me", text)
        self.note("Explain", "Described the business", text)
        first = not doc.get("understood_at")
        with self.session.change() as d:
            d["description"] = (d.get("description") or "") + ("\n" if d.get("description") else "") + text
            d["step"] = S.EXPLAIN
            (d.get("draft") or {}).pop("say", None)
        self._work("understand", lambda: self._understand(None if first else {"source": None, "text": text}))

    def correct(self, key: str, text: str) -> None:
        """A correction of one source's line, typed by the person."""
        self._need_free()
        doc = self.doc()
        text = str(text or "").strip()
        if key not in doc.get("sources", {}) or not doc["sources"][key].get("understanding"):
            raise Refused("There is no such source to correct.")
        if not text:
            raise Refused("Type what is wrong, in your own words.")
        if len(text) > 1000:
            raise Refused("Keep a correction under 1,000 characters.")
        name = doc["sources"][key]["understanding"]["name"]
        self.session.say("me", f"About {name}: {text}")
        self.sent(f"fix:{key}")
        self.note("Explain", f"Corrected what was understood about {name}", text)
        self._work("understand", lambda: self._understand({"source": key, "text": text}))

    def confirm_explain(self) -> None:
        """The person says what was understood is right. The plan (what to build, what to be told
        about) is then worked out."""
        self._need_free()
        doc = self.doc()
        if not doc.get("understood_at"):
            raise Refused("Describe your business first, so that I can read the data back to you.")
        if self.look_again():
            raise Refused("The folder has changed since I looked. I am looking again; please check what I found, and then continue.")
        doc = self.doc()
        self._take_clocks(doc)
        self._leave_open(doc)
        doc = self.doc()
        self.note("Explain", "Confirmed what was understood",
                  {k: {x: s["understanding"].get(x) for x in ("name", "row", "key", "time_zone") if x != "time_zone" or s["understanding"].get(x)} for k, s in doc["sources"].items()},
                  "confirmation")
        with self.session.change() as d:
            d["confirmed"]["explain"] = S.now()
            d["step"] = S.DECIDE
            d["reached"] = reached(d)
            if not d.get("decisions"):
                d["decisions"] = D.defaults()
        if not (doc.get("plan") or {}).get("tables"):
            self._work("plan", self._plan)

    def _take_clocks(self, doc: dict) -> None:
        """"Continue" confirms what is shown: a proposed zone is taken; where none is known, that is what is kept, and said."""
        from .. import moments as MO
        taken, open_ = [], []
        with self.session.change() as d:
            for s in d["sources"].values():
                u = s.get("understanding") or {}
                if not ID.clock_columns(s) or u.get("zone_confirmed"):
                    continue
                (taken if u.get("time_zone") not in (None, MO.UNKNOWN) else open_).append(f"{u['name']}" + (f" ({u['time_zone']})" if u.get("time_zone") else ""))
                u.update(time_zone=u.get("time_zone") or MO.UNKNOWN, zone_confirmed=True)
        if taken:
            self.note("Explain", "Whose clock the times are, as shown", "; ".join(taken), "confirmation")
        if open_:
            self.note("Explain", "Whose clock the times are: not known", "; ".join(open_), "confirmation")
            self.session.say("system", f"Nobody has said whose clock the times of {', '.join(open_)} are. They are kept as they are written. You "
                                       "can say it later on the source's page.")

    def _leave_open(self, doc: dict) -> None:
        """"Continue" with a source of one file, and nobody said whether another one comes: that is kept and said, never guessed."""
        open_ = []
        with self.session.change() as d:
            for s in d["sources"].values():
                u = s.get("understanding") or {}
                if any(x["kind"] == "alone" for x in ID.doubts(s)):
                    u["rhythm_open"] = True
                    s["facts"] = SV.as_told(s.get("facts") or {}, None, True)
                    open_.append((u["name"], (s["facts"] or {}).get("cadence")))
        if open_:
            dated = [n for n, c in open_ if c != "static"]
            self.note("Explain", "Whether another file comes: not known", "; ".join(n for n, _ in open_), "confirmation")
            self.session.say("system", f"There is one file each of {', '.join(n for n, _ in open_)}, and nobody has said whether another one comes. "
                             + (f"For {', '.join(dated)} I expect the next one by the date in its name. " if dated else "")
                             + "You can say it later on the source's page.")

    def _plan(self, request: dict | None = None) -> str:
        """The proposal. ``request`` ({"text", "source"}): what the person asked of this one."""
        from ..dashboard.jobs import GenConfig, existing_pipeline_ids, source_ids
        doc = self.doc()
        before = doc["plan"] if (doc.get("plan") or {}).get("tables") else doc.get("previous") or {}
        text = (S.folder(self.ws) / "profile.md").read_text()
        with self.session.change() as d:
            d["agent_sessions"] = int(d.get("agent_sessions") or 0) + 1
        ctx = self._context(text, doc)
        for k, u in ctx["current.json"].items():          # only an identifier that is settled is built on
            ctx["current.json"][k] = {**{x: v for x, v in u.items() if x not in ("asked", "key_confirmed", "repeats")},
                                      "key": ID.settled(doc["sources"][k])["key"]}
        if before.get("tables"):
            ctx["previous.json"] = {k: before.get(k) or [] for k in ("tables", "alerts", "questions")}
            ctx["task.json"] = {"request": request or {"text": "What was understood of the sources changed; see context/current.json."}}
        elif request:
            ctx["task.json"] = {"request": request}
        res = A.run(self.agent, "plan", ctx)
        taken = existing_pipeline_ids(GenConfig.from_workspace(self.ws))
        from ..runtime.storage import open_storage
        try:
            st = open_storage(self.ws.warehouse)
            taken |= set(st.tables()) if st.exists() else set()
        except Exception:                                 # noqa: BLE001
            pass
        plan, dropped = A.check_plan(res["answer"] or {}, doc["sources"], taken, source_ids(GenConfig.from_workspace(self.ws)))
        if not plan["tables"] and before.get("tables"):    # nothing usable came back: the last proposal stands
            with self.session.change() as d:
                d["plan"] = {**(doc.get("plan") or {}), **before, "samples": self._samples(doc), "planned_at": S.now(),
                             "ok": True, "error": res["error"]}
                d.setdefault("dropped", {})["plan"] = dropped
            self.session.say("system", "I could not work out a new proposal this time, so the one before it stands, "
                                       "unchanged. Please ask again.")
            return ""
        plan = A.as_left(before, plan, request)
        from . import howmany as HM
        HM.add(plan, doc["sources"], self.ws.data_root, self.ws.restricted_files)
        changed = A.plan_changes(before, plan)
        samples = self._samples(doc)
        reply = A._one_line((res["answer"] or {}).get("reply"), REPLY_MAX) if res["ok"] else ""
        reply, left = FG.checked(reply, FG.Counts(doc["sources"], tables=len(plan["tables"]), said=doc.get("description") or "",
                                                  corpus=text))
        dropped += [f"left out of the reply, a figure in it is not what was counted: {x}" for x in left]
        with self.session.change() as d:
            d["plan"] = {**plan, "samples": samples, "planned_at": S.now(), "ok": bool(res["ok"] and plan["tables"]),
                         "error": res["error"], "changed": changed}
            d.pop("previous", None)
            d.setdefault("dropped", {})["plan"] = dropped
            on = (d.get("decisions") or {}).get("alerts") or {}      # what they switched off stays off
            d.setdefault("decisions", D.defaults())["alerts"] = {a["rule"]["id"]: on.get(a["rule"]["id"], True) for a in plan["alerts"]}
            d["last_agent"] = {"task": "plan", "dir": res["dir"], "ok": res["ok"], "error": res["error"],
                               "seconds": round(res["seconds"], 1)}
        if not plan["tables"]:
            self.session.say("system", "I could not work out which tables to build this time. Use “Try again” on the "
                                       "right; nothing was changed.")
            return ""
        n = len(plan["tables"])
        self.session.say("system", " ".join(x for x in (
            changed, reply or f"I propose {n} ready-to-use table{'s' if n != 1 else ''}.") if x))
        return ""

    def _samples(self, doc: dict) -> dict:
        return {k: s.get("sample") or SV.sample(self.ws.data_root, s, self.ws.restricted_files)
                for k, s in doc["sources"].items()}

    def plan_again(self, text: str = "", source: str = "") -> None:
        """A new proposal from the previous one and the person's words (or "a table from this source")."""
        self._need_free()
        doc = self.doc()
        if not doc.get("confirmed", {}).get("explain"):
            raise Refused("Confirm what I understood first.")
        text = str(text or "").strip()
        if len(text) > 1000:
            raise Refused("Keep what is missing under 1,000 characters.")
        if source:
            s = (doc.get("sources") or {}).get(source)
            if s is None:
                raise Refused("There is no such source.")
            text = f"Add a table from {(s.get('understanding') or {}).get('name') or s['id']}. {text}".strip()
        self.note("Preview", "Asked for the proposed tables to be worked out again", text)
        if text:
            self.session.say("me", text)
        self._work("plan", lambda: self._plan({"text": text, "source": source or None} if text else None))

    # ------------------------------------------------------------------ step 3: decide
    def decide(self, given: dict) -> None:
        self._need_free()
        doc = self.doc()
        if not doc.get("confirmed", {}).get("explain"):
            raise Refused("Confirm what I understood first.")
        names = {k: {"name": s["understanding"]["name"]} for k, s in doc["sources"].items() if s.get("understanding")}
        d, bad = D.clean(given, names, (doc.get("plan") or {}).get("alerts") or [])
        if bad:
            raise Refused(" ".join(bad))
        self.note("Decide", "Decided", D.in_words(d, names, (doc.get("plan") or {}).get("alerts") or []), "confirmation")
        self.note("Decide", "What you want to see from this data", d["see"]["request"] or "Skipped for now")
        self.note("Decide", "What the form sent for what you want to see", D.see_in_words(D.see_sent(given), d["see"]))
        with self.session.change() as x:
            x["decisions"] = d
            x["confirmed"]["decide"] = S.now()
            x["step"] = S.PREVIEW
            x["reached"] = reached(x)
            (x.get("draft") or {}).pop("dec", None)

    def keep_draft(self, given: dict) -> None:
        """What the person has ticked so far, kept (not confirmed, not recorded) while they change
        something else on the same screen. What is not a valid answer is left as it was."""
        doc = self.doc()
        names = {k: {"name": (s.get("understanding") or {}).get("name")} for k, s in doc["sources"].items()}
        d, bad = D.clean(given, names, (doc.get("plan") or {}).get("alerts") or [])
        if not bad:
            with self.session.change() as x:
                x["decisions"] = d

    # ------------------------------------------------------------------ step 4: preview
    def edit_table(self, table_id: str, keep: bool | None = None, name: str | None = None) -> None:
        """Drop (or take back) a proposed table, or rename it."""
        self._need_free()
        with self.session.change() as doc:
            t = next((x for x in (doc.get("plan") or {}).get("tables") or [] if x["id"] == table_id), None)
            if t is None:
                raise Refused("There is no such proposed table.")
            if name is not None:
                new = A._one_line(name, 60)
                if not new:
                    raise Refused("Type the name the table should have.")
                if any(x["name"].lower() == new.lower() for x in doc["plan"]["tables"] if x is not t):
                    raise Refused("Another proposed table has that name already.")
                old, t["name"] = t["name"], new
                t["renamed"] = True
                what, value = f"Renamed the proposed table {old}", new
            else:
                t["kept"] = bool(keep)
                what, value = (f"{'Kept' if keep else 'Dropped'} the proposed table {t['name']}"), ""
        self.note("Preview", what, value)

    def choose_alerts(self, on: dict) -> None:
        """Which of the proposed alerts are switched on with the tables."""
        with self.session.change() as doc:
            ids = {a["rule"]["id"]: a["rule"]["name"] for a in (doc.get("plan") or {}).get("alerts") or []}
            d = doc.setdefault("decisions", D.defaults())
            was = dict(d.get("alerts") or {})
            d["alerts"] = {**was, **{k: bool(v) for k, v in on.items() if k in ids}}
            changed = {k: d["alerts"][k] for k in ids if d["alerts"].get(k, True) != was.get(k, True)}
        for k, v in changed.items():
            self.note("Preview", f"{'Switched on' if v else 'Left out'} the alert {ids[k]}", "")

    def confirm_build(self) -> None:
        """The one confirmation after which things are built and settings are set."""
        from . import build as B
        self._need_free()
        doc = self.doc()
        kept = [t for t in (doc.get("plan") or {}).get("tables") or [] if t.get("kept")]
        if not doc.get("confirmed", {}).get("decide"):
            raise Refused("Make your decisions first.")
        if not kept:
            raise Refused("Keep at least one table to build.")
        if self.jobs is None:
            raise Refused("Building needs the running system (`pa up`).")
        self.note("Build", "Confirmed: build these tables with these decisions",
                  {"tables": [t["name"] for t in kept]}, "confirmation")
        from .. import ledger
        for t in kept:
            ledger.table_says(self.ws.root, ledger.CONFIRMED, t["id"], name=t["name"], how="setup", by=self.decided().get("decided_by"))
        self._leave_out(doc)
        SV.keep_said(self.ws, doc)
        with self.session.change() as d:
            d["confirmed"]["build"] = S.now()
            d["step"] = S.BUILD
            d["build"] = B.fresh(kept)
            (d.get("draft") or {}).pop("pre", None)
        self.session.say("system", f"Building {len(kept)} table{'s' if len(kept) != 1 else ''} now. Each is built and "
                                   "checked in the test area first. You can leave this page; I carry on.")
        self._build()

    def _leave_out(self, doc: dict) -> None:
        """The files this conversation said it cannot read, or has no room for, were seen by the person who now
        confirms: they are in the books as set aside, each with that reason (and can be taken back on the pages).
        Exactly these files: another one of the kind that arrives later is told again."""
        from .. import ledger
        for u in doc.get("unreadable") or []:
            files = sorted({str(p).split("#", 1)[0] for p in u.get("paths") or []})
            if files:
                ledger.set_aside(self.ws.root, files, "you, at setup", f"Not connected at setup. {u['why']}")

    def _build(self) -> None:
        from . import build as B
        if not self.background:
            return B.run(self)
        t = threading.Thread(target=B.run, args=(self,), name="setup-build", daemon=True)
        self.threads.append(t)
        t.start()

    def retry(self, table_id: str = "") -> None:
        """Try a table that failed once more, or every one that failed (""). While others are being built it takes its
        turn after them."""
        if self.busy():
            raise Refused("I am still reading. This takes a minute or two; the page shows when I am done.")
        with self.session.change() as doc:
            b = doc.get("build") or {}
            again = [k for k, t in (b.get("tables") or {}).items() if t["status"] == "failed" and table_id in ("", k)]
            if not again:
                raise Refused("That table is not waiting to be tried again." if table_id else "No table waits to be tried again.")
            for k in again:
                t = b["tables"][k]
                t.update(status="waiting", before=t.get("error") or t.get("before") or "", error="", said="Waiting to be tried again.", can=[])
            going = b.get("status") == "running"            # the build that runs takes them up when it comes to them
            b.update(status="running", finished_at=None)
        self.note("Build", f"Asked to try {'the table ' + table_id if table_id else 'every table that failed'} again", "" if table_id else again)
        if not going:
            self._build()

    def leave_table(self, table_id: str) -> None:
        """A table that could not be built and is no longer wanted: said by a person, and then nothing waits for it."""
        with self.session.change() as doc:
            t = ((doc.get("build") or {}).get("tables") or {}).get(table_id)
            if t is None or t["status"] != "failed":
                raise Refused("Only a table that could not be built can be left out here.")
            left = doc["build"]["tables"].pop(table_id)
            rest = doc["build"]["tables"].values()
            if doc["build"].get("status") == "partial" and all(x["status"] == "done" for x in rest):
                doc["build"]["status"] = "done"
            for p in (doc.get("plan") or {}).get("tables") or []:
                if p["id"] == table_id:
                    p["kept"] = False
        from .. import ledger
        ledger.table_says(self.ws.root, ledger.LEFT_OUT, table_id, by=self.decided().get("decided_by"))
        self.note("Build", f"Left out the table {left.get('name') or table_id}, which could not be built", "")

    def resume(self) -> bool:
        """After a restart of the service: a build that was running goes on with the tables that
        are not built yet. Returns whether one was resumed."""
        doc = self.doc()
        b = doc.get("build") or {}
        if b.get("status") != "running" or self.jobs is None:
            if (doc.get("work") or {}).get("status") == "running":      # an agent session died with the service
                with self.session.change() as d:
                    d["work"] = {**d["work"], "status": "failed", "error": "the system was restarted while I was reading"}
            return False
        with self.session.change() as d:
            for t in d["build"]["tables"].values():
                if t["status"] == "running":
                    t.update(status="waiting", said="Waiting: the system was restarted.")
        self._build()
        return True

    def wait(self, timeout: float = 600) -> None:
        for t in list(self.threads):
            t.join(timeout)
