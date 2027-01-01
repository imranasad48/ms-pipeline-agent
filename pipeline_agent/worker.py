"""The worker inside the service: leases jobs from the durable queue (pipeline_agent/state.py) and
runs them.

    generate, replace, heal          agent jobs: one at a time by default (limits.agent_jobs)
    remove, orchestrate, verify, learn   no agent: one at a time, in their own lane

    heal     the healing flow for one incident group and pipeline, as a subprocess in its own process
             group (so a timeout or a service stop can end it): case -> baseline -> agent ->
             validation -> proposal. The incidents follow (pipeline_agent/lifecycle.py).
    verify   after a human approved: run the pipeline through Airflow, re-evaluate the affected
             source periods, resolve the incidents only if both are clean.
    learn    re-learn the values detection needs for a pipeline's sources (after generate/replace).
    generate / replace / remove / orchestrate   the pipeline jobs (dashboard/jobs.py).

Restart: a job found `running` whose owner process is gone was interrupted. A heal or verify is
queued again (the interrupted attempt is not counted, its half-made proposal folder is removed); a
pipeline job is marked interrupted and undone (dashboard/jobs.py: recover). Nothing runs twice at
once: a job is leased inside one transaction, and one heal job exists per group, occurrence and
pipeline (its dedupe key), so an occurrence never gets a second proposal or alert.
"""
from __future__ import annotations

from .dashboard.ui.words import count as _count

import contextlib
import datetime as dt
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from . import state as S

PKG = Path(__file__).resolve().parent
AGENT_LANE = ("generate", "replace", "heal")
SYSTEM_LANE = ("remove", "orchestrate", "verify", "learn")
PIPELINE_KINDS = ("generate", "replace", "remove", "orchestrate")


class Interrupted(Exception):
    """The service is stopping: the job stays `running` and is recovered at the next start."""


class HealCrashed(Exception):
    pass


class HealTimedOut(HealCrashed):
    """The repair hung, or took longer than a repair may take in all. It is not tried again by itself."""


def _written(paths) -> list:
    """How far each of ``paths`` is written: a repair writes each step it finishes into its timeline and its log, so
    a file that changed since the last look is a repair that works."""
    out = []
    for p in paths:
        with contextlib.suppress(OSError):
            st = p.stat()
            out.append((str(p), st.st_size, st.st_mtime_ns))
    return out


def _alive(pid) -> bool:
    try:
        os.kill(int(pid), 0)
        return True
    except (OSError, TypeError, ValueError):
        return False


def still_repeated(validation: dict) -> dict:
    """{(source, check): why} of the repeats an approved wider key leaves, as its proposal said."""
    keys = (validation.get("proofs") or {}).get("declared_key") or {}
    left = ((validation.get("proofs") or {}).get("left_out") or {}).get("stays") or []      # rows a person did not name (E2)
    return {**{(sid, check): p["why"] for sid, p in keys.items() if p.get("ok") and p.get("left")
               for check in (p["old_check"], p["new_check"])}, **{(x["source_id"], x["check_id"]): x["why"] for x in left}}


class Worker:
    def __init__(self, ws, store: S.Store, lifecycle, settings, jobs=None, airflow=None, heal_fn=None,
                 detect_fn=None, log=print, poll_s: float = 1.0, airflow_poll_s: float = 5.0):
        self.ws, self.store, self.life, self.settings = ws, store, lifecycle, settings
        self.jobs, self.airflow = jobs, airflow            # dashboard.jobs.JobManager, AirflowCLI (or fakes)
        self.heal_fn = heal_fn or self._heal_subprocess     # (job, incident_ids) -> (proposal_id, verdict)
        self.detect_fn = detect_fn or self._detect_units    # (units) -> pass result
        self.log, self.poll_s, self.airflow_poll_s = log, poll_s, airflow_poll_s
        self.agent_jobs = max(1, int((ws.limits if ws is not None else {}).get("agent_jobs", 1)))
        self._stop = threading.Event()
        self._threads: list = []
        self._children: dict = {}
        self._lock = threading.Lock()
        self.running: dict = {}                             # job_id -> kind (for `pa status`)

    # ------------------------------------------------------------------ lifecycle of the worker
    def start(self) -> None:
        self.recover()
        lanes = [("agent", AGENT_LANE)] * self.agent_jobs + [("system", SYSTEM_LANE)]
        for n, (name, kinds) in enumerate(lanes):
            t = threading.Thread(target=self._loop, args=(kinds,), name=f"worker-{name}-{n}", daemon=True)
            t.start()
            self._threads.append(t)

    def stop(self, wait_s: float = 20) -> None:
        """Stop leasing; end running children (their jobs stay `running` for the next start)."""
        self._stop.set()
        with self._lock:
            procs = list(self._children.values())
        for proc in procs:
            self._kill(proc)
        if self.jobs is not None:
            for jid, kind in list(self.running.items()):
                if kind in PIPELINE_KINDS:
                    try:
                        self.jobs.cancel(jid, service_stops=True)
                    except KeyError:
                        pass
        end = time.monotonic() + wait_s
        for t in self._threads:
            t.join(max(0.0, end - time.monotonic()))

    def _loop(self, kinds) -> None:
        while not self._stop.is_set():
            try:
                busy = self.run_once(kinds)
            except Exception as ex:                                   # noqa: BLE001  (never end the lane)
                self.log(f"worker: {type(ex).__name__}: {ex}")
                busy = False
            if not busy:
                self._stop.wait(self.poll_s)

    def recover(self) -> None:
        """Jobs left `running` by a process that is gone."""
        for job in self.store.jobs(status=S.RUNNING):
            if job["owner_pid"] == os.getpid() or _alive(job["owner_pid"]):
                continue
            if _alive(job.get("child_pid")):
                try:
                    os.killpg(int(job["child_pid"]), signal.SIGTERM)
                except (OSError, ValueError):
                    pass
            kind = job["kind"]
            self.log(f"worker: job {job['job_id']} ({kind}) was interrupted by a service stop")
            if kind == "heal":
                self._drop_orphan_proposal(job)
                self.life.heal_interrupted(job)
            elif kind in ("verify", "learn"):
                self.store.update_job(job["job_id"], status=S.QUEUED, attempts=max(0, job["attempts"] - 1),
                                      owner_pid=None, child_pid=None, error="interrupted by a service stop")
            else:
                self._sync_pipeline_job(job, default=S.INTERRUPTED)
        for job in self.store.jobs(status=S.QUEUED, kind=PIPELINE_KINDS):
            self._sync_pipeline_job(job, default=None)

    def _sync_pipeline_job(self, job: dict, default) -> None:
        """A pipeline job's own record (jobs/<id>/job.json) decides: the manager marks jobs of a
        dead process interrupted and undoes them when it starts."""
        rec = self.jobs.get(job["job_id"]) if self.jobs is not None else None
        status = (rec or {}).get("status")
        if status in S.JOB_TERMINAL:
            self.store.finish_job(job["job_id"], status, {"pipeline_id": (rec or {}).get("pipeline_id")},
                                  (rec or {}).get("error") or "")
        elif default:
            self.store.finish_job(job["job_id"], default, error="interrupted by a service stop")

    # ------------------------------------------------------------------ one job
    def run_once(self, kinds=AGENT_LANE + SYSTEM_LANE) -> bool:
        """Lease and run one job of `kinds`. False when none is queued."""
        job = self.store.lease(kinds)
        if job is None:
            return False
        self.running[job["job_id"]] = job["kind"]
        self.log(f"worker: {job['kind']} {job['job_id']} started (attempt {job['attempts']} of {job['max_attempts']})")
        try:
            getattr(self, f"_run_{job['kind']}" if job["kind"] not in PIPELINE_KINDS else "_run_pipeline_job")(job)
        except Interrupted:
            self.log(f"worker: {job['kind']} {job['job_id']} interrupted (the service is stopping)")
        except Exception as ex:                                       # noqa: BLE001
            self.log(f"worker: {job['kind']} {job['job_id']} failed: {type(ex).__name__}: {ex}")
            cur = self.store.job(job["job_id"])
            if cur and cur["status"] == S.RUNNING and job["kind"] == "verify":     # never left as "being confirmed"
                self.life.verify_finished(job, False, f"the confirmation itself stopped with an error ({type(ex).__name__}: {ex})")
            elif cur and cur["status"] == S.RUNNING:
                self.store.finish_job(job["job_id"], S.FAILED, error=f"{type(ex).__name__}: {ex}")
        finally:
            self.running.pop(job["job_id"], None)
            done = self.store.job(job["job_id"]) or {}
            self.log(f"worker: {job['kind']} {job['job_id']} -> {done.get('status')}"
                     + (f" ({done.get('error')})" if done.get("error") else ""))
        return True

    # ------------------------------------------------------------------ heal
    def _run_heal(self, job: dict) -> None:
        if job["payload"].get("evidence_only"):
            # triage as evidence for a finding the treatment policy already decided: no state changes
            try:
                _, verdict = self.heal_fn(job, list(job["payload"].get("incident_ids") or []))
                self.life.evidence_finished(job, verdict)
            except Interrupted:
                raise
            except Exception as ex:                                   # noqa: BLE001
                self._drop_orphan_proposal(job)
                self.life.evidence_finished(job, None, f"{type(ex).__name__}: {ex}")
            return
        ids = self.life.heal_started(job)
        if not ids:
            self.store.finish_job(job["job_id"], S.CANCELLED, error="nothing left to heal: the incidents moved on")
            self.life._group_outcome(job["payload"]["group_id"], job["payload"]["occurrence"])
            return
        began = dt.datetime.now().isoformat(timespec="seconds")
        try:
            proposal_id, verdict = self.heal_fn(job, ids)
        except Interrupted:
            raise
        except Exception as ex:                                       # noqa: BLE001  (a crash, not a verdict)
            self._drop_orphan_proposal(job)
            if isinstance(ex, HealTimedOut):
                retried = self.life.heal_crashed(job, str(ex), again=False)
            else:
                retried = self.life.heal_crashed(job, f"{type(ex).__name__}: {ex}")
            self.log(f"worker: heal {job['job_id']} crashed: {ex}" + ("; queued again" if retried else "; needs a human"))
            return
        from .healing.heal import recorded_events
        self.life.heal_finished(job, proposal_id, verdict,
                                events=recorded_events(self.settings, [self.store.incident(i) for i in ids], began))
        pq = job["payload"].get("policy_quarantine")
        if pq and verdict == "READY_FOR_APPROVAL" and proposal_id:
            ok = self.life.policy_apply(proposal_id, pq, busy=bool(self.jobs is not None and self.jobs.active()))
            self.log(f"worker: policy containment {proposal_id} " + ("installed; verification queued" if ok else
                                                                     "left for a person to approve"))

    def heal_dir(self, job_id: str) -> Path:
        d = self.ws.state / "heal_jobs" / job_id
        d.mkdir(parents=True, exist_ok=True)
        return d

    def _drop_orphan_proposal(self, job: dict) -> None:
        """An attempt that ended without a verdict leaves a proposal folder nobody indexed: remove
        it, so an occurrence never shows two proposals."""
        if self.ws is None:
            return
        marker = self.ws.state / "heal_jobs" / job["job_id"] / "proposal_id"
        try:
            pid = marker.read_text().strip()
        except OSError:
            return
        from .healing.proposals import _read_index
        if pid and pid not in _read_index(self.settings):
            shutil.rmtree(self.settings.proposals_dir / pid, ignore_errors=True)
        marker.unlink(missing_ok=True)

    def _heal_subprocess(self, job: dict, incident_ids: list) -> tuple:
        d = self.heal_dir(job["job_id"])
        result, marker, log = d / "result.json", d / "proposal_id", d / "log.txt"
        result.unlink(missing_ok=True)
        argv = [self.settings.python or sys.executable, "-m", "pipeline_agent.healing",
                "--workspace", str(self.ws.root), "run-job", "--incidents", ",".join(incident_ids),
                "--result", str(result), "--marker", str(marker)]
        if job["payload"].get("agent") is False:      # policy: triage only, this check never goes to the agent
            argv.append("--no-agent")
        if job["payload"].get("policy_quarantine"):   # the treatment policy: the rule the finding points at
            argv += ["--policy-quarantine", json.dumps(job["payload"]["policy_quarantine"]["max_fraction"])]
        if job["payload"].get("leave_out"):           # rows a person named
            argv += ["--leave-out", json.dumps(job["payload"]["leave_out"])]
        env = {**os.environ, "PYTHONUNBUFFERED": "1", "PYTHONDONTWRITEBYTECODE": "1",
               "PA_WORKSPACE": str(self.ws.root), "PA_TIMELINE": str(d / "timeline.jsonl"),
               "PYTHONPATH": str(PKG.parent) + (os.pathsep + os.environ["PYTHONPATH"]
                                                if os.environ.get("PYTHONPATH") else "")}
        with open(log, "a") as out:
            out.write(f"\n===== attempt {job['attempts']} at {dt.datetime.now():%Y-%m-%d %H:%M:%S}: "
                      f"{', '.join(incident_ids)} =====\n")
            out.flush()
            proc = subprocess.Popen(argv, cwd=str(self.ws.root), stdin=subprocess.DEVNULL, stdout=out,
                                    stderr=subprocess.STDOUT, env=env, start_new_session=True)
            rc = self._wait(job, proc, float(job.get("timeout_s") or self.life.policy.heal_timeout_s),
                            signs=(log, d / "timeline.jsonl"), most_s=self.life.policy.heal_most_s)
        try:
            doc = json.loads(result.read_text())
            return doc.get("proposal_id"), doc["verdict"]
        except (OSError, ValueError, KeyError):
            tail = " | ".join(ln for ln in log.read_text(errors="replace").splitlines()[-3:] if ln.strip())
            raise HealCrashed(f"the heal process exited {rc} without a verdict: {tail[-300:]}") from None

    def _wait(self, job: dict, proc: subprocess.Popen, timeout_s: float, signs=(), most_s: float | None = None) -> int:
        """Until the repair ends. It is stopped when it has shown no sign of work (``signs``: the files it writes
        as it goes) for ``timeout_s``, or when it has run ``most_s`` in all."""
        with self._lock:
            self._children[job["job_id"]] = proc
        self.store.update_job(job["job_id"], child_pid=proc.pid)
        began, most_s, seen = time.monotonic(), max(timeout_s, most_s or timeout_s), _written(signs)
        sign = began                     # the clock that stands still while the computer sleeps
        try:
            while proc.poll() is None:
                if self._stop.is_set():
                    self._kill(proc)
                    raise Interrupted()
                now, wrote = time.monotonic(), _written(signs)
                if wrote != seen:
                    sign, seen = now, wrote
                if now - sign > timeout_s:
                    self._kill(proc)
                    raise HealTimedOut(f"timed out: it showed no sign of work for {timeout_s / 60:g} min "
                                       "(limits.heal_time_limit_min in the workspace's settings)")
                if now - began > most_s:
                    self._kill(proc)
                    raise HealTimedOut(f"timed out: it was still working after {most_s / 60:g} min, the most a repair may "
                                       "take (limits.heal_most_min in the workspace's settings)")
                time.sleep(0.2)
            if self._stop.is_set() and proc.returncode != 0:
                raise Interrupted()        # stopped with the service (stop() ends the children itself):
            return proc.returncode         # not a crash, and not an attempt
        finally:
            with self._lock:
                self._children.pop(job["job_id"], None)

    @staticmethod
    def _kill(proc: subprocess.Popen, grace_s: float = 5.0) -> None:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            return
        try:
            proc.wait(grace_s)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            proc.wait()

    # ------------------------------------------------------------------ verify
    def _run_verify(self, job: dict) -> None:
        from .dashboard import airflow as afl
        ids = self.life.verify_started(job)          # none: its findings moved on; the change is confirmed all the same
        p = job["payload"]
        pid, proposal = p["pipeline_id"], p.get("proposal_id")
        run_id = f"verify__{proposal}__{job['attempts']}"
        self._holds_again([pid, *(p.get("also") or [])], set(ids))
        ok, msg = self.airflow.is_available() if self.airflow is not None else (False, "no Airflow adapter")
        if not ok:
            self.store.update_job(job["job_id"], status=S.QUEUED, attempts=max(0, job["attempts"] - 1),
                                  owner_pid=None, error=f"waiting for Airflow: {msg}")
            self._stop.wait(15)
            return
        limit = lambda: time.monotonic() + float(job.get("timeout_s") or self.life.policy.verify_timeout_s)   # noqa: E731  (each table its own)
        res = afl.orchestrate(self.airflow, pid, run_id, limit(), log=lambda t: self.log(f"verify {proposal}: {t}"),
                              cancelled=self._stop.is_set, poll_s=self.airflow_poll_s)
        if res["outcome"] == "cancelled":
            raise Interrupted()
        if not res["ok"]:
            self._verify_failed(job, proposal, f"Airflow run {run_id}: {res['error']}")
            return
        from .healing.proposals import NotAsProven
        run = self._run_record(pid, run_id)
        if run and (run.get("status") != "succeeded" or run.get("checks_failed")):
            self._verify_failed(job, proposal, f"Airflow run {run_id} ended {run.get('status')} with "
                                                  f"{_count(int(run.get('checks_failed') or 0), 'failing check')}")
            return
        more = []                       # the change is for every table that reads the source: they load again now
        for other in p.get("also") or []:
            rid = f"{run_id}__{other}"
            r2 = afl.orchestrate(self.airflow, other, rid, limit(), log=lambda t: self.log(f"verify {proposal}: {t}"),
                                 cancelled=self._stop.is_set, poll_s=self.airflow_poll_s)
            if r2["outcome"] == "cancelled":
                raise Interrupted()
            if r2["ok"]:
                more.append(f"{other} loaded too")
                continue
            if other in self._left(proposal):          # said on the proposal before it was approved
                more.append(f"{other} does not load yet, as the proposal said: {str(r2['error'])[:150]}")
                continue
            self._verify_failed(job, proposal, f"the change is for {other} too, and its load {rid} failed: {r2['error']}")
            return
        units = {(s, per) for s, per in p.get("units") or []}
        result = self.detect_fn(units)
        if result.get("errors"):
            self._verify_failed(job, proposal, "the periods could not be re-evaluated: " + "; ".join(result["errors"][:3]))
            return
        summary = self.life.apply_pass(result, verifying=set(ids))
        new = [self.store.incident(i) for i in summary.raised]
        new = [i for i in new if i and i["pipeline_id"] == pid]
        from .healing import judge as JD
        said = self._surfaced(proposal)     # what the approved proposal said would be seen once the file can be read
        seen = sorted({i["check_id"] for i in new if f"detect:{i['source_id']}:{i['check_id']}" in said})
        new = [i for i in new if i["check_id"] not in seen and i["check_id"] != JD.ORDER]      # no fault of the change
        if new:
            self._verify_failed(job, proposal, "the re-evaluated periods are not clean: "
                                      + ", ".join(f"{i['source_id']} {i['period']} {i['check_id']}" for i in new[:5]))
            return
        carried = bool(run and run.get("checks_total") and run.get("carried") == run.get("checks_total"))
        checks = ("nothing new to build; the checks of the load that built the table are carried" if carried else
                  f"{run['checks_total']} validation checks passed" if run else "the run succeeded")
        try:
            proven = self._as_tested(proposal, pid, [o for o in p.get("also") or [] if o not in self._left(proposal)])
        except NotAsProven as ex:
            self._verify_failed(job, proposal, f"Airflow run {run_id} succeeded, but {ex}")
            return
        ended = self._rest_of_the_case(p, summary)
        more += [f"{_count(ended, 'other finding')} of the same case closed with it: what they had found is gone"] if ended else []
        self.life.verify_finished(job, True, f"Airflow run {run_id} succeeded ({checks}); "
                                  f"{_count(len(units), 'source period')} re-evaluated with nothing new"
                                  + (f" beyond what the proposal said would be seen, which stays on record ({', '.join(seen)})"
                                     if seen else "")
                                  + (f"; {proven}" if proven else "") + "".join(f"; {m}" for m in more),
                                  stays=still_repeated(self._validation(proposal)))

    def _rest_of_the_case(self, p: dict, summary) -> int:
        """The other findings of the case are looked at again under the change that is in place now: those whose
        condition is gone close with it. How many did. What is still found stays open and is dealt with by itself."""
        ended = {i for i in summary.resolved}
        rest = {(s, per) for s, per in p.get("case_units") or []}
        if rest:
            try:
                result = self.detect_fn(rest)
                if result.get("errors"):
                    raise RuntimeError("; ".join(result["errors"][:2]))
                ended |= set(self.life.apply_pass(result).resolved)
            except Exception as ex:                                   # noqa: BLE001  (they stay open; the next look finds out)
                self.log(f"verify {p.get('proposal_id')}: the other deliveries of the case were not looked at again: {ex}")
        return len(ended)

    def _holds_again(self, pids: list, verifying: set) -> None:
        """What holds the loads of these tables is looked at again under the contract as it is now: an approved
        change of when or how a source delivers can be the very answer to it, and its load must not wait for it."""
        held = {(h["source_id"], h["period"]) for pid in pids for h in self.life.held().get(pid, []) if h["incident_id"] not in verifying}
        if not held:
            return
        result = self.detect_fn(held)
        if result.get("errors"):
            self.log("holds: not looked at again: " + "; ".join(result["errors"][:2]))
            return
        self.life.apply_pass(result)
        self.life.no_longer_expected(held - {tuple(k.split("|", 1)) for k in result.get("unit_keys") or []})

    def _validation(self, proposal: str | None) -> dict:
        """What the approved proposal's own test said ({} when it cannot be read)."""
        settings = getattr(self.life, "settings", None)
        try:
            from .healing.proposals import proposal_dir
            doc = json.loads((proposal_dir(settings, proposal) / "validation.json").read_text())
            return doc if isinstance(doc, dict) else {}
        except (SystemExit, OSError, ValueError, AttributeError, TypeError):
            return {}

    def _left(self, proposal: str | None) -> set:
        """The other tables the approved proposal said would still not load, for a reason of their own."""
        return {t for t, x in ((self._validation(proposal).get("proofs") or {}).get("tables") or {}).items() if x.get("left")}

    def _surfaced(self, proposal: str | None) -> set:
        """The findings the approved proposal said could only be seen once the change made the file readable."""
        v = self._validation(proposal)
        return {*(v.get("surfaced") or ()), *(v.get("settled") or {}), *(k for p in ((v.get("proofs") or {}).get("tables") or {}).values() for k in p.get("settled") or {})}

    def _verify_failed(self, job: dict, proposal: str | None, why: str) -> None:
        """The verification did not hold: say so, and leave nothing of the proposal in the test area."""
        settings = getattr(self.life, "settings", None)
        if proposal and settings is not None:
            try:
                from .healing.checks import clean_trials
                clean_trials(settings, proposal)
            except Exception as ex:                                   # noqa: BLE001
                self.log(f"verify {proposal}: test area: {type(ex).__name__}: {ex}")
        self.life.verify_finished(job, False, why)

    def _as_tested(self, proposal: str | None, pid: str, also=()) -> str:
        """Live beside the table that was tested; the test area is then cleaned."""
        from .healing.proposals import NotAsProven
        settings = getattr(self.life, "settings", None)
        if not proposal or settings is None or not getattr(settings, "workspace_root", None):
            return ""
        try:
            from .healing.proposals import proven_beside_live
            return proven_beside_live(settings, proposal, pid, also)
        except NotAsProven:
            raise
        except Exception as ex:                                       # noqa: BLE001  (evidence never fails a verify)
            self.log(f"verify {proposal}: test area: {type(ex).__name__}: {ex}")
            return ""

    def _run_record(self, pid: str, run_id: str) -> dict | None:
        from .assumed import NOBODY                        # a breach of a rule nobody confirmed stops no load either
        try:
            return self.ws.storage.read(lambda con: (lambda r: dict(zip(
                ("status", "checks_total", "checks_failed", "carried"), r)) if r else None)(con.execute(
                    # a value that cannot be read is told as a finding of its own and stops no load (dbt/unfit.py)
                    "SELECT status, checks_total, (SELECT COUNT(*) FROM _pa_check_results c WHERE c.pipeline_id=r.pipeline_id "
                    "AND c.run_id=r.run_id AND c.passed=0 AND c.check_type<>'types_hold' "
                    "AND COALESCE(c.message, '') NOT LIKE '%" + NOBODY + "%'), (SELECT COUNT(*) FROM _pa_check_results c WHERE "
                    "c.pipeline_id=r.pipeline_id AND c.run_id=r.run_id AND c.message LIKE "
                    "'%(carried: nothing new since run%') FROM _pa_runs r WHERE pipeline_id=? AND run_id=?",
                    (pid, run_id)).fetchone()), timeout_s=10)
        except Exception:                                             # noqa: BLE001  (no run metadata)
            return None

    def _detect_units(self, units: set) -> dict:
        """Re-evaluate the given source periods on the host, as they are now."""
        from . import clock as CK
        from .detection import config as C
        from . import readiness as R
        from .detection import watch
        from .detection.manifest import load_manifests
        cfg = C.load_config(workspace=self.ws)
        ck = CK.load(self.ws.root)
        return watch.run_pass(load_manifests(self.ws.contracts, cfg), watch.context_for(self.ws, cfg), None,
                              ck.now(), ck.replay, self.ws.restricted_files, only_units=units,
                              gate=R.Gate.for_workspace(self.ws, cfg))

    # ------------------------------------------------------------------ learn
    def _run_learn(self, job: dict) -> None:
        from .detection import config as C
        from .detection import learn as L
        from .detection import watch
        from .detection.manifest import load_manifests
        cfg = C.load_config(workspace=self.ws)
        manifests = load_manifests(self.ws.contracts, cfg)
        known = {s.source_id for m in manifests for s in m.sources}
        only = set(job["payload"].get("sources") or []) & known
        if job["payload"].get("sources") and not only:
            self.store.finish_job(job["job_id"], S.SUCCEEDED, {"sources": [], "note": "no such source any more"})
            return
        docs = L.learn(manifests, watch.context_for(self.ws, cfg), only or None,
                       exclude=self.life.confirmed_periods())
        L.write(docs, self.ws.learned)
        self.store.finish_job(job["job_id"], S.SUCCEEDED, {"sources": sorted(docs)})

    # ------------------------------------------------------------------ pipeline jobs
    def _run_pipeline_job(self, job: dict) -> None:
        if self.jobs is None:
            self.store.finish_job(job["job_id"], S.FAILED, error="no job manager in this process")
            return
        self.jobs.run_queued(job["job_id"])
        rec = self.jobs.get(job["job_id"]) or {}
        status = rec.get("status") if rec.get("status") in S.JOB_TERMINAL else S.FAILED
        if self._stop.is_set() and status == S.CANCELLED:
            status = S.INTERRUPTED
        self.store.finish_job(job["job_id"], status, {"pipeline_id": rec.get("pipeline_id")}, rec.get("error") or "")
        if status == S.SUCCEEDED and job["kind"] in ("generate", "replace"):
            self.enqueue_learn(rec.get("pipeline_id"), f"learn:{job['job_id']}")

    def enqueue_learn(self, pipeline_id: str | None, dedupe_key: str | None = None) -> str | None:
        """Re-learn the sources of a pipeline that was just generated or replaced."""
        from .lifecycle import source_pipelines
        sources = sorted(s for s, pids in source_pipelines(self.ws.contracts).items() if pipeline_id in pids)
        if not sources:
            return None
        return self.store.enqueue("learn", {"pipeline_id": pipeline_id, "sources": sources}, dedupe_key=dedupe_key,
                                  max_attempts=2)
