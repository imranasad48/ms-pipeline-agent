"""The one service process `pa up` starts, for one workspace. It owns all runtime state.

    dashboard        HTTP on 127.0.0.1:<dashboard.port>: pages, approve / reject, pipeline jobs
    internal API     the same server under /internal/ (token; pipeline_agent/internal_api.py): the
                     detection task in Airflow reports here, as do host commands while it runs
    worker           leases the job queue: heal, verify, learn, generate, replace, remove, orchestrate
    alerting         delivers the alerts the incident life cycle decided, once each
    Airflow poller   refreshes the DAG status (pages, state/airflow_runs.json) and turns a failed
                     run, a missing table or a stale load into incidents

State ownership: only this process (and host commands while it is down) writes
<workspace>/state/incidents.db, proposals/index.json and state/alerts.db. Airflow schedules the
detection pass and runs the pipelines; it reads data, contracts and learned values through read-only
mounts and never opens those files.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import json
import os
import signal
import threading
import time
from pathlib import Path

from .workspace import share_thresholds


AGAIN_LIMIT = 3                # a stopped load is started again at most this often in a row


class Service:
    def __init__(self, ws, port: int | None = None, log=print, airflow=None, heal_fn=None, detect_fn=None,
                 mailer=None):
        from . import internal_api
        from .alerts.alerter import Alerter, for_workspace as alerter_for
        from .dashboard.airflow import AirflowCLI, StatusCache
        from .dashboard.data import Paths
        from .dashboard.jobs import GenConfig, JobManager
        from .healing.settings import Settings
        from .lifecycle import Lifecycle, Policy
        from .state import Store
        from .worker import Worker

        ws.apply_timezone()
        ws.ensure_dirs()
        self.ws, self.log = ws, log
        self.port = ws.dashboard_port if port is None else port      # 0: any free port (tests)
        self.started_at = dt.datetime.now().astimezone().isoformat(timespec="seconds")
        self.paths = Paths.from_workspace(ws)
        self.settings = Settings.from_workspace(ws)
        self.store = Store(ws.incidents_db)
        self.policy = Policy.from_workspace(ws)
        self.life = Lifecycle(self.store, ws.contracts, self.policy, healing_settings=self.settings, log=log)
        self.airflow = airflow if airflow is not None else AirflowCLI.for_workspace(ws)
        self.jobs = JobManager(GenConfig.from_workspace(ws), self.airflow, queue=self.store)
        self.airflow_status = StatusCache(self.airflow, ttl=30.0, snapshot_path=ws.airflow_snapshot)
        self.worker = Worker(ws, self.store, self.life, self.settings, jobs=self.jobs, airflow=self.airflow,
                             heal_fn=heal_fn, detect_fn=detect_fn, log=log)
        self.api = internal_api.Api(self, internal_api.ensure(ws, self.port)["token"])
        from .runtime.storage import owner
        owner.i_am_the_service(ws.root)                # the one writer of the workspace's record files
        self.alerter = None
        self.alerts_note = "off (alerts.enabled: false in workspace.yaml)"
        if ws.alerts.get("enabled", True):
            try:
                self.alerter = (Alerter(self.settings, self.store, mailer=mailer, ledger_path=ws.alerts_db,
                                        dashboard_url=ws.alerts.get("dashboard_url"), env={},
                                        fallback_outbox=ws.outbox)
                                if mailer is not None else alerter_for(ws, self.settings, self.store))
                self.alerts_note = f"on  {self.alerter.describe()}"
            except Exception as ex:                                   # noqa: BLE001
                self.alerts_note = f"disabled (could not initialise: {type(ex).__name__}: {ex})"
        self.poller = {"last_ok_at": None, "error": "not polled yet", "dags": {}}
        from . import readiness as R
        det = ws.detection
        self.trigger_on_ready = bool(det.get("trigger_on_ready", True))
        self.watcher = R.Watcher(ws, quiet_s=float(det.get("coalesce_seconds", 3)),
                                 max_wait_s=float(det.get("max_wait_seconds", 30)), log=log)
        self.triggers: list = []                     # the detection runs started because files became ready
        self.loads: list = self._saved_loads()                        # the pipeline runs started because their files arrived
        self._trig_lock, self._following = threading.Lock(), threading.Lock()
        self._not_again: dict = {}                   # pipeline -> (run, why) last said not to be started again
        self.arrivals_deciding = 0                   # detection reports applied whose loads are not started yet
        self._warehouse_lock = threading.Lock()
        self._requests_lock = threading.Lock()
        self._stop = threading.Event()
        self.srv = None
        self.beats: dict = {}                        # part -> when it last finished a round (time.time())
        self.watchdog = None

    # ------------------------------------------------------------------ what the API and pages call
    def clock(self):
        from . import clock as CK
        return CK.load(self.ws.root)

    def apply_pass(self, result: dict) -> dict:
        summary = self.life.apply_pass(result)
        doc = summary.to_doc()
        if result.get("errors"):
            self.log("detection: " + "; ".join(result["errors"][:5]))
        self.log(f"detection pass as of {result.get('as_of')}: {result.get('stats')} -> {doc}")
        self.deliver_alerts()
        return doc

    def deliver_alerts(self) -> int:
        try:                                                          # rows set aside report themselves
            from . import setaside
            setaside.watch(self.life, self.ws.warehouse, self.ws.contracts, self.ws.root)
        except Exception as ex:                                       # noqa: BLE001
            self.log(f"set-aside watch failed: {type(ex).__name__}: {ex}")
        try:                                                          # business rules on what was loaded
            self.business_tick()
        except Exception as ex:                                       # noqa: BLE001
            self.log(f"business rules: evaluation failed: {type(ex).__name__}: {ex}")
        try:                                                          # accepted dashboards go on to the newest day
            self.dashboards_tick()
        except Exception as ex:                                       # noqa: BLE001
            self.log(f"dashboards: the time range could not be moved: {type(ex).__name__}: {ex}")
        if self.alerter is None:
            return 0
        try:                                                          # the daily digest, when its time has come
            from . import digest
            out = digest.tick(self.ws, self.store, self.alerter.dashboard)
            if out is not None:
                self.log("digest: " + (f"decided ({out['items']} item(s))" if out["sent"] else out.get("why", "not sent")))
        except Exception as ex:                                       # noqa: BLE001
            self.log(f"digest failed: {type(ex).__name__}: {ex}")
        try:
            return self.alerter.deliver_pending()
        except Exception as ex:                                       # noqa: BLE001  (alerting never takes the service down)
            self.log(f"alerts: delivery failed: {type(ex).__name__}: {ex}")
            return 0

    def apply_proposal(self, proposal_id: str, confirm_redefined=(), force_drift: bool = False,
                       channel: str = "dashboard", unproven: str = "") -> dict:
        from .dashboard.jobs import GENERATING_REFUSAL
        from .healing.proposals import apply_proposal
        if self.jobs.active():
            raise SystemExit(GENERATING_REFUSAL + " Nothing was applied.")
        files = apply_proposal(self.settings, proposal_id, force_drift, channel=channel,
                               confirm_redefined=list(confirm_redefined), lifecycle=self.life, unproven=unproven)
        self.log(f"proposal {proposal_id} approved via {channel}: {', '.join(files)}; verification queued")
        return {"applied": files}

    def reject_proposal(self, proposal_id: str, reason: str, channel: str = "dashboard") -> dict:
        from .healing.proposals import reject_proposal
        dest = reject_proposal(self.settings, proposal_id, reason, channel=channel, lifecycle=self.life)
        self.log(f"proposal {proposal_id} rejected via {channel}")
        return {"archived": str(dest)}

    def load_anyway(self, incident_id: str, channel: str = "dashboard") -> dict:
        """A person releases the hold an open incident puts on its pipeline's load, and the load is
        started now, through Airflow (unless another finding still holds it)."""
        from . import decided as D
        from . import plain as P
        from .healing.proposals import decision_record
        decided = decision_record(channel, self.settings.actor)
        try:
            inc = self.life.load_anyway(incident_id, decided)
        except (KeyError, ValueError) as ex:
            raise SystemExit(str(ex) if isinstance(ex, ValueError) else f"unknown incident {incident_id}") from None
        self.log(f"incident {incident_id}: load anyway chosen via {channel}; {inc['pipeline_id']} is no longer held")
        pid, held = inc["pipeline_id"], self.life.held()
        try:                                                       # another load of the same table goes first
            waits = bool(self.airflow.active_runs(pid))
        except Exception:                                          # noqa: BLE001
            waits = False
        run_id = None if held.get(pid) else self._start_run(pid, "anyway", "its next scheduled run loads it")
        out = {"incident_id": incident_id, "pipeline_id": pid, "held": held, "run_id": run_id, "waits": waits,
               "still_held": len(held.get(pid) or [])}
        self.store.note(incident_id, f"load started: run {run_id}" if run_id else
                        "no load started: " + ("another finding still holds it" if held.get(pid) else
                                               "Airflow did not answer; the next scheduled run loads it"))
        from .names import table_of
        out["text"] = P.loaded_anyway(out, table_of(self.ws, pid))
        D.add(self.ws.root, f"Load anyway: {table_of(self.ws, pid)}, although this was seen: "
              f"{P.name(inc['check_id']).lower()} ({inc['period']})", "Load anyway", decided, incident_id=incident_id,
              run_id=run_id)
        return out

    def incident_action(self, action: str, incident_id: str, note: str = "", channel: str = "dashboard",
                        tables=None, file: str = "", rows="", like: bool = False, only=None) -> dict:
        """A person's decision on one incident (dashboard, or the CLI through the internal API):
        heal_this (a backlog incident goes through the normal queue), confirm (rows set aside pending
        confirmation are bad), release (they are real: the rule is removed, validated), resolve (the
        person closes an incident a person reported). Every one is recorded on the incident."""
        return incident_action(self.settings, self.life, action, incident_id, note, channel, log=self.log,
                               busy=bool(self.jobs.active()), trigger=self._run_after_release,
                               rebuild=self._run_rebuild, tables=tables, file=file, rows=rows, like=like,
                               again=self._run_again, only=only)

    def files_taken_back(self, key: str, channel: str = "dashboard") -> dict:
        """The owner takes back that files are set aside (ledger.py); the next check looks at them."""
        from .healing.proposals import decision_record
        try:
            rec = self.life.files_taken_back(key, decision_record(channel, self.settings.actor))
        except ValueError as ex:
            raise SystemExit(str(ex)) from None
        self.log(f"files: set aside taken back via {channel} ({key})")
        return rec

    def business_tick(self, force: bool = False) -> dict | None:
        """Evaluate the workspace's business rules (business.py) when the loaded data, the rules or
        the clock changed since the last time. New alerts are told to the person (business.tell)."""
        from . import business as B
        from . import clock as CK
        rules_file, wh = B.folder(self.ws.root) / B.FILE, self.ws.storage
        if not rules_file.exists() or not wh.exists():
            return None
        now = CK.load(self.ws.root).now()
        key = (rules_file.stat().st_mtime_ns, wh.change_key(), now.date().isoformat())
        if not force and key == getattr(self, "_business_key", None):
            return None

        out = B.run(self.store, self.ws.root, wh, now, log=self.log)
        self._business_key = key
        if out["raised"] or out["existing"] or out["closed"]:
            self.log(f"business rules: {len(out['raised'])} new alert(s), {out['existing']} already in the data, "
                     f"{out['closed']} closed because their rows are gone")
        return out

    def dashboards_tick(self) -> list:
        """The charts of accepted dashboards are checked again on what was loaded, and their time range follows it
        (dashboards/agent.py ``follow``)."""
        from . import clock as CK
        from .dashboards import agent as AG
        from .dashboards import definition as DD
        if not self.ws.storage.exists():
            return []
        key = (self.ws.storage.change_key(), CK.load(self.ws.root).now().date().isoformat(),
               tuple((d["id"], str(d.get("changed_at") or d.get("accepted_at"))) for d in DD.all_(self.ws.root) if d.get("status") == "live"))
        if key == getattr(self, "_dashboards_key", None):
            return []
        moved = AG.follow(self.ws.root)
        self._dashboards_key = key
        if wrong := AG.state(self.ws.root):
            self.log("dashboards: not shown, for it does not pass its checks on the data of now: "
                     + "; ".join(f"{x['title']}: {x['why']}" for charts in wrong.values() for x in charts.values()))
        if moved:
            self.log("dashboards: the time range now ends on the newest day of the data: " + ", ".join(moved))
        return moved

    def close_business_alerts(self, alert_ids, rule_id: str = "", note: str = "", channel: str = "dashboard") -> int:
        """A person closes business alerts (some, or every open one of a rule)."""
        from . import business as B
        from .healing.proposals import decision_record
        ids = list(alert_ids) or (B.open_ids(self.store, rule_id) if rule_id else [])
        if not ids:
            raise SystemExit("say which alert, or which rule's open alerts, to close")
        n = B.close(self.store, ids, note, decision_record(channel, self.settings.actor), "" if alert_ids else rule_id)
        self.log(f"business alerts: {n} closed via {channel}")
        return n

    def send_digest(self) -> dict:
        """A digest on demand (`pa alerts digest --send`): what no digest has carried yet."""
        from . import digest
        if self.alerter is None:
            raise SystemExit("alerting is switched off in this workspace (workspace.yaml, alerts.enabled)")
        out = digest.send(self.ws, self.store, self.alerter.dashboard, on_demand=True)
        self.alerter.deliver_pending()
        return {k: out.get(k) for k in ("sent", "key", "subject", "items")}

    def set_aside_action(self, action: str, pipeline_id: str, rule_id: str, note: str = "",
                         channel: str = "dashboard") -> dict:
        """A person decides about the rows one quarantine rule sets aside (setaside.py): "bad" (they
        stay out; recorded) or "real" (the rule is removed from the contract, validated; they load)."""
        from . import setaside
        from .healing.proposals import decision_record
        decided = decision_record(channel, self.settings.actor)
        if action == "bad":
            out = setaside.confirm(self.life, self.ws.warehouse, pipeline_id, rule_id, note, decided)
            self.log(f"set aside: rule {rule_id} of {pipeline_id} confirmed bad via {channel}")
            return out
        if action != "real":
            raise SystemExit(f"unknown decision {action!r} (bad or real)")
        if self.jobs.active():
            from .dashboard.jobs import GENERATING_REFUSAL
            raise SystemExit(GENERATING_REFUSAL + " Nothing was released.")
        from .healing.release import release_rule
        doc = release_rule(self.settings, self.life, pipeline_id, rule_id, note, decided)
        run_id = self._run_after_release(pipeline_id)
        self.log(f"set aside: rule {rule_id} of {pipeline_id} released via {channel}"
                 + (f"; run {run_id} started" if run_id else ""))
        return {"pipeline_id": pipeline_id, "rule_id": rule_id, "decision": "real", "run_id": run_id,
                "incidents": doc["incidents"]}

    def acknowledge(self, keys, channel: str = "dashboard") -> dict:
        """A person has seen entries of the "handled automatically" feed ("*": every one not seen yet)."""
        from . import feed
        from .healing.proposals import decision_record
        keys = list(keys)
        if "*" in keys:
            keys = [x["key"] for x in feed.unacknowledged(feed.entries(self.ws.incidents_db, self.ws.warehouse))]
        n = self.life.acknowledge(keys, decision_record(channel, self.settings.actor))
        self.log(f"feed: {n} entr{'y' if n == 1 else 'ies'} acknowledged via {channel}")
        return {"acknowledged": n}

    def set_notification(self, key: str, value, channel: str = "dashboard") -> dict:
        """A person changes how they are told (notify_settings.py): written to workspace.yaml,
        logged, and in force at once in this service."""
        from . import notify_settings as NS
        from .healing.proposals import decision_record
        out = NS.change(self.ws.root, key, value, decision_record(channel, self.settings.actor))
        self.ws.cfg.setdefault("alerts", {})
        self.ws.cfg["alerts"] = {**(self.ws.cfg["alerts"] or {}), key: out["value"]}
        if key == "enabled" and not out["value"] and self.alerter is not None:
            self._alerter_off, self.alerter = self.alerter, None
            self.alerts_note = "off (alerts.enabled: false in workspace.yaml)"
        elif key == "enabled" and out["value"] and self.alerter is None:
            try:
                from .alerts.alerter import for_workspace
                self.alerter = getattr(self, "_alerter_off", None) or for_workspace(self.ws, self.settings, self.store)
                self.alerts_note = f"on  {self.alerter.describe()}"
            except Exception as ex:                                   # noqa: BLE001
                self.alerts_note = f"disabled (could not initialise: {type(ex).__name__}: {ex})"
        self.log(f"settings: alerts.{key} = {out['value']} via {channel}")
        return out

    def treat_differently(self, incident_id: str, instruction: str, channel: str = "dashboard") -> dict:
        """A person wants something the system handled by itself treated differently (lifecycle.py)."""
        from .healing.proposals import decision_record
        try:
            out = self.life.treat_differently(incident_id, instruction, decision_record(channel, self.settings.actor))
        except KeyError:
            raise SystemExit(f"unknown incident {incident_id}") from None
        except ValueError as ex:
            raise SystemExit(str(ex)) from None
        self.log(f"incident {incident_id}: treat this differently asked via {channel}; {len(out['heal_jobs'])} job(s) queued")
        return {"incident_id": incident_id, "status": out["incident"]["status"], "heal_jobs": out["heal_jobs"]}

    def period_of(self, source_id: str, day: str) -> str:
        """The delivery of a source that a calendar day belongs to, as its checks name it (a person picks a day)."""
        from .detection.manifest import load_manifests
        from .detection.watch import period_key
        spec = next((s for m in load_manifests(self.ws.contracts, {}) for s in m.sources if s.source_id == source_id), None)
        try:
            return period_key(spec, dt.date.fromisoformat(day)) if spec is not None else day
        except ValueError:
            raise SystemExit(f"{day!r} is no day") from None

    def report_incident(self, pipeline_id: str, source_id: str, period: str, text: str,
                        channel: str = "dashboard", day: str = "") -> dict:
        """A person reports an incident no check raised. ``day``: the day of the delivery, when no period is named."""
        from .healing.proposals import decision_record
        period = period or self.period_of(source_id, day)
        try:
            iid = self.life.report(pipeline_id, source_id, period, text,
                                   decided=decision_record(channel, self.settings.actor))
        except (KeyError, ValueError) as ex:
            raise SystemExit(str(ex)) from None
        self.log(f"incident {iid}: reported by a person via {channel} ({pipeline_id}, {source_id}, {period})")
        return {"incident_id": iid, "status": self.store.incident(iid)["status"]}

    def source_says(self, source_id: str, form: dict, channel: str = "dashboard") -> dict:
        """The owner says how a source is delivered (its day, the names of its files, its clock): the change is written,
        tried and shown for approval like any other (healing/owner_says.py)."""
        from . import ledger
        from .healing import owner_says as OW
        from .healing.proposals import decision_record
        from .lifecycle import source_pipelines
        decided = decision_record(channel, self.settings.actor)
        pids = source_pipelines(self.ws.contracts).get(source_id) or []
        if not pids:
            raise KeyError("no table reads this source")
        asked = OW.chosen(self.ws.contracts, source_id, form, decided.get("decided_by") or "the owner", self.clock().now().date(),
                           [rel for rel, hidden in ledger.walk(Path(self.settings.data_root), self.settings.restricted_files) if not hidden])
        iid = self.life.report(pids[0], source_id, ledger.PERIOD, asked["said"], files=OW.files_for(self.settings, asked), decided=decided,
                               marks={"source_change": asked})
        self.log(f"incident {iid}: {asked['by']} said via {channel} about {source_id}: {asked['said']}")
        return {"incident_id": iid, "said": asked["said"], "status": self.store.incident(iid)["status"]}

    def rule_says(self, pipeline_id: str, rule: str, what: str, channel: str = "dashboard") -> dict:
        from .healing.proposals import decision_record
        return rule_said(self.settings, self.life, pipeline_id, rule, what, decision_record(channel, self.settings.actor), self.log,
                         busy=bool(self.jobs.active()))

    def _run_again(self, pipeline_id: str) -> str | None:
        """One load now, because a person asked for it (never while its loads are held, or it is being generated)."""
        from .runtime import holds as H
        if (self.jobs.active() or {}).get("pipeline_id") == pipeline_id:
            raise ValueError("the table is being built or replaced now; its load follows by itself")
        if H.read(self.life.holds_path).get(pipeline_id):
            raise ValueError("the loads of this table are held by another finding: decide that one first")
        run_id = "asked__" + dt.datetime.now().strftime("%Y%m%dT%H%M%S")
        try:
            self.airflow.trigger(pipeline_id, run_id)
        except Exception as ex:                                      # noqa: BLE001
            self.log(f"load again: {pipeline_id} not started ({type(ex).__name__}: {ex})")
            raise ValueError("the scheduler did not take the request; see System for its state, and try again") from None
        return run_id

    def _run_rebuild(self, pipeline_id: str) -> str | None:
        run_id = "rebuild__" + dt.datetime.now().strftime("%Y%m%dT%H%M%S")
        try:
            self.airflow.trigger(pipeline_id, run_id)
            return run_id
        except Exception as ex:                                       # noqa: BLE001  (its schedule does it)
            self.log(f"warehouse: {pipeline_id} not started for its rebuild ({type(ex).__name__}: {ex}); its next "
                     "scheduled run rebuilds the table")
            return None

    def warehouse_tick(self, full_now=(), only=None, interval: bool = True) -> dict:
        """One pass of the warehouse checks (runtime/storage/watch.py). The timer's pass looks at every
        table first; the tables whose full comparison is due are then read back one after the other
        while loads go on (a load asks for a look of its own before it starts, and does not wait for
        minutes of reading)."""
        from .runtime.storage import watch as W
        if not interval or full_now:
            return self._warehouse_pass(full_now, only, interval)
        doc = self._warehouse_pass((), only, False)
        for name in W.due(self.ws):
            if (only is not None and name not in only) or self._stop.is_set():
                continue
            made = W.read_back(self.ws, name)
            if made is None:
                continue
            got = self._warehouse_pass((), [name], False, {name: made})
            doc["tables"].update({name: got["tables"][name]} if name in got["tables"] else {})
            doc["calls"] += got["calls"]
            for pid, p in got["pipelines"].items():
                to = doc["pipelines"].setdefault(pid, {"findings": [], "sources": [], "unchecked": {}})
                to["findings"] += [f for f in p["findings"] if f not in to["findings"]]
                to["sources"] += [x for x in p["sources"] if x not in to["sources"]]
        self.start_waiting_requests()
        return doc

    def _warehouse_pass(self, full_now=(), only=None, interval: bool = True, ready: dict | None = None) -> dict:
        """One look: what it finds becomes incidents; a table the policy rebuilds automatically is loaded
        again from its sources."""
        from .runtime.storage import watch as W
        with self._warehouse_lock:
            af = self.airflow_status.get()
            seen = (af["dags"], time.time() - af["age_s"]) if af.get("dags") is not None else None
            confirm = {i["source_id"].split(".", 1)[1] for i in self.store.incidents(
                "check_family=? AND status<>? AND check_id IN (?,?)", (W.FAMILY, "resolved", W.CONTENT, W.COPY))}
            doc = W.look(self.ws, full_now=full_now, only=only, interval=interval, airflow=seen, confirm=confirm,
                         ready=ready)
            for pid, p in sorted(doc["pipelines"].items()):
                out = self.life.apply_warehouse(pid, p["findings"], p["sources"], p.get("unchecked"))
                for inc in out.rebuild:
                    decided = json.loads(self.store.meta(f"rebuild:{inc['incident_id']}:{inc['occurrence']}") or "{}")
                    run_id = start_rebuild(self.ws.root, pid, decided, trigger=self._run_rebuild)
                    self.store.note(inc["incident_id"], "rebuild from the sources started under your treatment policy"
                                    + (f" (run {run_id})" if run_id else " (its next run does it)"))
                    self.log(f"warehouse: {inc['source_id']} rebuilt automatically (policy); run {run_id}")
        if any(p["findings"] for p in doc["pipelines"].values()):
            self.deliver_alerts()
        if interval:                                                  # the timer's pass, not a load's look
            self.start_waiting_requests()
        return doc

    def start_waiting_requests(self) -> list:
        """A reload a person asked for (a rebuild from the sources, ``pa pipelines backfill``) while
        Airflow or the service was down waits for the pipeline's next scheduled run, which may be a
        day away: it is started now, once, when no run of the pipeline began after it was asked."""
        started = []
        if not self._requests_lock.acquire(blocking=False):
            return started                                            # another pass is starting them
        try:
            return self._start_waiting(started)
        finally:
            self._requests_lock.release()

    def _start_waiting(self, started: list) -> list:
        try:
            waiting = pending_requests(self.ws, older_than_s=REQUEST_GRACE_S)
        except Exception as ex:                                       # noqa: BLE001  (looked at next time)
            self.log(f"loads: waiting reload requests not read ({type(ex).__name__}: {ex})")
            return started
        if not waiting:
            return started
        dags = self.airflow_status.get().get("dags")
        if dags is None:
            return started                                            # Airflow cannot say what it runs
        for pid, doc in waiting.items():
            if str((dags.get(pid) or {}).get("last_run_state") or "") in ("running", "queued"):
                continue                                              # a run under way takes it
            run_id = f"reprocess__{doc['id']}"
            try:
                self.airflow.trigger(pid, run_id)
            except Exception as ex:                                   # noqa: BLE001  (its schedule does it)
                self.log(f"loads: {pid} not started for the reload asked at {doc.get('requested_at')} "
                         f"({type(ex).__name__}: {ex}); its next run does it")
                continue
            from .runtime import incremental as INC
            INC.mark_started(self.ws.state / "internal" / "backfill", pid, doc["id"], run_id)
            started.append((pid, run_id))
            self.log(f"loads: {pid} run {run_id} started for the reload asked at {doc.get('requested_at')} "
                     f"by {doc.get('by') or 'a person'}")
        return started

    def _run_after_release(self, pipeline_id: str) -> str | None:
        return self._start_run(pipeline_id, "released", "its next scheduled run loads the released rows")

    def _start_run(self, pipeline_id: str, why: str, otherwise: str) -> str | None:
        """Start a load through Airflow now; None (logged) when Airflow does not take it."""
        run_id = f"{why}__" + dt.datetime.now().strftime("%Y%m%dT%H%M%S")
        try:
            self.airflow.trigger(pipeline_id, run_id)
            return run_id
        except Exception as ex:                                       # noqa: BLE001  (its schedule does it)
            self.log(f"loads: {pipeline_id} not started ({why}; {type(ex).__name__}: {ex}); {otherwise}")
            return None

    def submit_pipeline_job(self, body: dict) -> dict:
        from .dashboard.jobs import Refused
        action, pid = str(body.get("action") or ""), str(body.get("pipeline_id") or "")
        try:
            if action == "remove":
                jid = self.jobs.submit_remove(pid)
            elif action == "orchestrate":
                jid = self.jobs.submit_orchestrate(pid)
            elif action in ("generate", "replace", "convert"):
                saved, self.jobs.cfg.channel = self.jobs.cfg.channel, str(body.get("channel") or "cli")
                try:
                    if action == "convert" and body.get("approve"):
                        jid = self.jobs.submit_switch(str(body["approve"]))
                    else:
                        jid = self.jobs.submit({"pipeline_id": [pid], "source": list(body.get("sources") or []),
                                                "prompt": [str(body.get("prompt") or "")],
                                                "pipeline_kind": [str(body.get("pipeline_kind") or "")],
                                                "convert": ["1" if action == "convert" else ""],
                                                "reuse": [str(body.get("reuse") or "")],
                                                "back": [str(body.get("back") or "")]},
                                               kind="replace" if action == "convert" else action)
                finally:
                    self.jobs.cfg.channel = saved
            else:
                return {"refused": [f"unknown action {action!r}"]}
        except Refused as ex:
            return {"refused": list(ex.args[0])}
        return {"job_id": jid, "job_dir": str(self.jobs.job_dir(jid))}

    def checked(self) -> dict:
        """What every page's frame needs of the service, cheaply: when it last checked, and how often
        it checks (the "Checked ... ago" pill, brief X2). One read of the meta table."""
        return {"detection": {"interval_minutes": detection_interval(self.ws),
                              "last_pass_at": self.store.meta("last_pass_at") or None}}

    def status(self) -> dict:
        s = self.store
        by_status = {r["status"]: r["n"] for r in s.query("SELECT status, COUNT(*) n FROM incidents GROUP BY status")}
        waiting = [{"job_id": j["job_id"], "kind": j["kind"], "status": j["status"], "attempts": j["attempts"],
                    "created_at": j["created_at"], "what": j["payload"].get("pipeline_id") or ""}
                   for j in s.jobs(status=("queued", "running"))]
        try:
            stats = json.loads(s.meta("last_pass_stats", "{}"))
        except ValueError:
            stats = {}
        return {
            "pid": os.getpid(), "port": self.port, "started_at": self.started_at, "workspace": str(self.ws.root),
            "parts": {"dashboard": f"http://localhost:{self.port}", "internal_api": "/internal (token)",
                      "worker": {"agent_jobs": self.worker.agent_jobs, "running": dict(self.worker.running)},
                      "alerts": self.alerts_note,
                      "airflow_poller": {k: self.poller.get(k) for k in ("last_ok_at", "error", "down")}},
            "queue": {"counts": s.queue_summary(), "open": waiting},
            "clock": self.clock().to_doc(),
            "arrivals_deciding": self.arrivals_deciding,
            "detection": {"interval_minutes": detection_interval(self.ws),
                          "trigger_on_ready": self.trigger_on_ready,
                          "arriving": {rel: {"source_id": sid, **r.to_doc()}
                                       for rel, (sid, r) in sorted(self.watcher.arriving.items())},
                          "triggered_runs": [latency(r) for r in self.triggers[-5:]],
                          "loads_on_arrival": bool(self.ws.loads.get("on_arrival", True)),
                          "loads_started": [r for r in self.loads[-8:]], "last_pass_at": s.meta("last_pass_at") or None,
                          "last_pass_as_of": s.meta("last_pass_as_of") or None, "last_pass": stats},
            "incidents": {"by_status": by_status,
                          "needs_human": s.query("SELECT COUNT(*) n FROM incidents WHERE needs_human=1 "
                                                 "AND status<>'resolved'")[0]["n"],
                          "backlog": s.query("SELECT COUNT(*) n FROM incidents WHERE backlog=1 "
                                             "AND status<>'resolved'")[0]["n"]},
            "dags": self.poller["dags"],
            "beats": {k: dt.datetime.fromtimestamp(v).isoformat(timespec="seconds") for k, v in sorted(self.beats.items())},
            "restarted_itself": last_restart(self.ws),
        }

    # ------------------------------------------------------------------ files becoming ready
    def watch_files(self) -> dict | None:
        """One look at the data root. When a batch of files has become ready, ask Airflow to run the
        detection pass now; returns that run's record."""
        batch = self.watcher.poll()
        if not batch or not self.trigger_on_ready:
            return None
        return self.trigger_detection(batch, dict(getattr(self.watcher, "batch_ready_at", {})),
                                      removed=set(getattr(self.watcher, "batch_removed", ())))

    def _watch_loop(self) -> None:
        """Look every `detection.watch_seconds`; while a file is arriving or a batch is waiting to be
        released, look four times as often, so readiness is noticed within a fraction of a second."""
        idle = max(0.2, float(self.ws.detection.get("watch_seconds", 2)))
        while not self._stop.is_set():
            try:
                if share_thresholds(self.ws.root):
                    self.log("thresholds.yaml has changed: the next check and the next load use it")
                self.watch_files()
            except Exception as ex:                                   # noqa: BLE001  (a part never ends the service)
                self.log(f"file-watcher: {type(ex).__name__}: {ex}")
            self.beats["file-watcher"] = time.time()
            busy = bool(self.watcher.arriving or self.watcher.pending)
            self._stop.wait(idle / 4 if busy else idle)

    def trigger_detection(self, files: list, ready_at: dict | None = None, removed=()) -> dict:
        now = time.time()
        run_id = "ready__" + dt.datetime.fromtimestamp(now).strftime("%Y%m%dT%H%M%S") + f"_{int(now * 1000) % 1000:03d}"
        times = [t for t in (ready_at or {}).values() if t] or [now]
        rec = {"run_id": run_id, "files": list(files), "first_ready_at": min(times), "ready_at": max(times),
               "noticed_at": now, "accepted_at": None, "plan_at": None, "report_at": None, "summary": None,
               "error": None, "removed": sorted(removed)}
        with self._trig_lock:
            self.triggers = (self.triggers + [rec])[-50:]
        try:
            self.airflow.trigger_detection(run_id)
            rec["accepted_at"] = time.time()
            gone = f", {len(rec['removed'])} of them removed" if rec["removed"] else ""
            self.log(f"detection: {len(files)} file(s) ready or changed{gone} ({', '.join(files[:3])}"
                     f"{' ...' if len(files) > 3 else ''}); Airflow run {run_id} requested")
        except Exception as ex:                                       # noqa: BLE001  (the timed pass is the safety net)
            rec["error"] = f"{type(ex).__name__}: {ex}"[:300]
            self.log(f"detection: could not trigger a run for {len(files)} ready file(s) ({rec['error']}); "
                     "the timed pass will pick them up")
        self._save_triggers()
        return rec

    # ------------------------------------------------------------------ load on arrival
    @contextlib.contextmanager
    def deciding_arrivals(self):
        """Around one detection report: applying it and starting the loads of the files it saw."""
        with self._trig_lock:
            self.arrivals_deciding += 1
        try:
            yield
        finally:
            with self._trig_lock:
                self.arrivals_deciding -= 1

    def follow_waiting(self, result: dict) -> threading.Thread | None:
        """After a detection pass that saw new files: every change that waits for approval and would set rows aside is held
        against them too, so its page says what the same rule does to them (brief AC2, stage 3). Beside the loads, which
        never wait for it."""
        if not any(u.get("cause") in ("new", "data") for u in result.get("units") or []):
            return None
        from .healing import consequences as CQ
        from .healing.proposals import list_proposals
        from .healing.verdict import READY, TRIED

        def go():
            with self._following:                         # one at a time; the files are listed anew each time
                try:
                    CQ.follow(self.settings, [p["proposal_id"] for p in list_proposals(self.settings) if p.get("status") in (READY, TRIED)])
                except Exception as ex:                   # noqa: BLE001  (figures for a page; nothing waits for them)
                    self.log(f"changes that wait: {type(ex).__name__}: {ex}")
        t = threading.Thread(target=go, name="follow-waiting", daemon=True)
        t.start()
        return t

    def load_arrivals(self, result: dict) -> list:
        """After a detection pass is applied: every pipeline that consumes a source whose new or
        changed files the pass evaluated is run now, through Airflow, unless its load is held. One
        run per pipeline per pass, however many files arrived together (also when the files are back
        to what the table holds but the latest run was started for other content of them: a
        delivery that failed to load and was then corrected); none while a run that will
        read the same files is still queued, and none while a run this service started for exactly
        these files (the same content) is still executing. The pipeline's own schedule stays as the
        safety net."""
        from .lifecycle import source_pipelines
        from .runtime import holds as H
        if not self.ws.loads.get("on_arrival", True):
            return []
        from .runtime import incremental as INC
        ready: dict = {}                                  # source -> {file: digest} the pass evaluated, ready files only
        for u in result.get("units") or []:
            if u.get("cause") in ("new", "data"):
                for rel, sha in (u.get("evidence") or {}).items():
                    if isinstance(sha, str) and len(sha) == 40:
                        ready.setdefault(u["source_id"], {})[rel.split("#", 1)[0]] = sha
        if not ready:
            return []
        pipes_of = source_pipelines(self.ws.contracts)
        wanted: dict = {}
        for s in sorted(ready):
            for pid in pipes_of.get(s, []):
                if pid not in wanted:
                    wanted[pid] = []
                    wanted[pid + "\0"] = INC.loaded_digests(self.ws.warehouse, pid)
                loaded = wanted[pid + "\0"]
                if loaded is None or any(loaded.get((s, rel)) != sha for rel, sha in ready[s].items()):
                    wanted[pid].append(s)                 # something the table was not loaded from
                elif self._last_started_for_other(pid, s, ready[s]):
                    wanted[pid].append(s)                 # the latest run read what is no longer there
        wanted = {pid: srcs for pid, srcs in wanted.items() if not pid.endswith("\0") and srcs}
        held = H.read(self.life.holds_path)
        now = time.time()
        stamp = dt.datetime.fromtimestamp(now).strftime("%Y%m%dT%H%M%S") + f"_{int(now * 1000) % 1000:03d}"
        det = next((r for r in self.triggers if r["run_id"] == result.get("run_id")), None) or {}
        out = []
        for pid, srcs in sorted(wanted.items()):
            files = {s: dict(ready[s]) for s in srcs}     # what a run started now is started for
            rec = {"pipeline_id": pid, "sources": srcs, "run_id": None, "detection_run_id": result.get("run_id"),
                   "files_ready_at": det.get("ready_at"), "pass_reported_at": now, "requested_at": None,
                   "accepted_at": None, "via": None, "skipped": None, "files": files}
            try:
                if not self.airflow.manageable(pid):
                    continue                              # not a pipeline of this workspace
                if held.get(pid):
                    rec["skipped"] = "held: " + H.reason(held[pid])[:200]
                elif (self.jobs.active() or {}).get("pipeline_id") == pid:
                    rec["skipped"] = "being generated or replaced"
                else:
                    info = (getattr(self.airflow, "quick_info", None) or self.airflow.dag_info)(pid)
                    active = getattr(self.airflow, "active_runs", lambda _p: [])(pid)
                    if not info or info.get("paused"):
                        rec["skipped"] = "not enabled in Airflow"
                    elif any(r.get("state") == "queued" for r in active):
                        rec["skipped"] = "a queued run will read these files"
                    elif (same := self._executing_for(pid, files, active)):
                        rec["skipped"] = f"run {same} is already executing for these files"
                    else:
                        rec["run_id"], rec["requested_at"] = f"arrival__{stamp}", time.time()
                        self.airflow.trigger(pid, rec["run_id"])
                        rec["accepted_at"] = time.time()
                        rec["via"] = getattr(self.airflow, "last_trigger_via", None)
            except Exception as ex:                                   # noqa: BLE001  (its schedule is the safety net)
                rec["run_id"], rec["skipped"] = None, f"could not be started: {type(ex).__name__}: {ex}"[:300]
            out.append(rec)
            self.log(f"loads: {pid} " + (f"not started ({rec['skipped']})" if rec["skipped"] else
                                         f"run {rec['run_id']} requested: new files of {', '.join(srcs)}"))
        with self._trig_lock:
            self.loads = (self.loads + out)[-100:]
        self._save_loads()
        return out

    def _last_started_for_other(self, pid: str, source: str, files: dict) -> bool:
        """Was the latest run this service started for the pipeline started for other content of
        one of these files? The table holds what the files hold now, so that run did not load (it
        failed, or is still going): the files were corrected since, and the pipeline is run again
        so that its latest run is one of the data as it is. Otherwise a failed load of a delivery
        that has been replaced would stay on record as the pipeline's state until its schedule."""
        with self._trig_lock:
            last = next((r for r in reversed(self.loads) if r.get("pipeline_id") == pid and r.get("run_id")), None)
        had = ((last or {}).get("files") or {}).get(source) or {}
        return any(rel in had and had[rel] != sha for rel, sha in files.items())

    def _executing_for(self, pid: str, files: dict, active: list) -> str | None:
        """The id of an executing run that this service started for exactly these files (every file
        with the same content), or None. A run somebody else started is never assumed to read them:
        it may have listed its files before they arrived."""
        running = {r.get("run_id") for r in active if r.get("state") == "running"}
        if not running:
            return None
        with self._trig_lock:
            mine = [r for r in self.loads if r.get("pipeline_id") == pid and r.get("run_id") in running]
        for r in reversed(mine):
            had = r.get("files") or {}
            if all((had.get(s) or {}).get(rel) == sha for s, per in files.items() for rel, sha in per.items()):
                return r["run_id"]
        return None

    def _saved_loads(self) -> list:
        """The loads the service before this one started: a file corrected while no service ran still differs
        from what the latest run read (brief X6: its failed load stayed on record until its schedule)."""
        try:
            got = json.loads((self.ws.state / "internal" / "loads.json").read_text())["loads"]
            return [{k: (dt.datetime.fromisoformat(v).timestamp() if k.endswith("_at") and isinstance(v, str) else v)
                     for k, v in r.items()} for r in got if isinstance(r, dict)][-100:]
        except (OSError, ValueError, KeyError, TypeError):
            return []

    def _save_loads(self) -> None:
        def iso(t):
            return dt.datetime.fromtimestamp(t).isoformat(timespec="milliseconds") if isinstance(t, (int, float)) else t
        try:
            path = self.ws.state / "internal" / "loads.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            with self._trig_lock:
                text = json.dumps({"loads": [{k: (iso(v) if k.endswith("_at") else v) for k, v in r.items()}
                                             for r in self.loads]}, indent=1)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(text)
            os.replace(tmp, path)
        except OSError:
            pass

    def note_run(self, run_id, key: str, **more) -> None:
        """A triggered detection run asked for its plan, or reported: note when (for the latency)."""
        if not run_id:
            return
        with self._trig_lock:
            rec = next((r for r in self.triggers if r["run_id"] == run_id), None)
            if rec is None:
                return
            rec[key] = time.time()
            rec.update({k: v for k, v in more.items() if v is not None})
        self._save_triggers()

    def _save_triggers(self) -> None:
        try:
            path = self.ws.state / "internal" / "triggers.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            with self._trig_lock:
                text = json.dumps({"triggers": [latency(r) for r in self.triggers]}, indent=1)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(text)
            os.replace(tmp, path)
        except OSError:
            pass

    # ------------------------------------------------------------------ which part is down
    def look_at_parts(self, airflow_ok: bool) -> None:
        """What of the stack is down, for Home (brief X5): the containers are asked only when the
        scheduler or the dashboards' server does not answer. ``poller["down"]``: {part: since when}, with
        "docker" alone when Docker itself does not run."""
        from .airflow import compose
        from .dashboards import grafana as GF
        if not compose.compose_file(self.ws).exists():
            self.poller["down"] = {}
            return
        try:
            g = GF.state_cached(self.ws)
            if airflow_ok and (g["up"] or not g["enabled"]):
                now = []
            elif not compose.docker_ready():
                now = ["docker"]
            else:
                now = [s for s, c in compose.looks(self.ws).items() if c["trouble"]]
        except Exception as ex:                           # noqa: BLE001  (a poll never fails on this)
            self.log(f"airflow-poller: could not look at the containers: {type(ex).__name__}: {ex}")
            return
        was, at = self.poller.get("down") or {}, dt.datetime.now().isoformat(timespec="seconds")
        self.poller["down"] = {s: was.get(s) or at for s in now}
        if set(was) != set(now):
            self.log("airflow-poller: " + (f"not running: {', '.join(now)}" if now else "every container runs again"))

    # ------------------------------------------------------------------ Airflow poller
    def poll_airflow(self) -> None:
        """One poll: refresh the DAG status, write the run-state snapshot, turn run-health findings
        into incidents (a failed run becomes an incident and a "pipeline broke" alert)."""
        from .dashboard.airflow import DETECTION_DAG, snapshot_doc, write_snapshot
        from .detection import config as C
        from .detection.checks.run_health import runtime_findings
        from .detection.manifest import load_manifests
        from .detection.watch import context_for
        ok, msg = self.airflow.is_available()
        self.look_at_parts(ok)
        if not ok:
            self.poller.update(error=msg)
            return
        dags = self.airflow.status_all()
        if (dags.get(DETECTION_DAG) or {}).get("paused"):
            # detection must stay scheduled while the service runs (a DAG paused in an earlier
            # session, or by hand in Airflow, would otherwise silently stop it)
            self.airflow.schedule_detection()
            dags[DETECTION_DAG]["paused"] = False
            self.log(f"airflow-poller: DAG {DETECTION_DAG} was paused; unpaused (detection stays scheduled)")
        self.airflow_status.put(dags)
        write_snapshot(dags, self.ws.airflow_snapshot)
        self.poller.update(last_ok_at=dt.datetime.now().isoformat(timespec="seconds"), error="",
                           dags={d: {"paused": bool(i.get("paused")), "active": bool(i.get("active", True)),
                                     "last_run_state": i.get("last_run_state"), "last_run_id": i.get("last_run_id"),
                                     "last_run_start": i.get("last_run_start")}
                                 for d, i in sorted(dags.items())})
        cfg = C.load_config(workspace=self.ws)
        ctx = context_for(self.ws, cfg)
        today = dt.date.today()                           # loads happen in wall-clock time, whatever the data clock
        from . import clock as CK
        ck = CK.load(self.ws.root)                        # what was due is judged on the workspace clock
        from .runtime import settle as SE
        stopped = []
        try:                                              # a run whose task was killed: Airflow's answer closes it
            stopped = SE.close_unfinished(self.ws.warehouse, self.airflow, log=self.log)
        except Exception as ex:                           # noqa: BLE001  (asked again at the next poll)
            self.log(f"airflow-poller: could not close unfinished runs: {type(ex).__name__}: {ex}")
        manifests = load_manifests(self.ws.contracts, cfg)
        latest = snapshot_doc(dags)["dags"]               # {pipeline: {"latest_run": {...}}}, what settle.py reads
        for m in manifests:                               # ... and one Airflow ran that left no record at all
            try:
                gone = SE.unrecorded(self.ws.warehouse, m.pipeline_id, latest.get(m.pipeline_id))
                if gone:
                    SE.record_unrecorded(self.ws.warehouse, gone, m.dest_table)
                    self.log(f"airflow-poller: {m.pipeline_id} {gone['run_id']}: {gone['error']}")
                    stopped.append(gone)
            except Exception as ex:                       # noqa: BLE001  (asked again at the next poll)
                self.log(f"airflow-poller: could not compare {m.pipeline_id}'s runs: {type(ex).__name__}: {ex}")
        for r in stopped:                                 # brief X4, 5.1: such a load is started again, in Airflow
            self.start_again(r, dags)
        try:                                              # ... also one that could not be then (its loads were held)
            tried = {r["run_id"] for r in stopped}
            for r in SE.still_to_start_again(self.ws.warehouse):
                if r["run_id"] not in tried:
                    self.start_again(r, dags)
            for r in SE.failed_for_good(self.ws.warehouse):   # brief X8: one that failed for good is tried again too
                self.start_again(r, dags)
        except Exception as ex:                           # noqa: BLE001  (asked again at the next poll)
            self.log(f"airflow-poller: could not look for loads to start again: {type(ex).__name__}: {ex}")
        for m in manifests:
            if (self.jobs.active() or {}).get("pipeline_id") == m.pipeline_id:
                continue                                  # being generated or replaced: its job judges that run
            if not isinstance(dags.get(m.pipeline_id), dict):
                continue                                  # Airflow does not know it (yet): nothing to judge
            found = runtime_findings(m, dags[m.pipeline_id], ctx, today, due=self._refresh_due(m, ck))
            if not any(f["check_id"] == "run_health.airflow_run_failed" for f in found):
                # a failed load followed at once by another run was never the latest one Airflow showed
                obs = SE.failed_load(self.ws.warehouse, m.pipeline_id, self.airflow,
                                     dags[m.pipeline_id].get("last_run_id"))
                if obs:
                    from .detection.config import resolve_severity
                    found.append({"source_id": f"airflow.{m.pipeline_id}", "check_id": "run_health.airflow_run_failed",
                                  "family": "run_health",
                                  "severity": resolve_severity(cfg, "run_health.airflow_run_failed"),
                                  "expected": {"latest_run_state": "success"}, "observed": obs,
                                  "files": [f"dag:{m.pipeline_id}"], "fingerprint": f"run:{obs['run_id']}"})
            for f in found:                               # a failed load says why, from the run record
                if f["check_id"] == "run_health.airflow_run_failed":
                    from .runtime import metadata as RM
                    words = RM.failure_words(self.ws.warehouse, m.pipeline_id, f["observed"].get("run_id"),
                                             log=lambda t: self.log("airflow-poller: " + t))
                    # brief X4, 4.2: each poll replaces the finding's evidence; when the record cannot be read
                    # this time, the reason recorded before for the SAME run is kept instead of being erased
                    words = words or self.life.recorded_text(m.pipeline_id, f["source_id"], f["check_id"],
                                                             f.get("fingerprint") or "")
                    if words:
                        f["observed"]["text"] = words
                    run = SE.run_of(self.ws.warehouse, m.pipeline_id, f["observed"].get("run_id"))
                    if run:
                        nxt = SE.next_try(self.ws.warehouse, run)
                        if dags[m.pipeline_id].get("paused"):
                            nxt["again"] = None               # nothing is started while it is paused
                        soon = float((cfg.get("loading") or {}).get("tell_after_minutes") or 0)
                        f["observed"].update(next_try=nxt["again"], same_answer=nxt["same"],
                                             settling=SE.within(run, nxt["again"], soon))
            from .dbt import ownclock as OC
            own = OC.finding(m.pipeline_id, self.ws.pipelines / m.pipeline_id)     # a model on the warehouse's clock
            from .dbt import compare as CP
            try:                                              # the last load's proof, or a full comparison since
                off = CP.finding(self.ws.warehouse, m.pipeline_id, m.dest_table)
            except Exception as ex:                           # noqa: BLE001  (asked again at the next poll)
                self.log(f"airflow-poller: {m.pipeline_id}'s last proof could not be read: {type(ex).__name__}: {ex}")
                off = None
            from .dbt import unfit as UF
            try:                                              # what only the engine could not read (dbt/unfit.py)
                mine = [s.source_id for s in m.sources]
                unfit = UF.finding(self.ws.warehouse, m.pipeline_id, m.dest_table, mine, told=self._told_of_types(mine))
            except Exception as ex:                           # noqa: BLE001  (asked again at the next poll)
                self.log(f"airflow-poller: the values of {m.pipeline_id} that could not be read are not known now: {type(ex).__name__}: {ex}")
                unfit = None
            from . import normal as N
            from .detection.config import source_config
            from .dbt import derived as DV
            try:                                              # the figures the table works out (dbt/derived.py)
                results = DV.findings(self.ws.warehouse, m.pipeline_id, m.dest_table, source_config(cfg, m.pipeline_id),
                                      N.fine(self.ws.root).get(f"warehouse.{m.dest_table}") or ())
            except Exception as ex:                           # noqa: BLE001  (asked again at the next poll)
                self.log(f"airflow-poller: the figures of {m.pipeline_id} are not known now: {type(ex).__name__}: {ex}")
                results = []
            from . import assumed as ASM
            from .contracts import shared as SH
            try:                                              # rows that break a rule nobody confirmed (assumed.py)
                results += ASM.findings(self.ws.warehouse, m.pipeline_id, m.dest_table, SH.load(Path(self.ws.contracts) / f"{m.pipeline_id}.yaml") or {},
                                        source_config(cfg, m.pipeline_id), N.fine(self.ws.root).get(f"warehouse.{m.dest_table}") or ())
            except Exception as ex:                           # noqa: BLE001  (asked again at the next poll)
                self.log(f"airflow-poller: the assumed rules of {m.pipeline_id} are not known now: {type(ex).__name__}: {ex}")
            from .dashboards import agent as DAG
            charts = DAG.findings(self.ws.root, m.dest_table)
            self.life.apply_run_health(m.pipeline_id, found + [f for f in (own, off, unfit) if f] + results + charts,
                                       over=self._load_again_fine(m.pipeline_id, dags[m.pipeline_id]),
                                       sources=(f"airflow.{m.pipeline_id}", f"warehouse.{m.dest_table}",
                                                OC.SOURCE_PREFIX + m.pipeline_id))
        self.deliver_alerts()

    def _told_of_types(self, sources: list) -> set:
        """The sources whose own finding about values of another type is open, or was answered by a person."""
        from . import normal as N
        from . import state as S
        got = self.store.query("SELECT DISTINCT source_id FROM incidents WHERE check_id LIKE 'schema.type_change%' AND status<>?",
                               (S.RESOLVED,))
        answered = {str(x.get("source")) for x in N.active(self.ws.root).values() if str(x.get("check_id") or "").startswith("schema.type_change")}
        return ({r["source_id"] for r in got} | answered) & set(sources)

    def _load_again_fine(self, pid: str, dag: dict):
        """For ``apply_run_health``: given the id of a failed run, what shows that a later load of the same table
        has succeeded, in words, or "" while nothing does (the finding stays open then, whatever else arrived)."""
        from .runtime import settle as SE

        def over(run_id: str, since: str = "") -> str:
            try:
                if since or SE.run_of(self.ws.warehouse, pid, run_id):
                    run = SE.loaded_since(self.ws.warehouse, pid, run_id, since)
                    return f"the load that began at {run['started_at']} succeeded" if run else ""
            except Exception as ex:                       # noqa: BLE001  (asked again at the next poll)
                self.log(f"airflow-poller: {pid}'s later loads could not be read: {type(ex).__name__}: {ex}")
                return ""
            # Airflow's run left no record of its own: Airflow's answer about a later run is the evidence
            if dag.get("last_run_state") == "success" and dag.get("last_run_id") not in (None, run_id):
                return f"Airflow's run {dag['last_run_id']} succeeded"
            return ""
        return over

    def start_again(self, r: dict, dags: dict) -> str | None:
        """A load Airflow calls finished, of which this system holds no complete record (its task was
        stopped part-way, or before it wrote anything), or that failed for good for a reason that may
        pass: it is started again THROUGH AIRFLOW, once, when it is due (settle.py ``again_at``: a
        stopped one at once), and the closed run says so (Activity shows it). Not when a later run of the pipeline has started
        (that one reads the same files), while it is held, being generated, paused, or another run is
        queued or running. Returns the new run's id, or None with the reason logged."""
        from .runtime import holds as H
        from .runtime import settle as SE
        pid, rid = r["pipeline_id"], r["run_id"]
        why = ""
        if SE.newer_run(self.ws.warehouse, pid, rid):
            why = "a later run has started"
        elif H.read(self.life.holds_path).get(pid):
            why = "its loads are held"
        elif (self.jobs.active() or {}).get("pipeline_id") == pid:
            why = "it is being generated or replaced"
        elif (dags.get(pid) or {}).get("paused"):
            why = "it is paused in Airflow"
        elif any(x.get("state") in ("queued", "running")
                 for x in getattr(self.airflow, "active_runs", lambda _p: [])(pid)):
            why = "another run of it is queued or running"
        else:
            why = self._not_due(r)
        if why:
            if self._not_again.get(pid) != (rid, why):    # asked at every poll, said once
                self.log(f"airflow-poller: {pid} {rid} is not started again: {why}")
                self._not_again[pid] = (rid, why)
            return None
        now = time.time()
        new = "rerun__" + dt.datetime.fromtimestamp(now).strftime("%Y%m%dT%H%M%S") + f"_{int(now * 1000) % 1000:03d}"
        try:
            self.airflow.trigger(pid, new)
        except Exception as ex:                           # noqa: BLE001  (its schedule is the safety net)
            self.log(f"airflow-poller: could not start {pid} again: {type(ex).__name__}: {ex}")
            return None
        SE.started_again(self.ws.warehouse, r, new)
        rec = {"pipeline_id": pid, "sources": [], "run_id": new, "requested_at": now, "accepted_at": time.time(),
               "via": getattr(self.airflow, "last_trigger_via", None), "skipped": None, "files": {},
               "again_for": rid}
        with self._trig_lock:
            self.loads = (self.loads + [rec])[-100:]
        self._save_loads()
        how = "was stopped part-way" if SE.STOPPED_WORDS in str(r.get("error")) or SE.NO_RECORD_WORDS in str(
            r.get("error")) else "failed"
        self.log(f"loads: {pid} run {new} requested: the load {rid} {how} and is started again")
        return new

    def _not_due(self, r: dict) -> str:
        """Why this failed load is not tried again now ("" when it is due)."""
        from .runtime import settle as SE
        n = self._times_again(r["run_id"], 20)
        at = SE.again_at(r, n)
        stopped = SE.STOPPED_WORDS in str(r.get("error")) or SE.NO_RECORD_WORDS in str(r.get("error"))
        before = f"it was started again {n} times in a row and " + ("stopped" if stopped else "failed") + " each time; "
        if at is None:
            return ("the same files would fail the same way: it runs again when a file, a rule or the pipeline changes"
                    if not stopped and SE.same_answer(r.get("error")) else before + "its schedule goes on")
        if at > dt.datetime.now(dt.timezone.utc):
            return (before if n else "") + f"it is tried again after {at.astimezone():%d %B %H:%M}"
        return ""

    def _times_again(self, run_id: str, limit: int = AGAIN_LIMIT) -> int:
        """How many starts-again in a row led to this run (0: Airflow's schedule or a person started it), from
        what this service started and, for what an earlier one did, from the record."""
        from .runtime import settle as SE
        with self._trig_lock:
            mine = {r.get("run_id"): r.get("again_for") for r in self.loads}
        n = 0
        while n < limit and (before := mine.get(run_id) or SE.came_from(self.ws.warehouse, run_id)):
            n, run_id = n + 1, before
        return n

    def _refresh_due(self, m, ck):
        """When pipeline ``m``'s table was really due a refresh (detection/refresh_due.py): its
        sources' schedules on the workspace clock ``ck`` and its own Airflow schedule."""
        from .detection.refresh_due import refresh_due
        from .runtime.dag import orchestration
        try:
            schedule = orchestration(m.pipeline_id, self.ws.contracts).get("schedule")
        except Exception:                                 # noqa: BLE001  (no orchestration: data rule only)
            schedule = None
        return lambda grace: refresh_due(m, schedule, ck, self.ws.timezone, grace)

    def keep_storage(self) -> dict | None:
        """A table the storage removed (it expired) is loaded again by its pipeline (storage/keep.py)."""
        from .runtime import holds as H
        from .runtime.storage import connect as CN
        from .runtime.storage import keep
        CN.refresh_query_use(self.ws)                      # what queries cost this month (the Storage card)
        return keep.tick(self.ws, self.airflow, log=self.log, held=H.read(self.life.holds_path))

    def _every(self, name: str, seconds, fn, first: float = 0.0) -> None:
        """Run ``fn`` again and again; ``seconds`` between two rounds (a number, or what gives it after each)."""
        def loop():
            self._stop.wait(first)
            while not self._stop.is_set():
                try:
                    fn()
                except Exception as ex:                               # noqa: BLE001  (a part never ends the service)
                    self.log(f"{name}: {type(ex).__name__}: {ex}")
                self.beats[name] = time.time()
                self._stop.wait(seconds() if callable(seconds) else seconds)
        self.beats.setdefault(name, time.time())
        threading.Thread(target=loop, name=name, daemon=True).start()

    # ------------------------------------------------------------------ run
    def start(self, background: bool = True) -> None:
        """Bind the server and start the parts. ``background=False`` (tests) starts no thread: the
        caller serves the server and drives the worker and the pollers itself."""
        from .dashboard.server import make_server
        raise_open_file_limit(self.log)
        if not self.store.meta("setaside:since"):         # rows set aside from now on are reported at once
            from .state import now_iso
            self.store.set_meta("setaside:since", now_iso())
        self.srv = make_server(self.paths, self.settings, self.port, jobs=self.jobs,
                               airflow_status=self.airflow_status, service=self)
        self.port = self.srv.server_address[1]
        if self.port != self.ws.dashboard_port:           # an explicit --port: tell the container where we listen
            from . import internal_api
            internal_api.ensure(self.ws, self.port)
        if background:
            self.worker.start()
            poll = float(self.ws.airflow.get("poll_seconds", 30))      # until it has answered once: looked for more often
            self._every("airflow-poller", lambda: poll if self.poller.get("last_ok_at") else min(poll, 5.0), self.poll_airflow)
            threading.Thread(target=self._watch_loop, name="file-watcher", daemon=True).start()
            self._every("alerts", float(self.ws.alerts.get("scan_seconds") or 30), self.deliver_alerts, first=2.0)
            self._every("storage-keeper", float((self.ws.cfg.get("storage") or {}).get("keep_seconds") or 300),
                        self.keep_storage, first=20.0)
            from .runtime.storage import watch as W
            self._every("warehouse-checks", W.settings(self.ws)["every_minutes"] * 60, self.warehouse_tick, first=30.0)
            self.watchdog = Watchdog(self.port, self._unanswering, log=self.log)
            threading.Thread(target=self.watchdog.run, args=(self._stop,), name="watchdog", daemon=True).start()
            threading.Thread(target=self._warm_pages, name="page-warmup", daemon=True).start()
            threading.Thread(target=self.redraw_dashboards, name="dashboards", daemon=True).start()
        else:
            self.worker.recover()
        info = {"pid": os.getpid(), "port": self.port, "workspace": str(self.ws.root), "started_at": self.started_at}
        self.ws.service_file.write_text(json.dumps(info))
        if background:
            try:                                          # a build the last service was in the middle of goes on
                if self.setup_flow().resume():
                    self.log("setup: the build that was under way goes on")
            except Exception as ex:                       # noqa: BLE001
                self.log(f"setup: the build under way was not resumed ({type(ex).__name__}: {ex})")

    # ------------------------------------------------------------------ the setup conversation
    setup_agent_argv = None                # a test puts a stand-in for the setup agent here
    restart_requested = False

    def setup_flow(self):
        """The setup conversation of this workspace (setup/flow.py), one per service."""
        if getattr(self, "_setup", None) is None:
            from .setup.flow import Setup
            self._setup = Setup(self.ws, jobs=self.jobs, service=self, agent_argv=self.setup_agent_argv)
        return self._setup

    def redraw_dashboards(self) -> int:
        """The live dashboards' Grafana files are there, as they were accepted (a lost one is put back)."""
        try:
            from .dashboards import agent as DA
            return DA.republish_all(self.ws.root)
        except Exception as ex:                                        # noqa: BLE001
            self.log(f"dashboards: not drawn again ({type(ex).__name__}: {ex})")
            return 0

    def _warm_pages(self):
        """Read what the pages show once, in the background, so the first person to open a page does
        not wait for the first gathering (page speed only: nothing is checked, loaded or changed)."""
        try:
            from .dashboard.ui import model as UM
            from .dashboard.ui import kit as K
            K.CURRENT.set(self.paths)
            UM.world(self.paths)
        except Exception as ex:                                        # noqa: BLE001
            self.log(f"page warm-up skipped: {type(ex).__name__}: {ex}")
        try:                                                           # then kept ready while records change
            from .dashboard.ui import model as UM
            UM.keep_fresh(self.paths, self._stop, log=self.log)
        except Exception as ex:                                        # noqa: BLE001
            self.log(f"page records kept fresh: stopped: {type(ex).__name__}: {ex}")

    def _unanswering(self, why: str) -> None:
        """The watchdog found that the dashboard no longer answers: start again on its own, and
        leave a note that Home shows (a person must know the system stopped, even briefly)."""
        self.log(f"watchdog: the dashboard does not answer ({why}); the service starts again by itself")
        record_restart(self.ws, why)
        self.request_restart()

        def force():                       # serve_forever did not end: start again without it
            if not self._stop.wait(60):
                self.log("watchdog: the server did not stop within 60 s; starting again now")
                try:
                    self.stop()
                finally:
                    _exec_again(self.ws, self.port)
        threading.Thread(target=force, name="watchdog-force", daemon=True).start()

    def request_restart(self) -> None:
        """Stop serving so that the process starts again with what workspace.yaml says now (a new
        data folder or storage is read by a fresh service only). ``run_service`` does the restart."""
        self.restart_requested = True
        if self.srv is not None:
            threading.Thread(target=self.srv.shutdown, name="restart", daemon=True).start()

    def stop(self) -> None:
        self._stop.set()
        self.worker.stop()
        if self.srv is not None:
            self.srv.server_close()
        try:
            if json.loads(self.ws.service_file.read_text()).get("pid") == os.getpid():
                self.ws.service_file.unlink()
        except (OSError, ValueError):
            pass


def latency(rec: dict) -> dict:
    """A triggered run's record with its times as text and the seconds each stage took:
    watching (ready -> noticed and released from coalescing), triggering (the request to Airflow),
    scheduling (Airflow: accepted -> the task asks for its plan), the pass (plan -> report applied)."""
    def iso(t):
        return dt.datetime.fromtimestamp(t).isoformat(timespec="milliseconds") if t else None

    def gap(a, b):
        return round(rec[b] - rec[a], 2) if rec.get(a) and rec.get(b) else None
    out = {k: (iso(v) if k.endswith("_at") and isinstance(v, (int, float)) else v) for k, v in rec.items()}
    out["seconds"] = {"watching": gap("ready_at", "noticed_at"), "triggering": gap("noticed_at", "accepted_at"),
                      "airflow_scheduling": gap("accepted_at", "plan_at"), "pass": gap("plan_at", "report_at"),
                      "ready_to_recorded": gap("ready_at", "report_at")}
    return out


def detection_interval(ws) -> float:
    """Minutes between detection passes (workspace.yaml `detection: {interval_minutes: N}`, default 15); files that become ready start a pass at once."""
    try:
        return max(0.25, float((ws.cfg.get("detection") or {}).get("interval_minutes", 15)))
    except (TypeError, ValueError):
        return 15.0


def run_service(ws, port: int | None = None, log=print) -> int:
    svc = Service(ws, port, log=log)
    svc.start()
    ck = svc.clock()
    log(f"dashboard: http://localhost:{svc.port}   (internal API on the same port, token in state/internal/)")
    log(f"worker:    {svc.worker.agent_jobs} agent job(s) at a time; queue {svc.store.queue_summary()}")
    log(f"alerts:    {svc.alerts_note}")
    log(f"clock:     {ck.describe()}")
    log(f"detection: in Airflow (DAG detection_watch): when a file is ready"
        f"{'' if svc.trigger_on_ready else ' (off)'} and every {detection_interval(ws):g} min; "
        f"data root {ws.data_root}  ->  warehouse {ws.warehouse}")

    def _term(*_):
        raise KeyboardInterrupt
    try:
        signal.signal(signal.SIGTERM, _term)
    except ValueError:                                                # not the main thread (tests)
        pass
    try:
        svc.srv.serve_forever()
    except KeyboardInterrupt:
        log("\nstopping the service (Airflow keeps running; `pa down` stops it)")
    finally:
        svc.stop()
        log("service stopped")
    if svc.restart_requested:                             # the same process, started again: same pid, same terminal
        log("service: starting again")
        _exec_again(ws, svc.port)
    return 0


def _exec_again(ws, port: int) -> None:
    import sys
    repo = str(Path(__file__).resolve().parent.parent)
    os.environ["PYTHONPATH"] = repo + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else "")
    os.environ["PYTHONUNBUFFERED"] = "1"
    os.execv(sys.executable, [sys.executable, "-m", "pipeline_agent", "--workspace", str(ws.root), "up",
                              "--service-only", "--port", str(port)])


# ------------------------------------------------------------------ staying up (brief X1, F1/F2)
OPEN_FILES_WANTED = 8192


def raise_open_file_limit(log=print) -> int:
    """macOS gives a process 256 open files. The service keeps many (databases, logs, sockets of
    the pages being served); raise its own soft limit as far as the hard limit allows."""
    try:
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        want = OPEN_FILES_WANTED if hard == resource.RLIM_INFINITY else min(OPEN_FILES_WANTED, hard)
        if soft != resource.RLIM_INFINITY and soft < want:
            resource.setrlimit(resource.RLIMIT_NOFILE, (want, hard))
            return want
        return soft
    except (ImportError, ValueError, OSError) as ex:
        log(f"open-file limit not raised: {ex}")
        return -1


class Watchdog:
    """Asks the service's own dashboard, every ``every_s``, for /__alive (answered before any page
    work). After ``misses`` failures in a row it calls ``on_dead(why)`` once: the service then starts
    again by itself. A failure is anything but a quick 200: refused, reset, timed out, or no file
    left to open the connection with."""

    def __init__(self, port: int, on_dead, every_s: float = 30.0, misses: int = 3, timeout_s: float = 10.0,
                 log=print, probe=None):
        self.port, self.on_dead, self.every_s, self.misses, self.timeout_s = port, on_dead, every_s, misses, timeout_s
        self.log = log
        self.probe = probe or self._probe
        self.failed = 0
        self.fired = False

    def _probe(self) -> None:
        import urllib.request
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/__alive", timeout=self.timeout_s) as r:
            if r.status != 200:
                raise OSError(f"answered {r.status}")

    def check(self) -> bool:
        """One look; True when the dashboard answered."""
        try:
            self.probe()
        except Exception as ex:                                       # noqa: BLE001
            self.failed += 1
            why = f"{type(ex).__name__}: {ex}"
            self.log(f"watchdog: no answer ({self.failed} of {self.misses}): {why}")
            if self.failed >= self.misses and not self.fired:
                self.fired = True
                self.on_dead(why)
            return False
        self.failed = 0
        return True

    def run(self, stop: threading.Event) -> None:
        stop.wait(self.every_s)
        while not stop.is_set() and not self.fired:
            self.check()
            stop.wait(self.every_s)


def _restarts_file(ws) -> Path:
    return Path(ws.root) / "state" / "service_restarts.jsonl"


def record_restart(ws, why: str) -> None:
    try:
        with open(_restarts_file(ws), "a") as f:
            f.write(json.dumps({"at": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
                                "why": why[:300]}) + "\n")
    except OSError:
        pass


def last_restart(ws, within_h: float = 24) -> dict | None:
    """The latest time the service started again by itself, if it was within ``within_h`` hours."""
    try:
        lines = _restarts_file(ws).read_text().splitlines()
        doc = json.loads(lines[-1])
        at = dt.datetime.fromisoformat(doc["at"])
    except (OSError, ValueError, KeyError, IndexError):
        return None
    if (dt.datetime.now().astimezone() - at).total_seconds() > within_h * 3600:
        return None
    return doc


def _born_after(pid: int, when: float) -> bool:
    """Did this process start after ``when``? Then it is not the one a record written at ``when`` names:
    the computer restarted and another program has the number now."""
    import subprocess
    try:
        p = subprocess.run(["ps", "-o", "lstart=", "-p", str(pid)], capture_output=True, text=True, timeout=10,
                           env={**os.environ, "LC_ALL": "C"})
        return time.mktime(time.strptime(p.stdout.strip(), "%a %b %d %H:%M:%S %Y")) > when + 5
    except (OSError, ValueError, OverflowError, subprocess.SubprocessError):
        return False                                      # cannot tell: the record is believed


def service_state(ws) -> dict | None:
    """The running service recorded in <ws>/state/service.json, if its process is alive."""
    try:
        info = json.loads(ws.service_file.read_text())
        os.kill(int(info["pid"]), 0)
        return None if _born_after(int(info["pid"]), ws.service_file.stat().st_mtime) else info
    except (OSError, ValueError, KeyError, TypeError):
        return None


def wait_for_service(ws, pid: int | None = None, timeout: float = 60) -> dict | None:
    """Until the service answers its internal API (after `pa up --detach`)."""
    from .internal_api import ApiError, Client
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        info = service_state(ws)
        if info and (pid is None or info["pid"] == pid):
            try:
                return Client.for_workspace(ws, timeout=5).get("/internal/status")
            except ApiError:
                pass
        time.sleep(0.5)
    return None


INCIDENT_ACTIONS = ("fine", "load_again", "set_files_aside", "heal_this", "confirm", "release", "resolve", "close", "load_column", "ignore_column", "rebuild_table",
                    "meant_table", "leave_out", "reopen", "close_case", "ignore_columns", "rule_right", "rule_gone")


def _rows_said(rows: list) -> str:
    return f"row{'' if len(rows) == 1 else 's'} {', '.join(str(r) for r in rows[:10])}{' and more' if len(rows) > 10 else ''}"


REQUEST_GRACE_S = 180      # who asks for a reload starts it; the service steps in only after this


def pending_requests(ws, older_than_s: float = 0) -> dict:
    """{pipeline: request} for every reload request no run has answered or begun to answer: its
    pipeline's record has not taken it, and no run of the pipeline started after it was asked."""
    import datetime as dt
    folder = ws.state / "internal" / "backfill"
    if not folder.is_dir():
        return {}
    asked = {}
    for f in sorted(folder.glob("*.json")):
        try:
            doc = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        if isinstance(doc, dict) and doc.get("id") and doc.get("requested_at") and not doc.get("started_run"):
            asked[f.stem] = doc
    if not asked:
        return {}

    def q(con):
        names = {r[0] for r in con.execute("SELECT name FROM sqlite_master")}
        taken = dict(con.execute("SELECT pipeline_id, request_id FROM _pa_load_state")) \
            if "_pa_load_state" in names else {}
        began = dict(con.execute("SELECT pipeline_id, MAX(started_at) FROM _pa_runs GROUP BY pipeline_id")) \
            if "_pa_runs" in names else {}
        return taken, began
    taken, began = ws.storage.read(q, timeout_s=30)
    out = {}
    for pid, doc in asked.items():
        if taken.get(pid) == doc["id"]:
            continue
        when = dt.datetime.fromisoformat(doc["requested_at"])
        when = (when if when.tzinfo else when.astimezone()).astimezone(dt.timezone.utc)
        if (dt.datetime.now(dt.timezone.utc) - when).total_seconds() < older_than_s:
            continue                                                  # just asked: its asker is starting it
        last = began.get(pid)
        if last and dt.datetime.fromisoformat(last).astimezone(dt.timezone.utc) > when:
            continue
        out[pid] = doc
    return out


def start_rebuild(ws_root, pipeline_id: str, decided: dict, trigger=None) -> str | None:
    """A full load of the pipeline from its sources: asked for (``pa pipelines backfill`` of every
    period, recorded with who chose it) and started when ``trigger`` can start a run."""
    from pathlib import Path

    from .runtime import incremental as INC
    if ws_root is None:
        raise ValueError("no workspace: a rebuild is asked for in the workspace's state folder")
    by = f"{decided.get('decided_by', 'unknown')} via {decided.get('decided_via', 'unknown')}: rebuild from the sources"
    folder = Path(ws_root) / "state" / "internal" / "backfill"
    doc = INC.write_request(folder, pipeline_id, None, by=by)
    run_id = trigger(pipeline_id) if trigger else None
    if run_id:
        INC.mark_started(folder, pipeline_id, doc["id"], run_id)
    return run_id


def rule_said(settings, life, pipeline_id: str, rule: str, what: str, decided: dict, log=lambda *_: None, busy: bool = False, note: str = "") -> dict:
    """The owner's word on an assumed rule, from its finding or from the page of its table (assumed.py). The finding about
    it, if there is one, is closed by it."""
    from . import assumed as ASM
    if busy:
        from .dashboard.jobs import GENERATING_REFUSAL
        raise SystemExit(GENERATING_REFUSAL + " Nothing was changed.")
    doc = ASM.answer(settings, pipeline_id, rule, what, decided)
    if life is not None:
        life.rule_answered(pipeline_id, rule, doc["rule"], what, decided, note)
    log(f"{pipeline_id}: the assumed rule {rule} ({doc['rule']}) " + ("was confirmed" if what == ASM.RIGHT else "was taken away"))
    return doc


def incident_action(settings, life, action: str, incident_id: str, note: str = "", channel: str = "cli",
                    log=lambda *_: None, busy: bool = False, trigger=None, rebuild=None, tables=None,
                    file: str = "", rows="", like: bool = False, again=None, only=None) -> dict:
    """One person's decision on one incident, with or without a running service (Service.incident_action)."""
    from . import assumed as ASM
    from .healing.proposals import decision_record
    decided = decision_record(channel, settings.actor)
    try:
        if action == "heal_this":
            out = life.heal_this(incident_id, decided)
            log(f"incident {incident_id}: heal this chosen via {channel}; {len(out['heal_jobs'])} job(s) queued")
            return {"incident_id": incident_id, "status": out["incident"]["status"], "heal_jobs": out["heal_jobs"]}
        if action == "leave_out":
            from .healing.leave_out import chosen
            asked = chosen(settings, life.store.incident(incident_id), file, rows, note, decided)
            out = life.leave_out(incident_id, asked, decided)
            log(f"incident {incident_id}: leaving out {len(asked['rows'])} row(s) of {asked['file']} chosen via {channel}")
            return {"incident_id": incident_id, "status": out["incident"]["status"], "heal_jobs": out["heal_jobs"],
                    "file": asked["file"], "left_out": _rows_said(asked["rows"])}
        if action == "fine":
            inc = life.fine_from_now_on(incident_id, note, decided, only)
            log(f"incident {incident_id}: fine from now on, said via {channel}")
            return {"incident_id": incident_id, "status": inc["status"]}
        if action == "set_files_aside":
            files = life.set_files_aside(incident_id, note, decided, like=like)
            log(f"incident {incident_id}: {len(files)} file(s) set aside via {channel}" + (", and those named like them" if like else ""))
            return {"incident_id": incident_id, "status": life.store.incident(incident_id)["status"], "files": files,
                    "resolution": "resolved_by_person"}
        if action == "reopen":
            inc = life.reopen(incident_id, note, decided)
            log(f"incident {incident_id}: opened again via {channel}")
            return {"incident_id": incident_id, "status": inc["status"]}
        if action == "load_column":
            out = life.load_column(incident_id, decided, tables)
            log(f"incident {incident_id}: load the new column chosen via {channel}; {len(out['heal_jobs'])} job(s) queued")
            return {"incident_id": incident_id, "status": out["incident"]["status"], "heal_jobs": out["heal_jobs"]}
        if action == "ignore_column":
            if busy:
                from .dashboard.jobs import GENERATING_REFUSAL
                raise SystemExit(GENERATING_REFUSAL + " Nothing was changed.")
            from .healing.column import ignore
            doc = ignore(settings, life, incident_id, decided)
            log(f"incident {incident_id}: column {doc['column']} of {doc['source_id']} recorded as known and ignored "
                f"in the contract of {doc['pipeline_id']} via {channel}")
            return {"incident_id": incident_id, "status": life.store.incident(incident_id)["status"],
                    "column": doc["column"], "pipeline_id": doc["pipeline_id"], "resolution": "resolved_by_person"}
        if action in ("rule_right", "rule_gone"):              # what the building agent assumed: the owner's word on it
            inc = life.store.incident(incident_id)
            if inc is None:
                raise KeyError(incident_id)
            kind, _, cid = str(inc["check_id"]).partition(":")
            if kind != ASM.FINDING or inc["status"] == "resolved":
                raise ValueError(f"{incident_id} is not about an assumed rule that waits for an answer")
            doc = rule_said(settings, life, inc["pipeline_id"], cid, action.removeprefix("rule_"), decided, log, busy, note)
            return {"incident_id": incident_id, "status": life.store.incident(incident_id)["status"], "resolution": "resolved_by_person", **doc}
        if action == "ignore_columns":                         # every new column of a case, by one decision
            if busy:
                from .dashboard.jobs import GENERATING_REFUSAL
                raise SystemExit(GENERATING_REFUSAL + " Nothing was changed.")
            from .healing.column import ignore_case
            doc = ignore_case(settings, life, incident_id, decided)
            log(f"case {incident_id}: {len(doc['columns'])} new column(s) recorded as known and ignored via {channel}")
            return {"incident_id": incident_id, "status": "resolved", "resolution": "resolved_by_person", **doc}
        if action == "rebuild_table":
            out = life.rebuild_table(incident_id, decided)
            run_id = start_rebuild(settings.workspace_root, out["pipeline_id"], decided, trigger=rebuild)
            log(f"incident {incident_id}: rebuild of {out['table']} from its sources chosen via {channel}"
                + (f"; run {run_id} started" if run_id else "; its next run does it"))
            return {"incident_id": incident_id, "status": life.store.incident(incident_id)["status"], "run_id": run_id,
                    **out}
        if action == "load_again":
            inc = life.store.incident(incident_id)
            if inc is None:
                raise KeyError(incident_id)
            if not inc["check_id"].startswith("run_health.") or inc["status"] == "resolved":
                raise ValueError(f"{incident_id} is not about a load that is still owed")
            if again is None:
                raise ValueError("loading again needs the running service (`pa up`)")
            run_id = again(inc["pipeline_id"])
            life.store.note(incident_id, life._said("load again: chosen by", decided, note))
            log(f"incident {incident_id}: {inc['pipeline_id']} is loaded again (run {run_id}), chosen via {channel}")
            return {"incident_id": incident_id, "status": inc["status"], "run_id": run_id, "pipeline_id": inc["pipeline_id"]}
        if action == "meant_table":
            out = life.warehouse_meant(incident_id, note, decided)
            log(f"incident {incident_id}: the change of {out['table']} was made on purpose, said via {channel}")
            return {"incident_id": incident_id, "status": life.store.incident(incident_id)["status"],
                    "resolution": "resolved_by_person", **out}
        if action == "close_case":
            from .healing.checks import clean_incident_trials
            out = life.close_case(incident_id, note, decided)
            for iid in out["closed"]:
                clean_incident_trials(settings, iid)
            log(f"case {incident_id}: {len(out['closed'])} finding(s) closed via {channel}")
            return {"incident_id": incident_id, "status": "resolved", **out}
        if action == "confirm":
            inc = life.confirm_contained(incident_id, note, decided)
        elif action in ("resolve", "close"):
            inc = (life.resolve_reported(incident_id, note, decided) if action == "resolve"
                   else life.close_with_note(incident_id, note, decided, only))
            from .healing.checks import clean_incident_trials
            left = clean_incident_trials(settings, incident_id)     # the test area of its attempts (X1, F4)
            if left:
                log(f"incident {incident_id}: test area cleaned ({', '.join(left)})")
        elif action == "release":
            if busy:
                from .dashboard.jobs import GENERATING_REFUSAL
                raise SystemExit(GENERATING_REFUSAL + " Nothing was released.")
            from .healing.release import release
            doc = release(settings, life, incident_id, note, decided)
            run_id = trigger(doc["pipeline_id"]) if trigger else None
            log(f"incident {incident_id}: rows released via {channel} (rule(s) {', '.join(doc['rules'])} removed"
                + (f"; run {run_id} started)" if run_id else ")"))
            return {"incident_id": incident_id, "status": life.store.incident(incident_id)["status"],
                    "rules": doc["rules"], "run_id": run_id, "pipeline_id": doc["pipeline_id"]}
        else:
            raise SystemExit(f"unknown action {action!r} (one of {', '.join(INCIDENT_ACTIONS)})")
    except KeyError:
        raise SystemExit(f"unknown incident {incident_id}") from None
    except ValueError as ex:
        raise SystemExit(str(ex)) from None
    log(f"incident {incident_id}: {action} via {channel}")
    return {"incident_id": incident_id, "status": inc["status"], "resolution": inc.get("resolution")}
