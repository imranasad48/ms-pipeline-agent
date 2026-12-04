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

import datetime as dt
import json
import os
import signal
import threading
import time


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
        self._stop = threading.Event()
        self.srv = None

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
        if self.alerter is None:
            return 0
        try:
            return self.alerter.deliver_pending()
        except Exception as ex:                                       # noqa: BLE001  (alerting never takes the service down)
            self.log(f"alerts: delivery failed: {type(ex).__name__}: {ex}")
            return 0

    def apply_proposal(self, proposal_id: str, confirm_redefined=(), force_drift: bool = False,
                       channel: str = "dashboard") -> dict:
        from .dashboard.jobs import GENERATING_REFUSAL
        from .healing.proposals import apply_proposal
        if self.jobs.active():
            raise SystemExit(GENERATING_REFUSAL + " Nothing was applied.")
        files = apply_proposal(self.settings, proposal_id, force_drift, channel=channel,
                               confirm_redefined=list(confirm_redefined), lifecycle=self.life)
        self.log(f"proposal {proposal_id} approved via {channel}: {', '.join(files)}; verification queued")
        return {"applied": files}

    def reject_proposal(self, proposal_id: str, reason: str, channel: str = "dashboard") -> dict:
        from .healing.proposals import reject_proposal
        dest = reject_proposal(self.settings, proposal_id, reason, channel=channel, lifecycle=self.life)
        self.log(f"proposal {proposal_id} rejected via {channel}")
        return {"archived": str(dest)}

    def load_anyway(self, incident_id: str, channel: str = "dashboard") -> dict:
        """A person releases the hold an open incident puts on its pipeline's load."""
        from .healing.proposals import decision_record
        try:
            inc = self.life.load_anyway(incident_id, decision_record(channel, self.settings.actor))
        except (KeyError, ValueError) as ex:
            raise SystemExit(str(ex) if isinstance(ex, ValueError) else f"unknown incident {incident_id}") from None
        self.log(f"incident {incident_id}: load anyway chosen via {channel}; {inc['pipeline_id']} is no longer held")
        return {"incident_id": incident_id, "pipeline_id": inc["pipeline_id"], "held": self.life.held()}

    def submit_pipeline_job(self, body: dict) -> dict:
        from .dashboard.jobs import Refused
        action, pid = str(body.get("action") or ""), str(body.get("pipeline_id") or "")
        try:
            if action == "remove":
                jid = self.jobs.submit_remove(pid)
            elif action == "orchestrate":
                jid = self.jobs.submit_orchestrate(pid)
            elif action in ("generate", "replace"):
                saved, self.jobs.cfg.channel = self.jobs.cfg.channel, str(body.get("channel") or "cli")
                try:
                    jid = self.jobs.submit({"pipeline_id": [pid], "source": list(body.get("sources") or []),
                                            "prompt": [str(body.get("prompt") or "")]}, kind=action)
                finally:
                    self.jobs.cfg.channel = saved
            else:
                return {"refused": [f"unknown action {action!r}"]}
        except Refused as ex:
            return {"refused": list(ex.args[0])}
        return {"job_id": jid, "job_dir": str(self.jobs.job_dir(jid))}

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
                      "airflow_poller": {k: self.poller[k] for k in ("last_ok_at", "error")}},
            "queue": {"counts": s.queue_summary(), "open": waiting},
            "clock": self.clock().to_doc(),
            "detection": {"interval_minutes": detection_interval(self.ws), "last_pass_at": s.meta("last_pass_at") or None,
                          "last_pass_as_of": s.meta("last_pass_as_of") or None, "last_pass": stats},
            "incidents": {"by_status": by_status,
                          "needs_human": s.query("SELECT COUNT(*) n FROM incidents WHERE needs_human=1 "
                                                 "AND status<>'resolved'")[0]["n"],
                          "backlog": s.query("SELECT COUNT(*) n FROM incidents WHERE backlog=1 "
                                             "AND status<>'resolved'")[0]["n"]},
            "dags": self.poller["dags"],
        }

    # ------------------------------------------------------------------ Airflow poller
    def poll_airflow(self) -> None:
        """One poll: refresh the DAG status, write the run-state snapshot, turn run-health findings
        into incidents (a failed run becomes an incident and a "pipeline broke" alert)."""
        from .dashboard.airflow import DETECTION_DAG, write_snapshot
        from .detection import config as C
        from .detection.checks.run_health import runtime_findings
        from .detection.manifest import load_manifests
        from .detection.watch import context_for
        ok, msg = self.airflow.is_available()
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
                                     "last_run_state": i.get("last_run_state"), "last_run_id": i.get("last_run_id")}
                                 for d, i in sorted(dags.items())})
        cfg = C.load_config(workspace=self.ws)
        ctx = context_for(self.ws, cfg)
        today = dt.date.today()                           # loads happen in wall-clock time, whatever the data clock
        for m in load_manifests(self.ws.contracts, cfg):
            if (self.jobs.active() or {}).get("pipeline_id") == m.pipeline_id:
                continue                                  # being generated or replaced: its job judges that run
            if not isinstance(dags.get(m.pipeline_id), dict):
                continue                                  # Airflow does not know it (yet): nothing to judge
            self.life.apply_run_health(m.pipeline_id, runtime_findings(m, dags[m.pipeline_id], ctx, today),
                                       sources=(f"airflow.{m.pipeline_id}", f"warehouse.{m.dest_table}"))
        self.deliver_alerts()

    def _every(self, name: str, seconds: float, fn, first: float = 0.0) -> None:
        def loop():
            self._stop.wait(first)
            while not self._stop.is_set():
                try:
                    fn()
                except Exception as ex:                               # noqa: BLE001  (a part never ends the service)
                    self.log(f"{name}: {type(ex).__name__}: {ex}")
                self._stop.wait(seconds)
        threading.Thread(target=loop, name=name, daemon=True).start()

    # ------------------------------------------------------------------ run
    def start(self, background: bool = True) -> None:
        """Bind the server and start the parts. ``background=False`` (tests) starts no thread: the
        caller serves the server and drives the worker and the pollers itself."""
        from .dashboard.server import make_server
        self.srv = make_server(self.paths, self.settings, self.port, jobs=self.jobs,
                               airflow_status=self.airflow_status, service=self)
        self.port = self.srv.server_address[1]
        if self.port != self.ws.dashboard_port:           # an explicit --port: tell the container where we listen
            from . import internal_api
            internal_api.ensure(self.ws, self.port)
        if background:
            self.worker.start()
            self._every("airflow-poller", float(self.ws.airflow.get("poll_seconds", 30)), self.poll_airflow)
            self._every("alerts", float(self.ws.alerts.get("scan_seconds") or 30), self.deliver_alerts, first=2.0)
        else:
            self.worker.recover()
        info = {"pid": os.getpid(), "port": self.port, "workspace": str(self.ws.root), "started_at": self.started_at}
        self.ws.service_file.write_text(json.dumps(info))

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


def detection_interval(ws) -> float:
    """Minutes between detection passes (workspace.yaml `detection: {interval_minutes: N}`, default 5)."""
    try:
        return max(0.25, float((ws.cfg.get("detection") or {}).get("interval_minutes", 5)))
    except (TypeError, ValueError):
        return 5.0


def run_service(ws, port: int | None = None, log=print) -> int:
    svc = Service(ws, port, log=log)
    svc.start()
    ck = svc.clock()
    log(f"dashboard: http://localhost:{svc.port}   (internal API on the same port, token in state/internal/)")
    log(f"worker:    {svc.worker.agent_jobs} agent job(s) at a time; queue {svc.store.queue_summary()}")
    log(f"alerts:    {svc.alerts_note}")
    log(f"clock:     {ck.describe()}")
    log(f"detection: every {detection_interval(ws):g} min in Airflow (DAG detection_watch); "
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
    return 0


def service_state(ws) -> dict | None:
    """The running service recorded in <ws>/state/service.json, if its process is alive."""
    try:
        info = json.loads(ws.service_file.read_text())
        os.kill(int(info["pid"]), 0)
        return info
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
