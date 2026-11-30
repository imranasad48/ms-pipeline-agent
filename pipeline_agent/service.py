"""The foreground service `pa up` starts: dashboard + alerting + background workers, for one workspace.

    - dashboard HTTP server on 127.0.0.1:<dashboard.port> (pages, approve/reject, /new + /jobs)
    - generation job manager (one job at a time; recovers interrupted jobs at start)
    - Airflow status cache, refreshed in the background; every refresh writes the run-state
      snapshot detection reads (<ws>/state/airflow_runs.json), so it stays fresh with no browser open
    - alert scanner: every alerts.scan_seconds, new critical incidents the orchestrator will not
      auto-heal are sent once (ledger <ws>/state/alerts.db; the orchestrator, if running, shares it)

The orchestrator (`pa orchestrator watch`) is a separate process and is not started here.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import threading


def run_service(ws, port: int | None = None, log=print) -> int:
    from .alerts.alerter import for_workspace as alerter_for
    from .dashboard.airflow import AirflowCLI, StatusCache
    from .dashboard.data import Paths
    from .dashboard.jobs import GenConfig, JobManager
    from .dashboard.server import make_server
    from .healing.settings import Settings
    from .orchestrator.watcher import load_config as orch_config

    ws.apply_timezone()
    ws.ensure_dirs()
    port = port or ws.dashboard_port
    paths = Paths.from_workspace(ws)
    settings = Settings.from_workspace(ws)
    af = AirflowCLI.for_workspace(ws)
    jobs = JobManager(GenConfig.from_workspace(ws), af)
    status = StatusCache(af, ttl=30.0, snapshot_path=ws.airflow_snapshot)
    srv = make_server(paths, settings, port, jobs=jobs, airflow_status=status)
    stop = threading.Event()

    def refresh_status():
        while not stop.wait(0 if status._data is None else 60):
            status.get()                       # non-blocking; refreshes in its own thread when stale

    threading.Thread(target=refresh_status, name="airflow-status-refresher", daemon=True).start()

    a = ws.alerts
    if a.get("enabled", True):
        try:
            alerter = alerter_for(ws, settings, orch_config()["auto_heal_prefixes"])
            log(f"alerts:    ON  {alerter.describe()}  (backlog seeded: {alerter.ledger.seeded_count()})")

            def scan():
                while not stop.wait(float(a.get("scan_seconds") or 30)):
                    try:
                        alerter.scan_new_incidents()
                    except Exception as ex:      # alerting never takes the service down
                        log(f"alerts: scan failed: {type(ex).__name__}: {ex}")
            threading.Thread(target=scan, name="alert-scanner", daemon=True).start()
        except Exception as ex:
            log(f"alerts:    DISABLED (could not initialise: {type(ex).__name__}: {ex})")
    else:
        log("alerts:    OFF (alerts.enabled: false in workspace.yaml)")

    info = {"pid": os.getpid(), "port": srv.server_address[1], "workspace": str(ws.root),
            "started_at": dt.datetime.now().astimezone().isoformat(timespec="seconds")}
    ws.service_file.write_text(json.dumps(info))
    log(f"dashboard: http://localhost:{srv.server_address[1]}")
    log(f"           data root {ws.data_root}  ->  warehouse {ws.warehouse}")
    log("Ctrl+C stops the dashboard and alerting; Airflow keeps running (pa down stops it).")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        log("\nstopping the service (Airflow keeps running)")
    finally:
        stop.set()
        srv.server_close()
        try:
            if json.loads(ws.service_file.read_text()).get("pid") == os.getpid():
                ws.service_file.unlink()
        except (OSError, ValueError):
            pass
    return 0


def service_state(ws) -> dict | None:
    """The running service recorded in <ws>/state/service.json, if its process is alive."""
    try:
        info = json.loads(ws.service_file.read_text())
        os.kill(int(info["pid"]), 0)
        return info
    except (OSError, ValueError, KeyError, TypeError):
        return None
