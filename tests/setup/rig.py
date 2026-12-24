"""A workspace with NO pipelines on the bike-share data, the service running in this process, a
stand-in setup agent and a stand-in generation agent: the setup conversation from its first page
to loaded tables, on local storage, with no network."""
from __future__ import annotations

import datetime as dt
import html
import json
import re
import shutil
import sys
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path

import yaml

from pipeline_agent import clock as CK
from pipeline_agent import workspace as W
from pipeline_agent.alerts.alerter import FileMailer
from pipeline_agent.service import Service
from tests.bikeshare.world import TEST_DAY, Bikeshare
from tests.dashboard.fake_airflow import FakeAirflow
from tests.dbt.rig import FIX, as_dbt

HERE = Path(__file__).parent
SETUP_AGENT = HERE / "fake_setup_agent.py"
DBT_AGENT = HERE.parent / "dbt" / "copy_dbt_agent.py"
PY_FIX = HERE.parent / "fixtures" / "bikeshare" / "runtime"
RIDES, DOCKS, BIKES = "ledger/rides_*.csv", "stations/dock_feed_*.json", "ref/registry.sqlite#bikes"
SAID = "We rent out bikes in the city. Every ride is written into the ledger; the docks report how full they are."

PLAN = {
    "reply": "I propose one table of rides, and a list of bikes.",
    "tables": [
        {"id": "trips", "name": "Rides", "meaning": "Every ride with the size of the dock it started from.",
         "row": "One row is one ride.", "sources": [RIDES, DOCKS],
         "how": "One row per ride. The capacity of the start dock comes from the dock reports of the same day.",
         "columns": [
             {"id": "ride_ref", "name": "Ride number", "meaning": "The number of the ride.", "from": {"source": RIDES, "column": "ride_ref"}},
             {"id": "bike_ref", "name": "Bike", "meaning": "The bike that was ridden.", "from": {"source": RIDES, "column": "bike_ref"}},
             {"id": "dock_from", "name": "Start dock", "meaning": "Where the ride began.", "from": {"source": RIDES, "column": "dock_from"}},
             {"id": "minutes", "name": "Minutes", "meaning": "How long the ride took.", "from": {"source": RIDES, "column": "minutes"}},
             {"id": "fare_eur", "name": "Fare", "meaning": "What the ride cost, in euros.", "from": {"source": RIDES, "column": "fare_eur"}},
             {"id": "start_dock_capacity", "name": "Start dock size", "meaning": "How many bikes the start dock holds.", "from": None},
             {"id": "not_built", "name": "Never built", "meaning": "A column the built table will not have.", "from": None}]},
        {"id": "bike_list", "name": "Bikes", "meaning": "Every bike we own.", "row": "One row is one bike.",
         "sources": [BIKES], "how": "The registry as it is.",
         "columns": [{"id": "bike_ref", "name": "Bike", "meaning": "The bike's number.", "from": {"source": BIKES, "column": "bike_ref"}}]}],
    "alerts": [
        {"id": "long_ride", "name": "A very long ride", "kind": "limit", "table": "trips", "column": "minutes",
         "direction": "above", "limit": {"value": 100000}, "message": "A ride took longer than a bike is ever out.",
         "per": ["ride_ref"], "why": "A bike that is out this long is usually lost."},
        {"id": "costly_ride", "name": "A very costly ride", "kind": "limit", "table": "trips", "column": "fare_eur",
         "direction": "above", "limit": {"value": 100000}, "message": "A ride cost more than any ride should.",
         "per": ["ride_ref"], "why": "A fare this high is a mistake at the till."},
        {"id": "long_ride", "name": "The same again", "kind": "limit", "table": "trips", "column": "minutes",
         "direction": "above", "limit": {"value": 5}, "message": "Proposed twice.", "per": ["ride_ref"]}],
}


class Fresh:
    def __init__(self, tmp: Path, plan: dict | None = None, names: dict | None = None, data: bool = True,
                 pending: bool = False):
        self.tmp = tmp
        self.world = Bikeshare(tmp / "data").build() if data else None
        root = self.world.root if data else (tmp / "empty")
        root.mkdir(parents=True, exist_ok=True)
        extra = {"detection": {"settle_seconds": 0}, "loads": {"on_arrival": False}}
        if pending:
            extra["setup"] = {"pending": True}
            root = tmp / "nothing_yet"
            root.mkdir()
        self.ws = W.init(tmp / "ws", root, name="bike", timezone="UTC", git=False,
                         restricted_files=["answer_key.*"], extra=extra)
        CK.set_time(self.ws.root, dt.datetime.combine(TEST_DAY + dt.timedelta(days=2), dt.time(12)))
        self.script = tmp / "script.json"
        self.script.write_text(json.dumps({"plan": plan or PLAN, "names": names or {RIDES: "Ride ledger"}}))
        self.src = tmp / "dbt_src"                       # what the stand-in generation agent "writes": trips only
        self.src.mkdir()
        raw = yaml.safe_load((PY_FIX / "trips.yaml").read_text())
        as_dbt(raw)
        raw.pop("references", None)                      # they name a source of a contract this workspace has not
        (self.src / "trips.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
        shutil.copytree(FIX / "trips", self.src / "trips", ignore=shutil.ignore_patterns("__pycache__", "pipeline.py"))
        self.outbox = tmp / "outbox"
        self.start()

    def start(self):
        self.ws = W.load(self.ws.root)
        self.af = FakeAirflow(repo_root=self.ws.root, data_root=self.ws.data_root, warehouse=self.ws.warehouse)
        self.af.restricted = ("answer_key.*",)
        self.svc = Service(self.ws, 0, log=lambda *_: None, airflow=self.af, heal_fn=lambda *a: (None, None),
                           mailer=FileMailer(self.outbox))
        self.svc.setup_agent_argv = [sys.executable, str(SETUP_AGENT), "--script", str(self.script)]
        cfg = self.svc.jobs.cfg
        cfg.generator = [sys.executable, str(DBT_AGENT), "--from", str(self.src)]
        cfg.time_limit_s, cfg.kill_grace_s, cfg.airflow_poll_s = 600, 1, 0.02
        self.svc.start(background=False)
        self.thread = threading.Thread(target=self.svc.srv.serve_forever, daemon=True)
        self.thread.start()
        self.flow = self.svc.setup_flow()
        self.flow.start_airflow = lambda ws: ""
        self.flow.background = False
        self.base = f"http://127.0.0.1:{self.svc.port}"

    def stop(self):
        self.svc.srv.shutdown()
        self.svc.stop()

    def restart(self):
        """The service is stopped and a new one started on the same workspace."""
        self.stop()
        for m in [m for m in sys.modules if m == "trips" or m.startswith("trips.")]:
            sys.modules.pop(m, None)
        self.start()

    def agent(self, *extra):
        self.flow.agent.argv = [sys.executable, str(SETUP_AGENT), "--script", str(self.script), *extra]

    # ------------------------------------------------------------ the browser
    def get(self, path: str, eng: bool = False) -> str:
        req = urllib.request.Request(self.base + path, headers={"Cookie": "pa_engineer=1"} if eng else {})
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.read().decode()

    def post(self, url: str, /, **fields) -> str:
        """Send a form as the page does; follow the redirect; the page that is then shown."""
        data = urllib.parse.urlencode(fields, doseq=True).encode()
        jar = urllib.request.HTTPCookieProcessor()
        with urllib.request.build_opener(jar).open(urllib.request.Request(self.base + url, data=data), timeout=600) as r:
            assert "msg=" not in r.geturl()
            self.last_page = r.read().decode()
            return self.last_page

    def flash(self) -> str:
        """What the page says the button did."""
        m = re.search(r'id="flash">(.*?)</div>', self.last_page, re.S)
        return html.unescape(re.sub(r"<[^>]+>", "", m.group(1))) if m else ""

    # ------------------------------------------------------------ the conversation, step by step
    def doc(self) -> dict:
        return self.flow.doc()

    def connect(self):
        self.post("/setup/storage", backend="local")
        return self.doc()

    def explained(self, said: str = SAID):
        self.get("/setup")
        self.connect()
        self.post("/setup/say", text=said)
        return self.doc()

    def decided(self, **fields):
        """Up to the screen of decisions, with the plan made."""
        self.explained()
        self.post("/setup/confirm")
        return self.doc()

    def build(self, **fields) -> dict:
        """Press "Build my pipelines" and let the service's worker run the jobs to their end."""
        form = {"decisions": "1", "late": "1h", "twice": "propose", "new_column": "ask", "told_at_once": "1",
                "told_summary": "1", "summary_time": "08:00", "alerts_shown": "1", "alert_long_ride": "1", **fields}
        form = {k: v for k, v in form.items() if v is not None}
        self.flow.background = True
        self.post("/setup/build", **form)
        return self.finish()

    def finish(self, timeout: float = 900) -> dict:
        end = time.monotonic() + timeout
        while self.doc().get("build", {}).get("status") == "running":
            assert time.monotonic() < end, json.dumps(self.doc()["build"], indent=1)
            if not self.svc.worker.run_once():
                time.sleep(0.05)
        self.flow.wait(30)
        self.flow.background = False
        return self.doc()["build"]

    def record(self) -> list:
        from pipeline_agent.setup import session as S
        return S.history(self.ws.root)
