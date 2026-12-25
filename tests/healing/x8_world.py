"""The world of the repair tests (brief X8, stage C): two dbt tables read one shared source whose column names
are not identifiers."""
from __future__ import annotations

import datetime as dt
import json

import yaml

from pipeline_agent.contracts import shared as SH
from pipeline_agent.dbt.project import pipeline_file_text
from pipeline_agent.healing.settings import Settings
from pipeline_agent.runtime.dag import dag_file_text
from pipeline_agent.state import Store

START = dt.date(2027, 3, 1)
NAMES = ["Harbour", "Mill", "Orchard", "Quarry", "Tower", "Weir"]
MODEL = {
    "lands": "select Land_Area as land_area, _period as day, sum(Head_Count) as heads, sum(Lost) as lost "
             "from {{ ref('cleaned_counts') }} group by Land_Area, _period\n",
    "places": "select Place_Name as place, Land_Area as land_area, _period as day, Head_Count as heads "
              "from {{ ref('cleaned_counts') }}\n"}
KEYS = {"lands": ["land_area", "day"], "places": ["place", "land_area", "day"]}
OLD = ["Place/Name", "Land/Area", "Head Count", "Lost"]
NEW = ["Place_Name", "Land_Area", "Head_Count", "Lost"]


class World:
    def __init__(self, tmp, days=4, pids=("lands", "places")):
        self.tmp, self.data, self.root = tmp, tmp / "data", tmp / "ws"
        (self.data / "counts").mkdir(parents=True)
        for d in ("contracts/shared", "pipelines", "warehouse"):
            (self.root / d).mkdir(parents=True)
        self.source = {"id": "counts", "format": "csv", "path_pattern": "${DATA_ROOT}/counts/counts_{YYYY}-{MM}-{DD}.csv",
                       "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 24},
                       "delivery": "incremental", "expected_schema": {OLD[0]: "string", OLD[1]: "string", OLD[2]: "int64",
                                                                      OLD[3]: "int64"}}
        SH.path(self.root / "contracts").write_text(yaml.safe_dump({"sources": [self.source]}, sort_keys=False))
        for pid in pids:
            raw = {"contract_version": 2, "pipeline_id": pid, "kind": "dbt", "version": 1, "brief": pid,
                   "sources": [{"shared": "counts"}], "orchestration": {"schedule": "@daily", "start_date": "2027-03-01"},
                   "destination": {"table": pid, "load_time_column": "loaded_at"},
                   "validation_checks": [{"id": "keyed", "type": "unique", "description": "one row each",
                                          "params": {"columns": KEYS[pid]}}]}
            (self.root / "contracts" / f"{pid}.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
            m = self.root / "pipelines" / pid / "models"
            m.mkdir(parents=True)
            (m / f"{pid}.sql").write_text(MODEL[pid])
            (m.parent / "pipeline.py").write_text(pipeline_file_text(pid))
            (self.root / "pipelines" / f"{pid}_dag.py").write_text(dag_file_text(pid))
        for n in range(days):
            self.write(n)
        self.db = tmp / "incidents.db"
        self.settings = Settings(repo_root=self.root, data_root=self.data, incidents_db=self.db,
                                 proposals_dir=self.root / "state" / "proposals", warehouse_db=self.root / "warehouse" / "wh.db",
                                 pipelines_dir=self.root / "pipelines", contracts_dir=self.root / "contracts")

    @staticmethod
    def day(n):
        return (START + dt.timedelta(days=n)).isoformat()

    def rows(self, n):
        return [[p, f"Land{i % 3}", 100 + 10 * n + i, i % 2] for i, p in enumerate(NAMES)]

    def write(self, n, columns=None, rows=None):
        p = self.data / "counts" / f"counts_{self.day(n)}.csv"
        p.write_text("\n".join(",".join(map(str, r)) for r in [columns or OLD, *(rows or self.rows(n))]) + "\n")
        return p.relative_to(self.data).as_posix()

    def finding(self, check, n, rule=None, family="schema", pid="lands", iid=None, asked=None, status="open", **obs):
        iid = iid or f"inc_{abs(hash(check)) % 10 ** 8:08d}"
        Store(self.db).insert_incident(
            pipeline_id=pid, source_id="counts", check_id=check, period=self.day(n), severity="warn", check_family=family,
            files=[f"counts/counts_{self.day(n)}.csv"], incident_id_=iid, detected_at="2027-04-01T00:00:00",
            observed={**({"row_rule": rule} if rule else {}), **obs})
        if asked:
            Store(self.db).set_meta("owned:" + iid, json.dumps({"instruction": asked, "occurrence": 1, "by": "a person",
                                                               "at": "2027-04-01T00:00:00"}))
        return iid


def edit(path, fn):
    raw = yaml.safe_load(path.read_text())
    fn(raw)
    if "pipeline_id" in raw:
        raw["version"] += 1
        raw["change_log"] = ["changed"]
    path.write_text(yaml.safe_dump(raw, sort_keys=False))


def done(case, decision="FIX", **more):
    (case.staging / "agent_out" / "diagnosis.md").write_text("Seen and changed.\n")
    (case.staging / "agent_out" / "decision.json").write_text(json.dumps({"decision": decision, "root_cause": "x", "attempts": 1, **more}))
    return {"ok": True, "error": None}


def aliased(case, columns=("Place/Name", "Land/Area", "Head Count")):
    edit(case.staging / "contracts" / "shared" / "sources.yaml", lambda d: d["sources"][0].update(
        aliases={c: [NEW[OLD.index(c)]] for c in columns}))


def said(case):
    return (case.root / "proposal.md").read_text()


def trims(case, pids=("lands", "places")):
    for pid in pids:
        p = case.staging / "pipelines" / pid / "models" / f"{pid}.sql"
        p.write_text(p.read_text().replace("select Land_Area as", "select {{ pa_strip('Land_Area') }} as").replace(
            ", Land_Area as", ", {{ pa_strip('Land_Area') }} as").replace("group by Land_Area", "group by {{ pa_strip('Land_Area') }}"))
