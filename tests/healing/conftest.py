"""Toy repo: one tiny pipeline whose source CSV has a renamed column (amount -> amt)."""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
import yaml

from pipeline_agent.healing.settings import Settings
from pipeline_agent.lifecycle import Lifecycle, Policy
from pipeline_agent.state import Store

PIPELINE = textwrap.dedent('''
    import csv, glob, os, sqlite3

    def _dr(): return os.environ["DATA_ROOT"]
    def _stage(n): return os.path.join(os.environ["STAGING_DIR"], n)

    def extract():
        rows = []
        for f in sorted(glob.glob(os.path.join(_dr(), "crm/toy_*.csv"))):
            with open(f, newline="") as fh:
                r = csv.DictReader(fh)
                missing = {"id", "amount"} - set(r.fieldnames)
                if missing:
                    raise ValueError(f"missing columns {sorted(missing)}")
                rows += list(r)
        import json; json.dump(rows, open(_stage("rows.json"), "w"))

    def transform():
        import json
        rows = json.load(open(_stage("rows.json")))
        json.dump([{"id": r["id"], "amount": float(r["amount"])} for r in rows],
                  open(_stage("t.json"), "w"))

    def load():
        import json
        rows = json.load(open(_stage("t.json")))
        con = sqlite3.connect(os.environ["WAREHOUSE_DB"])
        con.execute("DROP TABLE IF EXISTS toy")
        con.execute("CREATE TABLE toy (id TEXT PRIMARY KEY, amount REAL)")
        con.executemany("INSERT INTO toy VALUES (?,?)", [(r["id"], r["amount"]) for r in rows])
        con.commit(); con.close()

    def validate():
        con = sqlite3.connect(os.environ["WAREHOUSE_DB"])
        r = {"has_rows": con.execute("SELECT COUNT(*) FROM toy").fetchone()[0] > 0,
             "amount_positive": con.execute("SELECT COUNT(*) FROM toy WHERE amount<=0").fetchone()[0] == 0}
        for k, ok in r.items():
            print(f"[validate] {'PASS' if ok else 'FAIL'} {k}")
        if not all(r.values()):
            raise AssertionError("Validation failed")
''')

COLS = {"id": "string", "amount": "float64"}


def _source(sid, prefix):
    return {"id": sid, "format": "csv",
            "path_pattern": f"${{DATA_ROOT}}/crm/{prefix}_{{YYYY}}-{{MM}}-{{DD}}.csv",
            "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 24},
            "expected_schema": dict(COLS),
            "observed": {"files": 1, "total_rows": 3, "null_rates": {"id": 0.0, "amount": 0.0}}}


MANIFEST = {
    "contract_version": 2, "pipeline_id": "toy", "version": 1,
    "sources": [_source("toy_csv", "toy"), _source("toyb_csv", "toyb")],
    "steps": [{"id": s, "file": "dags/toy/pipeline.py", "function": s, "description": s}
              for s in ("extract", "transform", "load", "validate")],
    "destination": {"type": "sqlite", "table": "toy", "path": "${WAREHOUSE_DB}",
                    "load_time_column": "loaded_at"},
}


class Toy:
    def __init__(self, root: Path):
        self.repo = root / "repo"
        self.data = root / "data"
        (self.repo / "dags/toy").mkdir(parents=True)
        (self.repo / "manifests").mkdir()
        (self.repo / "dags/toy/pipeline.py").write_text(PIPELINE)
        (self.repo / "dags/toy/__init__.py").write_text("")
        (self.repo / "manifests/toy.yaml").write_text(yaml.safe_dump(MANIFEST, sort_keys=False))
        (self.data / "crm").mkdir(parents=True)
        (self.data / "crm/toy_2026-08-14.csv").write_text("id,amt\na,1.5\nb,2.5\nc,3.5\n")
        (self.data / "crm/toyb_2026-08-14.csv").write_text("id,amount\nx,1\ny,2\nz,3\n")
        (self.data / "crm/error_manifest.json").write_text("ANSWER KEY")
        self.db = root / "incidents.db"
        self.store = Store(self.db)
        self.add("inc_aaaa1111", "schema.renamed:amount->amt", source="toy_csv", files=["crm/toy_2026-08-14.csv"],
                 family="schema", detected_at="2026-09-01T00:00:00")
        self.add("inc_bbbb2222", "nulls.spike:amount", source="toyb_csv", files=["crm/toyb_2026-08-14.csv"],
                 family="schema", detected_at="2026-09-01T00:00:00")
        self.settings = Settings(repo_root=self.repo, data_root=self.data, incidents_db=self.db,
                                 proposals_dir=self.repo / "proposals",
                                 warehouse_db=root / "none.db",
                                 restricted_files=("error_manifest.*",))
        self.life = Lifecycle(self.store, self.repo / "manifests", Policy(), healing_settings=self.settings)

    def add(self, iid, check, sev="warn", period="2026-08-14", status="open", source="toy_csv",
            files=("crm/toy_2026-08-14.csv",), family="x", detected_at="2026-09-02T00:00:00", **fields):
        """One incident on record, as the life cycle stores it (pipeline_agent/state.py)."""
        self.store.insert_incident(pipeline_id="toy", source_id=source, check_id=check, period=period,
                                   severity=sev, check_family=family, files=list(files), status=status,
                                   incident_id_=iid, detected_at=detected_at)
        if fields:
            self.store.update_incident(iid, **fields)
        return iid

    def status(self, iid):
        return self.store.incident(iid)["status"]

    def detect(self, *units, partial=True):
        """Apply one detection pass result made of `unit(...)` entries; returns the PassSummary."""
        return self.life.apply_pass(pass_result(units, partial=partial))

    def fresh(self):
        """Nothing on record, every source of the toy evaluated once and clean."""
        with self.store.tx() as con:
            con.execute("DELETE FROM incidents")
            con.execute("DELETE FROM events")
        self.seen()
        self.life.apply_run_health("toy", [], sources=("airflow.toy", "warehouse.toy"))
        return self

    def seen(self, *sources, period="2026-08-14"):
        """A first, clean evaluation of the sources (afterwards a finding is new, not backlog)."""
        return self.detect(*[unit(s, period) for s in (sources or ("toy_csv", "toyb_csv"))])


def finding(check, sev="warn", files=("crm/toy_2026-08-14.csv",), family=None, **kw):
    return {"check_id": check, "severity": sev, "family": family or check.split(".", 1)[0],
            "expected": kw.get("expected", {}), "observed": kw.get("observed", {}), "files": list(files)}


def unit(source, period="2026-08-14", findings=(), sha="v1", cause="data"):
    """One evaluated source period of a detection pass (detection/watch.py: run_pass). `sha` stands
    for the content of its files: change it and the evidence changed."""
    findings = list(findings)
    files = sorted({f for x in findings for f in x["files"]}) or [f"crm/{source}_{period}.csv"]
    return {"source_id": source, "period": period, "day": period if period[:1].isdigit() and "W" not in period else None,
            "signature": f"{source}|{period}|{sha}", "parts": {"files": sha}, "cause": cause,
            "evidence": {f: sha for f in files}, "extra": None, "findings": findings}


def pass_result(units, partial=True, as_of="2026-09-02T00:00:00"):
    units = list(units)
    return {"as_of": as_of, "replay": False, "partial": partial, "files": {}, "files_changed": [],
            "files_removed": [], "unit_keys": [f"{u['source_id']}|{u['period']}" for u in units],
            "units": units, "errors": [], "stats": {"evaluated": len(units)}}


def good_agent(settings, case):
    """Fake agent: maps the renamed column back, writes diagnosis + decision."""
    p = case.staging / "dags/toy/pipeline.py"
    p.write_text(p.read_text().replace(
        "            r = csv.DictReader(fh)\n",
        "            r = csv.DictReader(fh)\n"
        "            r.fieldnames = ['amount' if n == 'amt' else n for n in r.fieldnames]\n"))
    _out(case, "FIX", "Vendor renamed amount to amt.")
    return {"ok": True, "error": None}


def _out(case, decision, why):
    (case.staging / "agent_out/diagnosis.md").write_text(f"Root cause: {why}\n")
    (case.staging / "agent_out/decision.json").write_text(
        json.dumps({"decision": decision, "root_cause": why, "attempts": 1}))


@pytest.fixture
def toy(tmp_path) -> Toy:
    return Toy(tmp_path)
