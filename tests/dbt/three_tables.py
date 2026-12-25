"""One source read by three dbt tables whose loads start at the same moment under the same run id, as one
delivery starts them (brief X8, stage A). Also run as a program, for the proof over many deliveries:

    python -m tests.dbt.three_tables <folder> <deliveries>
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import os
import subprocess
import sys
from pathlib import Path

import yaml

PIDS = ("counts", "lines", "shops")
MODEL = {
    "lines": "select sale_no, shop, qty, _period as day from {{ ref('cleaned_sales') }}\n",
    "counts": "select _period as day, count(*) as sales, sum(qty) as pieces from {{ ref('cleaned_sales') }} group by _period\n",
    "shops": "select shop, count(*) as sales from {{ ref('cleaned_sales') }} group by shop\n",
}
KEYS = {"lines": ["sale_no"], "counts": ["day"], "shops": ["shop"]}
START = dt.date(2027, 3, 1)
ROWS = 40
REPO = Path(__file__).resolve().parents[2]


def day(n: int) -> dt.date:
    return START + dt.timedelta(days=n)


def deliver(root: Path, n: int, rows: int = ROWS) -> Path:
    p = Path(root) / "sales" / f"sales_{day(n):%Y-%m-%d}.csv"
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name("." + p.name)
    with open(tmp, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["sale_no", "shop", "qty"])
        w.writerows([f"S{n:03d}-{i:03d}", f"shop{i % 3}", 1 + i % 5] for i in range(rows))
    tmp.replace(p)
    return p


def build(folder: Path) -> None:
    folder = Path(folder)
    (folder / "contracts" / "shared").mkdir(parents=True)
    (folder / "data").mkdir()
    source = {"id": "sales", "format": "csv", "path_pattern": "${DATA_ROOT}/sales/sales_{YYYY}-{MM}-{DD}.csv",
              "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 24}, "delivery": "incremental",
              "expected_schema": {"sale_no": "string", "shop": "string", "qty": "int64"}, "unique": [["sale_no"]]}
    (folder / "contracts" / "shared" / "sources.yaml").write_text(yaml.safe_dump({"sources": [source]}))
    for pid in PIDS:
        raw = {"contract_version": 2, "pipeline_id": pid, "kind": "dbt", "version": 1, "brief": pid,
               "sources": [{"shared": "sales"}], "orchestration": {"schedule": "@daily", "start_date": "2027-03-01"},
               "destination": {"table": pid, "load_time_column": "loaded_at"},
               "validation_checks": [{"id": "keyed", "type": "unique", "description": "one row each",
                                      "params": {"columns": KEYS[pid]}}]}
        (folder / "contracts" / f"{pid}.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
        d = folder / "pipelines" / pid
        (d / "models").mkdir(parents=True)
        (d / "pipeline.py").write_text(f'from pipeline_agent.dbt import DbtPipeline\n\npipeline = DbtPipeline("{pid}", __file__)\n')
        (d / "models" / f"{pid}.sql").write_text(MODEL[pid])


def together(folder: Path, run_id: str, timeout: float = 600, pids=PIDS) -> dict:
    """The three loads as three processes started together: {pid: (exit code, what it printed)}."""
    folder = Path(folder)
    procs = {pid: subprocess.Popen(
        [sys.executable, "-m", "pipeline_agent.runtime", "run", "--pipelines", str(folder / "pipelines"), "--pid", pid,
         "--contracts", str(folder / "contracts"), "--data-root", str(folder / "data"), "--warehouse",
         str(folder / "wh.db"), "--scratch", str(folder / "scratch"), "--run-id", run_id],
        env={**os.environ, "PYTHONPATH": str(REPO)}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) for pid in pids}
    out = {}
    for pid, p in procs.items():
        text, _ = p.communicate(timeout=timeout)
        out[pid] = (p.returncode, text)
    return out


def state(folder: Path) -> dict:
    """What every layer holds: rows of the raw and cleaned table per file, and the ready tables."""
    from collections import Counter

    from pipeline_agent.runtime.storage import open_storage
    st = open_storage(Path(folder) / "wh.db")
    out = {}
    for layer in ("raw", "cleaned"):
        cols, rows = st.sibling(layer).fetch("sales") or ([], [])
        out[layer] = dict(Counter(r[cols.index("_period")] for r in rows)) if cols else {}
    for t in PIDS:
        got = st.fetch(t)
        out[t] = None if got is None else sorted(tuple(r[:-1]) for r in got[1])
    return out


def landed_by(folder: Path) -> dict:
    """{period: the number of landing runs whose load wrote it}, from the raw layer's own record."""
    from pipeline_agent.runtime.storage import open_storage
    raw = open_storage(Path(folder) / "wh.db").sibling("raw")
    return raw.read(lambda con: dict(con.execute(
        "SELECT p.period, COUNT(DISTINCT p.run_id) FROM _pa_run_periods p JOIN _pa_runs r ON r.run_id=p.run_id AND "
        "r.pipeline_id=p.pipeline_id WHERE r.status='succeeded' GROUP BY p.period")))


def main(folder: str, n: int) -> int:
    folder = Path(folder)
    build(folder)
    clashes, wrong, why = 0, 0, {}
    for i in range(n):
        deliver(folder / "data", i)
        res = together(folder, f"arrival__{i:03d}")
        bad = {p: t for p, (c, t) in res.items() if c}
        clashes += len(bad)
        for p, t in bad.items():
            line = next((x for x in t.splitlines() if x.startswith("[runner]") and "failed" in x), t[-200:])
            key = "no extract / file gone" if "no extract" in line or "No such file" in line else line[:160]
            why[key] = why.get(key, 0) + 1
        s = state(folder)
        want = {day(k).isoformat(): ROWS for k in range(i + 1)}
        right = s["raw"] == want and s["cleaned"] == want and len(s["lines"] or []) == ROWS * (i + 1) and \
            [r[1] for r in s["counts"] or []] == [ROWS] * (i + 1) and sum(r[1] for r in s["shops"] or []) == ROWS * (i + 1)
        wrong += not right
        print(f"delivery {i + 1}: {len(bad)} of 3 loads failed at the first try; tables {'right' if right else 'WRONG'}", flush=True)
    by = landed_by(folder)
    print(json.dumps({"deliveries": n, "loads": 3 * n, "failed_first_tries": clashes, "deliveries_with_wrong_tables": wrong,
                      "why": why, "files_landed_by_more_than_one_run": sum(1 for v in by.values() if v > 1),
                      "files_landed": len(by)}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], int(sys.argv[2])))
