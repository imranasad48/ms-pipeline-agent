"""Stand-in for `python -m pipeline_agent.generation agent` in tests (no LLM, no network).

Same CLI shape: ... --job-dir <dir>. Runs in the job's staging folder (cwd) like the real agent,
reads the request from <job>/request.json and writes a runtime pipeline there
(contracts/<id>.yaml, pipelines/<id>/pipeline.py) reading ${DATA_ROOT}/crm/customers_*.csv.

--mode ok           a valid runtime pipeline; succeed
--mode report_fail  partial files, print 'FINAL STATUS: FAILED ...', exit 0
--mode crash        partial files, exit 3
--mode sleep        partial files, then sleep (cancel / timeout / restart tests)
--mode bad_check    valid files, but a declared check fails on the data
--mode extra_file   succeed, but also leave an unexpected file in staging
--mode table_clash  succeed, but target an existing warehouse table
--mode no_status    valid files, never print FINAL STATUS
"""
import argparse
import json
import sys
import time
from pathlib import Path

PIPELINE = '''"""Customers, one row per customer id over every daily file."""
from pipeline_agent.runtime import Pipeline

pipeline = Pipeline("{pid}")


@pipeline.transform
def build(sources):
    frame = sources.read("crm_customers")
    return frame[["id", "name"]].reset_index(drop=True)
'''

CONTRACT = '''contract_version: 2
pipeline_id: {pid}
brief: "fake"
version: 1
orchestration: {{schedule: "@daily", start_date: "2026-08-01"}}
sources:
  - id: crm_customers
    format: csv
    path_pattern: "${{DATA_ROOT}}/crm/customers_{{YYYY}}-{{MM}}-{{DD}}.csv"
    schedule: {{cadence: daily, period: filename, available_after_hours: 24}}
    expected_schema: {{id: string, name: string}}
validation_checks:
  - {{id: has_rows, type: row_count, description: "table not empty", params: {{min: 1}}}}
  - {{id: id_unique, type: unique, description: "one row per id", params: {{columns: [id]}}}}
{extra}destination: {{type: sqlite, table: {table}, path: "${{WAREHOUSE_DB}}", load_time_column: loaded_at, mode: full_refresh}}
'''


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="ok")
    ap.add_argument("--job-dir", required=True)
    a = ap.parse_args()
    req = json.loads((Path(a.job_dir) / "request.json").read_text())
    pid = req["pipeline_id"]
    print("fake generator starting")
    print("PROMPT-BEGIN")
    print(req["prompt"])
    print("PROMPT-END")
    print("peeking at error_manifest.json would be withheld from the log")
    table = "customers" if a.mode == "table_clash" else req.get("previous_table") or f"{pid}_t"
    extra = ('  - {id: few_rows, type: row_count, description: "at most 3 rows", params: {max: 3}}\n'
             if a.mode == "bad_check" else "")
    st = Path.cwd()
    (st / "pipelines" / pid).mkdir(parents=True, exist_ok=True)
    (st / "pipelines" / pid / "pipeline.py").write_text(PIPELINE.format(pid=pid))
    sys.stdout.flush()
    if a.mode in ("report_fail", "crash", "sleep"):
        (st / "contracts" / f"{pid}.yaml").write_text("partial: true\n")
        if a.mode == "report_fail":
            print("FINAL STATUS: FAILED could not infer a key")
            return 0
        if a.mode == "crash":
            print("Traceback: boom", file=sys.stderr)
            return 3
        for i in range(600):
            print(f"working {i}", flush=True)
            time.sleep(0.1)
        return 0
    (st / "contracts" / f"{pid}.yaml").write_text(CONTRACT.format(pid=pid, table=table, extra=extra))
    if a.mode == "extra_file":
        (st / "pipelines" / "helper.py").write_text("X = 1\n")
    if a.mode != "no_status":
        print("FINAL STATUS: SUCCESS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
