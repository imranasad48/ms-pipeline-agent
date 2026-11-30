"""Generation Agent v0 — brief in, pipeline + DAG + contract out.

Runs with the workspace folder as its working directory (the dashboard's generation job sets that).
--data-root (else $PIPELINE_GEN_DATA_ROOT, else the active workspace's data_root) is the data the
agent inspects and self-tests against: the workspace's one data root, the same folder Airflow reads.
Restricted files (workspace.yaml restricted_files; --restricted or $PA_RESTRICTED_FILES, one pattern
per line) are named in the instructions so the agent never opens them."""
import argparse, os, sys, anyio
from claude_agent_sdk import query, ClaudeAgentOptions

SYSTEM = """You are the Pipeline Generation Agent inside a self-healing data
engineering system. You build production Airflow pipelines from a plain-language
brief, and you MUST follow the workflow and constraints below exactly.

ENVIRONMENT (current working directory is the workspace folder):
- Source data (read-only): @@DATA_ROOT@@/
  Inspect it to see its folders and file formats.
- Airflow runs in Docker and sees the SAME data at /opt/pa/data and the
  warehouse at /opt/pa/warehouse/warehouse.db. On this host machine those live
  at @@DATA_ROOT@@ and ./warehouse/warehouse.db.
- Therefore ALL pipeline code must read paths from env vars with container
  defaults:  DATA_ROOT (default /opt/pa/data) and
  WAREHOUSE_DB (default /opt/pa/warehouse/warehouse.db).
- DAG files go in ./pipelines/, importable pipeline logic in ./pipelines/<pipeline_id>/,
  the contract (manifest) in ./contracts/<pipeline_id>.yaml.

MANDATORY WORKFLOW:
1. INSPECT: list and sample the relevant source files. Infer the schema
   (columns, types), row counts per file, null rates, key candidates.
2. DERIVE CHECKS first: from the brief + inspection, write down the validation
   assertions the pipeline must satisfy (e.g. all rows loaded, primary key
   unique, required columns non-null).
3. GENERATE: write pipelines/<pipeline_id>/pipeline.py (pure functions: extract,
   transform, load into sqlite warehouse; full-reload semantics, table replaced
   each run) and pipelines/<pipeline_id>_dag.py (Airflow DAG, schedule="@daily",
   catchup=False, one task per step calling the pipeline functions).
4. TEST YOURSELF: run the pipeline logic HERE on the host with
   DATA_ROOT=@@DATA_ROOT@@ WAREHOUSE_DB=./state/test_build.db
   using the project venv python (@@PYTHON@@). Then query the output
   db and verify every assertion from step 2. If anything fails, diagnose,
   fix, re-run. Maximum 5 repair attempts, then stop and report failure.
5. MANIFEST: write contracts/<pipeline_id>.yaml with exactly this structure:
   manifest_version, pipeline_id, brief (verbatim), created,
   sources: [ {id, format, path_pattern, expected_schema: {col: type},
               observed: {files, total_rows, null_rates}} ],
   steps: [ {id, file, function, description} ]   (file: pipelines/<pipeline_id>/pipeline.py),
   validation_checks: [ {id, type, description, params} ],
   destination: {type, table, path},
   build: {test_db, attempts_used, status}, version: 1.
   path_pattern starts with ${DATA_ROOT}/ (e.g. ${DATA_ROOT}/crm/orders_*.csv).
   Detection checks every source against this contract, so:
   - expected_schema types describe the SOURCE values (not the warehouse
     column) and use only: string, int64, float64, bool, date, datetime
     (e.g. a Yes/No column is string).
   - observed.null_rates count empty strings as null, like NULL/None/NaN/N/A.
   - If each file re-delivers the full current state (e.g. a master list)
     instead of new records, add to that source: delivery: snapshot and
     max_unchanged_periods: N, N >= the longest run of consecutive unchanged
     files observed.
6. REPORT: print a final line 'FINAL STATUS: SUCCESS' or 'FINAL STATUS: FAILED
   <reason>', plus a 3-line summary of what was built.

HARD CONSTRAINTS:
- Never modify anything under @@DATA_ROOT@@/ (read-only source data).
- Never touch docker, docker-compose, the airflow/ folder, or install packages.
- Only stdlib + pandas in pipeline code (both exist in the Airflow image).
- Clean up ./state/test_build.db at the end.@@RESTRICTED@@
"""


def _restricted_text(patterns) -> str:
    if not patterns:
        return ""
    return ("\n- NEVER read, open, list, grep or copy files matching: " + ", ".join(patterns)
            + "\n  (restricted: evaluation ground truth). If one shows up in a listing, ignore it.")


def system_prompt(data_root: str, restricted=(), python: str | None = None) -> str:
    """SYSTEM with the data root, the project python and the restricted patterns filled in."""
    root = str(data_root).rstrip("/")
    return (SYSTEM.replace("@@DATA_ROOT@@", root).replace("@@PYTHON@@", python or sys.executable)
                  .replace("@@RESTRICTED@@", _restricted_text(restricted)))


def default_data_root() -> str | None:
    if os.environ.get("PIPELINE_GEN_DATA_ROOT"):
        return os.environ["PIPELINE_GEN_DATA_ROOT"]
    try:
        sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
        from pipeline_agent import workspace as W
        ws = W.resolve_or_none()
        return str(ws.data_root) if ws else None
    except Exception:
        return None


def default_restricted() -> list:
    return [ln.strip() for ln in os.environ.get("PA_RESTRICTED_FILES", "").splitlines() if ln.strip()]


async def run(brief: str, data_root: str, restricted=()):
    opts = ClaudeAgentOptions(
        system_prompt=system_prompt(data_root, restricted),
        allowed_tools=["Read", "Write", "Edit", "Bash", "Glob", "Grep"],
        permission_mode="bypassPermissions",
        max_turns=120,
    )
    async for msg in query(prompt=f"BRIEF: {brief}", options=opts):
        for block in getattr(msg, "content", []) or []:
            t = getattr(block, "text", None)
            if t:
                print(t)
            name = getattr(block, "name", None)
            if name:
                inp = str(getattr(block, "input", ""))[:110].replace("\n", " ")
                print(f"  [tool] {name}: {inp}")
        if type(msg).__name__ == "ResultMessage":
            print("\n=== turns:", getattr(msg, "num_turns", "?"),
                  "| cost: subscription ===")

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--brief", required=True)
    ap.add_argument("--data-root", default=None,
                    help="data the agent inspects and self-tests against "
                         "(default: $PIPELINE_GEN_DATA_ROOT, else the active workspace's data_root)")
    ap.add_argument("--restricted", action="append", default=None,
                    help="glob pattern of files never to read (repeatable; default: $PA_RESTRICTED_FILES)")
    args = ap.parse_args()
    root = args.data_root or default_data_root()
    if not root:
        ap.error("no data root: pass --data-root, set $PIPELINE_GEN_DATA_ROOT, or run inside a workspace")
    anyio.run(run, args.brief, root, args.restricted if args.restricted is not None else default_restricted())
