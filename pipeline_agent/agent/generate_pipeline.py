"""Generation Agent v0 — brief in, pipeline + DAG + contract out.

Runs with the workspace folder as its working directory (the dashboard's generation job sets that).
--data-root (else $PIPELINE_GEN_DATA_ROOT, else the active workspace's data_root) is the data the
agent inspects and self-tests against: the workspace's one data root, the same folder Airflow reads.
Restricted files (workspace.yaml restricted_files; --restricted or $PA_RESTRICTED_FILES, one pattern
per line) are named in the instructions so the agent never opens them."""
import argparse, os, sys, anyio
from pathlib import Path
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
  the contract (v2) in ./contracts/<pipeline_id>.yaml.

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
5. CONTRACT: write contracts/<pipeline_id>.yaml in contract format v2, exactly as
   specified in @@CONTRACT_DOC@@ (read it first; unknown fields are errors).
   brief (verbatim), created, version: 1, steps (file: pipelines/<pipeline_id>/pipeline.py),
   validation_checks (assertions on the destination table), destination
   {type: sqlite, table, path: "${WAREHOUSE_DB}", load_time_column} and build
   {test_db, attempts_used, status}. Per source declare what you OBSERVED, never guess:
   - path_pattern starting with ${DATA_ROOT}/, with explicit date tokens for
     the period in the file name,
     and a schedule (cadence, period, due time) matching how the files arrive;
   - reader options the files need (delimiter, encoding, records path, sheet, ...);
   - expected_schema types describe the SOURCE values (not the warehouse column);
   - unique keys, critical columns, ranges for numeric columns, closed value sets,
     ordering and series where the data has them; references between sources by id;
   - snapshot delivery (with max_unchanged_periods) when each file re-delivers the
     full current state instead of new records.
   Then run: @@PYTHON@@ -m pipeline_agent contracts validate <pipeline_id>
   and fix the contract until it prints VALID.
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
    doc = Path(__file__).resolve().parents[2] / "docs" / "contract.md"
    return (SYSTEM.replace("@@DATA_ROOT@@", root).replace("@@PYTHON@@", python or sys.executable)
                  .replace("@@CONTRACT_DOC@@", str(doc))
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
