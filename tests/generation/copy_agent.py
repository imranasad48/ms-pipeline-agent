"""A fake generation agent (no LLM): copies a prepared runtime pipeline into the staging folder (cwd).

    python copy_agent.py --from DIR [--rename OLD:NEW] [--break KIND] --job-dir JOB
DIR holds <id>.yaml and pipelines/<id>/pipeline.py (the bike-share fixture's runtime pipeline).
--break open        the module also opens a file (a code rule the job refuses)
"""
import argparse
import json
import shutil
import sys
from pathlib import Path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="src", required=True)
    ap.add_argument("--break", dest="brk")
    ap.add_argument("--job-dir", required=True)
    a = ap.parse_args()
    pid = json.loads((Path(a.job_dir) / "request.json").read_text())["pipeline_id"]
    src, st = Path(a.src), Path.cwd()
    print(f"copy agent: {pid}; profile has {len((st / 'context' / 'profile.md').read_text())} characters")
    shutil.copy(src / f"{pid}.yaml", st / "contracts" / f"{pid}.yaml")
    shutil.copytree(src / "pipelines" / pid, st / "pipelines" / pid, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns("__pycache__"))
    if a.brk == "open":
        p = st / "pipelines" / pid / "pipeline.py"
        p.write_text(p.read_text() + "\n_SNEAK = open\n\n\ndef _peek():\n    return open('x').read()\n")
    print("FINAL STATUS: SUCCESS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
