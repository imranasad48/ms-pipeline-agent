"""A stand-in for the generation agent (no LLM) for dbt pipelines: copies prepared models and
custom-check queries into the staging folder (cwd), and the contract too unless the platform put
one there (a conversion).

    python copy_dbt_agent.py --from DIR [--break KIND] --job-dir JOB
DIR holds <id>/models/*.sql, <id>/tests/*.sql and <id>.yaml (the dbt contract).
--break place       the model names a dataset (a rule the job refuses)
--break wrong       the model builds another table than the Python pipeline (a conversion is refused)
--break messy       the model equals the Python pipeline on the files as delivered, not on messy ones
--break contract    the agent rewrites the contract the platform wrote (a conversion is refused)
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
    req = json.loads((Path(a.job_dir) / "request.json").read_text())
    pid = req["pipeline_id"]
    src, st = Path(a.src), Path.cwd()
    print(f"copy dbt agent: {pid}; convert={bool(req.get('convert'))}")
    contract = st / "contracts" / f"{pid}.yaml"
    if not req.get("convert"):
        shutil.copy(src / f"{pid}.yaml", contract)
    elif a.brk == "contract":
        contract.write_text(contract.read_text().replace("ride_ref_unique", "ride_ref_unique_changed"))
    if (src / "names.json").is_file():
        shutil.copy(src / "names.json", st / "names.json")
    for sub in ("models", "tests"):
        for p in sorted((src / pid / sub).glob("*.sql")):
            (st / "pipelines" / pid / sub).mkdir(parents=True, exist_ok=True)
            shutil.copy(p, st / "pipelines" / pid / sub / p.name)
    model = next((st / "pipelines" / pid / "models").glob("*.sql"))
    if a.brk == "place":
        model.write_text(model.read_text().replace("{{ ref('cleaned_rides') }}", "raw.rides"))
    if a.brk == "wrong":
        model.write_text(model.read_text().replace("r.minutes,", "r.minutes + 1 as minutes,"))
    if a.brk == "messy":
        text = model.read_text()                      # "the latest observation", leaving a missing time to the engine
        cut = "order by case when observed_at is null then 0 else 1 end, observed_at desc,"
        assert cut in text
        model.write_text(text.replace(cut, "order by observed_at desc,"))
    print("FINAL STATUS: SUCCESS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
