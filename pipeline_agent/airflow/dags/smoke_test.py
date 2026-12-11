"""System DAG (manual trigger only): check that the container sees the workspace data root and can
record a line in the run record (through the service). Paths come from the generated compose environment."""
from datetime import datetime

from airflow.decorators import dag, task


@dag(dag_id="smoke_test", schedule=None, start_date=datetime(2026, 11, 1), catchup=False, tags=["system", "smoke"])
def smoke_test():
    @task
    def check_mounts():
        import json
        import os
        from pipeline_agent import workspace as W
        root, store = os.environ["PA_DATA_ROOT"], W.resolve().storage
        counts = {}
        for src in sorted(os.listdir(root)):
            p = os.path.join(root, src)
            if os.path.isdir(p):
                counts[src] = sum(len(fs) for _, _, fs in os.walk(p))
        # a line in the run record, written through the storage layer like everything else
        # (sent to the service, the one process that writes it: runtime/storage/owner.py)
        store.execute([["INSERT INTO _pa_smoke VALUES (datetime('now'), ?)", [json.dumps(counts)]]],
                      ddl="CREATE TABLE IF NOT EXISTS _pa_smoke (ts TEXT, counts TEXT)")
        print("DATA ROOT FILE COUNTS:", counts, "storage:", store.name)
        return counts
    check_mounts()


smoke_test()
