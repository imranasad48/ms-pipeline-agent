"""System DAG (manual trigger only): check that the container sees the workspace data root and can
write the warehouse. Paths come from the generated compose environment."""
from datetime import datetime

from airflow.decorators import dag, task


@dag(dag_id="smoke_test", schedule=None, start_date=datetime(2026, 11, 1), catchup=False, tags=["system", "smoke"])
def smoke_test():
    @task
    def check_mounts():
        import json
        import os
        import sqlite3
        root, wh = os.environ["PA_DATA_ROOT"], os.environ["PA_WAREHOUSE"]
        counts = {}
        for src in sorted(os.listdir(root)):
            p = os.path.join(root, src)
            if os.path.isdir(p):
                counts[src] = sum(len(fs) for _, _, fs in os.walk(p))
        con = sqlite3.connect(wh)
        con.execute("CREATE TABLE IF NOT EXISTS smoke (ts TEXT, counts TEXT)")
        con.execute("INSERT INTO smoke VALUES (datetime('now'), ?)", (json.dumps(counts),))
        con.commit()
        con.close()
        print("DATA ROOT FILE COUNTS:", counts, "warehouse:", wh)
        return counts
    check_mounts()


smoke_test()
