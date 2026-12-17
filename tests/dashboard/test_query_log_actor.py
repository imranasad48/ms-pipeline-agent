"""Brief X1, F11: the system's own queries are not counted as a person's use."""
from pipeline_agent.dashboard import query as Q


def test_the_systems_own_queries_are_counted_apart_from_peoples(tmp_path):
    db = tmp_path / "query_log.db"
    ok = Q.Result(status="ok", rows=[[1]], columns=["n"], tables=["trips"], duration_ms=2.0)
    Q.record(db, 'SELECT COUNT(*) AS n FROM "trips"', ok, actor="Asad Imran", output="csv")     # an old sweep row
    Q.record(db, 'SELECT COUNT(*) AS n FROM "trips"', ok, actor=Q.SYSTEM_ACTOR, output="csv")   # a sweep row now
    Q.record(db, 'SELECT * FROM trips', ok, actor="Asad Imran", output="page")                  # a person
    Q.record(db, 'SELECT COUNT(*) AS n FROM "trips"', ok, actor="Asad Imran", output="page")    # a person, on the page
    log = Q.load_log(db)
    assert log["totals"]["queries"] == 2 and log["totals"]["system"] == 2
    assert [r["sql"] for r in log["rows"]] == ['SELECT COUNT(*) AS n FROM "trips"', "SELECT * FROM trips"]
    assert log["tables"] == [("trips", 2)]
