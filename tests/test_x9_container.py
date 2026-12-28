"""Brief X9: the checks and the loads run inside Airflow, which sees only the folders it is given. What a person
decided and what a person set must be there, as it is now. The container is stood in for by a folder made from the
compose file's own mounts: a mounted folder is the folder; a file mounted alone is that one file (its inode), so a
file put in its place is not seen, as Docker does it."""
from __future__ import annotations

import datetime as dt
import os
from pathlib import Path

import pytest
import yaml

from pipeline_agent import internal_api, normal
from pipeline_agent import workspace as W
from pipeline_agent.airflow import compose
from pipeline_agent.detection import watch
from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.config import load_config
from pipeline_agent.detection.manifest import compile_source

FIRST = dt.date(2027, 3, 1)


@pytest.fixture
def ws(tmp_path):
    (tmp_path / "data" / "in").mkdir(parents=True)
    ws = W.init(tmp_path / "ws", data_root=tmp_path / "data", name="acme")
    internal_api.ensure(ws, 8099)
    return ws


class Inside:
    """The workspace as a process in the container finds it."""

    def __init__(self, ws, to: Path):
        self.ws, self.to = ws, to
        doc = yaml.safe_load(compose.write(ws).read_text())["x-airflow-common"]
        self.env = doc["environment"]
        for m in doc["volumes"]:
            if not m["target"].startswith(compose.C_WS + "/"):
                continue
            src, dst = Path(m["source"]), to / Path(m["target"]).relative_to(compose.C_WS)
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.symlink_to(src) if src.is_dir() else os.link(src, dst)

    def config(self, monkeypatch) -> dict:
        monkeypatch.setenv("PA_IN_CONTAINER", self.env["PA_IN_CONTAINER"])
        try:
            return load_config(workspace=W.load(self.to))
        finally:
            monkeypatch.delenv("PA_IN_CONTAINER")


def test_what_a_person_called_normal_reaches_the_checks_that_run_inside_airflow(ws, tmp_path, monkeypatch):
    inside = Inside(ws, tmp_path / "in")
    inc = {"source_id": "sales", "check_id": "volume.row_count", "period": "2027-03-02", "files": ["in/s_2027-03-02.csv"]}
    normal.accept(ws.root, inc, "a person", "closed with a note")
    assert load_config(workspace=ws)["accepted"] == inside.config(monkeypatch)["accepted"] != {}
    normal.undo(ws.root, normal.key("sales", "volume.row_count", "2027-03-02"), "a person")
    assert inside.config(monkeypatch)["accepted"] == {}


def test_a_changed_number_reaches_the_checks_inside_airflow_however_the_file_was_saved(ws, tmp_path, monkeypatch):
    inside = Inside(ws, tmp_path / "in")
    new = ws.root / "saved.tmp"                          # as an editor saves: a new file in the old one's place
    new.write_text("sources: {sales: {volume: {row_count_margin: 0.4}}}\n")
    new.replace(ws.root / "thresholds.yaml")
    assert W.share_thresholds(ws.root) is True and W.share_thresholds(ws.root) is False
    assert inside.config(monkeypatch)["per_source"] == {"sales": {"volume": {"row_count_margin": 0.4}}}


def test_the_numbers_read_from_the_files_are_kept_where_the_checks_may_write(ws, tmp_path):
    mounts = {m["target"]: m for m in yaml.safe_load(compose.write(ws).read_text())["x-airflow-common"]["volumes"]}
    kept = watch.context_for(ws, load_config(workspace=ws)).facts_dir
    home = [m for m in mounts.values() if Path(kept).is_relative_to(m["source"])]
    assert home and not home[0].get("read_only")


@pytest.mark.parametrize("wait_h", [0, 6])
def test_a_file_in_a_folder_is_judged_by_the_deliveries_before_it_also_before_its_time_is_up(ws, wait_h):
    """The check that a file is complete reads it first when its time is not up yet. What it leaves for the other
    checks must be known by the same name, or the limits of the deliveries before it are not found."""
    from pipeline_agent import readiness as R
    data = ws.data_root / "in"
    for i in range(40):
        n = 100 + 10 * i                                 # it has grown: what was learned from the first 12 is far away
        f = data / f"s_{FIRST + dt.timedelta(days=i)}.csv"
        f.write_text("no,amount\n" + "".join(f"{i}-{r},1\n" for r in range(n)))
        os.utime(f, (1e9, 1e9))
    spec = compile_source({"id": "sales", "format": "csv", "path_pattern": "${DATA_ROOT}/in/s_{YYYY}-{MM}-{DD}.csv",
                           "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 6,
                                        "lateness_tolerance_hours": wait_h},
                           "expected_schema": {"no": "string", "amount": "int64"}, "unique": [["no"]]})
    from pipeline_agent.detection import learn as L
    cfg = load_config(workspace=False)
    cfg["learned"], cfg["accepted"] = {}, {}
    cfg["learned"] = {"sales": L.learn_source(spec, Context(ws.data_root, "", cfg), dates=[FIRST + dt.timedelta(days=i) for i in range(12)])}

    class M:
        sources, references = [spec], []
    last = FIRST + dt.timedelta(days=39)
    now = dt.datetime.combine(last, dt.time(8))
    ctx = Context(ws.data_root, "", cfg)
    gate = R.Gate(ws.data_root, tolerance_hours=lambda s: s.lateness_tolerance_hours, clock_now=now,
                  tokens=tuple(cfg["nulls"]["null_tokens"]))
    out = watch.run_pass([M], ctx, None, now, only_units={("sales", str(last))}, gate=gate)
    assert not out["errors"]
    assert [(f["check_id"], f["files"]) for f in out["units"][0]["findings"]] == []
