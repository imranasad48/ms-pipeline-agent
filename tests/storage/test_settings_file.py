"""workspace.yaml is written in place. A running Airflow mounts that one file into its containers:
a writer that puts another file in its place leaves the containers with a file that is gone, and
every DAG, detection included, fails to load until Airflow is restarted."""
from __future__ import annotations

import yaml

from pipeline_agent import workspace as W
from pipeline_agent.runtime.storage import workspace as SW


def test_recording_the_storage_keeps_the_settings_file_the_same_file(tmp_path):
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="x", timezone="UTC", git=False)
    f = ws.root / "workspace.yaml"
    f.write_text(f.read_text() + "# a line the owner wrote\n")
    held = open(f)                                   # what a container holds: this file, not its name
    before = f.stat().st_ino
    ws2 = SW.save(ws, backend="local", bigquery={"expiry_days": 60})
    assert f.stat().st_ino == before and not list(ws.root.glob("*.tmp"))
    held.seek(0)
    seen = held.read()
    held.close()
    assert seen == f.read_text() and "# a line the owner wrote" in seen
    assert yaml.safe_load(seen)["storage"]["bigquery"]["expiry_days"] == 60
    assert SW.config(ws2)["backend"] == "local"


def test_write_settings_replaces_longer_text_completely(tmp_path):
    f = tmp_path / "workspace.yaml"
    f.write_text("name: a-long-name-that-goes-away\nuser: someone\n")
    ino = f.stat().st_ino
    W.write_settings(tmp_path, "name: b\n")
    assert f.read_text() == "name: b\n" and f.stat().st_ino == ino


def test_a_quota_refusal_is_not_called_a_key_problem():
    from pipeline_agent.runtime.storage.bigquery import plain_error

    class Forbidden(Exception):
        pass
    said = plain_error(Forbidden("403 Quota exceeded: Your project exceeded quota for free storage for projects. "
                                 "reason: quotaExceeded, location: free.storage"))
    assert "free storage limit" in said and "key" not in said
    assert "permission denied" in plain_error(Forbidden("403 Access Denied: Table x: User does not have permission"))
