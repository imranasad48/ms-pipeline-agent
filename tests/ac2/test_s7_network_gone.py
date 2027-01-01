"""Brief AC2, stage 7 (found by rule 9): a stopped workspace whose network was taken out of Docker comes back with `pa up` alone."""
import subprocess
from types import SimpleNamespace

import pytest

from pipeline_agent.airflow import compose

GONE = "Error response from daemon: failed to set up container networking: network 23aa78415cdc4a5eee3eefa407d66ba2ffc6b3332ba9d6244c26a1466c70aa44 not found"


@pytest.mark.parametrize("said,anew", [(GONE, True), ("Error response from daemon: port is already allocated", False)])
def test_containers_whose_network_is_gone_are_made_anew_and_other_failures_are_said(monkeypatch, said, anew):
    parts = ["postgres", "airflow-webserver", "airflow-scheduler", "grafana"]
    up, asked = {"postgres"}, []

    def run(ws, *args, **k):
        asked.append(args)
        names = [a for a in args if a in parts]
        if "--force-recreate" in args or set(names) <= up:
            up.update(names)
            return subprocess.CompletedProcess(args, 0, "", "")
        return subprocess.CompletedProcess(args, 1, "", said)

    def looks(ws):
        return {s: {"id": s, "state": "running" if s in up else "exited", "health": "", "trouble": "" if s in up else "stopped"} for s in parts}
    monkeypatch.setattr(compose, "run", run)
    monkeypatch.setattr(compose, "looks", looks)
    monkeypatch.setattr(compose, "services", lambda ws: parts)
    monkeypatch.setattr(compose, "healthy", lambda ws: len(up) == 4)
    monkeypatch.setattr(compose, "health", lambda ws: {"metadatabase": {"status": "healthy"}, "scheduler": {"status": "healthy"}})
    monkeypatch.setattr(compose, "wait_healthy", lambda ws, **k: True)
    monkeypatch.setattr(compose, "last_words", lambda ws, s: "")
    monkeypatch.setattr(compose.GF, "state", lambda ws: {"up": "grafana" in up})
    out = {p["part"]: p for p in compose.repair(SimpleNamespace(), log=lambda *_: None)}
    assert all(p["ok"] for p in out.values()) is anew
    assert sum("--force-recreate" in a for a in asked) == (1 if anew else 0)          # once, not again and again
    if not anew:
        assert "port is already allocated" in out["grafana"]["why"]
