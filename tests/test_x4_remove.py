"""Brief X4, stage 6: `pa workspaces remove <name>`.

It refuses a running workspace; it prints what it removes (the menu entry, the Docker containers and
volumes of the workspace's own Compose project, and only with --delete-files the folder and the data
root) and what it leaves (BigQuery datasets, Keychain entries, with how to remove them); it asks for
the workspace's name to be typed; it refuses supply_chain unless a second flag is given. Docker is a
stand-in here: nothing on this computer is touched.
"""
from __future__ import annotations

import builtins

import pytest

from pipeline_agent import cli
from pipeline_agent import remove as RM
from pipeline_agent import workspace as W
from pipeline_agent import workspaces as WL

PROJECT_LABEL = "label=com.docker.compose.project="


class Docker:
    """What `docker` would answer: containers and volumes by Compose project; every call kept."""

    def __init__(self, projects: dict):
        self.projects, self.calls = projects, []

    def __call__(self, args, timeout=120):
        self.calls.append(list(args))
        flt = next((a for a in args if a.startswith(PROJECT_LABEL)), "")
        proj = self.projects.get(flt[len(PROJECT_LABEL):], {})
        if args[:2] == ["ps", "-a"]:
            return 0, "".join(f"{n}\t{st}\n" for n, st in proj.get("containers", []))
        if args[:2] == ["volume", "ls"]:
            return 0, "".join(f"{v}\n" for v in proj.get("volumes", []))
        return 0, ""


def _ws(tmp_path, name):
    data = tmp_path / f"data_{name}"
    data.mkdir()
    (data / "a.csv").write_text("x\n1\n")
    ws = W.init(tmp_path / f"ws_{name}", data, name=name, git=False)
    WL.add(ws.root, ws.name)
    return ws


def _remove(monkeypatch, capsys, name, typed, *flags):
    monkeypatch.setattr(builtins, "input", lambda prompt="": typed)
    code = cli.main(["workspaces", "remove", name, *flags])
    return code, capsys.readouterr().out


@pytest.fixture
def docker(monkeypatch):
    d = Docker({"pa-city-bikes": {"containers": [("pa-city-bikes-airflow-1", "exited"), ("pa-city-bikes-grafana-1", "exited")],
                                  "volumes": ["pa-city-bikes_pgdata"]},
                "pa-other": {"containers": [("pa-other-airflow-1", "exited")], "volumes": ["pa-other_pgdata"]}})
    monkeypatch.setattr(RM, "_docker", d)
    return d


def test_it_says_what_it_removes_and_leaves_and_needs_the_name_typed(tmp_path, monkeypatch, capsys, docker):
    ws = _ws(tmp_path, "city-bikes")
    code, out = _remove(monkeypatch, capsys, "city-bikes", "city bikes")          # not the name: nothing happens
    assert code == 1 and "not removed" in out
    assert "the Docker containers of Compose project pa-city-bikes: pa-city-bikes-airflow-1, pa-city-bikes-grafana-1" in out
    assert "the Docker volumes of that project: pa-city-bikes_pgdata" in out
    assert "Keychain entry (email password)" in out and "security delete-generic-password" in out
    assert f"the folder {ws.root}" in out and "--delete-files" in out                      # left without the flag
    assert not [c for c in docker.calls if c[0] in ("rm", "volume") and c[1] != "ls"]
    assert any(x["root"] == str(ws.root) for x in WL.load())
    code, out = _remove(monkeypatch, capsys, "city-bikes", "city-bikes")
    assert code == 0 and "removed menu entry: city-bikes" in out
    assert ["rm", "-f", "pa-city-bikes-airflow-1", "pa-city-bikes-grafana-1"] in docker.calls
    assert ["volume", "rm", "pa-city-bikes_pgdata"] in docker.calls
    assert not any("pa-other" in " ".join(c) for c in docker.calls if c[0] in ("rm",) or c[:2] == ["volume", "rm"])
    assert not any(x["root"] == str(ws.root) for x in WL.load())
    assert ws.root.exists() and ws.data_root.exists()                                    # files kept


def test_delete_files_removes_the_folder_and_the_data_root(tmp_path, monkeypatch, capsys, docker):
    ws = _ws(tmp_path, "city-bikes")
    code, out = _remove(monkeypatch, capsys, "city-bikes", "city-bikes", "--delete-files")
    assert code == 0 and f"the folder {ws.root} and everything in it" in out
    assert not ws.root.exists() and not ws.data_root.exists()


def test_a_data_root_another_workspace_reads_is_never_deleted(tmp_path, monkeypatch, capsys, docker):
    ws = _ws(tmp_path, "city-bikes")
    other = W.init(tmp_path / "ws_twin", ws.data_root, name="twin", git=False)
    WL.add(other.root, other.name)
    code, out = _remove(monkeypatch, capsys, "city-bikes", "city-bikes", "--delete-files")
    assert code == 1 and "also read by twin" in out and ws.root.exists() and ws.data_root.exists()


def test_a_running_workspace_is_refused(tmp_path, monkeypatch, capsys, docker):
    _ws(tmp_path, "city-bikes")
    import pipeline_agent.service as SV
    monkeypatch.setattr(SV, "service_state", lambda ws: {"pid": 1})
    code, out = _remove(monkeypatch, capsys, "city-bikes", "city-bikes")
    assert code == 1 and "is running" in out and "pa down" in out
    monkeypatch.setattr(SV, "service_state", lambda ws: None)
    docker.projects["pa-city-bikes"]["containers"][0] = ("pa-city-bikes-airflow-1", "running")
    code, out = _remove(monkeypatch, capsys, "city-bikes", "city-bikes")
    assert code == 1 and "Airflow is running" in out
    assert not [c for c in docker.calls if c[0] == "rm"]


def test_supply_chain_is_refused_without_its_second_flag(tmp_path, monkeypatch, capsys, docker):
    ws = _ws(tmp_path, "supply_chain")
    code, out = _remove(monkeypatch, capsys, "supply_chain", "supply_chain", "--delete-files")
    assert code == 1 and "real workspace" in out and ws.root.exists()
    assert any(x["root"] == str(ws.root) for x in WL.load())
    assert RM.plan("supply_chain", protected_ok=True)["name"] == "supply_chain"        # only with the second flag


def test_an_unknown_name_is_refused(tmp_path, monkeypatch, capsys, docker):
    _ws(tmp_path, "city-bikes")
    code, out = _remove(monkeypatch, capsys, "city-bike", "city-bike")
    assert code == 1 and "no workspace on the list is called" in out


def test_a_bigquery_workspace_leaves_its_datasets_and_its_key_with_how_to_remove_them(tmp_path, monkeypatch, docker):
    data = tmp_path / "bqdata"
    data.mkdir()
    ws = W.init(tmp_path / "ws_bq", data, name="bq-one", git=False,
                extra={"storage": {"backend": "bigquery", "bigquery": {"project": "p1", "location": "US",
                                                                       "live_dataset": "pa_bq_one_live",
                                                                       "test_dataset": "pa_bq_one_test"}}})
    WL.add(ws.root, ws.name)
    said = RM.describe(RM.plan("bq-one"))
    assert "It leaves:" in said and "BigQuery datasets: pa_bq_one_live, pa_bq_one_test in project p1" in said
    assert "bq rm -r -f --dataset p1:<dataset>" in said
    assert "security delete-generic-password -s pipeline-agent-bigquery -a p1" in said


def test_the_commands_it_leaves_to_run_by_hand_can_be_pasted_for_a_name_with_spaces(tmp_path, monkeypatch, docker):
    """Seen when the Polish trial was removed: "-a Polish trial:smtp" would not paste as one argument."""
    import shlex
    _ws(tmp_path, "Polish trial")
    left = RM.plan("Polish trial", delete_files=False)["left"]
    how = next(x[2] for x in left if x[0] == "Keychain entry (email password)")
    assert shlex.split(how)[-2:] == ["-a", "Polish trial:smtp"]


@pytest.mark.parametrize("typed,code", [("Setup look", 0), ("setup_look", 0), ("setup look", 0), ("Setup", 1), ("", 1)])
def test_the_name_shown_and_the_folder_s_name_are_both_accepted(tmp_path, monkeypatch, capsys, docker, typed, code):
    """Brief X7, 4.6: it was found as "Setup look" and then only took "setup_look"."""
    _ws(tmp_path, "setup_look")
    got, out = _remove(monkeypatch, capsys, "Setup look", typed)
    assert got == code and ("not removed" in out) == bool(code)
