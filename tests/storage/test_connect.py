"""Connecting a workspace to its storage from the command line (`pa storage ...`, `pa secrets set
bigquery-key`), the token an Airflow task is handed, and the Storage card. No network: BigQuery
is the in-memory double and the Keychain is a dict."""
from __future__ import annotations

import hashlib
import json

import pytest

from pipeline_agent import cli
from pipeline_agent import internal_api as IA
from pipeline_agent import workspace as W
from pipeline_agent.runtime.storage import connect as CN
from pipeline_agent.runtime.storage import credentials as CR
from pipeline_agent.runtime.storage import workspace as SW

PROJECT = "fake-project"
SECRET = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7-not-a-real-key"
KEY = json.dumps({"type": "service_account", "project_id": PROJECT, "private_key_id": "abc123",
                  "private_key": f"-----BEGIN PRIVATE KEY-----\n{SECRET}\n-----END PRIVATE KEY-----\n",
                  "client_email": f"loader@{PROJECT}.iam.gserviceaccount.com"})


@pytest.fixture
def chain(monkeypatch):
    held = {}
    monkeypatch.setattr(CR, "keychain_set", lambda project, text: held.__setitem__(project, text))
    monkeypatch.setattr(CR, "keychain_get", lambda project: CR.check_key_text(held[project]) if project in held else None)
    return held


@pytest.fixture
def ws(tmp_path, fake_project, chain):
    (tmp_path / "data").mkdir()
    return W.init(tmp_path / "ws", tmp_path / "data", name="Shop Floor", timezone="UTC", git=False)


def pa(ws, *args, capsys):
    capsys.readouterr()
    code = cli.main(["--workspace", str(ws.root), *args])
    return code, capsys.readouterr().out


def everything_written(root) -> str:
    return "\n".join(p.read_text(errors="replace") for p in root.rglob("*") if p.is_file())


def test_the_key_goes_from_a_file_to_the_keychain_and_nowhere_else(ws, chain, tmp_path, capsys):
    f = tmp_path / "key.json"
    f.write_text(KEY)
    code, out = pa(ws, "secrets", "set", "bigquery-key", "--from-file", str(f), capsys=capsys)
    assert code == 0 and chain == {PROJECT: KEY}
    assert "stored in the macOS Keychain" in out and f"loader@{PROJECT}" in out
    assert f"You may now delete the file {f}" in out
    assert f"pa storage connect bigquery --project {PROJECT}" in out
    assert SECRET not in out and "PRIVATE KEY" not in out and "abc123" not in out
    assert SECRET not in everything_written(ws.root)


@pytest.mark.parametrize("text,why", [
    ("not json", "not JSON"),
    (json.dumps({"type": "authorized_user"}), "not a service-account key"),
    (json.dumps({"type": "service_account", "project_id": PROJECT, "private_key": SECRET}), "lacks: client_email"),
])
def test_a_file_that_is_not_a_key_is_refused_without_quoting_it(ws, chain, tmp_path, capsys, text, why):
    f = tmp_path / "key.json"
    f.write_text(text)
    code, out = pa(ws, "secrets", "set", "bigquery-key", "--from-file", str(f), capsys=capsys)
    assert code == 1 and why in out and chain == {} and SECRET not in out


def test_connect_records_where_bigquery_is_and_never_the_key(ws, chain, capsys):
    chain[PROJECT] = KEY
    code, out = pa(ws, "storage", "connect", "bigquery", "--project", PROJECT, "--location", "EU", capsys=capsys)
    assert code == 0 and "still uses local storage" in out
    cfg = SW.config(W.load(ws.root))
    assert cfg["backend"] == "local"
    assert cfg["bigquery"] == {"project": PROJECT, "location": "EU", "live_dataset": "pa_shop_floor_live",
                               "test_dataset": "pa_shop_floor_test"}
    text = (ws.root / "workspace.yaml").read_text()
    assert "pa_shop_floor_live" in text and SECRET not in text and "private_key" not in text
    code, out = pa(ws, "storage", "connect", "bigquery", "--project", "Bad Project", "--location", "EU", capsys=capsys)
    assert code == 2 and "not a project id" in out


def test_the_check_says_what_works_and_which_limits_the_project_has(ws, chain, fake_project, capsys):
    chain[PROJECT] = KEY
    pa(ws, "storage", "connect", "bigquery", "--project", PROJECT, "--location", "EU", capsys=capsys)
    code, out = pa(ws, "storage", "test", capsys=capsys)
    assert code == 0, out
    for needle in ("Local storage (in use)", "BigQuery storage (not in use)", "The key works",
                   "The live dataset pa_shop_floor_live was created", "The test dataset pa_shop_floor_test was created",
                   "A table can be loaded", "New rows can be added", "A table can be replaced as a whole in one step",
                   "This project has no billing", "Row-level statements", "Tables expire",
                   "everything a load depends on worked"):
        assert needle in out, needle
    assert "FAIL" not in out and SECRET not in out
    assert SW.config(W.load(ws.root))["bigquery"]["expiry_days"] == 60
    assert fake_project.snapshot("pa_shop_floor_test") == {}             # the check leaves nothing behind
    assert SW.scopes(W.load(ws.root)) == []
    code, out = pa(ws, "storage", "test", capsys=capsys)                  # a second time: the datasets exist
    assert code == 0 and "The live dataset pa_shop_floor_live exists" in out


def test_without_a_key_the_check_says_how_to_store_one(ws, capsys):
    pa(ws, "storage", "connect", "bigquery", "--project", PROJECT, "--location", "EU", capsys=capsys)
    code, out = pa(ws, "storage", "test", "bigquery", capsys=capsys)
    assert code == 1 and "There is no key for project fake-project in the Keychain" in out
    assert "pa secrets set bigquery-key --from-file" in out
    code, out = pa(ws, "storage", "use", "bigquery", capsys=capsys)
    assert code == 1 and "not switched" in out and SW.config(W.load(ws.root))["backend"] == "local"


def test_use_switches_to_bigquery_and_back_and_each_side_keeps_what_it_holds(ws, chain, fake_project, capsys,
                                                                               monkeypatch):
    import pandas as pd
    chain[PROJECT] = KEY
    ws.storage.replace_table("orders", pd.DataFrame({"id": [1, 2, 3]}))
    local_before = hashlib.sha256(ws.local_warehouse.read_bytes()).hexdigest()
    pa(ws, "storage", "connect", "bigquery", "--project", PROJECT, "--location", "EU", capsys=capsys)

    from pipeline_agent import service
    monkeypatch.setattr(service, "service_state", lambda w: {"pid": 4242})
    code, out = pa(ws, "storage", "use", "bigquery", capsys=capsys)
    assert code == 1 and "the service is running (pid 4242)" in out and "pa down" in out
    assert SW.config(W.load(ws.root))["backend"] == "local"
    monkeypatch.setattr(service, "service_state", lambda w: None)

    code, out = pa(ws, "storage", "use", "bigquery", capsys=capsys)
    assert code == 0 and "the workspace now uses bigquery storage" in out, out
    now = W.load(ws.root)
    assert now.storage.capabilities.row_level is False and str(now.warehouse).startswith("bigquery://")
    assert now.storage.tables() == []                                     # nothing was copied: pipelines load it
    now.storage.replace_table("orders", pd.DataFrame({"id": [7]}))
    assert len(fake_project.snapshot("pa_shop_floor_live")["orders"][1]) == 1
    assert hashlib.sha256(ws.local_warehouse.read_bytes()).hexdigest() == local_before

    code, out = pa(ws, "storage", "show", capsys=capsys)
    assert "Storage in use: BigQuery" in out and f"dataset {PROJECT}.pa_shop_floor_live" in out
    assert "the test area is clean" in out and f"in the macOS Keychain, for loader@{PROJECT}" in out
    assert "everything worked" in out and SECRET not in out

    code, out = pa(ws, "storage", "use", "local", capsys=capsys)
    assert code == 0 and "the workspace now uses local storage" in out
    back = W.load(ws.root)
    assert back.warehouse == ws.local_warehouse and back.storage.rows("orders")[1] == [(1,), (2,), (3,)]
    assert hashlib.sha256(ws.local_warehouse.read_bytes()).hexdigest() == local_before
    assert len(fake_project.snapshot("pa_shop_floor_live")["orders"][1]) == 1
    code, out = pa(ws, "storage", "show", capsys=capsys)
    assert "Storage in use: local" in out and f"BigQuery: connected to project {PROJECT} (EU), not in use" in out


def test_a_switch_is_refused_while_a_try_is_unfinished(ws, chain, capsys):
    import pandas as pd
    chain[PROJECT] = KEY
    pa(ws, "storage", "connect", "bigquery", "--project", PROJECT, "--location", "EU", capsys=capsys)
    SW.test(ws, "proposal_1__patched").replace_table("orders", pd.DataFrame({"id": [1]}))
    code, out = pa(ws, "storage", "use", "bigquery", capsys=capsys)
    assert code == 1 and "unfinished tries (proposal_1__patched)" in out


def test_a_task_is_handed_a_short_lived_token_for_the_workspaces_project_only(ws, chain, monkeypatch, capsys):
    chain[PROJECT] = KEY
    assert IA.storage_token(ws, PROJECT) == {"error": "this workspace is not connected to that BigQuery project"}
    pa(ws, "storage", "connect", "bigquery", "--project", PROJECT, "--location", "EU", capsys=capsys)
    asked = []

    def token(project):
        asked.append(project)
        return {"token": "ya29.short-lived", "expires_at": "2026-12-10T12:00:00+00:00"}
    monkeypatch.setattr(CR, "access_token", token)
    assert IA.storage_token(ws, "another-project") == {"error": "this workspace is not connected to that BigQuery project"}
    assert asked == []
    got = IA.storage_token(ws, PROJECT)
    assert got == {"token": "ya29.short-lived", "expires_at": "2026-12-10T12:00:00+00:00"} and asked == [PROJECT]
    assert SECRET not in json.dumps(got)
    chain.clear()
    monkeypatch.undo()
    monkeypatch.setattr(CR, "keychain_get", lambda project: None)
    assert "there is no BigQuery key" in IA.storage_token(ws, PROJECT)["error"]


def test_in_a_container_access_comes_from_the_host_service_as_a_token(ws, chain, monkeypatch):
    """No Keychain, no key: the task's credentials ask the internal API and hold only the token."""
    monkeypatch.setattr(CR, "keychain_get", lambda project: None)
    monkeypatch.setenv("PA_IN_CONTAINER", "1")
    monkeypatch.setenv(W.ENV_VAR, str(ws.root))
    calls = []

    class Client:
        def post(self, path, body):
            calls.append((path, body))
            return {"token": "ya29.short-lived", "expires_at": "2026-12-10T12:00:00+00:00"}
    monkeypatch.setattr(IA.Client, "for_workspace", classmethod(lambda cls, w, timeout=600: Client()))
    creds = CR.for_project(PROJECT)
    creds.refresh(None)
    assert creds.token == "ya29.short-lived" and calls == [("/internal/storage/token", {"project": PROJECT})]
    assert not hasattr(creds, "_signer") and "private_key" not in json.dumps(sorted(vars(creds)), default=str)


def test_the_storage_card_shows_the_same_facts(ws, chain, fake_project, capsys):
    from pipeline_agent.dashboard import health
    from pipeline_agent.dashboard.data import Paths
    chain[PROJECT] = KEY
    paths = Paths(manifests=ws.contracts, warehouse=ws.warehouse, incidents=ws.state / "incidents.db",
                  proposals=ws.state / "none.json", root=ws.root)
    html = health._storage_card(paths)
    assert "Storage in use" in html and "local" in html and "not connected" in html and "nothing: it is clean" in html
    pa(ws, "storage", "connect", "bigquery", "--project", PROJECT, "--location", "EU", capsys=capsys)
    pa(ws, "storage", "use", "bigquery", capsys=capsys)
    now = W.load(ws.root)
    paths = Paths(manifests=now.contracts, warehouse=now.warehouse, incidents=now.state / "incidents.db",
                  proposals=now.state / "none.json", root=now.root)
    html = health._storage_card(paths)
    for needle in ("BigQuery", f"dataset {PROJECT}.pa_shop_floor_live", f"dataset {PROJECT}.pa_shop_floor_test",
                   "everything a load depends on worked", "This project has no billing", "Tables expire",
                   f"loader@{PROJECT}"):
        assert needle in html, needle
    assert SECRET not in html
    assert CN.describe(now)["backend"] == "bigquery"
