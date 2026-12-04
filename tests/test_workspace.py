"""The workspace: init, resolution order, settings, restricted files, generated Airflow files, the
`pa` launcher, alert settings without env vars, proposal records and DAG protection."""
from __future__ import annotations

import json
import os
import ssl
import stat
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from pipeline_agent import workspace as W

REPO = Path(__file__).resolve().parents[1]


@pytest.fixture
def ws(tmp_path):
    data = tmp_path / "data"
    (data / "crm").mkdir(parents=True)
    return W.init(tmp_path / "ws", data, name="acme", timezone="Europe/Berlin", user="alice",
                  restricted_files=["error_manifest.*"], git=False)


# ------------------------------------------------------------------ init + layout
def test_init_writes_settings_layout_and_gitignore(ws, tmp_path):
    cfg = yaml.safe_load((ws.root / "workspace.yaml").read_text())
    assert cfg["name"] == "acme" and cfg["data_root"] == str((tmp_path / "data").resolve())
    assert cfg["timezone"] == "Europe/Berlin" and cfg["restricted_files"] == ["error_manifest.*"]
    for d in ("pipelines", "contracts", "learned", "proposals", "history", "state", "warehouse", "logs", "airflow"):
        assert (ws.root / d).is_dir(), d
    ignored = (ws.root / ".gitignore").read_text().split()
    assert {"state/", "warehouse/", "logs/", "airflow/", "secrets.env"} <= set(ignored)
    assert ws.user == "alice" and ws.warehouse == ws.root / "warehouse" / "warehouse.db"
    assert ws.incidents_db == ws.root / "state" / "incidents.db"
    assert ws.history == ws.root / "history" / "generation_history.jsonl"


def test_init_runs_git_init(tmp_path):
    (tmp_path / "d").mkdir()
    ws = W.init(tmp_path / "g", tmp_path / "d")
    assert (ws.root / ".git").is_dir()


def test_init_refuses_existing_workspace_missing_data_and_repo_location(ws, tmp_path):
    with pytest.raises(W.WorkspaceError):
        W.init(ws.root, tmp_path / "data", git=False)
    with pytest.raises(W.WorkspaceError):
        W.init(tmp_path / "other", tmp_path / "nope", git=False)
    with pytest.raises(W.WorkspaceError, match="outside the system repository"):
        W.init(REPO / "tests" / "ws_inside", tmp_path / "data", git=False)
    assert not (REPO / "tests" / "ws_inside").exists()


# -------------------------------------------------------------------- resolution
def test_resolution_order_flag_env_cwd_then_error(ws, tmp_path, monkeypatch):
    (tmp_path / "d2").mkdir()
    other = W.init(tmp_path / "ws2", tmp_path / "d2", git=False)
    with pytest.raises(W.WorkspaceError, match="no workspace"):
        W.resolve()
    monkeypatch.chdir(ws.root / "contracts")                      # search upward from cwd
    assert W.resolve().root == ws.root
    monkeypatch.setenv("PA_WORKSPACE", str(other.root))           # env beats cwd
    assert W.resolve().root == other.root
    assert W.resolve(ws.root).root == ws.root                     # flag beats env


def test_user_env_overrides_and_container_remaps(ws, monkeypatch):
    monkeypatch.setenv("PIPELINE_AGENT_USER", "bob")
    assert ws.user == "bob"
    monkeypatch.setenv("PA_DATA_ROOT", "/opt/pa/data")
    monkeypatch.setenv("PA_WAREHOUSE", "/opt/pa/warehouse/warehouse.db")
    assert ws.data_root == Path("/opt/pa/data") and ws.warehouse == Path("/opt/pa/warehouse/warehouse.db")


def test_apply_timezone_sets_process_zone(ws):
    import time
    ws.apply_timezone()
    assert os.environ["TZ"] == "Europe/Berlin" and time.tzname[0] in ("CET", "CEST")


# ------------------------------------------------------------- restricted files
def test_restricted_patterns_match_names_only():
    pats = ("error_manifest.*", "secret_*.csv")
    assert W.is_restricted("/x/data/error_manifest.json", pats)
    assert W.is_restricted("deep/secret_1.csv", pats)
    assert not W.is_restricted("/x/data/orders.csv", pats) and not W.is_restricted("a", ())
    assert W.restricted_tokens(pats) == ("error_manifest", "secret_")
    assert W.mentions_restricted("cat ERROR_MANIFEST.json", pats) and not W.mentions_restricted("ok", pats)


# ------------------------------------------------------------- detection settings
def test_detection_config_merges_workspace_thresholds_and_learned(ws):
    """The package holds generic thresholds only; a workspace overrides them globally or per source
    in thresholds.yaml and contributes learned values (learned/<source>.yaml)."""
    from pipeline_agent.detection import config as C
    base = C.load_config(workspace=False)
    for dataset_specific in ("cadence", "key_columns", "baselines", "formats", "iot_behavior"):
        assert dataset_specific not in base
    assert base["learned"] == {} and base["per_source"] == {}
    ws.thresholds.write_text("defaults: {nulls: {abs_delta: 0.5}}\n"
                             "sources: {src_a: {value_range: {margin: 0.9}}}\n")
    (ws.learned / "src_a.yaml").write_text("source_id: src_a\nvalues: {row_count: {min: 1, max: 2, periods: 9}}\n")
    cfg = C.load_config(workspace=ws)
    assert cfg["nulls"]["abs_delta"] == 0.5
    assert cfg["nulls"]["z"] == base["nulls"]["z"]                       # deep merge keeps the rest
    assert C.source_config(cfg, "src_a")["value_range"]["margin"] == 0.9
    assert C.source_config(cfg, "src_b")["value_range"]["margin"] == base["value_range"]["margin"]
    assert cfg["learned"]["src_a"]["values"]["row_count"] == {"min": 1, "max": 2, "periods": 9}
    assert cfg["run_health"]["airflow_snapshot"] == str(ws.airflow_snapshot)


def test_unknown_threshold_is_an_error(ws):
    import pytest
    from pipeline_agent.detection import config as C
    ws.thresholds.write_text("defaults: {nulls: {abs_detla: 0.5}}\n")
    with pytest.raises(C.ThresholdsError, match="abs_detla"):
        C.load_config(workspace=ws)
    ws.thresholds.write_text("sources: {src_a: {learning: {fence_k: 3}}}\n")
    with pytest.raises(C.ThresholdsError, match="learning"):
        C.load_config(workspace=ws)


# ------------------------------------------------------------------ Airflow files
def test_compose_file_mounts_the_workspace_and_sets_data_and_warehouse_env(ws):
    from pipeline_agent.airflow import compose
    f = compose.write(ws)
    doc = yaml.safe_load(f.read_text())
    common = doc["x-airflow-common"]
    env = common["environment"]
    assert env["DATA_ROOT"] == env["PA_DATA_ROOT"] == "/opt/pa/data"
    assert env["WAREHOUSE_DB"] == env["PA_WAREHOUSE"] == "/opt/pa/warehouse/warehouse.db"
    assert env["PA_WORKSPACE"] == "/opt/pa/workspace" and env["TZ"] == "Europe/Berlin"
    assert env["PYTHONPATH"] == "/opt/pa/lib:/opt/airflow/dags/pipelines"
    mounts = {m["target"]: m for m in common["volumes"]}
    assert mounts["/opt/pa/data"]["source"] == str(ws.data_root) and mounts["/opt/pa/data"]["read_only"]
    assert mounts["/opt/airflow/dags/pipelines"]["source"] == str(ws.pipelines)
    assert mounts["/opt/airflow/dags/system"]["source"].endswith("pipeline_agent/airflow/dags")
    assert mounts["/opt/pa/lib/pipeline_agent"]["read_only"]
    assert mounts["/opt/pa/warehouse"]["source"] == str(ws.warehouse.parent)
    # The host service owns the workspace state: Airflow gets a scratch folder for the pipelines it
    # runs and, read-only, where to reach the service's internal API. Never the state folder itself.
    assert "/opt/pa/workspace/state" not in mounts
    assert mounts["/opt/pa/workspace/state/runtime"]["source"] == str(ws.state / "runtime")
    assert mounts["/opt/pa/workspace/state/runtime"].get("read_only") is not True
    assert mounts["/opt/pa/workspace/state/internal"]["source"] == str(ws.state / "internal")
    # every file a run inside Airflow reads from the state folder lies in a folder it is given:
    # the held loads are published where the container can see them
    from pipeline_agent.lifecycle import Lifecycle
    from pipeline_agent.runtime import context as RC
    from pipeline_agent.state import Store
    held = RC.from_workspace(ws).holds
    assert str(held.parent) == mounts["/opt/pa/workspace/state/internal"]["source"]
    assert Lifecycle(Store(ws.incidents_db), ws.contracts).holds_path == held
    assert mounts["/opt/pa/workspace/state/internal"]["read_only"] is True
    assert env["PA_IN_CONTAINER"] == "1" and "host.docker.internal:host-gateway" in common["extra_hosts"]
    assert doc["name"] == "pa-acme" and doc["services"]["airflow-webserver"]["ports"] == ["8080:8080"]
    assert "data_generation" not in f.read_text() and "/opt/testbed" not in f.read_text()


def test_system_dags_are_never_manageable_workspace_dags_are(ws):
    from pipeline_agent.dashboard import airflow as afl
    assert {"detection_watch", "smoke_test"} <= afl.system_dag_ids()
    (ws.pipelines / "orders_dag.py").write_text("# dag\n")
    af = afl.AirflowCLI.for_workspace(ws)
    assert af.manageable("orders") and not af.manageable("detection_watch") and not af.manageable("../x")
    with pytest.raises(afl.AirflowError, match="system DAG"):
        af.unpause("detection_watch")


# ---------------------------------------------------------------------- launcher
def test_bin_pa_runs_from_any_directory_without_env(ws, tmp_path):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PA_", "PYTHONPATH"))}
    out = subprocess.run([str(REPO / "bin" / "pa"), "--workspace", str(ws.root), "status"], cwd=tmp_path,
                         env=env, capture_output=True, text=True, timeout=120)
    assert out.returncode == 0, out.stderr
    assert "workspace   acme" in out.stdout and str(ws.data_root) in out.stdout
    alias = subprocess.run([sys.executable, "-m", "pipeline_agent.detection", "--help"], cwd=REPO,
                           capture_output=True, text=True, timeout=60)
    assert alias.returncode == 0 and "calibrate" in alias.stdout


# ------------------------------------------------------------------------ alerts
def test_alert_backend_from_workspace_yaml_and_password_lookup(ws, monkeypatch):
    from pipeline_agent.alerts import mailer, secrets as S
    monkeypatch.setattr(S, "keychain_get", lambda w: None)
    assert mailer.from_workspace(ws, env={}).name == "file"
    cfg = yaml.safe_load((ws.root / "workspace.yaml").read_text())
    cfg["alerts"].update(backend="smtp", smtp={"host": "smtp.x", "port": 587, "user": "u@x", "to": "ops@x",
                                               "from": "pa@x"})
    (ws.root / "workspace.yaml").write_text(yaml.safe_dump(cfg))
    ws2 = W.load(ws.root)
    assert mailer.from_workspace(ws2, env={}).name == "file"          # no password anywhere -> file
    ws2.secrets_file.write_text("ALERT_SMTP_PASSWORD=s3cret\n")
    os.chmod(ws2.secrets_file, 0o644)
    assert S.smtp_password(ws2, env={}) is None                       # world-readable file is ignored
    os.chmod(ws2.secrets_file, 0o600)
    m = mailer.from_workspace(ws2, env={})
    assert m.name == "smtp" and m.sender == "pa@x" and m.recipient == "ops@x" and "s3cret" not in repr(m)
    assert S.password_source(ws2, env={}) == "secrets.env"
    monkeypatch.setattr(S, "keychain_get", lambda w: "fromkeychain")
    assert S.smtp_password(ws2, env={}) == "fromkeychain"             # keychain before the file
    assert S.smtp_password(ws2, env={"ALERT_SMTP_PASSWORD": "e"}) == "e"   # env first
    assert S.account(ws2) == "acme:smtp"


def test_keychain_set_passes_service_and_account(ws, monkeypatch):
    from pipeline_agent.alerts import secrets as S
    calls = []
    monkeypatch.setattr(S, "_security", lambda: "/usr/bin/security")
    monkeypatch.setattr(S.subprocess, "run", lambda argv, **k: calls.append(argv) or
                        subprocess.CompletedProcess(argv, 0, "", ""))
    S.keychain_set(ws, "pw")
    assert calls[0][:7] == ["/usr/bin/security", "add-generic-password", "-U", "-s", "pipeline-agent", "-a", "acme:smtp"]


def test_tls_context_loads_system_bundle_when_default_has_no_roots(monkeypatch, tmp_path):
    from pipeline_agent.alerts import mailer
    real = mailer.tls_context()                                     # the real one always verifies
    assert real.verify_mode == ssl.CERT_REQUIRED and real.check_hostname
    assert real.cert_store_stats()["x509_ca"] > 0                   # roots found with no SSL_CERT_FILE
    loaded = []

    class Ctx:
        verify_mode = ssl.CERT_REQUIRED
        def cert_store_stats(self): return {"x509_ca": 0}
        def load_verify_locations(self, cafile=None): loaded.append(cafile)

    monkeypatch.setattr(mailer.ssl, "create_default_context", lambda: Ctx())
    bundle = tmp_path / "cert.pem"
    bundle.write_text("x")
    ctx = mailer.tls_context(ca_files=(str(tmp_path / "missing.pem"), str(bundle)))
    assert loaded == [str(bundle)] and ctx.verify_mode == ssl.CERT_REQUIRED


def test_pa_alerts_test_uses_the_workspace_outbox_with_no_env(ws, capsys):
    from pipeline_agent.cli import main as pa
    assert pa(["--workspace", str(ws.root), "alerts", "test"]) == 0
    out = capsys.readouterr().out
    assert "backend: file" in out and str(ws.outbox) in out and len(list(ws.outbox.glob("*.eml"))) == 1
    assert pa(["--workspace", str(ws.root), "alerts", "list"]) == 0


# ----------------------------------------------------------------- healing paths
def test_healing_settings_map_repo_style_paths_onto_the_workspace(ws):
    from pipeline_agent.healing.settings import Settings
    s = Settings.from_workspace(ws)
    assert s.live_path("dags/orders/pipeline.py") == ws.pipelines / "orders" / "pipeline.py"
    assert s.live_path("pipelines/orders_dag.py") == ws.pipelines / "orders_dag.py"
    assert s.live_path("manifests/orders.yaml") == ws.contracts / "orders.yaml"
    assert s.index_path == ws.proposals / "index.json" and s.proposals_dir == ws.proposals_work
    assert s.actor == "alice" and s.restricted_files == ("error_manifest.*",)


def test_proposal_records_are_published_to_the_tracked_folder(ws):
    from pipeline_agent.healing import proposals as P
    from pipeline_agent.healing.settings import Settings
    s = Settings.from_workspace(ws)
    (ws.pipelines / "orders").mkdir()
    (ws.pipelines / "orders" / "pipeline.py").write_text("X = 1\n")
    work = ws.proposals_work / "p-1"
    (work / "staging" / "dags" / "orders").mkdir(parents=True)
    (work / "staging" / "dags" / "orders" / "pipeline.py").write_text("X = 2\n")
    (work / "staging" / "agent_out").mkdir()
    (work / "staging" / "agent_out" / "diagnosis.md").write_text("why")
    (work / "work").mkdir()
    (work / "work" / "big.csv").write_text("data")
    (work / "proposal.md").write_text("# Proposal p-1\n")
    (work / "case.json").write_text(json.dumps({"live_files": ["dags/orders/pipeline.py"]}))
    P.update_index(s, "p-1", status="READY_FOR_APPROVAL")
    rec = ws.proposals / "p-1"
    assert sorted(p.name for p in rec.iterdir()) == ["case.json", "diagnosis.md", "diff.patch", "proposal.md"]
    assert "-X = 1" in (rec / "diff.patch").read_text() and "+X = 2" in (rec / "diff.patch").read_text()
    assert json.loads((ws.proposals / "index.json").read_text())["p-1"]["status"] == "READY_FOR_APPROVAL"
    P.reject_proposal(s, "p-1", "no")
    assert not rec.exists() and (ws.proposals / "_archive" / "p-1" / "rejection.json").exists()
    assert json.loads((ws.proposals / "_archive" / "p-1" / "rejection.json").read_text())["decided_by"] == "alice"
    assert (ws.proposals_work / "_archive" / "p-1" / "work" / "big.csv").exists()   # bulky data stays in state/
