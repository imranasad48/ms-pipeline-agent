"""Suite-wide isolation: tests never see a real workspace (no $PA_WORKSPACE, no list of this computer's
workspaces ($DATAUTONOMIC_HOME is a temp folder), and the cwd is an empty
temp folder, so no workspace.yaml is found above it), and a test that switches the process timezone
(workspace.apply_timezone) cannot leak it into the next test."""
import os
import time
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(autouse=True)
def _no_workspace(monkeypatch, tmp_path_factory):
    for var in ("PA_WORKSPACE", "PA_DATA_ROOT", "PA_WAREHOUSE", "PA_EVALUATION_DIR", "PIPELINE_AGENT_USER"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("DATAUTONOMIC_HOME", str(tmp_path_factory.mktemp("home")))   # the list of workspaces
    monkeypatch.chdir(tmp_path_factory.mktemp("cwd"))
    tz = os.environ.get("TZ")
    yield
    if os.environ.get("TZ") != tz:
        if tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = tz
    time.tzset()
