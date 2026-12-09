"""Both storage backends behind one fixture: every test that takes ``make_storage`` runs on each."""
from __future__ import annotations

import pytest

from pipeline_agent.runtime.storage import bigquery as BQ
from pipeline_agent.runtime.storage import open_storage
from tests.storage.fake_bigquery import FakeProject

BACKENDS = ("local", "bigquery")


@pytest.fixture
def fake_project(monkeypatch):
    project = FakeProject(billing=False)
    monkeypatch.setattr(BQ, "API_FACTORY", project.api)
    monkeypatch.setattr(BQ, "FRESH_SECONDS", 0.0)          # every read checks the warehouse in tests
    return project


class Maker:
    """Makes storages of one backend in a folder: ``maker("live")``, ``maker("test", scope="t1")``."""

    def __init__(self, backend, folder, project):
        self.backend, self.folder, self.project = backend, folder, project

    def __call__(self, area="live", scope=None):
        if self.backend == "local":
            name = "warehouse.db" if area == "live" else f"test/{scope}.db"
            return open_storage(self.folder / name)
        ds = f"pa_ws_{area}"
        st = BQ.BigQueryStorage("fake-project", ds, self.folder / (f"bigquery_live.db" if area == "live"
                                                                   else f"test/{scope}.bq.db"),
                                "EU", "" if area == "live" else f"{scope}__", 60)
        st.ensure_dataset()
        return st

    def live_state(self):
        """Everything the live area holds, byte for byte (files) and row for row (the warehouse)."""
        files = {}
        for p in sorted(self.folder.glob("*")):
            if p.is_file():
                files[p.name] = p.read_bytes()
        return files, (self.project.snapshot("pa_ws_live") if self.backend == "bigquery" else None)


@pytest.fixture(params=BACKENDS)
def make_storage(request, tmp_path, fake_project):
    return Maker(request.param, tmp_path / "warehouse", fake_project)
