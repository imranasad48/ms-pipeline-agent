"""One sign-in and one connection serve every storage object of a thread (brief T3: a run opens a
storage object for every layer, scope and build area, and each used to sign in before its first
call). Nothing about what is asked of the warehouse changes: only who carries the request."""
from __future__ import annotations

import threading

import pytest

pytest.importorskip("google.cloud.bigquery")

from google.auth.credentials import AnonymousCredentials  # noqa: E402

from pipeline_agent.runtime.storage import bigquery as B  # noqa: E402
from pipeline_agent.runtime.storage import credentials as CR  # noqa: E402


@pytest.fixture
def signins(monkeypatch):
    made = []

    def for_project(project):
        made.append(project)
        return AnonymousCredentials()
    monkeypatch.setattr(CR, "for_project", for_project)
    monkeypatch.setattr(B, "_CLIENTS", {})
    return made


def test_two_datasets_of_a_project_share_the_connection_and_keep_their_own_dataset(signins):
    a = B.GoogleApi("a-project", "pa_x_live", "US")
    b = B.GoogleApi("a-project", "pa_x_raw_test", "US")
    assert a.client is b.client and signins == ["a-project"]
    assert (a.ref.dataset_id, b.ref.dataset_id) == ("pa_x_live", "pa_x_raw_test")
    assert type(a.client._http).request is not None and a.client._http.__class__.__name__ == "Timed"


def test_another_project_place_or_thread_has_its_own(signins):
    a = B.GoogleApi("a-project", "d", "US")
    assert B.GoogleApi("b-project", "d", "US").client is not a.client
    assert B.GoogleApi("a-project", "d", "EU").client is not a.client
    other = []
    t = threading.Thread(target=lambda: other.append(B.GoogleApi("a-project", "d", "US").client))
    t.start()
    t.join()
    assert other[0] is not a.client
    assert len(signins) == 4


def test_credentials_a_caller_gives_are_used_as_they_are_and_never_shared(signins):
    mine = AnonymousCredentials()
    a = B.GoogleApi("a-project", "d", "US", credentials=mine)
    b = B.GoogleApi("a-project", "d", "US")
    assert a.client is not b.client and a.client._credentials is mine and signins == ["a-project"]


def test_a_connection_is_made_again_after_its_age_so_a_replaced_key_is_picked_up(signins, monkeypatch):
    a = B.GoogleApi("a-project", "d", "US")
    now = B.time.monotonic()
    monkeypatch.setattr(B.time, "monotonic", lambda: now + B.CLIENT_AGE_S + 1)
    assert B.GoogleApi("a-project", "d", "US").client is not a.client
    assert signins == ["a-project", "a-project"]
