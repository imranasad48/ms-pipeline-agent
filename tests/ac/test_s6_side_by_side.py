"""The tables that read one source are proven side by side, each for itself, as many at a time as the settings allow."""
from __future__ import annotations

import threading
import time
from types import SimpleNamespace

import pytest

from pipeline_agent.healing import heal as H
from pipeline_agent.healing.checks import slot


@pytest.mark.parametrize("places,most", [(1, 1), (3, 3)])
def test_the_tables_of_one_source_are_proven_side_by_side(places, most):
    settings, lock, now, seen = SimpleNamespace(loads_at_once=places), threading.Lock(), [0], []

    def load(name):
        with slot(settings):
            with lock:
                now[0] += 1
                seen.append(now[0])
            time.sleep(0.15)
            with lock:
                now[0] -= 1
        return name.upper()
    names = ["a", "b", "c", "d", "e"]
    assert list(H.for_each(settings, names, load).items()) == [(n, n.upper()) for n in names]
    assert max(seen) == most


def test_what_one_of_them_raises_is_raised():
    def load(name):
        if name == "b":
            raise ValueError("b does not build")
        return name
    with pytest.raises(ValueError, match="b does not build"):
        H.for_each(SimpleNamespace(loads_at_once=3), ["a", "b", "c"], load)


def test_an_approval_tries_its_tables_side_by_side_and_installs_none_when_one_fails(tmp_path, monkeypatch):
    from pipeline_agent.healing import proposals as PR
    lock, now, seen, installed = threading.Lock(), [0], [], []

    def tried(settings, root, pid):
        with lock:
            now[0] += 1
            seen.append(now[0])
        time.sleep(0.15)
        with lock:
            now[0] -= 1
        if pid == bad[0]:
            raise SystemExit(f"{pid} does not pass")
    bad = [""]
    (tmp_path / "case.json").write_text('{"runtime": true, "pipeline_id": "a", "original_sha256": {"contracts/a.yaml": "x"}, "live_files": []}')
    for name, value in {"fingerprint": lambda p: "x", "proposal_dir": lambda s, p: tmp_path, "_read_index": lambda s: {"p": {"status": "READY_FOR_APPROVAL"}},
                        "changed_files": lambda s, r: ["contracts/a.yaml"], "changed_pipelines": lambda p, c: ["a", "b", "c", "d"],
                        "validate_runtime_proposal": tried, "install_shared": lambda *a: [], "update_index": lambda *a, **k: None,
                        "install_runtime_proposal": lambda s, r, pid, checked: installed.append(pid)}.items():
        monkeypatch.setattr(PR, name, value)
    settings = SimpleNamespace(loads_at_once=3, workspace_root=None, actor="Noor", contracts_dir=tmp_path, live_path=lambda r: tmp_path / r)
    PR.apply_proposal(settings, "p", force_drift=True)
    assert max(seen) == 3 and installed == ["a", "b", "c", "d"]
    bad[0], installed[:] = "c", []
    with pytest.raises(SystemExit, match="c does not pass"):
        PR.apply_proposal(settings, "p", force_drift=True)
    assert installed == []
