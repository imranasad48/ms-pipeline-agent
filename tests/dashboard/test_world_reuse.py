"""The pages' one gathering (ui/model.world): reused while young, shown at once while older only if
nothing it read has changed, gathered again (and waited for) when something has (brief X1, speed)."""
import itertools
import time
import types

import pytest

from pipeline_agent.dashboard import health_data as HD
from pipeline_agent.dashboard.ui import model as M


@pytest.fixture
def rig(monkeypatch):
    HD.clear_cache()
    made = itertools.count(1)

    class Fake:
        def __init__(self, paths, now):
            self.n = next(made)

    state = {"inputs": ("a",)}
    monkeypatch.setattr(M, "World", Fake)
    monkeypatch.setattr(M, "inputs", lambda paths: state["inputs"])
    paths = types.SimpleNamespace(manifests="/m", incidents="/i")
    key = ("ui-world", "/m", "/i", "None")

    def age(seconds):                        # make the stored gathering this old
        with HD._cache_lock:
            t, w = HD._cache[key]
            HD._cache[key] = (time.monotonic() - seconds, w)

    def settle():                            # let a background gathering finish
        for _ in range(200):
            if not M._refreshing:
                return
            time.sleep(0.01)
    yield types.SimpleNamespace(paths=paths, state=state, age=age, settle=settle)
    HD.clear_cache()


def test_a_young_gathering_is_reused(rig):
    a = M.world(rig.paths)
    assert M.world(rig.paths) is a


def test_an_older_one_is_shown_at_once_when_nothing_changed_and_a_new_one_is_gathered_behind(rig):
    a = M.world(rig.paths)
    rig.age(M.KEEP_S + 1)
    assert M.world(rig.paths) is a                  # shown at once
    rig.settle()
    b = M.world(rig.paths)
    assert b is not a and b.n == a.n + 1            # the next page has the new one


def test_when_something_it_read_changed_the_page_waits_for_a_fresh_one(rig):
    a = M.world(rig.paths)
    rig.age(M.KEEP_S + 1)
    rig.state["inputs"] = ("b",)                    # a load, a detection pass, a build ...
    b = M.world(rig.paths)
    assert b is not a and b.n == a.n + 1


def test_too_old_is_never_shown(rig):
    a = M.world(rig.paths)
    rig.age(M.STALE_S + 1)
    assert M.world(rig.paths) is not a


def test_a_gathering_begun_before_a_button_press_is_not_kept(rig):
    a = M.world(rig.paths)
    gen = HD.GENERATION[0]
    HD.clear_cache()                                # a person pressed something
    M._store(("ui-world", "/m", "/i", "None"), a, gen)
    assert M.world(rig.paths) is not a


def test_the_service_gathers_again_in_the_background_when_something_changed(rig):
    import threading
    a = M.world(rig.paths)
    rig.age(M.KEEP_S + 1)
    stop = threading.Event()
    t = threading.Thread(target=M.keep_fresh, args=(rig.paths, stop, 0.01), daemon=True)
    t.start()
    try:
        time.sleep(0.1)
        assert M.world(rig.paths) is a                  # nothing changed: the gathering is kept
        rig.state["inputs"] = ("c",)                    # something changed: gathered behind the page
        for _ in range(200):
            with HD._cache_lock:
                now = HD._cache[("ui-world", "/m", "/i", "None")][1]
            if now is not a:
                break
            time.sleep(0.01)
        assert now is not a and now.n == a.n + 1
        assert M.world(rig.paths) is now                # the page does not wait
    finally:
        stop.set()
        t.join(2)
