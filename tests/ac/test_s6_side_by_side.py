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
