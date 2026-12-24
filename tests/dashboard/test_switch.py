"""The workspace menu and switching (brief X1, D11): the list of workspaces, the menu, the progress
page and the process that holds the address while no service does. A real switch (Airflow down
and up) is proved by hand on this computer; here nothing starts or stops a system."""
from __future__ import annotations

import json
import socket
import time
import urllib.request

import pytest

from pipeline_agent import switcher as SW
from pipeline_agent import workspace as W
from pipeline_agent import workspaces as WL
from pipeline_agent.dashboard.ui import kit as K
from pipeline_agent.dashboard.ui import switchpage
from tests.dashboard.test_server import _req, live  # noqa: F401  (fixture re-use)


def _ws(tmp_path, name):
    (tmp_path / name / "data").mkdir(parents=True)
    return W.init(tmp_path / name, tmp_path / name / "data", name=name)


def test_the_list_lives_outside_every_workspace_and_is_kept_by_folder(tmp_path):
    a, b = _ws(tmp_path, "alpha"), _ws(tmp_path, "beta")
    assert WL.list_file().parent.name != "alpha" and str(WL.list_file()).startswith(str(WL.home()))
    WL.add(a.root, a.name)
    WL.add(a.root, a.name)                                       # again: still one entry
    WL.add(b.root, b.name)
    assert [x["name"] for x in WL.load()] == ["alpha", "beta"]
    listed = WL.listed(a.root)
    assert [x["current"] for x in listed] == [True, False]
    assert listed[1]["state"] == "Stopped" and listed[1]["sub"] == "On this computer · 0 tables"
    assert WL.find(WL.key_of(b.root))["root"] == str(b.root.resolve())
    assert WL.remove(str(b.root)) and not WL.remove(str(b.root))
    assert (tmp_path / "beta" / "workspace.yaml").exists()          # taking it off the list touches nothing


def test_a_folder_that_is_gone_is_shown_as_missing_and_cannot_be_switched_to(tmp_path):
    WL.add(tmp_path / "gone", "gone")
    [x] = WL.listed()
    assert x["state"] == "Missing"
    ctx = K.Ctx(name="Alpha", workspaces=WL.listed())
    _, pop = K._switcher(ctx)
    assert 'action="/switch"' not in pop and "Missing" in pop


def test_pa_init_and_pa_workspaces_list(tmp_path, capsys):
    from pipeline_agent.cli import main
    assert main(["init", str(tmp_path / "gamma"), "--data-root", str(tmp_path)]) == 0
    assert [x["name"] for x in WL.load()] == ["gamma"]
    capsys.readouterr()
    assert main(["workspaces", "list"]) == 0
    out = capsys.readouterr().out
    assert "Gamma" in out and "Stopped" in out and str(WL.list_file()) in out


def test_the_menu_offers_the_others_as_switch_buttons(tmp_path):
    a, b = _ws(tmp_path, "alpha"), _ws(tmp_path, "beta")
    WL.add(a.root, a.name)
    WL.add(b.root, b.name)
    ctx = K.Ctx(name="Alpha", storage="On this computer", workspaces=WL.listed(a.root))
    button, pop = K._switcher(ctx)
    assert "Alpha" in button
    assert pop.count('action="/switch"') == 1 and f'value="{WL.key_of(b.root)}"' in pop and "Beta" in pop
    assert 'href="/workspaces/add"' in pop and "One workspace runs at a time" in pop
    assert str(b.root) not in pop                                   # folders are not put in the page


def _doc(**kw):
    doc = {"from": "Supply chain", "to": "Bike share", "home": "/b", "done": False, "error": "",
           "steps": SW._steps("Supply chain", "Bike share", True)}
    for s, st in zip(doc["steps"], kw.pop("states", ["done", "run", "todo", "todo"])):
        s.update(state=st, started="2026-12-18T10:00:00", ended="2026-12-18T10:00:12" if st == "done" else None)
    doc.update(kw)
    return doc


def test_the_progress_page_says_each_step_like_the_reference():
    html = switchpage.render(_doc())
    assert "Switching to Bike share" in html and "Stopped Supply chain" in html and "12 s" in html
    assert "Starting checks and alerts for Bike share" in html and "about 15 s" in html and 'class="spin"' in html
    assert html.index("checks and alerts") < html.index("the scheduler for")   # the service before Airflow
    assert 'class="ln todo"' in html and "Opening Home" in html
    assert "Supply chain keeps its data and its history" in html and "/switch/status" in html
    s = switchpage.status(_doc(done=True, states=["done"] * 4), "service", "/b")
    assert s["pct"] == 100 and s["done"] and s["home"] == "/b" and s["served_by"] == "service"
    assert 0 < switchpage.status(_doc(), "switcher")["pct"] < 100


def test_a_switch_that_failed_says_so_and_how_it_ended():
    html = switchpage.lines(_doc(states=["done", "fail", "todo", "todo"]))
    assert "did not work" in html


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_the_holder_answers_on_the_address_and_lets_go_of_it():
    SW.write(_doc())
    port = _free_port()
    h = SW._Holder(port)
    h.start()
    end = time.monotonic() + 5
    while h.srv is None and time.monotonic() < end:
        time.sleep(0.05)
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/data") as r:      # any address: the progress
        assert "Switching to Bike share" in r.read().decode()
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/switch/status") as r:
        assert json.loads(r.read())["served_by"] == "switcher"
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/static/datautonomic.css") as r:
        assert r.status == 200
    h.release()
    with socket.socket() as s:                                       # free again for the new service
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)          # (as http.server binds)
        s.bind(("127.0.0.1", port))


def test_the_service_serves_the_progress_and_refuses_to_switch_without_running(live):  # noqa: F811
    _, _, port = live
    assert _req(port, "GET", "/switching")[:2] == (303, "/")       # no switch recorded
    SW.write(_doc())
    status, _, body = _req(port, "GET", "/switch/status")
    assert status == 200 and json.loads(body)["served_by"] == "service"
    assert "Switching to Bike share" in _req(port, "GET", "/switching")[2]
    status, loc, _ = _req(port, "POST", "/switch", {"to": "nope"})
    assert status == 303 and "err=1" in loc and "running service" in loc  # this server is not the service
    status, _, html = _req(port, "GET", "/workspaces/add")
    assert status == 200 and 'action="/workspaces/add"' in html and "Only one workspace runs at a time" in html


def test_a_second_switch_waits_for_the_first(monkeypatch, tmp_path):
    a, b = _ws(tmp_path, "alpha"), _ws(tmp_path, "beta")
    import os
    SW.write({**_doc(), "pid": os.getpid()})                       # this process: alive, not done
    with pytest.raises(ValueError, match="already in progress"):
        SW.start(a.root, b.root, 8099)


# ------------------------------------------------------------------ brief X6, stage 6 (fault 13)
def _waiting_doc(**kw):
    import os
    doc = _doc(states=["run", "todo", "todo", "todo"], can_cancel=True, pid=os.getpid(), **kw)
    doc["steps"][0].update(label="Waiting for 1 load of Supply chain to finish", waiting=[
        {"name": "Deliveries by route", "for_s": 100.0, "usual_s": 280.0, "left_s": 180.0}])
    return doc


def test_the_wait_names_each_load_and_what_is_left_and_the_estimate_follows_the_clock(tmp_path):
    import datetime as dt
    a = _ws(tmp_path, "alpha")
    now = dt.datetime(2026, 12, 24, 10, 0, tzinfo=dt.timezone.utc)
    load = {"pipeline": "daily_orders", "started": "2026-12-24T09:58:00+00:00", "usual": 300.0}
    [x] = SW.waiting_for(a, [load], now)
    assert x["name"] == "Daily orders" and x["for_s"] == 120 and x["left_s"] == 180
    [x] = SW.waiting_for(a, [load], now + dt.timedelta(minutes=2))
    assert x["left_s"] == 60                                        # it goes down as the load goes on
    [x] = SW.waiting_for(a, [load], now + dt.timedelta(minutes=5))
    assert "longer than usual" in switchpage._waiting([x])
    [x] = SW.waiting_for(a, [{"pipeline": "never_ran", "started": None}], now)
    assert x["left_s"] is None and "nothing is known" in switchpage._waiting([x])
    html = switchpage.lines(_waiting_doc())
    assert "Deliveries by route" in html and "about 3 min left" in html and "about 15 s" not in html


def test_what_a_load_usually_takes_comes_from_its_own_loads(tmp_path):
    from pipeline_agent.runtime import metadata as M
    a = _ws(tmp_path, "alpha")
    assert SW.usual_load(a, "orders") is None
    a.warehouse.parent.mkdir(parents=True, exist_ok=True)
    for i, (sec, st) in enumerate([(10, "success"), (30, "success"), (20, "success"), (900, "failed")]):
        M.start_run(a.warehouse, "orders", f"r{i}", contract_version=1, origin="t", table="orders")
        M.update_run(a.warehouse, "orders", f"r{i}", status=st, started_at=f"2026-12-24T0{i}:00:00+00:00",
                     finished_at=f"2026-12-24T0{i}:{sec // 60:02d}:{sec % 60:02d}+00:00")
    assert SW.usual_load(a, "orders") == 20


def test_a_switch_can_be_cancelled_while_it_waits_and_nothing_was_stopped(tmp_path, monkeypatch):
    a, b = _ws(tmp_path, "alpha"), _ws(tmp_path, "beta")
    SW.write({**_doc(states=["todo"] * 4), "port": _free_port(), "from_root": str(a.root), "to_root": str(b.root), "home": str(b.root)})
    stopped = []
    monkeypatch.setattr(SW, "loads_now", lambda ws: [{"pipeline": "orders", "started": None}])
    monkeypatch.setattr("pipeline_agent.airflow.compose.stop", lambda *x, **k: stopped.append(x) or True)
    monkeypatch.setattr(SW.time, "sleep", lambda s: SW.cancel() if (SW.read() or {}).get("can_cancel") else None)
    assert SW.main() == 0
    doc = SW.read()
    assert doc["done"] and doc["cancelled"] and doc["home"] == str(a.root) and not doc["error"] and not stopped
    assert "nothing was stopped" in switchpage.lines(doc) and SW.busy() is None and not SW.cancel_file().exists()


def test_cancelling_is_refused_once_something_is_being_stopped(live):  # noqa: F811
    _, _, port = live
    SW.write({**_waiting_doc(), "can_cancel": False})
    assert "being stopped already" in SW.cancel() and not SW.cancel_file().exists()
    SW.write(_waiting_doc())
    status, loc, _ = _req(port, "POST", "/switch/cancel", {})
    assert status == 303 and loc.startswith("/switching") and SW.cancel_file().exists()
    SW.cancel_file().unlink()


def test_it_is_said_beforehand_that_opening_a_workspace_runs_its_overdue_loads(tmp_path):
    a, b = _ws(tmp_path, "alpha"), _ws(tmp_path, "beta")
    WL.add(a.root, a.name)
    WL.add(b.root, b.name)
    _, pop = K._switcher(K.Ctx(name="Alpha", workspaces=WL.listed(a.root)))
    assert "loads that came due while it was closed" in pop
    page = switchpage.render(_waiting_doc())
    assert "loads that came due while it was closed" in page and 'action="/switch/cancel"' in page
    assert 'id="cancel" hidden' in switchpage.render(_doc())


def test_the_next_estimate_is_what_the_last_switches_took(tmp_path):
    assert SW.usual("service", "/b") == SW.EXPECT["service"]
    for s in (20, 40, 30):
        SW._remember("/b", "service", s)
    assert SW.usual("service", "/b") == 30 and SW.usual("service", "/c") == SW.EXPECT["service"]
