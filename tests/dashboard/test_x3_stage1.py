"""Brief X3, stage 1: what the film capture found (19 Dec 2026), on the bike-share fixture.

Home is never amber without a visible reason (a finding still being worked on is listed); the status
word and its sentence never disagree; the owner of a new workspace is the person's full name; the
layout slips; zoom on the data map."""
from __future__ import annotations

from pipeline_agent import state as S
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.dashboard.ui import words as WD
from tests.dashboard.test_ui import ENG, get, post, system  # noqa: F401  (fixture re-use)


def world(s):
    from pipeline_agent.dashboard import health_data as HD
    HD.clear_cache()
    return M.world(Paths.from_workspace(s.ws))


# ------------------------------------------------------------------ 1.4: amber always has a visible reason
def test_a_finding_being_worked_on_is_listed_on_home_and_not_counted_as_waiting(system):
    s = system
    before = len(world(s).needs)
    iid = s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="schema.renamed_column:fare",
                                  period="2026-08-14", status=S.HEALING, reason="heal job queued", fingerprint="fp1")
    w = world(s)
    assert len(w.needs) == before and [x["incident"]["incident_id"] for x in w.working] == [iid]
    home = get(s, "/")[1]
    assert f'data-working="working:{iid}"' in home and "Being worked on" in home and "1 being worked on" in home
    assert f'href="/evidence/{iid}"' in home


def test_an_amber_headline_with_nothing_waiting_names_what_is_being_worked_on(system):
    s = system
    s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="schema.renamed_column:fare",
                            period="2026-08-14", status=S.HEALING, reason="heal job queued", fingerprint="fp1")
    w = world(s)
    w.needs = []
    for t in w.tables:
        t["state"] = WD.FRESH
    w.tables[0]["state"], w.tables[0]["why"] = WD.BEHIND, "its last load failed"
    w.health = w._health()
    st = w.status_line()
    assert st["tone"] == "warn" and "The system is working on 1 finding" in st["text"]


# ------------------------------------------------------------------ 1.5: a status word and its sentence agree
def _ing(expected, on_time, late, arriving, why=()):
    state = WD.LOOK if (why or late) else WD.GOOD
    d = {"state": state, "expected": expected, "on_time": on_time, "late": late, "arriving": arriving,
         "why": list(why) or ([f"{late} files due today are late or missing"] if late else [])}
    return d, M.World._ingestion_line(d)


def test_the_ingestion_word_and_sentence_never_disagree():
    # the film capture: a new workspace, 3 files due today, none in yet (not late): "Good" beside "0 of 3 on time"
    d, line = _ing(3, 0, 0, 3)
    assert d["state"] == WD.GOOD and line == "3 files due today, all still to come"
    for exp in range(0, 4):
        for ok in range(0, exp + 1):
            for late in range(0, exp - ok + 1):
                d, line = _ing(exp, ok, late, exp - ok - late)
                if d["state"] == WD.GOOD:                  # good: nothing said is late, missing or short
                    assert not any(x in line for x in ("late", "missing", f"0 of {exp}")) or exp == 0, line
                else:
                    assert "late" in line or "missing" in line, line
    d, line = _ing(3, 3, 0, 0, why=["Stations is missing"])          # an older file missing: the word and line say so
    assert d["state"] == WD.LOOK and line == "Stations is missing"


def test_home_shows_the_ingestion_sentence_of_the_model(system):
    from pipeline_agent.dashboard.ui import home as H
    w = world(system)
    assert w.health["ingestion"]["line"] in H.vitals(w)


# ------------------------------------------------------------------ 1.5: the owner is the person's full name
def test_pa_init_names_the_owner_by_the_full_name_this_computer_knows(tmp_path, monkeypatch):
    import pwd
    import types

    import yaml

    from pipeline_agent import workspace as W
    real = pwd.getpwuid
    monkeypatch.setattr(pwd, "getpwuid", lambda uid: types.SimpleNamespace(pw_gecos="Ada Lovelace,,,", pw_name="ada",
                                                                           **{k: getattr(real(uid), k) for k in ("pw_uid",)}))
    monkeypatch.delenv("PIPELINE_AGENT_USER", raising=False)
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="trial")
    assert yaml.safe_load((ws.root / "workspace.yaml").read_text())["user"] == "Ada Lovelace"
    assert W.load(ws.root).user == "Ada Lovelace"


def test_the_owner_name_is_changed_in_settings_people_and_used_for_decisions(system, monkeypatch):
    import json

    import yaml
    s = system
    monkeypatch.delenv("PIPELINE_AGENT_USER", raising=False)
    page = get(s, "/settings?s=people")[1]
    assert 'action="/settings/people"' in page and "Change the name" in page
    status, where, msg, err, _ = post(s, "/settings/people", name="  Grace   Hopper ", back="/settings?s=people")
    assert (where, err) == ("/settings", False) or (where.startswith("/settings") and not err), (where, msg)
    assert "Grace Hopper" in msg
    root = s.ws.root
    assert yaml.safe_load((root / "workspace.yaml").read_text())["user"] == "Grace Hopper"
    log = [json.loads(x) for x in (root / "state" / "settings.log.jsonl").read_text().splitlines()]
    assert log[-1]["setting"] == "user" and log[-1]["after"] == "Grace Hopper"
    assert "Grace Hopper" in get(s, "/settings?s=people")[1]
    assert s.svc.settings.actor == "Grace Hopper"                       # decisions from now on carry it
    status, where, msg, err, _ = post(s, "/settings/people", name='<script>"', back="/settings?s=people")
    assert err and yaml.safe_load((root / "workspace.yaml").read_text())["user"] == "Grace Hopper"
