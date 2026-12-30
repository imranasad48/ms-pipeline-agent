"""What setup finds and asks about how a source is delivered: folders of one layout, whose clock its times are, the
rhythm the owner states, a folder that changes while they talk (brief AC, stage 5). Invented shops."""
from __future__ import annotations

import datetime as dt
import html
import json

import pytest

from pipeline_agent.generation import told as TOLD
from pipeline_agent.profiling import profile as PR
from pipeline_agent.profiling.catalog import build_catalog
from pipeline_agent.setup import landing as L
from pipeline_agent.setup import survey as SV
from tests.setup.rig import Fresh
from tests.setup.test_setup_conversation import plain

WEDNESDAY = dt.date(2027, 3, 3)
KEY = "tills/{folder}/till_{folder}_*.csv"


def shops(root, *names, weeks=3, head="no,sold_at,amount", start=0):
    for shop in names:
        (root / "tills" / shop).mkdir(parents=True, exist_ok=True)
        for w in range(start, start + weeks):
            d = WEDNESDAY + dt.timedelta(days=7 * w)
            (root / "tills" / shop / f"till_{shop}_{d}.csv").write_text(
                head + "\n" + "".join(f"{w}{i:02d},{13 + i % 9:02d}/03/2027 {i % 24:02d}:15,{i * 1.5}\n" for i in range(12)))


@pytest.fixture
def fresh(tmp_path):
    made = []

    def make(more=None):
        shops(tmp_path / "empty", "North Gate", "South")
        s = Fresh(tmp_path, data=False)
        s.script.write_text(json.dumps({"plan": {"reply": "", "tables": [], "alerts": []}, "more": more or {}}))
        made.append(s)
        return s
    yield make
    for s in made:
        s.stop()


# ------------------------------------------------------------------ folders
def test_folders_with_the_same_columns_are_one_source_and_others_are_not(tmp_path):
    shops(tmp_path, "North Gate", "South")
    shops(tmp_path, "Office", head="no,made_at,amount")
    got = {c["key"]: c for c in build_catalog(tmp_path, tmp_path / "none")}
    assert set(got) == {KEY, "tills/Office/till_Office_*.csv"}
    assert got[KEY]["parts"] == {"folder": ["North Gate", "South"]} and got[KEY]["count"] == 6 and got[KEY]["cadence_hint"] == "weekly"


def test_the_folder_is_a_column_from_the_profile_to_the_contract(tmp_path):
    shops(tmp_path, "North Gate", "South")
    [src] = SV.survey(tmp_path, tmp_path / "none")["sources"]
    _, facts = SV.profile(tmp_path, tmp_path / "none", (), [src])
    f = facts[KEY]
    assert [c["name"] for c in f["columns"]] == ["no", "sold_at", "amount", "folder"] and ["no", "folder"] in f["keys"]
    s = {**src, "facts": f, "understanding": {"key": ["no", "folder"], "time_zone": "Europe/Rome"}}
    d = L.declaration(s, L.types(tmp_path, s))
    assert d["parts"] == {"folder": ["North Gate", "South"]} and d["expected_schema"]["folder"] == "string"
    assert d["written_as"] == {"sold_at": ["DD/MM/YYYY hh:mm"]} and d["time_zone"] == "Europe/Rome"
    from pipeline_agent.contracts.schema import validate_contract
    assert validate_contract(L.contract("other_sources", [d], "2027-03-01")) == []


def test_the_owner_can_keep_the_folders_apart_and_take_it_back(fresh):
    s = fresh()
    page = plain(s.get("/setup"))
    assert "1 source found" in page and "These 2 folders have the same columns" in page
    page = plain(s.post("/setup/folders", key=KEY, together="0"))
    assert "2 sources found" in page and "Folders you keep apart" in page
    assert set(s.doc()["sources"]) == {"tills/North Gate/till_North Gate_*.csv", "tills/South/till_South_*.csv"}
    s.explained()                                             # and the ones kept apart are read one by one
    assert all(x["facts"]["columns"] for x in s.doc()["sources"].values())
    s.post("/setup/folders", key=KEY, together="1")
    assert set(s.doc()["sources"]) == {KEY} and s.doc()["sources"][KEY]["understanding"]


# ------------------------------------------------------------------ dates and whose clock they are
@pytest.mark.parametrize("vals, kind, how", [
    (["13/03/2027 08:15", "01/03/2027 09:00"], "datetime", "DD/MM/YYYY hh:mm"),
    (["03/13/2027", "03/01/2027"], "date", "MM/DD/YYYY"),
    (["01/02/2027", "03/04/2027"], "string", None),                       # no value says which number is the day
    (["2027-03-01T08:00:00"], "datetime", None),
    (["1.25", "3.50"], "float64", None),
])
def test_a_date_written_another_way_is_a_date_and_an_open_one_stays_text(vals, kind, how):
    got = PR.kind_of(vals, False)
    assert (got[0], got[3]) == (kind, how)
    assert kind != "string" or "no value says which number is the day" in got[2]


def test_whose_clock_the_times_are_is_asked_and_the_answer_reaches_the_build(fresh):
    s = fresh({KEY: {"time_zone": {"zone": None, "why": "", "columns": ["sold_at"]}}})
    s.explained()
    panel = plain(s.get("/setup?source=" + KEY.replace("{", "%7B").replace("}", "%7D")))
    assert "Sold at says a time and not whose clock it is" in panel and "I do not know it" in panel
    page = plain(s.post("/setup/zone", key=KEY, zone="Europe/Rome"))
    assert "Its times are the clock of Europe/Rome." in page and "whose clock are its times" not in page
    s.post("/setup/zone", key=KEY, zone="Nowhere/Land")
    assert "Choose a time zone" in s.flash() and s.doc()["sources"][KEY]["understanding"]["time_zone"] == "Europe/Rome"
    SV.keep_said(s.ws, s.doc())
    assert SV.said_of(s.ws.root) == {KEY: {"time_zone": "Europe/Rome"}}


def test_a_clock_nobody_names_is_kept_as_unknown_and_that_is_said(fresh):
    s = fresh()
    s.explained()
    s.post("/setup/confirm")
    assert s.doc()["sources"][KEY]["understanding"]["time_zone"] == "unknown"
    assert any("Nobody has said whose clock" in m["text"] for m in s.doc()["messages"])


def test_a_proposed_clock_is_shown_as_a_question_with_its_reason(fresh):
    s = fresh({KEY: {"time_zone": {"zone": "Europe/Rome", "why": "You said the shops are in Rome.", "columns": ["sold_at"]}}})
    s.explained()
    panel = plain(s.get("/setup?source=" + KEY.replace("{", "%7B").replace("}", "%7D")))
    assert "I take it as the clock of Europe/Rome: You said the shops are in Rome. Is that right?" in panel


# ------------------------------------------------------------------ the owner's rhythm
def test_the_rhythm_the_owner_states_is_taken_over_when_the_files_allow_it(fresh, tmp_path):
    s = fresh({KEY: {"arrives": {"cadence": "weekly", "weekday": "Wednesday"}}})
    for p in (tmp_path / "empty").rglob("*.csv"):             # one delivery only: no file says how often
        if "03-03" not in p.name:
            p.unlink()
    s.explained()
    f = s.doc()["sources"][KEY]["facts"]
    assert (f["cadence"], f["arrives"]) == ("weekly", "every week, on Wednesdays")
    assert L.schedule(f)["weekday"] == 2


def test_a_rhythm_the_files_contradict_is_told_and_not_taken(fresh):
    s = fresh({KEY: {"arrives": {"cadence": "weekly", "weekday": "Friday"}}})
    s.explained()
    src = s.doc()["sources"][KEY]
    assert src["facts"]["arrives"] == "every week, on Wednesdays" and "arrives" not in src["understanding"]
    page = html.unescape(plain(s.get("/setup?source=" + KEY.replace("{", "%7B").replace("}", "%7D"))))
    assert "You said it comes every week, on Fridays, but the dates in the files' names fall on Wednesday" in page


# ------------------------------------------------------------------ the folder changes while they talk
def test_a_folder_that_changes_is_looked_at_again(fresh, tmp_path):
    s = fresh()
    s.explained()
    s.post("/setup/zone", key=KEY, zone="Europe/Rome")
    shops(tmp_path / "empty", "North Gate", "South", weeks=1, start=3)
    (tmp_path / "empty" / "staff.csv").write_text("name,role\nAda,till\nBen,store\nCy,till\n")
    page = plain(s.get("/setup"))
    assert "The folder has changed since I looked" in page and "8 files now (it had 6)" in page
    assert "came into the folder after I read it" in page and "staff.csv" in s.doc()["sources"]
    assert s.doc()["sources"][KEY]["understanding"]["time_zone"] == "Europe/Rome"       # what was understood stays
    n = s.doc()["agent_sessions"]
    s.get("/setup")
    assert s.doc()["agent_sessions"] == n and len([m for m in s.doc()["messages"] if "has changed since" in m["text"]]) == 1
    s.post("/setup/new")
    assert "came into the folder after" not in plain(s.get("/setup"))


# ------------------------------------------------------------------ the platform writes it into the contract
def staged(tmp_path, src: dict, **told):
    import yaml
    (tmp_path / "context").mkdir(exist_ok=True)
    (tmp_path / "contracts").mkdir(exist_ok=True)
    (tmp_path / "context" / "profile.json").write_text(json.dumps({"sources": [{
        "key": "a_*.csv", "files": {"path_pattern": "${DATA_ROOT}/a_{YYYY}-{MM}-{DD}.csv"},
        "columns": [{"name": "at", "says_no_zone": True}], **({"the_owner_says": told} if told else {})}]}))
    p = tmp_path / "contracts" / "t.yaml"
    p.write_text("# made by hand\n" + yaml.safe_dump({"contract_version": 2, "pipeline_id": "t", "kind": "dbt", "sources": [src]}, sort_keys=False))
    lines = TOLD.write(tmp_path, "t")
    assert p.read_text().startswith("# made by hand")
    return yaml.safe_load(p.read_text()), lines


def test_what_the_owner_said_is_written_into_the_contract_by_the_platform(tmp_path):
    src = {"id": "a", "path_pattern": "${DATA_ROOT}/a_{YYYY}-{MM}-{DD}.csv", "expected_schema": {"at": "datetime"},
           "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 30}}
    raw, lines = staged(tmp_path, src)
    assert raw["sources"][0]["time_zone"] == "unknown" and raw["zones"] == "stated" and "nobody has said it" in lines[0]
    raw, _ = staged(tmp_path, {**src, "time_zone": "UTC"}, time_zone="Europe/Rome", cadence="weekly", weekday="Wednesday")
    assert raw["sources"][0]["time_zone"] == "Europe/Rome"                       # the owner's word, not what was assumed
    assert raw["sources"][0]["schedule"] == {"cadence": "weekly", "period": "filename", "available_after_hours": 30, "weekday": 2}
    raw, lines = staged(tmp_path, {**src, "time_zone": "UTC"})                   # what the request itself named stays
    assert raw["sources"][0]["time_zone"] == "UTC" and lines == []
