"""Files that come by the month, the quarter, the year; the rhythm in the owner's words; one file alone; one sentence for
many sources (brief AC2, stage 5). Invented shops and clubs."""
from __future__ import annotations

import datetime as dt
import html
import json
import os
from pathlib import Path

import pytest
import yaml

from pipeline_agent import rhythm as R
from pipeline_agent.contracts import periods as P
from pipeline_agent.contracts import rowrules
from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.detection import watch
from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.config import load_config
from pipeline_agent.detection.manifest import build_manifest, compile_source
from pipeline_agent.detection.refresh_due import data_due
from pipeline_agent.detection.schedule import due_before, expected_files, preceding_files
from pipeline_agent.generation import told as TOLD
from pipeline_agent.healing import owner_says as OW
from pipeline_agent.profiling.catalog import build_catalog
from pipeline_agent.runtime.sources import period_label
from pipeline_agent.setup import identity as ID
from pipeline_agent.setup import landing as L
from pipeline_agent.setup import survey as SV
from tests.setup.rig import Fresh
from tests.setup.test_setup_conversation import plain

D = dt.date.fromisoformat
LONG = [("monthly", "takings_{YYYY}-{MM}.csv", 816), ("quarterly", "takings_{YYYY}-Q{Q}.csv", 2424), ("yearly", "takings_{YYYY}.csv", 9672)]


def put(root: Path, name: str, rows=12, at: str | None = None, head="no,shop,amount") -> Path:
    p = root / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(head + "\n" + "".join(f"{name[-9:-4]}{i},s{i % 3},{i * 1.5}\n" for i in range(rows)))
    if at:
        t = dt.datetime.fromisoformat(at).timestamp()
        os.utime(p, (t, t))
    return p


def source(cadence, pattern, hours, **more) -> dict:
    return {"id": "takings", "format": "csv", "path_pattern": "${DATA_ROOT}/" + pattern,
            "schedule": {"cadence": cadence, "period": "filename", "available_after_hours": hours, **more},
            "expected_schema": {"no": "string", "shop": "string", "amount": "float64"}}


def contract(*sources) -> dict:
    return {"contract_version": 2, "pipeline_id": "t", "sources": list(sources), "destination": {"table": "t"},
            "orchestration": {"schedule": "@daily", "start_date": "2027-01-01"},
            "validation_checks": [{"id": "rows", "type": "row_count", "description": "x", "params": {"min": 1}}]}


# ------------------------------------------------------------------ a year, a year and a month, are dates
@pytest.mark.parametrize("files, pattern, cadence", [
    (["in/takings_2026-11.csv", "in/takings_2026-12.csv", "in/takings_2027-01.csv"], "in/takings_{YYYY}-{MM}.csv", "monthly"),
    (["takings_202611.csv", "takings_202612.csv"], "takings_{YYYY}{MM}.csv", "monthly"),
    (["takings_11-2026.csv", "takings_12-2026.csv"], "takings_{MM}-{YYYY}.csv", "monthly"),
    (["takings_2026Q4.csv", "takings_2027Q1.csv"], "takings_{YYYY}Q{Q}.csv", "quarterly"),
    (["clubs_2025.csv", "clubs_2026.csv"], "clubs_{YYYY}.csv", "yearly"),
    (["2025/clubs.csv", "2026/clubs.csv"], "{YYYY}/clubs.csv", "yearly"),
    (["2026/11/takings.csv", "2026/12/takings.csv"], "{YYYY}/{MM}/takings.csv", "monthly"),
    (["month 2026-11/takings_2026.csv", "month 2026-12/takings_2026.csv"], "month {YYYY}-{MM}/takings_2026.csv", "monthly"),      # the finer of the two
    (["takings_2026-11-02.csv", "takings_2026-11-03.csv"], "takings_{YYYY}-{MM}-{DD}.csv", "daily"),                            # a day stays a day
    (["price list.csv"], "price list.csv", "static"),
])
def test_the_date_in_a_name_or_a_folder_is_read(tmp_path, files, pattern, cadence):
    for f in files:
        put(tmp_path, f)
    [c] = build_catalog(tmp_path, tmp_path / "none")
    assert (c["path_pattern"], c["cadence_hint"], c["count"]) == ("${DATA_ROOT}/" + pattern, cadence, len(files))
    P.check_pattern(c["path_pattern"], cadence)


def test_a_season_over_two_years_is_no_month_and_the_reason_is_said(tmp_path):
    for s in ("2010-11", "2011-12", "2012-13"):
        put(tmp_path, f"league_{s}.csv")
    got = SV.survey(tmp_path, tmp_path / "none")
    assert got["sources"] == [] and "a season over two years" in got["unreadable"][0]["why"]


@pytest.mark.parametrize("name, day, label", [("takings_{YYYY}-{MM}.csv", "2026-11-01", "2026-11"), ("takings_{YYYY}-Q{Q}.csv", "2026-10-01", "2026-Q4"),
                                              ("takings_{YYYY}.csv", "2026-01-01", "2026")])
def test_a_period_is_called_by_its_name_everywhere(name, day, label):
    rel = P.render(name, P.values_for(D(day)))
    per = P.parse(name, rel)
    assert per.day == D(day) and period_label(per) == label and P.day_of(label) == D(day)
    spec = compile_source(source(next(c for c, p, _ in LONG if p == name), name, 24))
    assert watch.period_key(spec, D(day)) == label and watch.period_day(spec, label) == D(day)
    assert rowrules.period_of(dt.datetime.combine(D(day), dt.time(9)) + dt.timedelta(days=20), label) == label
    from pipeline_agent.dashboard.ui.words import period_word
    assert period_word(label) == {"2026-11": "November 2026", "2026-Q4": "fourth quarter of 2026", "2026": "2026"}[label]


# ------------------------------------------------------------------ when a file is due
@pytest.mark.parametrize("cadence, pattern, hours", LONG)
def test_one_file_is_expected_for_every_period(tmp_path, cadence, pattern, hours):
    src = source(cadence, pattern, hours)
    assert validate_contract(contract(src)) == []
    spec, span = compile_source(src), P.SPAN[cadence]
    first = D("2026-01-01")
    [f] = expected_files(spec, first, tmp_path)
    assert f.rel == P.render(pattern, P.values_for(first)) and f.start == dt.datetime(2026, 1, 1)
    assert f.end == dt.datetime.combine(P.step(first, span), dt.time.min) and f.available_at == f.start + dt.timedelta(hours=hours)
    assert f.available_at > f.end and expected_files(spec, D("2026-01-02"), tmp_path) == []
    assert due_before(spec, first) == P.step(first, span, -1)
    [(now, was)] = preceding_files(spec, first, tmp_path)
    assert was.rel == P.render(pattern, P.values_for(P.step(first, span, -1)))
    assert data_due(spec, f.available_at) == f.available_at and data_due(spec, f.available_at - dt.timedelta(hours=1)) < f.available_at


def found(root: Path, src: dict, now: dt.datetime) -> list:
    out = watch.run_pass([build_manifest(contract(src))], Context(root, root / "w.db", load_config(workspace=False)), None, now)
    return sorted((u["period"], f["check_id"]) for u in out["units"] for f in u["findings"] if f["family"] == "freshness")


def test_a_month_without_a_file_is_told_once_it_is_over_and_not_before(tmp_path):
    for m in ("2026-08", "2026-09", "2026-11"):
        y, n = int(m[:4]), int(m[5:])
        put(tmp_path, f"takings_{m}.csv", at=f"{y}-{n + 1:02d}-01T06:00")
    src = source("monthly", "takings_{YYYY}-{MM}.csv", 816)
    assert found(tmp_path, src, dt.datetime(2026, 12, 20)) == [("2026-10", "freshness.missing_file")]
    assert found(tmp_path, src, dt.datetime(2027, 1, 2)) == [("2026-10", "freshness.missing_file")]                 # December may still come
    assert ("2026-12", "freshness.missing_file") in found(tmp_path, src, dt.datetime(2027, 1, 6))


def test_a_year_is_not_missed_while_it_runs(tmp_path):
    put(tmp_path, "clubs_2025.csv", at="2025-12-01T06:00")
    src = source("yearly", "clubs_{YYYY}.csv", 8900)
    assert found(tmp_path, src, dt.datetime(2026, 12, 30)) == []
    assert found(tmp_path, src, dt.datetime(2027, 1, 20)) == [("2026", "freshness.missing_file")]


# ------------------------------------------------------------------ what the files show is taken to the contract
def facts_of(root: Path) -> dict:
    found_ = SV.survey(root, root / "none")["sources"]
    _, facts = SV.profile(root, root / "none", (), found_)
    return {s["id"]: {**s, "facts": facts[s["key"]], "understanding": {}} for s in found_}


def test_a_monthly_source_from_the_files_to_the_contract(tmp_path):
    for y, m, a in ((2026, 9, "2026-10-01"), (2026, 10, "2026-11-01"), (2026, 11, "2026-12-01"), (2026, 12, "2027-01-01")):
        put(tmp_path, f"takings_{y}-{m:02d}.csv", at=f"{a}T06:00")
    [s] = facts_of(tmp_path).values()
    assert s["facts"]["arrives"] == "every month" and s["facts"]["first"] == "2026-09"
    sch = L.declaration(s, L.types(tmp_path, s))["schedule"]
    assert (sch["cadence"], sch["period"]) == ("monthly", "filename")
    assert 31 * 24 < sch["available_after_hours"] <= 35 * 24                 # as they came, and a tenth of a month more
    assert validate_contract(L.contract("other_sources", [L.declaration(s, L.types(tmp_path, s))], "2027-03-01")) == []


def test_files_all_copied_here_on_one_day_say_nothing_of_when_they_come(tmp_path):
    for y in (2012, 2013, 2014):
        put(tmp_path, f"clubs_{y}.csv", at="2026-12-20T10:00")
    [s] = facts_of(tmp_path).values()
    assert L.declaration(s, L.types(tmp_path, s))["schedule"]["available_after_hours"] == R.AFTER["yearly"] == 403 * 24


def test_files_named_by_a_day_a_month_apart_come_every_month_and_silence_is_told(tmp_path):
    for m in range(1, 6):
        put(tmp_path, f"takings_2026-{m:02d}-01.csv")
    [s] = facts_of(tmp_path).values()
    assert s["facts"]["arrives"] == "every month"
    assert L.declaration(s, L.types(tmp_path, s))["schedule"] == {"cadence": "irregular", "period": "filename", "max_silence_days": 34, "rhythm": "monthly"}


# ------------------------------------------------------------------ one file alone
def doubts(s: dict) -> list:
    return [d["kind"] for d in ID.doubts({**s, "understanding": {"key": ["no"], "key_confirmed": True, **s["understanding"]}})]


def test_one_file_alone_is_a_question(tmp_path):
    put(tmp_path, "clubs_2026.csv")
    put(tmp_path, "towns.csv")
    got = facts_of(tmp_path)
    assert got["clubs"]["facts"]["arrives"] == "every year" and doubts(got["clubs"]) == ["alone"] and doubts(got["towns"]) == ["alone"]
    text = ID.doubts(got["clubs"])[-1]["text"]
    assert "There is one file of it" in text and "a new one comes every year" in text and "2026" in text
    for s in got.values():
        assert doubts({**s, "understanding": {"arrives": {"cadence": "once"}}}) == []
    put(tmp_path, "clubs_2027.csv")
    assert doubts(facts_of(tmp_path)["clubs"]) == []


@pytest.fixture
def fresh(tmp_path):
    made = []

    def make(files, **script):
        for f in files:
            put(tmp_path / "empty", f, head="no,shop,amount" if "lists" not in f else "word,shop,amount")
        s = Fresh(tmp_path, data=False)
        s.script.write_text(json.dumps({"plan": {"reply": "", "tables": [], "alerts": []}, **script}))
        made.append(s)
        return s
    yield make
    for s in made:
        s.stop()


CLUBS, GAMES, TOWNS = "clubs_*.csv", "games_*.csv", "towns.csv"
WORDS = "We run a league. After every season we get a new file of each. The list of towns came once."


def test_one_sentence_says_it_for_many_sources_and_is_kept(fresh):
    year, once = ({"arrives": {"cadence": c, "weekday": None, "said": w}} for c, w in (("yearly", "after every season we get a new file of each"),
                                                                                     ("once", "The list of towns came once")))
    s = fresh(["clubs_2026.csv", "games_2026.csv", "towns.csv"], more={CLUBS: year, GAMES: year, TOWNS: once})
    s.explained(WORDS)
    got = s.doc()["sources"]
    assert all("alone" not in [d["kind"] for d in ID.doubts(x)] for x in got.values())
    assert L.schedule(got[GAMES]["facts"])["cadence"] == "yearly" and "every season" in L.schedule(got[GAMES]["facts"])["said"].lower()
    assert L.schedule(got[TOWNS]["facts"]) == {"cadence": "static", "period": "none", "rhythm": "once", "said": "The list of towns came once"}
    assert "once" in plain(s.get("/setup")).lower()


def test_words_the_owner_did_not_write_are_not_kept_as_theirs(fresh):
    s = fresh(["clubs_2026.csv"], more={CLUBS: {"arrives": {"cadence": "yearly", "said": "they come each winter"}}})
    s.explained(WORDS)
    assert "said" not in s.doc()["sources"][CLUBS]["understanding"]["arrives"]


def test_the_question_can_be_answered_once_for_all_that_are_asked(fresh):
    s = fresh(["clubs_2026.csv", "games_2026.csv", "towns.csv"])
    s.explained(WORDS)
    panel = plain(s.get("/setup?source=" + CLUBS))
    assert "There is one file of it" in panel and "every year" in panel and "once: no other file is expected" in panel
    s.post("/setup/rhythm", key=CLUBS, comes="yearly", everywhere="1")
    got = s.doc()["sources"]
    assert got[CLUBS]["understanding"]["arrives"]["cadence"] == got[GAMES]["understanding"]["arrives"]["cadence"] == "yearly"
    assert "arrives" not in got[TOWNS]["understanding"]                                   # its name carries no year: still asked
    assert any("That cannot be so for" in m["text"] for m in s.doc()["messages"])
    s.post("/setup/rhythm", key=CLUBS, comes="monthly")
    assert "carry a year and nothing finer" in s.flash()


def test_going_on_without_an_answer_says_that_nobody_said_it(fresh):
    s = fresh(["clubs_2026.csv", "towns.csv"])
    s.explained(WORDS)
    s.post("/setup/confirm")
    assert any("nobody has said whether another one comes" in m["text"] for m in s.doc()["messages"])
    for k, cad in ((CLUBS, "yearly"), (TOWNS, "static")):
        sch = L.schedule(s.doc()["sources"][k]["facts"])
        assert sch["cadence"] == cad and sch["said"] == R.NOBODY and "Nobody has said whether another one comes" in R.in_words(sch, 1)
    SV.keep_said(s.ws, s.doc())
    assert SV.said_of(s.ws.root)[TOWNS]["said"] == R.NOBODY


# ------------------------------------------------------------------ one sentence, many sources: what identifies a row
def test_every_row_counts_said_once_holds_for_all_and_leaves_right_identifiers(fresh):
    files = ["clubs_2025.csv", "clubs_2026.csv", "lists/a_2025.csv", "lists/a_2026.csv", "lists/b_2025.csv", "lists/b_2026.csv"]
    text = "In the other ones nothing identifies a row, count every row."
    quote = {"counted": {"said": "nothing identifies a row, count every row"}}
    a, b = "lists/a_*.csv", "lists/b_*.csv"
    s = fresh(files, more={k: {"key": []} for k in (a, b)}, corrected={k: {**quote, "key": []} for k in (CLUBS, a, b)})
    s.explained(WORDS)
    key = s.doc()["sources"][CLUBS]["understanding"]["key"]
    assert key and "none" in [d["kind"] for d in ID.doubts(s.doc()["sources"][a])]
    s.post("/setup/say", text=text)
    got = s.doc()["sources"]
    assert got[CLUBS]["understanding"]["key"] == key                       # the data bears it out, and the sentence was about the others
    for k in (a, b):
        assert got[k]["understanding"]["key_confirmed"] and "none" not in [d["kind"] for d in ID.doubts(got[k])]


def test_the_button_answers_it_for_all_too(fresh):
    a, b = "lists/a_*.csv", "lists/b_*.csv"
    s = fresh(["lists/a_2025.csv", "lists/a_2026.csv", "lists/b_2025.csv", "lists/b_2026.csv"], more={k: {"key": []} for k in (a, b)})
    s.explained(WORDS)
    s.post("/setup/identifier", key=a, everywhere="1")
    assert all(s.doc()["sources"][k]["understanding"]["key_confirmed"] for k in (a, b))


def test_the_owners_word_on_the_clock_is_an_answer(fresh, tmp_path):
    (tmp_path / "empty").mkdir(exist_ok=True)
    for k in "ab":
        for m in ("2026-01", "2026-02"):
            (tmp_path / "empty" / f"{k}_{m}.csv").write_text("no,sold_at\n" + "".join(f"{i},{m}-{i + 1:02d} 1{i}:15:00\n" for i in range(8)))
    zone = {"time_zone": {"zone": "Europe/Rome", "why": "x", "columns": ["sold_at"], "said": "all the times are those of Rome"}}
    s = fresh([], more={"a_*.csv": zone, "b_*.csv": zone})
    s.explained("Two tills. All the times are those of Rome.")
    for x in s.doc()["sources"].values():
        assert x["understanding"]["zone_confirmed"] and "zone" not in [d["kind"] for d in ID.doubts(x)]


# ------------------------------------------------------------------ a table's own contract, and the page of the source
def staged(tmp_path, src: dict, pattern: str, told=None, p95=None) -> dict:
    for d in ("context", "contracts"):
        (tmp_path / d).mkdir(exist_ok=True)
    (tmp_path / "context" / "profile.json").write_text(json.dumps({"sources": [{
        "key": "x", "files": {"path_pattern": "${DATA_ROOT}/" + pattern}, "columns": [], **({"the_owner_says": told} if told else {}),
        **({"arrival": {"hours_after": {"p95": p95}}} if p95 else {})}]}))
    p = tmp_path / "contracts" / "t.yaml"
    p.write_text(yaml.safe_dump({"contract_version": 2, "pipeline_id": "t", "kind": "dbt", "sources": [src]}, sort_keys=False))
    TOLD.write(tmp_path, "t")
    return yaml.safe_load(p.read_text())["sources"][0]["schedule"]


def test_the_platform_writes_what_was_said_and_when_a_long_period_is_due(tmp_path):
    src = source("yearly", "clubs_{YYYY}.csv", 24)
    assert staged(tmp_path, src, "clubs_{YYYY}.csv", p95=335 * 24)["available_after_hours"] == pytest.approx((335 + 36.6) * 24, abs=1)
    assert staged(tmp_path, src, "clubs_{YYYY}.csv", {"said": R.NOBODY})["said"] == R.NOBODY
    src = source("daily", "clubs_{YYYY}-{MM}-{DD}.csv", 30)
    got = staged(tmp_path, src, "clubs_{YYYY}-{MM}-{DD}.csv", {"cadence": "monthly", "said": "once a month"})
    assert got == {"cadence": "irregular", "period": "filename", "max_silence_days": 34, "rhythm": "monthly", "said": "once a month"}


@pytest.mark.parametrize("text, cadence, weekday", [
    ("a new file every month, on the first", "monthly", None), ("After every season we get one", "yearly", None), ("annually", "yearly", None),
    ("it comes each quarter", "quarterly", None), ("every Friday", "weekly", "Friday"), ("once a week", "weekly", None), ("it came once", "once", None),
    ("now and then", "irregular", None), ("every day, and every month a summary", None, None), ("whenever Tom remembers", None, None)])
def test_the_owners_sentence_is_read_by_rule(text, cadence, weekday):
    got = R.read(text)
    assert got == (None if cadence is None else {"cadence": cadence, "weekday": weekday})


def says(tmp_path, decl: dict, files: list, **form):
    (tmp_path / "contracts").mkdir(exist_ok=True)
    (tmp_path / "contracts" / "t.yaml").write_text(yaml.safe_dump(contract(decl)))
    out = OW.chosen(tmp_path / "contracts", "takings", form, "the owner", D("2027-01-05"), files)
    return out, OW.changed(decl, out)


def test_the_owner_says_on_the_page_how_often_it_comes_and_it_is_checked_against_the_files(tmp_path):
    days = [f"takings_2026-{m:02d}-01.csv" for m in range(1, 8)]
    decl = source("daily", "takings_{YYYY}-{MM}-{DD}.csv", 30)
    out, new = says(tmp_path, decl, days, comes_said="a new file every month, on the first")
    assert new["schedule"]["rhythm"] == "monthly" and new["schedule"]["said"] == "a new file every month, on the first"
    assert "it comes every month" in out["said"] and validate_contract(contract(new)) == []
    with pytest.raises(ValueError, match="2 of its files are of the same month"):
        says(tmp_path, decl, [*days, "takings_2026-03-09.csv"], comes="monthly")
    with pytest.raises(ValueError, match="I cannot read from"):
        says(tmp_path, decl, days, comes_said="whenever Tom remembers")
    _, new = says(tmp_path, decl, days, comes="irregular", comes_said="whenever Tom remembers")
    assert new["schedule"]["said"] == "whenever Tom remembers" and new["schedule"]["cadence"] == "irregular"
    _, new = says(tmp_path, decl, days, comes="monthly", since="2026-05-15")                       # it came every day until then
    assert new["earlier"] == [{"until": "2026-05-14", "available_after_hours": 30, "cadence": "daily"}] and validate_contract(contract(new)) == []


def test_a_single_file_with_a_year_in_its_name_becomes_a_source_of_every_year(tmp_path):
    decl = {**source("static", "takings_2026.csv", 0), "schedule": {"cadence": "static", "period": "none"}}
    out, new = says(tmp_path, decl, ["takings_2026.csv", "takings_2027.csv"], comes="yearly", since="2027-01-05")
    assert new["path_pattern"] == "${DATA_ROOT}/takings_{YYYY}.csv" and new["schedule"]["cadence"] == "yearly"
    assert out["since"] == "" and "earlier" not in new and validate_contract(contract(new)) == []
    assert P.place(compile_source(new), "takings_2027.csv")[1] == ""
    with pytest.raises(ValueError, match="carry no date"):
        says(tmp_path, {**decl, "path_pattern": "${DATA_ROOT}/towns.csv"}, ["towns.csv"], comes="yearly")


def test_the_page_shows_back_what_was_said():
    sch = R.schedule({"cadence": "yearly", "said": "after every season"}, "clubs_{YYYY}.csv")
    assert R.in_words(sch, 1) == "every year. You said: “after every season”"
    assert "as the name of its one file shows" in R.in_words(R.schedule({"cadence": "yearly"}, "clubs_{YYYY}.csv"), 1)
    from pipeline_agent.dashboard.ui import change as CH
    said = " ".join(CH.differences({"schedule": {"cadence": "static", "period": "none"}}, {"schedule": sch}))
    assert "it comes every year. You said: “after every season”" in html.unescape(said) and "403 days after its year begins" in said


def test_a_contract_may_not_contradict_itself_about_the_rhythm():
    bad = lambda sch: " ".join(validate_contract(contract({**source("daily", "takings_{YYYY}-{MM}-{DD}.csv", 30), "schedule": sch})))      # noqa: E731
    assert "rhythm" in bad({"cadence": "daily", "period": "filename", "available_after_hours": 30, "rhythm": "monthly"})
    assert "said" in bad({"cadence": "daily", "period": "filename", "available_after_hours": 30, "said": ""})
    a = compile_source(source("monthly", "takings_{YYYY}-{MM}.csv", 816))
    b = compile_source(source("monthly", "takings_{YYYY}-{MM}.csv", 816, said="once a month"))
    assert a.fingerprint == b.fingerprint                                 # words change no check


# ------------------------------------------------------------------ what the pages say of it from day to day
def slots(tmp_path, src: dict, now: str, days=30) -> list:
    from types import SimpleNamespace as NS
    from pipeline_agent.dashboard import health_data as HD
    HD.clear_cache()
    at = dt.datetime.fromisoformat(now)
    paths = NS(data_root=tmp_path, root=None, restricted=(), manifests=tmp_path)
    got = HD.source_slots(paths, NS(config={}), compile_source({**src, "schedule": {**src["schedule"], "lateness_tolerance_hours": 1}}),
                          NS(clock_now=at, replay=False, data_from=lambda: at.date() - dt.timedelta(days=days)), {}, set())
    return [(s["period"], s["state"], str(s["day"])) for s in got]


def test_nobody_waits_for_the_file_of_a_month_that_has_just_begun(tmp_path):
    for m, came in (("2026-08", "2026-09-01"), ("2026-09", "2026-10-01")):
        put(tmp_path, f"takings_{m}.csv", at=f"{came}T06:00")
    src = source("monthly", "takings_{YYYY}-{MM}.csv", 816)                                 # due 34 days after the month begins
    assert slots(tmp_path, src, "2026-10-01T09:00") == [("2026-08", "on time", "2026-09-01"), ("2026-09", "on time", "2026-10-01"), ("2026-10", "not due", "2026-11-04")]
    assert slots(tmp_path, src, "2026-11-04T00:30")[-2:] == [("2026-10", "still arriving", "2026-11-04"), ("2026-11", "not due", "2026-12-05")]
    assert slots(tmp_path, src, "2026-11-05T09:00")[-2] == ("2026-10", "missing", "2026-11-04")


def test_the_newest_delivery_of_a_yearly_source_is_shown_long_after_it_came(tmp_path):
    put(tmp_path, "takings_2025.csv", at="2025-12-01T06:00")
    src = source("yearly", "takings_{YYYY}.csv", 8900)
    assert ("2025", "on time", "2025-12-01") in slots(tmp_path, src, "2026-07-10T09:00", days=7)


# ------------------------------------------------------------------ the same months added up in another order (found in the proof)
def test_a_total_of_many_rows_added_in_another_order_is_the_same_total():
    import random
    from pipeline_agent.runtime.storage.samerows import same_number, unmatched
    rng = random.Random(4)
    minutes = [round(rng.gammavariate(1, 1.1), 3) / 60 for _ in range(400_000)]
    off = minutes[:]
    rng.shuffle(off)
    a, b = 0.0, 0.0
    for x, y in zip(minutes, off):
        a, b = a + x, b + y
    b = b * (1 + 4e-13)                                          # as far as a few sums taken from each other go
    assert a != b and unmatched([("May", a)], [("May", b)]) == ([], [])
    assert unmatched([("May", a)], [("May", a * (1 + 1e-10))])[0]             # anything that is more than that stays a difference
    assert not same_number(17_839_111_657.27, 17_839_111_657.28) and not same_number(1e12 + 0.25, 1e12 + 0.5)
    left = unmatched([("x", 100.00000000000003)], [("x", 100.0), ("x", 100.00000000000001)])       # its counterpart is found among near ones
    assert left[0] == [] and len(left[1]) == 1


# ------------------------------------------------------------------ what there is one row for, in a description of many sources
SPELLS = "Goals and saves have one row per player, season and spell."


def spells(path: Path, twice=False):
    rows = [f"p{p},{2000 + y},{k},{(p * y + k) % 4},{(p + y * k) % 3}" for p in range(6) for y in range(8) for k in (1, 2)]
    path.write_text("player,season,spell,count,late\n" + "\n".join([*rows, *(["p1,2003,2,9,9"] if twice else [])]) + "\n")


def test_an_identifier_of_three_columns_is_counted_and_taken_for_every_source_one_sentence_names(fresh, tmp_path):
    G, S_, C = "goals_*.csv", "saves_*.csv", "cards_*.csv"
    key = ["player", "season", "spell"]
    said = {"key": key, "identified": {"said": "Goals and saves have one row per player, season and spell"}}
    (tmp_path / "empty").mkdir(exist_ok=True)
    for n, twice in (("goals_2026.csv", False), ("saves_2026.csv", True), ("cards_2026.csv", True)):
        spells(tmp_path / "empty" / n, twice)
    s = fresh([], more={G: said, S_: said, C: {"key": key}})
    s.explained(SPELLS)
    got = {k: x["understanding"] for k, x in s.doc()["sources"].items()}
    assert got[G]["key"] == key and got[G]["key_confirmed"]                         # every row counted: the person's words hold
    assert got[S_]["key"] == [] and got[S_]["asked"]["columns"] == key and got[S_]["asked"]["shared"] == 2      # asked, with the rows
    assert got[C]["key"] == [] and "asked" not in got[C]                             # only a guess, and a wrong one
    assert len([x for x in s.doc()["dropped"]["understand"] if "does not identify a row: " in x]) == 2


def test_a_sentence_that_an_identifier_is_right_confirms_it_and_no_other(fresh, tmp_path):
    G, H = "goals_*.csv", "halves_*.csv"
    key = ["player", "season", "spell"]
    (tmp_path / "empty").mkdir(exist_ok=True)
    for n in ("goals_2026.csv", "halves_2026.csv"):
        spells(tmp_path / "empty" / n)
    text = "In the halves the player, the season and the spell are right as they are"
    s = fresh([], more={G: {"key": key}, H: {"key": key}}, identifier="named", corrected={H: {"identified": {"said": text}}})
    s.explained("We run a league.")
    assert not any(x["understanding"].get("key_confirmed") for x in s.doc()["sources"].values())
    s.post("/setup/say", text=text + ".")
    got = {k: x["understanding"] for k, x in s.doc()["sources"].items()}
    assert got[H]["key"] == got[G]["key"] == key
    assert got[H]["key_confirmed"] and not got[G].get("key_confirmed")


# ------------------------------------------------------------------ a file that is due in months is not read again and again
def test_a_file_whose_due_day_is_far_off_is_read_once_to_see_that_it_is_whole(tmp_path, monkeypatch):
    import time as T
    from pipeline_agent import readiness as RD
    f = put(tmp_path, "takings_2026.csv", at="2026-12-01T06:00")
    spec = compile_source(source("yearly", "takings_{YYYY}.csv", 8900))
    read, real = [], RD.structure
    monkeypatch.setattr(RD, "structure", lambda *a, **k: (read.append(1), real(*a, **k))[1])
    gate = lambda **k: RD.Gate(tmp_path, clock_now=dt.datetime(2026, 12, 1, 9), wall_now=T.time(), **k)      # noqa: E731
    due = dt.datetime(2027, 1, 6, 20)
    assert all(gate().assess(spec, f.name, due).ready for _ in range(3)) and len(read) == 1
    known = [f.stat().st_size, f.stat().st_mtime_ns, RD._reading(spec)]
    RD._WHOLE.clear()                                                               # another program: told by what the watcher wrote down
    assert gate(whole={f.name: known}).assess(spec, f.name, due).ready and len(read) == 1
    with f.open("a") as h:
        h.write("cut off in the mid")                                               # changed: read again, and seen to be cut off
    os.utime(f, (1_700_000_000, 1_700_000_000))
    got = gate(whole={f.name: known}).assess(spec, f.name, due)
    assert len(read) == 2 and not got.ready and "not complete" in got.reason


def test_an_answer_that_took_long_is_not_old_at_once(monkeypatch):
    from pipeline_agent.dashboard import health_data as HD
    HD.clear_cache()
    at, asked = [100.0], []
    monkeypatch.setattr(HD.time, "monotonic", lambda: at[0])

    def slow():
        asked.append(1)
        at[0] += 12
        return "answer"
    assert [HD.cached(("slow",), slow, ttl=3) for _ in range(20)] == ["answer"] * 20 and len(asked) == 1


# ------------------------------------------------------------------ the first file holds the years before it too (found in the proof)
def seasons(path: Path, years, rows=40, empty=()):
    path.write_text("year,club,points,judge\n" + "".join(f"{y},c{i},{(y * 7 + i * 3) % 50},{'' if y in empty else 'j' + str(i % 4)}\n"
                                                            for y in years for i in range(rows)))


def told_of(root: Path) -> list:
    src = {**source("yearly", "table_{YYYY}.csv", 9672), "expected_schema": {"year": "int64", "club": "string", "points": "int64", "judge": "string"}}
    ctx = Context(root, root / "w.db", load_config(workspace=False))
    out = watch.run_pass([build_manifest(contract(src))], ctx, None, dt.datetime(2026, 12, 20))
    return sorted((f["check_id"], f["files"][0]) for u in out["units"] for f in u["findings"] if f["files"] and f["family"] != "freshness")


def test_a_file_of_one_year_after_one_with_the_whole_history_is_no_break(tmp_path):
    seasons(tmp_path / "table_2024.csv", range(1980, 2025), empty=(2023, 2024))             # the column is no longer filled in
    seasons(tmp_path / "table_2025.csv", [2025], rows=42, empty=(2025,))
    assert told_of(tmp_path) == []
    seasons(tmp_path / "table_2025.csv", [2025], rows=3, empty=(2025,))                      # much less than ITS year had: told
    assert ("volume.row_count", "table_2025.csv") in told_of(tmp_path)
    seasons(tmp_path / "table_2024.csv", range(1980, 2025))
    seasons(tmp_path / "table_2025.csv", [2025], rows=40, empty=(2025,))                     # filled in last year, empty now: told
    assert told_of(tmp_path) == [("nulls.spike:judge", "table_2025.csv")]


def test_files_that_all_hold_the_whole_history_are_compared_as_they_are(tmp_path):
    seasons(tmp_path / "table_2024.csv", range(1980, 2025))
    seasons(tmp_path / "table_2025.csv", range(1980, 2026))
    assert told_of(tmp_path) == []
    seasons(tmp_path / "table_2025.csv", range(2018, 2026))                                  # most of the history is missing in the new one
    assert [c for c, _ in told_of(tmp_path)] == ["volume.row_count"]
