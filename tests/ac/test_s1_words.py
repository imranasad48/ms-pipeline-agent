"""Brief AC, stage 1: a wish the system cannot meet is refused or changed in words; an error names its cause."""
from __future__ import annotations

import html
import json
import urllib.error

import pytest

from pipeline_agent import internal_api as IA
from pipeline_agent import ledger as LG
from pipeline_agent.setup import agent as A
from pipeline_agent.setup import survey as SV
from tests.setup.rig import PLAN
from tests.setup.test_x6_setup import FORM, fresh        # noqa: F401  (fixture)


def sources(n):
    return {f"s{i}_*.csv": {"id": f"s{i}", "facts": {"columns": [{"name": "x", "type": "string"}]}, "understanding": {"name": f"S{i}"}}
            for i in range(n)}


def table(keys, cols=1, **more):
    return {"id": "all", "name": "All of them", "sources": list(keys), "row": "One.",
            "columns": [{"id": f"x{i}", "name": f"X{i}"} for i in range(cols)], **more}


def test_a_table_over_more_sources_than_one_table_can_have_is_refused_in_words():
    src = sources(12)
    plan, _ = A.check_plan({"tables": [table(src)]}, src, set())
    assert plan["tables"] == []
    [x] = plan["not_as_asked"]
    assert x["asked"] == "All of them" and "12 sources" in x["why"] and "at most 10" in x["why"]
    assert A.check_plan({"tables": [table(list(src)[:10])]}, src, set())[0]["not_as_asked"] == []


def test_what_the_agent_did_not_do_as_asked_and_columns_beyond_the_limit_are_told():
    src = sources(1)
    wish = {"asked": "one table for all shops", "why": "The shops have different columns.", "instead": "One table per region."}
    plan, _ = A.check_plan({"tables": [table(src, cols=45)], "not_as_asked": [wish, "no", {"why": "x"}]}, src, set())
    assert plan["not_as_asked"][0] == wish and "the last 5 are left out" in plan["not_as_asked"][1]["why"]
    assert len(plan["tables"][0]["columns"]) == 40
    assert "not_as_asked" in A.PLAN


def test_the_proposal_page_shows_it(fresh):                 # noqa: F811
    s = fresh
    doc = json.loads(s.script.read_text())
    s.script.write_text(json.dumps({**doc, "plan": {**(doc.get("plan") or PLAN), "not_as_asked": [
        {"asked": "One table for every shop", "why": "The shops send different columns.", "instead": "One table per region."}]}}))
    s.decided()
    page = html.unescape(s.post("/setup/decide", **FORM))
    assert "Not as you asked" in page and "One table for every shop. The shops send different columns. Instead: One table per region." in page


def test_the_survey_names_the_files_it_cannot_read_and_the_books_keep_them_as_set_aside(tmp_path):
    data, contracts = tmp_path / "in", tmp_path / "ws" / "contracts"
    data.mkdir(), contracts.mkdir(parents=True)
    (data / "old.dat").write_bytes(b"\x00\x01")
    (data / "rows.csv").write_text("a,b\n1,2\n")
    [bad] = SV.survey(data, contracts)["unreadable"]
    assert bad["paths"] == ["old.dat"]
    from pipeline_agent.setup.flow import Setup
    f = Setup.__new__(Setup)
    f.ws = type("W", (), {"root": tmp_path / "ws"})()
    f._leave_out({"unreadable": [bad]})
    [rec] = LG.aside(tmp_path / "ws").values()
    assert rec["files"] == ["old.dat"] and "cannot read .dat files" in rec["why"]
    assert not any(LG.covers(k, "new.dat") for k in LG.aside(tmp_path / "ws"))


@pytest.mark.parametrize("ex, said, never", [
    (urllib.error.URLError(BrokenPipeError(32, "Broken pipe")), "ended while", "not reachable"),
    (urllib.error.URLError(ConnectionRefusedError(61, "refused")), "not reachable", "ended while"),
    (TimeoutError("timed out"), "did not answer", "not reachable")])
def test_an_error_of_the_service_names_its_cause(monkeypatch, ex, said, never):
    def opens(*_a, **_k):
        raise ex
    monkeypatch.setattr(IA.urllib.request, "urlopen", opens)
    with pytest.raises(IA.ApiError) as got:
        IA.Client("http://127.0.0.1:1", "t").post("/internal/storage/write", {"a": 1})
    assert said in str(got.value) and never not in str(got.value)


def test_a_message_over_the_limit_is_said_as_that_and_never_sent(monkeypatch):
    monkeypatch.setattr(IA, "MAX_BODY", 1024 * 1024)
    monkeypatch.setattr(IA.urllib.request, "urlopen", lambda *a, **k: pytest.fail("it was sent"))
    with pytest.raises(IA.ApiError) as got:
        IA.Client("http://127.0.0.1:1", "t").post("/internal/storage/write", {"rows": "x" * (3 * 1024 * 1024)})
    assert "3 MB" in str(got.value) and "at most 1 MB" in str(got.value) and "reachable" not in str(got.value)
