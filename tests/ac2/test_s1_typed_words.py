"""Brief AC2, stage 1: what a person types is kept before anything else is done with it, and a report about a table whose
sources are linked goes through. Invented data."""
from __future__ import annotations

import json

from tests.dashboard.test_ui import get, post, system as pages, visible  # noqa: F401  (fixture)

WORDS = "The fares of Tuesday look doubled to me."




def kept(s):
    f = s.ws.root / "state" / "typed.jsonl"
    return [json.loads(x) for x in f.read_text().splitlines()] if f.exists() else []


def test_a_day_of_a_table_whose_sources_are_linked_names_its_delivery(pages, monkeypatch):  # noqa: F811
    from pipeline_agent.detection import manifest as MF
    s = pages
    real = MF.load_manifests

    def linked(*a, **k):
        import dataclasses
        return [dataclasses.replace(m, references=(MF.Reference((m.sources[0].source_id, "x"), (("another", "x"),)),)) for m in real(*a, **k)]
    monkeypatch.setattr(MF, "load_manifests", linked)
    assert s.svc.period_of("a source nobody knows", "2027-04-10") == "2027-04-10"
    code, _to, said, err, _ = post(s, "/report-incident", pipeline_id="trips", source_id="rides", day="2027-04-10", text=WORDS, back="/data/trips")
    assert code == 303 and not err, said
    assert WORDS in {json.loads(i["observed_json"]).get("report") for i in s.store.incidents("check_id='person.report'")}


def test_the_words_of_a_report_that_breaks_are_kept_and_offered_again(pages, monkeypatch):  # noqa: F811
    s = pages

    def breaks(*a, **k):
        assert WORDS in json.dumps(kept(s)), "the words are written down before anything is done with them"
        raise RuntimeError("something nobody foresaw")
    with monkeypatch.context() as m:
        m.setattr(s.svc.life, "report", breaks)
        _c, _to, said, err, _ = post(s, "/report-incident", pipeline_id="trips", source_id="rides", day="2027-04-09", text=WORDS, back="/data/trips")
    assert err and "What you typed is kept" in said
    page = get(s, "/data/trips")[1]
    assert WORDS in page and "has not been reported yet" in visible(page) and 'value="2027-04-09"' in page
    _c, _to, said, err, _ = post(s, "/report-incident", pipeline_id="trips", source_id="rides", day="2027-04-09", text=WORDS, back="/data/trips")
    assert not err, said
    assert "has not been reported yet" not in visible(get(s, "/data/trips")[1])


def test_no_secret_and_no_unfinished_field_is_written_down(tmp_path):
    from pipeline_agent import typed
    (tmp_path / "state").mkdir()
    assert typed.keep(tmp_path, "/setup/storage", {"key_file": ["/a/key.json"], "path": ["/data"], "password": ["x"]}) == ""
    assert typed.keep(tmp_path, "/setup/draft", {"text": ["half a sen"]}) == ""
    n = typed.keep(tmp_path, "/reject", {"reason": ["not this"], "proposal_id": ["p-1"]}, "Ada")
    assert typed.left(tmp_path, "/reject", proposal_id="p-1")["words"] == {"reason": "not this"}
    typed.ended(tmp_path, n)
    assert typed.left(tmp_path, "/reject", proposal_id="p-1") is None
