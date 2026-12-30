"""What is agreed about a table reaches the agent whole, however many columns the table has."""
from __future__ import annotations

from pipeline_agent.dashboard.jobs import validate_request
from pipeline_agent.setup import build as SB
from tests.dashboard.test_generate import form, gw                                    # noqa: F401

SAID = "We sell things in many shops. " * 60 + "The last sentence counts too."


def _doc(columns: int):
    table = {"id": "wide", "name": "Wide", "meaning": "All of it.", "row": "One row is one sale.", "how": "", "sources": ["s_*.csv"],
             "columns": [{"id": f"col_{i}", "name": f"Column {i}", "meaning": "One of the many things that are written down of a sale.",
                          "from": {"source": "s_*.csv", "column": f"C{i}"}} for i in range(columns)]}
    return table, {"sources": {"s_*.csv": {"id": "sales", "understanding": {"name": "Sales", "meaning": "All sales.", "row": ""},
                                           "facts": {}}}, "description": SAID, "decisions": {"twice": "ask"}}


def test_a_wide_table_is_asked_for_with_all_its_columns_its_sources_and_the_persons_words():
    text = SB.request_text(*_doc(90))
    assert all(f"`col_{i}`" in text for i in range(90))
    assert "catalog source `s_*.csv`" in text and SB.KEEP_REPEATS in text and "The last sentence counts too." in text


def test_what_the_system_writes_is_taken_whole_and_what_a_person_types_has_the_limit_of_the_box(gw):     # noqa: F811
    text = SB.request_text(*_doc(90))
    assert len(text) > 4000
    was, gw.cfg.channel = gw.cfg.channel, "setup"
    try:
        req, errors = validate_request(gw.cfg, form(prompt=text))
        assert not errors and req["prompt"] == text.strip()
    finally:
        gw.cfg.channel = was
    assert any("limit" in e for e in validate_request(gw.cfg, form(prompt=text))[1])
