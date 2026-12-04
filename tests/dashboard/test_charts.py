"""The SVG helpers: honest on empty and single-point input, bounded on large input."""
from __future__ import annotations

import re

from pipeline_agent.dashboard import charts as CH


def test_line_chart_says_so_when_there_is_nothing_and_never_draws_a_line_through_one_point():
    assert CH.line_chart([], empty="Nothing yet.") == '<p class="empty">Nothing yet.</p>'
    assert "<svg" not in CH.line_chart([{"name": "rows", "points": [("a", None)]}])
    one = CH.line_chart([{"name": "rows", "points": [("day 1", 42)]}])
    assert "<svg" in one and "<polyline" not in one and "<circle" in one
    assert ">42<" in one and "One point so far" in one


def test_line_chart_draws_series_band_and_escapes_labels():
    html = CH.line_chart([{"name": "a<b", "points": [("x1", 1), ("x2", 3), ("x3", 2)]},
                          {"name": "other", "points": [("x1", 5), ("x3", 4)]}], band=(1, 4), band_label="normal")
    assert html.count("<polyline") == 2 and 'class="band"' in html and "normal: 1 to 4" in html
    assert "a&lt;b" in html and "a<b" not in html
    assert "<script" not in html and "http" not in html                 # nothing external, no script


def test_a_long_series_is_bucketed_and_the_bucket_keeps_its_range():
    pts = [(f"p{i}", i % 50) for i in range(20_000)]
    assert len(CH.bucket(pts)) <= CH.MAX_POINTS
    lab, mean, lo, hi, n = CH.bucket(pts)[0]
    assert ".." in lab and lo <= mean <= hi and n > 1
    html = CH.line_chart([{"name": "big", "points": pts}])
    assert len(re.findall(r"<circle", html)) <= CH.MAX_POINTS and len(html) < 120_000
    assert "mean of" in html


def test_bar_chart_stacks_links_and_has_an_empty_state():
    assert "<svg" not in CH.bar_chart([], [])
    assert "<svg" not in CH.bar_chart(["a"], [{"name": "n", "values": [0]}])
    html = CH.bar_chart(["mon", "tue"], [{"name": "opened", "values": [2, 0], "cls": "c-warn"},
                                         {"name": "resolved", "values": [1, 3], "cls": "c-ok"}], hrefs={"tue": "/x?day=tue"})
    assert html.count("<rect") == 3 and 'href="/x?day=tue"' in html and "mon: 2 opened" in html
    many = CH.bar_chart([str(i) for i in range(5000)], [{"name": "n", "values": [1] * 5000}])
    assert many.count("<rect") <= CH.MAX_POINTS


def test_sparkline_and_axis_numbers():
    assert "<svg" not in CH.sparkline([])
    assert "<polyline" not in CH.sparkline([7]) and "<circle" in CH.sparkline([7])
    assert "<polyline" in CH.sparkline([1, 2, 3]) and "<polyline" in CH.sparkline(list(range(10_000)))
    assert CH.sparkline([5, 5, 5]).count("nan") == 0
    assert [CH.short_num(v) for v in (0, 950, 1500, 2_500_000)] == ["0", "950", "1.5k", "2.5M"]
    assert [CH.nice_max(v) for v in (0, 7, 30, 180, 1001)] == [1.0, 10, 50, 200, 2000]


def test_cell_grid_places_cells_leaves_gaps_and_keeps_the_most_recent_columns():
    assert "<svg" not in CH.cell_grid([], ["a"])
    rows = [{"label": "first source", "href": "/s?x=1", "cells": {"d1": {"cls": "c-ok", "title": "fine"},
                                                                  "d3": {"cls": "c-critical", "title": "gone", "text": "H",
                                                                         "href": "/f?d=3"}}},
            {"label": "x" * 80, "cells": {}}]
    html = CH.cell_grid(rows, ["d1", "d2", "d3"])
    assert html.count('class="cell ') == 2 and 'href="/f?d=3"' in html and ">H<" in html and "…" in html
    wide = CH.cell_grid([{"label": "s", "cells": {str(i): {"cls": "c-ok", "title": str(i)} for i in range(1000)}}],
                        [str(i) for i in range(1000)], max_columns=100)
    assert wide.count('class="cell ') == 100 and "<title>999</title>" in wide and "<title>0</title>" not in wide
