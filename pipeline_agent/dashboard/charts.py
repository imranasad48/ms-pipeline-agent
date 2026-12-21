"""Charts drawn by our own code: inline SVG, no library, no script, no external asset.

Every helper returns an HTML string and is honest about thin data: no points gives an empty state
in words, one point gives a single mark with its value (never a line), and a long series is
bucketed to at most MAX_POINTS marks (the mean of each bucket, with its range kept in the tooltip).

    line_chart   one or more series over an ordered axis, optionally with a "normal" band
    bar_chart    stacked bars per category (for counts per day)
    cell_grid    rows of coloured cells (the arrival grid)
    sparkline    a small line for a table cell
    legend       the colour key shared by the charts

Colours are CSS classes of the one stylesheet (layout.CSS: .c-ok, .c-warn, ...), so charts follow
the dashboard's palette.
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

import math
from html import escape as e

MAX_POINTS = 240
SERIES_CLASSES = ("c-info", "c-ok", "c-warn", "c-critical", "c-muted", "c-alt")


def _empty(text: str) -> str:
    return f'<p class="empty">{e(text)}</p>'


def fmt_num(v) -> str:
    if v is None:
        return "-"
    if isinstance(v, float) and not v.is_integer():
        return f"{v:,.2f}" if abs(v) < 100 else f"{v:,.0f}"
    return f"{int(v):,}"


def short_num(v: float) -> str:
    """An axis label: 1,234 -> 1.2k, 2,500,000 -> 2.5M."""
    a = abs(v)
    for limit, suffix in ((1e9, "G"), (1e6, "M"), (1e3, "k")):
        if a >= limit:
            s = f"{v / limit:.1f}"
            return (s[:-2] if s.endswith(".0") else s) + suffix
    if isinstance(v, float) and not v.is_integer():
        return f"{v:.2f}".rstrip("0").rstrip(".")
    return str(int(v))


def nice_max(v: float) -> float:
    """The next 'round' number at or above v (1, 2, 2.5, 5 x a power of ten)."""
    if v <= 0:
        return 1.0
    p = 10 ** math.floor(math.log10(v))
    for m in (1, 2, 2.5, 5, 10):
        if v <= m * p:
            return m * p
    return 10 * p


def bucket(points: list, limit: int = MAX_POINTS) -> list:
    """[(label, value)] -> at most `limit` (label, mean, lo, hi, n); None values are dropped."""
    pts = [(lab, float(v)) for lab, v in points if v is not None]
    if len(pts) <= limit:
        return [(lab, v, v, v, 1) for lab, v in pts]
    size = math.ceil(len(pts) / limit)
    out = []
    for i in range(0, len(pts), size):
        chunk = pts[i:i + size]
        vals = [v for _, v in chunk]
        lab = chunk[0][0] if len(chunk) == 1 else f"{chunk[0][0]} .. {chunk[-1][0]}"
        out.append((lab, sum(vals) / len(vals), min(vals), max(vals), len(chunk)))
    return out


def legend(items: list) -> str:
    """items: [(css class, label)]."""
    if not items:
        return ""
    return ('<div class="legend">' + "".join(
        f'<span><i class="sw {e(c)}"></i>{e(str(label))}</span>' for c, label in items) + "</div>")


def _frame(width: int, height: int, label: str, inner: str) -> str:
    return (f'<svg class="chart" viewBox="0 0 {width} {height}" width="{width}" height="{height}" role="img" '
            f'aria-label="{e(label)}" preserveAspectRatio="xMinYMin meet">{inner}</svg>')


def _y_axis(x0: float, x1: float, y0: float, y1: float, top: float) -> str:
    """Three grid lines with their values (0, half, top)."""
    out = []
    for frac in (0, 0.5, 1):
        y = y1 - (y1 - y0) * frac
        out.append(f'<line class="grid" x1="{x0}" y1="{y:.1f}" x2="{x1}" y2="{y:.1f}"/>'
                   f'<text class="ax" x="{x0 - 6}" y="{y + 4:.1f}" text-anchor="end">{e(short_num(top * frac))}</text>')
    return "".join(out)


def _x_labels(labels: list, xs: list, y: float, width: int, max_labels: int = 6) -> str:
    """At most max_labels evenly spaced axis labels, the first and the last always among them, never
    overlapping (a label is dropped when it would run into the one before it)."""
    n = len(labels)
    if not n:
        return ""
    idx = sorted({round(i * (n - 1) / (max_labels - 1)) for i in range(max_labels)}) if n > max_labels else list(range(n))
    out, last_end = [], -1e9
    for k, i in enumerate(idx):
        text = str(labels[i]).split(" .. ")[0]
        w = 6.2 * len(text)
        anchor, x = "middle", xs[i]
        if x - w / 2 < 2:
            anchor = "start"
            x = max(x, 2)
        elif x + w / 2 > width - 2:
            anchor, x = "end", min(x, width - 2)
        start = x - (w / 2 if anchor == "middle" else w if anchor == "end" else 0)
        if start < last_end + 8 and k != len(idx) - 1:
            continue
        if start < last_end + 8 and out:
            out.pop()                                  # the last label wins over the one before it
        out.append(f'<text class="ax" x="{x:.1f}" y="{y}" text-anchor="{anchor}">{e(text)}</text>')
        last_end = start + w
    return "".join(out)


def line_chart(series: list, band: tuple | None = None, *, width: int = 560, height: int = 170,
               label: str = "chart", empty: str = "Nothing recorded yet.", unit: str = "",
               band_label: str = "normal band") -> str:
    """series: [{"name": str, "points": [(x label, value)], "cls": optional css class}], all on the
    same ordered x axis (the union of the labels in first-seen order). band: (lo, hi) shaded across
    the chart. No points: the empty text. One point: a dot and its value, with a note."""
    data = []
    for i, s in enumerate(series or []):
        pts = bucket(s.get("points") or [])
        if pts:
            data.append((s.get("name", ""), s.get("cls") or SERIES_CLASSES[i % len(SERIES_CLASSES)], pts))
    if not data:
        return _empty(empty)
    labels: list = []
    seen: set = set()
    for _, _, pts in data:
        for p in pts:
            if p[0] not in seen:
                seen.add(p[0])
                labels.append(p[0])
    hi_data = max(p[3] for _, _, pts in data for p in pts)
    hi = max([hi_data] + ([band[1]] if band and band[1] is not None else []))
    top = nice_max(hi) if hi > 0 else 1.0
    ml, mr, mt, mb = 46, 12, 10, 24
    x0, x1, y0, y1 = ml, width - mr, mt, height - mb
    n = len(labels)
    pos = {lab: (x0 + x1) / 2 if n == 1 else x0 + (x1 - x0) * i / (n - 1) for i, lab in enumerate(labels)}
    fy = lambda v: y1 - (y1 - y0) * (min(max(v, 0.0), top) / top)                      # noqa: E731
    out = [_y_axis(x0, x1, y0, y1, top)]
    if band and band[0] is not None and band[1] is not None:
        out.append(f'<rect class="band" x="{x0}" y="{fy(band[1]):.1f}" width="{x1 - x0}" '
                   f'height="{max(fy(band[0]) - fy(band[1]), 1):.1f}"><title>{e(band_label)}: '
                   f'{e(fmt_num(band[0]))} to {e(fmt_num(band[1]))}{e(unit)}</title></rect>')
    single = n == 1
    for name, cls, pts in data:
        if len(pts) > 1:
            path = " ".join(f"{pos[p[0]]:.1f},{fy(p[1]):.1f}" for p in pts)
            out.append(f'<polyline class="ln {e(cls)}" points="{path}"/>')
        r = 3.5 if len(pts) == 1 else (2.2 if len(pts) <= 60 else 0)
        for lab, v, lo, hi_, k in pts:
            tip = f"{name + ': ' if name else ''}{lab}: {fmt_num(v)}{unit}" + (
                f" (mean of {k}; {fmt_num(lo)} to {fmt_num(hi_)})" if k > 1 else "")
            x, y = pos[lab], fy(v)
            if r:
                out.append(f'<circle class="pt {e(cls)}" cx="{x:.1f}" cy="{y:.1f}" r="{r}"><title>{e(tip)}</title></circle>')
            else:                                       # a dense series: an invisible target for the tooltip
                out.append(f'<circle class="hit" cx="{x:.1f}" cy="{y:.1f}" r="4"><title>{e(tip)}</title></circle>')
            if single:
                out.append(f'<text class="val" x="{x + 8:.1f}" y="{y - 6:.1f}">{e(fmt_num(v))}{e(unit)}</text>')
    out.append(_x_labels(labels, [pos[lab] for lab in labels], height - 6, width))
    svg = _frame(width, height, label, "".join(out))
    key = legend([(cls, name) for name, cls, _ in data if name] + (
        [("c-band", band_label)] if band and band[0] is not None else [])) if (len(data) > 1 or band) else ""
    note = ('<p class="chart-note">One point so far: a trend needs at least two.</p>' if single else "")
    return f'<div class="chartbox">{svg}{key}{note}</div>'


def bar_chart(categories: list, stacks: list, *, width: int = 560, height: int = 170, label: str = "chart",
              empty: str = "Nothing recorded yet.", hrefs: dict | None = None) -> str:
    """Stacked bars. categories: [x label]; stacks: [{"name", "values": [number per category],
    "cls"}]. hrefs: {category: url} makes a bar a link. All zero or no category: the empty text."""
    cats = list(categories or [])
    stacks = [s for s in (stacks or []) if any(v for v in s.get("values") or [])]
    if not cats or not stacks:
        return _empty(empty)
    if len(cats) > MAX_POINTS:                          # keep the most recent categories
        cut = len(cats) - MAX_POINTS
        cats = cats[cut:]
        stacks = [{**s, "values": list(s["values"])[cut:]} for s in stacks]
    totals = [sum((s["values"][i] or 0) for s in stacks if i < len(s["values"])) for i in range(len(cats))]
    top = nice_max(max(totals)) if max(totals) > 0 else 1.0
    ml, mr, mt, mb = 46, 12, 10, 24
    x0, x1, y0, y1 = ml, width - mr, mt, height - mb
    slot = (x1 - x0) / len(cats)
    bw = max(min(slot * 0.72, 38), 1.5)
    out = [_y_axis(x0, x1, y0, y1, top)]
    xs = []
    for i, cat in enumerate(cats):
        cx = x0 + slot * (i + 0.5)
        xs.append(cx)
        y = y1
        parts = []
        for j, s in enumerate(stacks):
            v = (s["values"][i] if i < len(s["values"]) else 0) or 0
            if not v:
                continue
            hgt = (y1 - y0) * v / top
            y -= hgt
            cls = s.get("cls") or SERIES_CLASSES[j % len(SERIES_CLASSES)]
            parts.append(f'<rect class="bar-r {e(cls)}" x="{cx - bw / 2:.1f}" y="{y:.1f}" width="{bw:.1f}" '
                         f'height="{max(hgt, 1):.1f}"><title>{e(str(cat))}: {e(fmt_num(v))} {e(s.get("name", ""))}</title></rect>')
        body = "".join(parts)
        href = (hrefs or {}).get(cat)
        out.append(f'<a href="{e(href)}">{body}</a>' if href and body else body)
    out.append(_x_labels(cats, xs, height - 6, width))
    key = legend([(s.get("cls") or SERIES_CLASSES[j % len(SERIES_CLASSES)], s.get("name", ""))
                  for j, s in enumerate(stacks)])
    return f'<div class="chartbox">{_frame(width, height, label, "".join(out))}{key}</div>'


def sparkline(values: list, *, width: int = 110, height: int = 22, cls: str = "c-info") -> str:
    """A small line for a table cell. Fewer than two values: a dash or a single dot, never a line."""
    vals = [float(v) for v in values or [] if v is not None]
    if not vals:
        return '<span class="muted">-</span>'
    if len(vals) > 60:
        vals = [p[1] for p in bucket([(i, v) for i, v in enumerate(vals)], 60)]
    lo, hi = min(vals), max(vals)
    span = (hi - lo) or 1.0
    fy = lambda v: height - 3 - (height - 6) * ((v - lo) / span if hi != lo else 0.5)    # noqa: E731
    if len(vals) == 1:
        inner = f'<circle class="pt {e(cls)}" cx="{width / 2}" cy="{height / 2}" r="2.5"/>'
    else:
        pts = " ".join(f"{3 + (width - 6) * i / (len(vals) - 1):.1f},{fy(v):.1f}" for i, v in enumerate(vals))
        inner = (f'<polyline class="ln {e(cls)}" points="{pts}"/>'
                 f'<circle class="pt {e(cls)}" cx="{width - 3}" cy="{fy(vals[-1]):.1f}" r="2"/>')
    tip = f"{_count(len(vals), 'point')}: {fmt_num(vals[0])} to {fmt_num(vals[-1])} (min {fmt_num(lo)}, max {fmt_num(hi)})"
    return (f'<svg class="spark" viewBox="0 0 {width} {height}" width="{width}" height="{height}" role="img" '
            f'aria-label="{e(tip)}"><title>{e(tip)}</title>{inner}</svg>')


def cell_grid(rows: list, columns: list, *, label_width: int = 230, cell: int = 15, gap: int = 2,
              label: str = "grid", empty: str = "Nothing to show.", max_columns: int = 120,
              col_every: int | None = None) -> str:
    """Rows of coloured cells under a shared column axis.

    rows: [{"label": str, "href": url | None, "cells": {column: {"cls", "title", "href", "text"}}}]
    columns: the ordered column keys (their text is the axis label). A row has no cell where it
    has no key: the place stays blank. More than max_columns columns: the most recent are kept.
    """
    cols = list(columns or [])
    if not rows or not cols:
        return _empty(empty)
    if len(cols) > max_columns:
        cols = cols[-max_columns:]
    step = cell + gap
    longest = max(len(str(c)) for c in cols)
    reach = 0.71 * 6.4 * longest                       # how far a label turned by 45 degrees reaches up and right
    top = int(max(30, reach + 16))
    width = int(label_width + len(cols) * step + reach + 12)
    height = top + len(rows) * step + 4
    every = col_every or max(1, math.ceil(len(cols) / 14))
    out = []
    for j, c in enumerate(cols):
        if j % every == 0:
            x = label_width + j * step + cell / 2
            out.append(f'<text class="ax" transform="translate({x + 3:.1f},{top - 6}) rotate(-45)">{e(str(c))}</text>')
    for i, r in enumerate(rows):
        y = top + i * step
        text = str(r.get("label", ""))
        shown = text if len(text) <= 34 else text[:33] + "…"
        lab = f'<text class="rowlab" x="{label_width - 8}" y="{y + cell - 3}" text-anchor="end"><title>{e(text)}</title>{e(shown)}</text>'
        out.append(f'<a href="{e(r["href"])}">{lab}</a>' if r.get("href") else lab)
        cells = r.get("cells") or {}
        for j, c in enumerate(cols):
            v = cells.get(c)
            if not v:
                continue
            x = label_width + j * step
            rect = (f'<rect class="cell {e(v.get("cls", "c-muted"))}" x="{x}" y="{y}" width="{cell}" height="{cell}" rx="2">'
                    f'<title>{e(str(v.get("title", "")))}</title></rect>')
            if v.get("text"):
                rect += (f'<text class="celltext" x="{x + cell / 2}" y="{y + cell - 4}" text-anchor="middle">'
                         f'{e(str(v["text"]))}</text>')
            out.append(f'<a href="{e(v["href"])}">{rect}</a>' if v.get("href") else rect)
    return f'<div class="wrap">{_frame(width, height, label, "".join(out))}</div>'
