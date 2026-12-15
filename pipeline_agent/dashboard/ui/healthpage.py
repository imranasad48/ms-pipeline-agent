"""Health: four questions about the data, each with its real headline numbers and a breakdown.
The detail an engineer wants is behind "For engineers" and links to today's detailed pages."""
from __future__ import annotations

from html import escape as e

from . import frame as U
from . import model as M
from . import words as W

ASKS = {"ingestion": "Are files arriving, and on time?", "storage": "Are tables loaded and the right size?",
        "quality": "Are the checks passing?", "querying": "Are the tables fast and being used?"}


def _section(key: str, h: dict, tiles: str, cap: str, bars: str, eng_body: str, eng: bool, extra: str = "") -> str:
    why = "".join(f'<div class="note">{e(x[:1].upper() + x[1:])}.</div>' for x in h.get("why") or [])
    return (f'<section class="card" id="{key}"><div class="cardhead"><div><h2 class="big">{key.capitalize()}</h2>'
            f'<div class="lead" style="font-size:14px;color:var(--muted)">{e(ASKS[key])}</div></div>'
            f'<div class="{W.tone(h["state"])}" style="font-size:14px">{e(h["state"])}</div></div>{why}'
            f'<div class="grid3" style="gap:10px">{tiles}</div>'
            + (f'<div class="cap">{e(cap)}</div><div class="bars">{bars}</div>' if bars else "") + extra
            + U.for_engineers(eng_body, eng) + "</section>")


def render(w: M.World, eng: bool, runtime: dict | None = None) -> str:
    h = w.health
    stopped = w.not_watching(runtime)
    if stopped:                                     # the system is not looking: ingestion cannot be called good
        h = {**h, "ingestion": {**h["ingestion"], "state": W.LOOK, "why": [stopped.rstrip(".")] + h["ingestion"]["why"]}}
    day = w.clock_now.strftime("%d %B %Y").lstrip("0")
    replay = w.scope.replay

    i = h["ingestion"]
    bars = []
    for r in i["rows"]:
        if not r["due"]:
            bars.append(U.bar(r["name"], None, "no schedule"))
        else:
            ok = r["on_time"] == r["due"]
            bars.append(U.bar(r["name"], r["fraction"], f"{r['on_time']} of {W.count(r['due'], 'file')}", amber=not ok))
    ingestion = _section(
        "ingestion", i,
        U.tile(i["expected"], "files expected today") + U.tile(i["on_time"], "arrived on time")
        + U.tile(i["late"], "late or missing", warn=i["late"] > 0),
        f"On time over the last {M.RECENT_DAYS} days", "".join(bars),
        '<p>Readiness per file, lateness against each schedule, held loads and the run for each arrival: '
        '<a href="/health/ingestion">Ingestion in detail</a>.</p>', eng,
        extra=(f'<div class="note">This workspace is replaying past data: “today” is {e(day)}.</div>' if replay else ""))

    s = h["storage"]
    storage = _section(
        "storage", s,
        U.tile(f"{s['loaded']} of {s['tables']}" if s["loaded"] != s["tables"] else s["loaded"], "tables loaded",
               warn=s["loaded"] != s["tables"])
        + U.tile(s["held"], "loads on hold", warn=s["held"] > 0)
        + U.tile(W.duration(s["typical_s"]), "file to table, typical"),
        "Last loaded", "".join(U.bar(r["name"], r["fraction"], r["value"], amber=r["state"] != W.FRESH) for r in s["rows"]),
        '<p>Row counts per load, load mode, the run record and the size of each table: '
        '<a href="/health/storage">Storage in detail</a>.</p>', eng)

    q = h["quality"]
    qbars = []
    for r in q["rows"]:
        bad = r["total"] - r["passed"]
        qbars.append(U.bar(r["name"], (r["passed"] / r["total"]) if r["total"] else None,
                           "all passed" if not bad else f"{bad} failed", amber=bool(bad)))
    quality = _section(
        "quality", q,
        U.tile(f"{q['passed_today']:,}", "checks passed today") + U.tile(q["waiting"], "waiting for you", warn=q["waiting"] > 0)
        + U.tile(f"{q['set_aside']:,}", "rows set aside", warn=q["set_aside"] > 0),
        "Checks at each table's last load, by kind", "".join(qbars),
        '<p>Check results per run, the rows set aside and the values learned from history: '
        '<a href="/health/quality">Quality in detail</a> &middot; <a href="/incidents">incidents</a>.</p>', eng,
        extra=('<div class="note">Rows set aside are kept, not deleted; you decide whether they are bad or real.</div>'
               if q["set_aside"] else ""))

    g = h["querying"]
    tiles = ""
    extra = ""
    if g["used"] is not None and g["allowance"]:
        share = g["used"] / g["allowance"]
        tiles += U.tile(f"{share:.0%}", "of this month's free query allowance used", warn=g["state"] == W.LOOK)
        extra += (f'<div class="note">{W.size(g["used"])} of {W.size(g["allowance"])} read by queries this month'
                  + (f', in {g["queries"]:,} queries' if g.get("queries") is not None else "") + ".</div>"
                  f'<div class="meter"><i class="{"amber" if g["state"] == W.LOOK else ""}" style="width:{min(100.0, share * 100):.0f}%"></i></div>')
    elif g["backend"] == "local":
        tiles += U.tile("none", "query allowance: the tables are on this computer")
    if g.get("asked") is not None:
        tiles += U.tile(f"{g['asked']:,}", f"queries run through the query box, last {M.RECENT_DAYS} days")
    extra += ('<div class="note">How fast the tables answer your reports, and which reports read them, is not recorded: '
              "no dashboard tool is connected yet.</div>")
    querying = _section("querying", g, tiles, "", "", '<p>The query box and its log: <a href="/health/querying">Querying in '
                        'detail</a>.</p>', eng, extra=extra)

    body = (U.heading("Health", "Four questions about your data, answered every few minutes.")
            + f'<div class="grid2">{ingestion}{storage}{quality}{querying}</div>')
    return U.page("Health", "health", body, eng, "/health", now=w.now, refresh=True)
