"""Shared layout for every dashboard page: one CSS source, nav bar, footer, link builder,
and the small HTML helpers (tables, bars, status tags, timestamps, markdown, diffs).

Self-contained: no external assets, no web fonts, no framework. Pages call `page(...)`.
"""
from __future__ import annotations

import datetime as dt
import re
import urllib.parse
from html import escape as e

APP_NAME = "datAutonomic"

# ------------------------------------------------------------------ CSS (the one source)
CSS = """
:root{color-scheme:light;
--bg:#F6F7F9;--surface:#FFFFFF;--surface-2:#EEF0F3;--line:#E2E5EA;--ink:#0F172A;--ink-2:#334155;--muted:#475569;
--link:#1D4ED8;--ok:#166534;--warn:#9A3412;--critical:#B91C1C;--info:#1E3A8A;--business:#6D28D9;
--s1:4px;--s2:8px;--s3:12px;--s4:16px;--s5:24px;--s6:32px;
--t-xs:12px;--t-sm:13px;--t-md:14px;--t-lg:16px;--t-xl:20px;--t-2xl:26px;
--radius:6px;--mono:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
*{box-sizing:border-box}
html,body{margin:0;background:var(--bg);color:var(--ink);font:var(--t-md)/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif}
a{color:var(--link);text-decoration:none}a:hover{text-decoration:underline}
code{font:var(--t-xs) var(--mono);overflow-wrap:break-word}
h1{font-size:var(--t-xl);margin:0 0 var(--s1)}h2{font-size:var(--t-lg);margin:0 0 var(--s3)}
h3{font-size:var(--t-md);margin:var(--s4) 0 var(--s2);color:var(--ink-2)}
.top{background:var(--bg)}
.top .in,main,.foot{max-width:1280px;margin:0 auto;padding-left:var(--s6);padding-right:var(--s6)}
.top .in{padding-top:20px}
.top .in.tech{display:flex;flex-wrap:wrap;align-items:center;gap:var(--s3);padding-top:var(--s3)}
.top .in.tech .lab{color:var(--muted);font-weight:600;font-size:var(--t-sm)}
.top .cta{margin-left:auto}.top .brand{margin-right:var(--s3)}.primary{background:#1D4ED8;color:#fff}.primary:hover{background:#1E3A8A;text-decoration:none}
.primary[aria-current]{box-shadow:0 0 0 2px var(--ink-2)}
.brand{font-weight:600;font-size:var(--t-lg);color:var(--ink)}
.nav{display:flex;gap:var(--s1);flex-wrap:wrap}
.nav a{color:var(--ink-2);padding:var(--s1) var(--s3);border-radius:var(--radius)}
.nav a:hover{background:var(--surface-2);text-decoration:none}
.nav a[aria-current]{color:var(--ink);background:var(--surface-2);box-shadow:inset 0 -2px 0 var(--info)}
main{padding-top:var(--s5);padding-bottom:var(--s5)}
.head{margin-bottom:var(--s5)}.sub{color:var(--muted);margin:0 0 var(--s4)}
.foot{color:var(--muted);font-size:var(--t-xs);padding-top:var(--s4);padding-bottom:var(--s6);border-top:1px solid var(--line)}
.card{background:var(--surface);border:1px solid var(--line);border-radius:14px;padding:var(--s4);margin-bottom:var(--s4);min-width:0}
.card>h2 .more{float:right;font-size:var(--t-sm);font-weight:400}
.grid{display:grid;gap:var(--s3)}.two{grid-template-columns:repeat(auto-fit,minmax(320px,1fr))}
.tiles{grid-template-columns:repeat(6,minmax(0,1fr));margin-bottom:var(--s4)}
@media (max-width:900px){.tiles{grid-template-columns:repeat(3,minmax(0,1fr))}}
.tile{display:block;background:var(--surface);border:1px solid var(--line);border-radius:var(--radius);padding:var(--s3) var(--s4);color:var(--ink)}
.tile:hover{border-color:var(--ink-2);text-decoration:none}
.tile .n{font-size:var(--t-2xl);font-weight:600;font-variant-numeric:tabular-nums}.tile .l{color:var(--muted);font-size:var(--t-xs)}
.wrap{overflow-x:auto;max-width:100%}
table{border-collapse:collapse;width:100%;font-size:var(--t-sm)}
th,td{text-align:left;padding:var(--s1) var(--s2);border-bottom:1px solid var(--line);vertical-align:top}
th{color:var(--muted);font-weight:600;font-size:var(--t-xs);white-space:nowrap}
tr:last-child td{border-bottom:0}.num{text-align:right;font-variant-numeric:tabular-nums}.nowrap{white-space:nowrap}
dl.kv{display:grid;grid-template-columns:max-content 1fr;gap:var(--s1) var(--s4);margin:0}dl.kv dt{color:var(--muted)}dl.kv dd{margin:0}
.ok{color:var(--ok)}.warn{color:var(--warn)}.critical{color:var(--critical)}.info{color:var(--info)}.muted{color:var(--muted)}.business{color:var(--business)}
.card.business{border-left:3px solid var(--business)}
.tag{display:inline-block;padding:0 var(--s2);border-radius:10px;font-size:var(--t-xs);border:1px solid currentColor;white-space:nowrap;line-height:18px}
.empty{color:var(--muted);padding:var(--s3) 0;margin:0}
.chips{display:flex;flex-wrap:wrap;gap:var(--s2);align-items:center;margin:0 0 var(--s3)}
.chip{display:inline-block;padding:var(--s1) var(--s3);border:1px solid var(--line);border-radius:14px;color:var(--ink-2);font-size:var(--t-sm)}
.chip[aria-current]{border-color:var(--info);color:var(--ink)}
.bar{display:flex;align-items:center;gap:var(--s2)}.bar i{display:block;height:8px;background:var(--muted);border-radius:3px;min-width:2px}
.bar i.critical{background:var(--critical)}.bar i.warn{background:var(--warn)}.bar i.info{background:var(--info)}
.notice{border-left:3px solid var(--info)}.notice.err{border-left-color:var(--critical)}.notice.warn{border-left-color:var(--warn)}
.ready{border-color:var(--warn)}.ready>h2{color:var(--warn)}
pre.diff{background:var(--bg);border:1px solid var(--line);border-radius:var(--radius);padding:var(--s2) var(--s3);overflow-x:auto;font:var(--t-xs)/1.45 var(--mono);margin:var(--s2) 0}
pre.diff .add{color:var(--ok)}pre.diff .del{color:var(--critical)}pre.diff .hunk{color:var(--info)}
.actions{display:flex;gap:var(--s4);align-items:flex-start;flex-wrap:wrap;margin-top:var(--s4);padding-top:var(--s4);border-top:1px solid var(--line)}
.actions form{margin:0;display:flex;gap:var(--s2);align-items:flex-start}
button,.btn{font:inherit;font-size:var(--t-sm);border:1px solid transparent;border-radius:var(--radius);padding:6px var(--s4);cursor:pointer;color:#fff;display:inline-block;list-style:none}
.btn::-webkit-details-marker{display:none}
.approve{background:#23734f}.approve:hover{background:#2a8a5f}.reject{background:#9b3a30}.reject:hover{background:#b04236}
.secondary{background:var(--surface);border-color:#CBD2DB;color:var(--ink)}
details.confirm[open]>summary{background:transparent;border-color:var(--line);color:var(--ink-2)}
details.confirm[open]>summary::after{content:" (cancel)"}
.confirm-box{margin-top:var(--s3);padding:var(--s3);border:1px solid var(--warn);border-radius:var(--radius);max-width:560px}
.confirm-box p{margin:0 0 var(--s2)}
.confirm-check{display:block;margin:0 0 var(--s2)}
.decision{padding:var(--s3) 0;border-top:1px solid var(--line)}.decision .what{display:flex;flex-wrap:wrap;gap:var(--s2);align-items:center}
.decision .actions{margin-top:var(--s2);padding-top:0;border-top:0;gap:var(--s2)}.decision .actions form{flex-wrap:wrap}
dl.kv.plain{grid-template-columns:minmax(150px,220px) 1fr;margin:var(--s2) 0}dl.kv.plain dd{max-width:860px}
.entry p{margin:var(--s2) 0 0}
form.rowform{display:flex;gap:var(--s2);align-items:center}form.rowform select{max-width:330px}
.redefined{margin:var(--s3) 0;padding:var(--s3);border:2px solid var(--critical);border-radius:var(--radius)}
.redefined h3{margin-top:0;color:var(--critical)}
.redefined pre.def{white-space:pre-wrap;word-break:break-word;margin:0;font-size:12px;max-height:260px;overflow:auto}
textarea,select,input[type=text],input[type=date]{font:inherit;font-size:var(--t-sm);border:1px solid var(--line);border-radius:var(--radius);padding:5px var(--s2);background:var(--bg);color:var(--ink)}
textarea{width:320px;max-width:100%;height:34px;resize:vertical}
form.filters{display:flex;flex-wrap:wrap;gap:var(--s3);align-items:flex-end;margin:0 0 var(--s3)}
form.filters label{display:flex;flex-direction:column;gap:2px;font-size:var(--t-xs);color:var(--muted)}
details{margin:var(--s2) 0}summary{cursor:pointer}details.card>summary{font-weight:600}details>summary+*{margin-top:var(--s2)}
.md h1,.md h2,.md h3,.md h4{font-size:var(--t-md);margin:var(--s3) 0 var(--s1)}.md p,.md li{margin:2px 0}.md ul{padding-left:20px;margin:var(--s1) 0}
.audit table{font-size:var(--t-xs)}.audit code.pid{white-space:nowrap}
.audit td:last-child{min-width:180px;max-width:320px;overflow-wrap:anywhere}
blockquote.prompt{margin:0 0 var(--s2);padding:var(--s2) var(--s3);border-left:3px solid var(--line);white-space:pre-wrap;color:var(--ink-2)}
pre.log{background:var(--bg);border:1px solid var(--line);border-radius:var(--radius);padding:var(--s2) var(--s3);font:var(--t-xs)/1.45 var(--mono);white-space:pre-wrap;overflow-wrap:anywhere;max-height:60vh;overflow-y:auto;margin:0}
pre.log.small{max-height:240px}
span.small{font-size:12px}
.jobbar{display:flex;justify-content:space-between;align-items:center;gap:var(--s4);flex-wrap:wrap;margin-bottom:var(--s3)}
form.inline{margin:0}textarea.prompt-input{width:100%;max-width:820px;height:120px}
input[type=text]{min-width:280px}input[type=checkbox]{margin:2px 0 0}
button:disabled{opacity:.5;cursor:not-allowed}
svg.chart{display:block;max-width:100%;height:auto}svg.spark{display:inline-block;vertical-align:middle}
svg .grid{stroke:var(--line);stroke-width:1}svg .ax{fill:var(--muted);font-size:11px}svg .val{fill:var(--ink);font-size:12px}
svg .rowlab{fill:var(--ink-2);font-size:12px}svg a .rowlab{fill:var(--link)}svg .celltext{fill:#FFFFFF;font-size:10px;font-weight:700;pointer-events:none}
svg .ln{fill:none;stroke-width:1.8;stroke-linejoin:round;stroke-linecap:round}svg .hit{fill:transparent}
svg .band{fill:var(--info);opacity:.14}svg .cell{stroke:none}svg a:hover .cell,svg a:hover .bar-r{opacity:.75}
.c-ok{fill:var(--ok);stroke:var(--ok)}.c-warn{fill:var(--warn);stroke:var(--warn)}.c-critical{fill:var(--critical);stroke:var(--critical)}
.c-info{fill:var(--info);stroke:var(--info)}.c-muted{fill:#CBD2DB;stroke:#94A3B8}.c-alt{fill:#b48ead;stroke:#b48ead}
.c-arriving{fill:#2d5f8a;stroke:#2d5f8a}.c-incomplete{fill:#d97f3a;stroke:#d97f3a}.c-none{fill:#E6E9EE;stroke:#E6E9EE}.c-band{fill:var(--info);opacity:.35}
svg .ln.c-ok,svg .ln.c-warn,svg .ln.c-critical,svg .ln.c-info,svg .ln.c-muted,svg .ln.c-alt{fill:none}
.legend{display:flex;flex-wrap:wrap;gap:var(--s1) var(--s4);font-size:var(--t-xs);color:var(--ink-2);margin:var(--s2) 0 0}
.legend span{display:inline-flex;align-items:center;gap:var(--s1)}.legend .sw{display:inline-block;width:11px;height:11px;border-radius:2px}
i.sw.c-ok{background:var(--ok)}i.sw.c-warn{background:var(--warn)}i.sw.c-critical{background:var(--critical)}i.sw.c-info{background:var(--info)}
i.sw.c-muted{background:#CBD2DB}i.sw.c-alt{background:#b48ead}i.sw.c-arriving{background:#2d5f8a}i.sw.c-incomplete{background:#d97f3a}
i.sw.c-none{background:#E6E9EE}i.sw.c-band{background:var(--info);opacity:.35}
.chartbox{min-width:0}.chart-note{color:var(--muted);font-size:var(--t-xs);margin:var(--s1) 0 0}
.subnav{display:flex;gap:var(--s1);border-bottom:1px solid var(--line);margin:0 0 var(--s4)}
.subnav a{color:var(--ink-2);padding:var(--s2) var(--s4);border-bottom:2px solid transparent;margin-bottom:-1px}
.subnav a:hover{text-decoration:none;color:var(--ink)}.subnav a[aria-current]{color:var(--ink);border-bottom-color:var(--info)}
.statement{font-size:var(--t-lg);margin:0 0 var(--s3)}.clock{color:var(--muted);font-size:var(--t-xs);margin:0 0 var(--s3)}
.axis-note{color:var(--muted);font-size:var(--t-xs);font-weight:400;margin-left:var(--s2)}
textarea.sql{width:100%;max-width:none;height:110px;font:var(--t-sm)/1.45 var(--mono)}
table.result{width:auto;min-width:100%}table.result th{white-space:nowrap}
table.result td{max-width:340px;min-width:60px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font:var(--t-xs) var(--mono)}
.rules li{margin:3px 0}.stat{display:inline-block;margin:0 var(--s5) var(--s1) 0}.stat b{font-size:var(--t-lg)}
"""

# the markers around the top bar of a live page: the server shows the engineer switch as this browser has it
TOPBAR_OPEN, TOPBAR_CLOSE = "<!--pa-topbar-->", "<!--/pa-topbar-->"

NAV = [("overview", "Overview"), ("handled", "Handled"), ("pipelines", "Pipelines"), ("incidents", "Incidents"),
       ("proposals", "Proposals"), ("health", "Health"), ("business", "Business"), ("policy", "Policy"), ("governance", "Governance")]


HEALTH_PAGES = ("ingestion", "storage", "quality", "querying")


# ------------------------------------------------------------------ links
def static_name(s: str) -> str:
    """Filename-safe form of an id for static pages."""
    return re.sub(r"[^A-Za-z0-9_.-]", "_", s)


class Links:
    """Route URLs for the live server, or relative file names for the static build.
    A static link is None when the target has no static page (callers then omit it)."""

    def __init__(self, live: bool, pipelines: set | None = None):
        self.live = live
        self.known = pipelines          # when given, links to unknown pipeline ids are omitted

    def overview(self) -> str:
        """Today's technical overview. Live, the address "/" is the Home page (dashboard/ui)."""
        return "/overview" if self.live else "index.html"

    def pipelines(self) -> str:
        return "/pipelines" if self.live else "pipelines.html"

    def pipeline(self, pid: str) -> str | None:
        if self.known is not None and pid not in self.known:
            return None
        return f"/pipeline/{urllib.parse.quote(pid)}" if self.live else f"pipeline-{static_name(pid)}.html"

    def incidents(self, **filters) -> str | None:
        f = {k: v for k, v in filters.items() if v}
        if self.live:
            return "/incidents" + (f"?{urllib.parse.urlencode(f)}" if f else "")
        if not f:
            return "incidents.html"
        if list(f) == ["severity"]:
            return f"incidents-{static_name(f['severity'])}.html"
        return None

    def proposals(self, status: str = "") -> str:
        if self.live:
            return "/proposals" + (f"?{urllib.parse.urlencode({'status': status})}" if status else "")
        return f"proposals-{static_name(status)}.html" if status else "proposals.html"

    def governance(self, pid: str = "") -> str:
        anchor = f"#contract-{static_name(pid)}" if pid else ""
        if self.live:      # live, "/governance" alone is the everyday page (dashboard/ui); with a contract
            # to open it is today's audit page, as it always was, and "/governance/audit" is that page
            return (f"/governance?{urllib.parse.urlencode({'open': pid})}" if pid else "/governance/audit") + anchor
        return "governance.html" + anchor

    def health(self, sub: str = "ingestion", **params) -> str | None:
        """A Health page, or one of the row lists behind its numbers. The static build has the
        four pages without filters: anything else has no static page (None)."""
        f = {k: v for k, v in params.items() if v not in (None, "")}
        if self.live:
            return f"/health/{sub}" + (f"?{urllib.parse.urlencode(f)}" if f else "")
        if f or sub not in HEALTH_PAGES:
            return None
        return "health.html" if sub == "ingestion" else f"health-{sub}.html"

    def handled(self) -> str:
        return "/handled" if self.live else "handled.html"

    def business(self) -> str:
        return "/business" if self.live else "business.html"

    def policy(self) -> str:
        return "/policy" if self.live else "policy.html"

    def nav(self, key: str) -> str:
        return {"handled": self.handled, "policy": self.policy, "business": self.business, "overview": self.overview, "pipelines": self.pipelines, "incidents": self.incidents,
                "proposals": self.proposals, "governance": self.governance, "health": self.health}[key]()


# ------------------------------------------------------------------ helpers
class Raw(str):
    """Marks a string as already-safe HTML."""


def h(x) -> str:
    """Escape unless already Raw."""
    return x if isinstance(x, Raw) else e(str(x))


def _cls(cls: str) -> str:
    return f' class="{e(cls)}"' if cls else ""


def code(x, cls: str = "") -> Raw:
    return Raw(f"<code{_cls(cls)}>{e(str(x))}</code>")


def a(href: str | None, text, cls: str = "") -> Raw:
    """Link, or plain text when href is None."""
    body = h(text)
    if not href:
        return Raw(body)
    return Raw(f'<a href="{e(href)}"{_cls(cls)}>{body}</a>')


_TS = re.compile(r"^(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d)")


def fmt_ts(ts) -> str:
    """'2026-11-28T02:30:41Z' -> '2026-11-28 02:30'; anything else (dates, 'not recorded') unchanged."""
    if isinstance(ts, dt.datetime):
        return ts.strftime("%Y-%m-%d %H:%M")
    m = _TS.match(str(ts or ""))
    return f"{m.group(1)} {m.group(2)}" if m else ("" if ts is None else str(ts))


def fmt_utc(ts) -> str:
    """A warehouse loaded_at (stored in UTC) with its zone explicit: '2026-11-28T10:58:41Z' and
    '2026-11-28T10:58:41+00:00' -> '2026-11-28 10:58 UTC'; other offsets are converted to UTC and
    a value without an offset is taken as UTC (that is how the pipelines write it)."""
    if ts is None or ts == "":
        return ""
    try:
        t = dt.datetime.fromisoformat(str(ts).strip().replace("Z", "+00:00"))
    except ValueError:
        return fmt_ts(ts)
    if t.tzinfo is not None:
        t = t.astimezone(dt.timezone.utc)
    return t.strftime("%Y-%m-%d %H:%M") + " UTC"


def fmt_int(n) -> str:
    return "-" if n is None else f"{n:,}"


STATUS_CLASS = {"APPLIED": "ok", "READY_FOR_APPROVAL": "warn", "ESCALATED": "info", "TRIED_NOT_PROVEN": "warn", "REJECTED": "muted",
                "FAILED": "critical", "FAILED_VALIDATION": "critical", "NO_CHANGE_NEEDED": "ok", "held": "warn",
                "critical": "critical", "warn": "warn", "info": "info",
                "open": "warn", "resolved": "ok", "closed": "muted",
                "heal_queued": "info", "healing": "info", "proposal_ready": "warn", "escalated": "critical",
                "heal_failed": "critical", "applied": "info", "verifying": "info", "contained_pending": "warn",
                "queued": "info", "generating": "info", "loading": "info", "succeeded": "ok", "failed": "critical",
                "cancelled": "muted", "interrupted": "warn", "orchestrating": "info",
                "preparing": "info", "validating": "info", "installing": "info", "removing": "info",
                "pass": "ok", "fail": "critical", "skipped": "muted",
                "success": "ok", "running": "info", "enabled": "ok", "paused": "muted"}


def status_class(s: str) -> str:
    return STATUS_CLASS.get(s, "muted")


def tag(s: str, cls: str | None = None) -> Raw:
    return Raw(f'<span class="tag {cls or status_class(s)}">{e(str(s))}</span>')


def sev(s: str) -> Raw:
    return Raw(f'<span class="{status_class(s)}">{e(str(s))}</span>')


_DATE_CELL = re.compile(r"^\s*\d{4}-\d\d-\d\d(?:[ T]\d\d:\d\d(?::\d\d)?)?\s*$")


def table(headers: list, rows: list, num: set = frozenset(), empty: str = "Nothing to show.",
          cls: str = "") -> str:
    if not rows:
        return f'<p class="empty">{e(empty)}</p>'
    th = "".join(f"<th{' class=num' if i in num else ''}>{e(x)}</th>" for i, x in enumerate(headers))

    def td(i, c):
        cls = ["num"] if i in num else []
        if _DATE_CELL.match(str(c)) or (isinstance(c, Raw) and _DATE_CELL.match(re.sub(r"<[^>]+>", "", c))):
            cls.append("nowrap")                       # dates and timestamps never wrap
        attr = ' class="' + " ".join(cls) + '"' if cls else ""
        label = e(str(headers[i])) if i < len(headers) else ""
        return f'<td{attr} data-l="{label}">{h(c)}</td>'     # the column's name, shown on a phone (F9)

    body = "".join("<tr>" + "".join(td(i, c) for i, c in enumerate(r)) + "</tr>" for r in rows)
    return f'<div class="wrap{" " + cls if cls else ""}"><table><tr>{th}</tr>{body}</table></div>'


def bars(counts: dict, href=None, empty: str = "None.") -> str:
    """Horizontal count bars; href(key) -> link for that row (or None)."""
    if not counts:
        return f'<p class="empty">{e(empty)}</p>'
    top = max(counts.values()) or 1
    rows = [[a(href(k) if href else None, k),
             Raw(f'<div class="bar"><i class="{status_class(k) if k in ("critical", "warn", "info") else ""}" '
                 f'style="width:{max(2, int(180 * v / top))}px"></i>{v}</div>')]
            for k, v in counts.items()]
    return table(["", ""], rows)


_TS_INLINE = re.compile(r"\b(\d{4}-\d\d-\d\d)T(\d\d:\d\d)(?::\d\d(?:\.\d+)?)?(?:Z|[+-]\d\d:?\d\d)?\b")


def _inline(text: str) -> str:
    text = _TS_INLINE.sub(r"\1 \2", e(text))
    text = re.sub(r"`([^`]+)`", r"<code>\1</code>", text)
    return re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", text)


def markdown_to_html(md: str) -> str:
    """Minimal markdown: #-headings, pipe tables, '-' bullets, paragraphs, **bold**, `code`."""
    out, lines, i = [], md.splitlines(), 0
    in_list = False
    while i < len(lines):
        ln = lines[i]
        if in_list and not ln.startswith("- "):
            out.append("</ul>")
            in_list = False
        if ln.startswith("|") and i + 1 < len(lines) and re.match(r"^\|[\s:|-]+\|$", lines[i + 1]):
            cells = lambda s: [c.strip() for c in s.strip().strip("|").split("|")]  # noqa: E731
            head, i, rows = cells(ln), i + 2, []
            while i < len(lines) and lines[i].startswith("|"):
                rows.append(cells(lines[i]))
                i += 1
            out.append('<div class="wrap"><table><tr>' + "".join(f"<th>{_inline(x)}</th>" for x in head)
                       + "</tr>" + "".join("<tr>" + "".join(f"<td>{_inline(c)}</td>" for c in r) + "</tr>"
                                           for r in rows) + "</table></div>")
            continue
        m = re.match(r"^(#{1,6})\s+(.*)", ln)
        if m:
            lvl = min(len(m.group(1)) + 1, 4)
            out.append(f"<h{lvl}>{_inline(m.group(2))}</h{lvl}>")
        elif ln.startswith("- "):
            if not in_list:
                out.append("<ul>")
                in_list = True
            out.append(f"<li>{_inline(ln[2:])}</li>")
        elif ln.strip():
            out.append(f"<p>{_inline(ln.strip())}</p>")
        i += 1
    if in_list:
        out.append("</ul>")
    return "\n".join(out)


def diff_html(diff: str) -> str:
    out = []
    for ln in diff.splitlines():
        cls = ("add" if ln.startswith("+") and not ln.startswith("+++") else
               "del" if ln.startswith("-") and not ln.startswith("---") else
               "hunk" if ln.startswith("@@") else "")
        out.append(f'<span class="{cls}">{e(ln)}</span>' if cls else e(ln))
    return '<pre class="diff">' + "\n".join(out) + "</pre>"


def diff_files(diff: str) -> list[str]:
    """Paths a unified diff touches (from its +++/--- headers)."""
    files = []
    for ln in diff.splitlines():
        if ln.startswith(("+++ ", "--- ")):
            p = ln[4:].split("\t")[0].strip()
            if p != "/dev/null":
                p = re.sub(r"^[ab]/", "", p)
                if p not in files:
                    files.append(p)
    return files


# ------------------------------------------------------------------ page shell
# a technical page's key -> its place in the engineer menu (D10)
ENGINEER_PLACE = {"overview": "overview", "handled": "incidents", "pipelines": "pipelines", "new": "pipelines",
                  "incidents": "incidents", "proposals": "proposals", "business": "rules", "policy": "rules",
                  "governance": "rules", "jobs": "system", "evaluation": "system", "health": "health"}


def page(title: str, active: str, body: str, links: Links, now: dt.datetime | None = None,
         head_extra: str = "", foot_note: str = "", body_end: str = "", crumb: list | None = None) -> str:
    """A technical page, in the one layout (ui/kit.py) with the engineer menu, dark (D10). Its own
    parts (tables, tags, charts) are styled by the design system's ``.tech`` rules."""
    from .ui import kit as K
    ctx = K.Ctx.light(links.paths if getattr(links, "paths", None) is not None else None) if links.live else None
    title = APP_NAME if title == APP_NAME else title
    if crumb is None and links.live:
        # a page below a menu page (a pipeline, a job, an incident, a detailed health view): "← that page"
        place = ENGINEER_PLACE.get(active, active)
        top = {k: (lb, href) for k, lb, href in K.ENGINEER}
        if place in top and title != top[place][0] and title not in ("Overview", APP_NAME):
            crumb = [top[place]]
    return K.shell(title if title != APP_NAME else "Overview", ENGINEER_PLACE.get(active, active), f'<div class="tech">{body}</div>',
                   True, ctx, crumb=crumb, head_extra=head_extra,
                   static=None if links.live else links).replace("</body>", (body_end if links.live else "") + "</body>", 1)


def heading(title: str, sub: str = "") -> str:
    return f'<div class="head"><div><h1>{e(title)}</h1>{f"<p class=sub>{sub}</p>" if sub else ""}</div></div>'  # title above its description (X3 1.6)


def not_found(message: str, links: Links, now: dt.datetime | None = None) -> str:
    body = (heading("Not found") + f'<section class="card"><p class="empty">{e(message)}</p>'
            f'<p><a href="{e(links.overview())}">Back to overview</a></p></section>')
    return page("Not found", "", body, links, now)
