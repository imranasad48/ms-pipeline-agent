"""No state without a way out (brief AC, stage 1): for every file, finding, table, build, fix and change of a
workspace that is not in order, the page that shows it is opened, and it must offer at least one action that can
lead out, or say plainly that this is a limit of the product.

    ../.venv/bin/python tools/dead_ends.py --workspace PATH [--url http://127.0.0.1:PORT] [--json FILE]

It only reads: the states from the workspace, the pages from the running service (or, without one, drawn here).

    state                        where it is looked for            what counts as a way out
    file no source reads         the source's page                 a form there (connect, set aside, ...)
    file refused or held         the finding's page                a form there
    file waiting                 the source's page                 what it waits for, in words
    finding that needs a person  the finding's page                a form there, or the fix to decide on
    finding on its way           the finding's page                the same, or what closes it by itself
    table not up to date         the table's page                  a form there (report, rebuild, load again)
    build that failed            the build's page                  a form there, or a build that came after it
    fix that was refused         the finding's page                a form there
    change that waits            its own page                      a form there

A form counts when it sends something (method post) to an address that acts on the state, and has a button that can
be pressed. A command in a terminal never counts. A limit counts when it is marked as one (``data-limit``)."""
from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import quote

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# what is on every page, or only changes how things are shown: no way out of anything
CHROME = ("/assistant", "/engineer-view", "/switch", "/workspaces", "/governance", "/rules", "/health", "/feed/ack", "/dashboards", "/policy/worth",
          "/files/take-back", "/settings")
LEADS = ("/review/", "/jobs/", "/setup", "/evidence/", "/case/")       # a page where the decision itself is made


class Offers(HTMLParser):
    """The actions of a page's own part (not its menu): [(address, words)] of forms and of buttons that are links;
    ``limit``: something on it is marked as a limit of the product."""

    def __init__(self, within: str = ""):
        super().__init__()
        self.forms, self.links, self.limit, self.words = [], [], False, []
        self.within, self.depth, self.inside = within, 0, not within
        self._form, self._link = None, None

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if self.within:
            if not self.inside and any(f'{k}="{v}"' == self.within for k, v in attrs):
                self.inside, self.depth, self.tag = True, 0, tag
            if self.inside and tag == getattr(self, "tag", None):
                self.depth += 1
        if not self.inside:
            return
        if "data-limit" in a:
            self.limit = True
        if tag == "form" and str(a.get("method") or "").lower() == "post":
            self._form = {"to": a.get("action") or "", "button": False, "action": ""}
        elif self._form is not None and tag == "button" and "disabled" not in a:
            self._form["button"] = True
        elif self._form is not None and tag == "input" and a.get("name") == "action":
            self._form["action"] = a.get("value") or ""
        elif tag == "a" and "btn" in str(a.get("class") or "").split():
            self.links.append(a.get("href") or "")

    def handle_endtag(self, tag):
        if tag == "form" and self._form is not None:
            if self._form["button"]:
                self.forms.append((self._form["to"], self._form["action"]))
            self._form = None
        if self.within and self.inside and tag == getattr(self, "tag", None):
            self.depth -= 1
            if self.depth <= 0:
                self.inside, self.within = False, ""

    def handle_data(self, data):
        if self.inside:
            self.words.append(data)

    def ways(self, own: str = "") -> list:
        out = [f"{to} {act}".strip() for to, act in self.forms if to and not to.startswith(CHROME)]
        return out + [h for h in self.links if h.startswith(LEADS) and h.split("?")[0] != own]


def look(html: str, within: str = "") -> Offers:
    p = Offers(within)
    p.feed(html.split("<main", 1)[-1] if "<main" in html else html)
    return p


def states(paths) -> list:
    """[{"what", "name", "page", "within", "words"}] of everything that is not in order. ``words``: a text that is
    enough of an answer, when the state ends by itself."""
    from pipeline_agent import ledger as LG
    from pipeline_agent.dashboard import health_data as HD
    from pipeline_agent.dashboard import jobs as J
    from pipeline_agent.dashboard.ui import model as M
    from pipeline_agent.dashboard.ui import words as W
    from pipeline_agent.state import read_only
    w = M.World(paths)
    out = []

    def add(what, name, page, within="", words=""):
        out.append({"what": what, "name": name, "page": page, "within": within, "words": words})
    model = w.ing.get("model")
    for sid in getattr(model, "specs", None) or {}:
        page = f"/data/in/{quote(sid)}"
        for x in HD.books(paths, model, sid):
            if x["state"] == LG.UNPLACED:
                add("file no source reads", x["rel"], page, f'data-books="{LG.UNPLACED}"')
            elif x["state"] in (LG.REFUSED, LG.HELD) and x.get("key"):
                add(f"file {x['state']}", x["rel"], f"/evidence/{quote(x['key'])}")
            elif x["state"] in (LG.REFUSED, LG.HELD, LG.WAITING):
                add(f"file {x['state']}", x["rel"], page, f'data-books="{x["state"]}"', words=x.get("why") or "")
    for inc in read_only(paths.incidents, "SELECT * FROM incidents WHERE status<>'resolved'"):
        mine = int(inc.get("needs_human") or 0) or inc["status"] in ("escalated", "heal_failed", "contained_pending", "proposal_ready")
        add("finding that needs a person" if mine else "finding on its way", f"{inc['incident_id']} {inc['check_id']} {inc['source_id']} {inc['period']}",
            f"/evidence/{quote(inc['incident_id'])}", words="" if mine else "It closes by itself when")
    for t in w.tables:
        if t["state"] not in (W.FRESH, W.BUILDING, W.LOADING):
            add(f"table {t['state']}", t["table"], f"/data/{quote(t['table'])}")
    folder = Path(paths.state_dir) / "jobs"
    done = {}
    for f in sorted(folder.glob("*/job.json")) if folder.is_dir() else []:
        try:
            j = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        done[j.get("pipeline_id") or j.get("job_id") or f.parent.name] = {**j, "job_id": j.get("job_id") or f.parent.name}      # the latest of each
    for pid, j in done.items():
        if j.get("status") in ("failed", "cancelled", "interrupted"):
            add("build that failed", f"{pid} ({j['job_id']})", f"/jobs/{quote(j['job_id'])}")
    for j in J.waiting_versions(folder) if folder.is_dir() else []:
        add("change that waits", str(j.get("pipeline_id")), f"/jobs/{quote(j['job_id'])}")
    return out


def dead_ends(paths, fetch) -> tuple[list, list]:
    """(every state with its ways out, those that have none). ``fetch(path)`` -> the page's HTML ("" when it is not there)."""
    pages, seen = {}, []
    for s in states(paths):
        html = pages.setdefault(s["page"], fetch(s["page"]))
        p = look(html, s["within"])
        s["ways"], s["limit"] = p.ways(s["page"]), p.limit
        s["said"] = bool(s["words"]) and " ".join(s["words"].split()).lower()[:60] in " ".join(" ".join(p.words).split()).lower()
        seen.append(s)
    return seen, [s for s in seen if not (s["ways"] or s["limit"] or s["said"])]


def from_service(url: str):
    def fetch(path):
        try:
            with urllib.request.urlopen(url.rstrip("/") + path, timeout=60) as r:
                return r.read().decode()
        except urllib.error.HTTPError:
            return ""
    return fetch


def drawn_here(paths):
    from pipeline_agent.dashboard.ui import serve as UI

    def fetch(path):
        return UI.get(paths, path, {}, False)[1]
    return fetch


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--workspace", required=True)
    ap.add_argument("--url", help="the running service (default: the pages are drawn here, from the workspace's files)")
    ap.add_argument("--json", help="write every state and its ways out here")
    a = ap.parse_args()
    from pipeline_agent import workspace as W
    from pipeline_agent.dashboard.data import Paths
    paths = Paths.from_workspace(W.load(Path(a.workspace)))
    seen, dead = dead_ends(paths, from_service(a.url) if a.url else drawn_here(paths))
    count: dict = {}
    for s in seen:
        count[s["what"]] = count.get(s["what"], 0) + 1
    print(f"{len(seen)} states looked at: " + (", ".join(f"{n} {k}" for k, n in sorted(count.items())) or "everything is in order"))
    for s in dead:
        print(f"DEAD END  {s['what']}: {s['name']}  at {s['page']}")
    print(f"{len(dead)} without a way out")
    if a.json:
        Path(a.json).write_text(json.dumps({"states": seen, "dead": dead}, indent=1))
    return 1 if dead else 0


if __name__ == "__main__":
    sys.exit(main())
