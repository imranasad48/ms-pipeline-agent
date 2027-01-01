"""Replays that run by themselves (brief AC2, stage 7). A snapshot is a workspace and its data as they were right after the first load;
beside it stand the files that came afterwards and a plan: which file comes on which day, and what the tables must hold at the end.

    ../.venv/bin/python tools/zoo.py NAME [NAME ...] | all   [--zoo FOLDER] [--workspaces FOLDER] [--datasets FOLDER] [--limit SECONDS]

    FOLDER/<name>/snapshot/workspace, snapshot/data    the copy (about.txt: ws=<its name>)
    FOLDER/<name>/deliveries/                          the files that come later, under the names they arrive with
    FOLDER/<name>/plan.md                              two tables: | day | files | and | table | what | asked as | figure |

For each name: a new workspace is made from the copy, `pa up` brings it to the code as it is now, the files are laid down day by day with
the clock moved on (`pa clock set`), and every load is started by Airflow. The next day comes when all is quiet. Nothing is answered and
nothing approved: what needs a person stays as it is, and the replay goes on only while every delivered file still reaches its tables.

It ends as one of
    equal       every file is in, nothing waits for a person, every figure is the one in the plan
    differs     every file is in, a figure is another one (or a figure changed by the update alone, before any file came)
    waits       a person is needed; the findings are named, and how far it came
    stuck       a load did not end in the time allowed, or failed and nobody was told
Only one replay runs at a time; each ends with `pa down`. The workspace it made stays, to be looked at. Nothing here writes into a
workspace but the deliveries and the clock."""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import zoneinfo
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[1]
PA = REPO / "bin" / "pa"
NAMED_IN = ("workspace.yaml", "learned", "contracts", "pipelines", "setup", "state/setup")      # where a workspace's own name and data folder are written
ASKS = ("proposal_ready", "escalated", "heal_failed", "contained_pending")                      # the states that wait for a person (lifecycle.py)
WORKS = ("open", "heal_queued", "healing", "applied", "verifying")                              # the states the system goes on from by itself
NO_SECOND_TRY = ("ValidationFailed", "SourceError", "ContractError", "BuildFailed", "SharedError")
QUIET_S = 12                          # nothing may run for so long before the next day comes: the service looks at the folder every 2 s and waits 10 s for a file to rest
AGAIN_S = 22 * 60                     # a load that failed for another reason is tried again by the system within 20 minutes


# ------------------------------------------------------------------ the plan
def read_plan(text: str) -> dict:
    """{"files_at", "clock", "days": [(day, [file])], "figures": [(table, what, asked as, figure)]}"""
    at = lambda k, d: dt.time.fromisoformat((re.search(rf"^- {k}:\s*(\d\d:\d\d)", text, re.M) or [None, d])[1])
    days, figures = [], []
    for line in text.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split(" | ")] if line.startswith("|") else []
        if len(cells) == 2 and re.fullmatch(r"\d{4}-\d\d-\d\d", cells[0]):
            days.append((dt.date.fromisoformat(cells[0]), [f.strip() for f in cells[1].split(", ") if f.strip()]))
        elif len(cells) == 4 and re.fullmatch(r"-?[\d.]+(e[+-]?\d+)?", cells[3]):
            figures.append((cells[0], cells[1], cells[2].strip("`"), float(cells[3])))
    if not days or not figures:
        raise ValueError("the plan names no day or no figure")
    return {"files_at": at("files arrive at", "06:00"), "clock": at("clock is set to", "09:00"), "days": sorted(days), "figures": figures}


def rows(db: Path, sql: str, args=()) -> list:
    """Read-only; a file the system is writing at this moment is asked again."""
    for _ in range(8):
        try:
            c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=20)
            c.row_factory = sqlite3.Row
            try:
                return [dict(r) for r in c.execute(sql, args)]
            finally:
                c.close()
        except sqlite3.OperationalError as ex:
            if "no such table" in str(ex) or "unable to open" in str(ex):
                return []
            time.sleep(1)
    return []


def same(a, b) -> bool:
    """A sum of many fractions differs in its last digits with the order they are added in, and a plan keeps four digits after the point."""
    return a is not None and abs(float(a) - float(b)) <= max(6e-4, 1e-6 * abs(float(b)))


def figures_now(db: Path, plan: dict) -> dict:
    out = {}
    for table, what, asked, _ in plan["figures"]:
        try:
            got = rows(db, f'SELECT {asked} AS x FROM "{table}"')
        except sqlite3.Error as ex:                                  # a column that is gone: the figure is another one, and says why
            got = [{"x": None}]
            what = f"{what} ({str(ex)[:80]})"
        out[(table, what)] = got[0]["x"] if got else None
    return out


def compare(now: dict, plan: dict) -> list:
    """[(table, what, the plan's figure, the table's)] of those that differ."""
    want = {(t, w): f for t, w, _, f in plan["figures"]}
    return [(t, w, want.get((t, w)), g) for (t, w), g in now.items() if (t, w) not in want or not same(g, want[(t, w)])]


def verdict(left_days: int, asks: list, moved: list, other: list, stuck: str = "") -> str:
    if asks:
        return "waits"
    if stuck or left_days:
        return "stuck"
    return "differs" if moved or other else "equal"


# ------------------------------------------------------------------ the copy
def restore(snapshot: Path, name: str, workspaces: Path, datasets: Path) -> Path:
    """A new workspace ``name`` with its own data folder, from the copy; the copy itself is never touched."""
    about = dict(x.split("=", 1) for x in (snapshot / "about.txt").read_text().splitlines() if "=" in x)
    ws, data = workspaces / name, datasets / name
    for to, of in ((ws, "workspace"), (data, "data")):
        if to.exists():
            raise FileExistsError(f"{to} is there already")
        to.parent.mkdir(parents=True, exist_ok=True)
        if sys.platform == "darwin":                                 # a clone takes no room on the disk
            subprocess.run(["cp", "-Rcp", str(snapshot / of), str(to)], check=True)
        else:
            shutil.copytree(snapshot / of, to, symlinks=True)
    old = yaml.safe_load((ws / "workspace.yaml").read_text())
    renames = [(str(old["data_root"]), str(data)), (about["ws"], name)]
    for top in NAMED_IN:
        p = ws / top
        for f in ([p] if p.is_file() else sorted(x for x in p.rglob("*") if x.is_file()) if p.exists() else []):
            try:
                text = f.read_text()
            except UnicodeDecodeError:
                continue
            new = text
            for a, b in renames:
                new = re.sub(rf"(?<![A-Za-z0-9_]){re.escape(a)}(?![A-Za-z0-9_])", lambda _: b, new)
            if new != text:
                f.write_text(new)
    return ws


def free_name(name: str, workspaces: Path, datasets: Path) -> str:
    n, k = f"zoo_{name}", 1
    while (workspaces / n).exists() or (datasets / n).exists():
        k += 1
        n = f"zoo_{name}_{k}"
    return n


# ------------------------------------------------------------------ the running workspace, read only
class Replay:
    def __init__(self, ws: Path, plan: dict, deliveries: Path, limit: int, say=print):
        conf = yaml.safe_load((ws / "workspace.yaml").read_text())
        self.ws, self.plan, self.deliveries, self.limit, self.say = ws, plan, deliveries, limit, say
        self.name, self.data, self.zone = conf["name"], Path(conf["data_root"]), zoneinfo.ZoneInfo(conf["timezone"])
        self.db, self.inc = ws / (conf.get("warehouse") or "warehouse/warehouse.db"), ws / "state" / "incidents.db"
        self.standing = set()                                        # findings that were there before the first delivery
        self.asked = set()                                           # findings that waited already when the newest delivery was laid down

    def pa(self, *args) -> str:
        r = subprocess.run([str(PA), "--workspace", str(self.ws), *args], capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError(f"pa {' '.join(args)}: {(r.stdout + r.stderr).strip()[-600:]}")
        return r.stdout

    def _patterns(self) -> dict:
        """{pipeline: the patterns of the files it reads}"""
        shared = self.ws / "contracts" / "shared" / "sources.yaml"
        known = {s["id"]: s.get("path_pattern", "") for s in ((yaml.safe_load(shared.read_text()) or {}).get("sources") or [] if shared.exists() else [])}
        out = {}
        for f in sorted((self.ws / "contracts").glob("*.yaml")):
            c = yaml.safe_load(f.read_text()) or {}
            pats = [known.get(s["shared"], "") if "shared" in s else s.get("path_pattern", "") for s in c.get("sources") or []]
            out[f.stem] = [re.compile(re.sub(r"\\\{\w+\\\}", "[^/]+", re.escape(p.replace("${DATA_ROOT}/", "")))) for p in pats if p]
        return out

    def not_in(self, files: list) -> dict:
        """{pipeline: the delivered files it reads and has not loaded}"""
        out = {}
        for pid, pats in self._patterns().items():
            mine = {f for f in files if any(p.fullmatch(f) for p in pats)}
            if mine:
                got = {r["file"].split("#")[0] for r in rows(self.db, "SELECT file FROM _pa_load_files WHERE pipeline_id=?", (pid,))}
                if mine - got:
                    out[pid] = sorted(mine - got)
        return out

    def asks(self) -> list:
        """What waits for a person now and did not before the first delivery."""
        found = rows(self.inc, "SELECT incident_id, occurrence, check_id, pipeline_id, source_id, period, status, needs_human, reason FROM incidents "
                               "WHERE status<>'resolved' AND backlog=0")
        return [f for f in found if (f["status"] in ASKS or f["needs_human"]) and (f["incident_id"], f["occurrence"]) not in self.standing]

    def unanswered(self, since: dt.datetime, files: list) -> list:
        """Delivered files that are not in and about which nothing has been said yet: no load of their table has ended since they came, and
        no new finding waits. Their load is still to come, whatever older question stands open."""
        new = [a for a in self.asks() if (a["incident_id"], a["occurrence"]) not in self.asked]
        utc = since.astimezone(dt.timezone.utc).isoformat()[:19]
        ended = {r["pipeline_id"] for r in rows(self.db, "SELECT pipeline_id FROM _pa_runs WHERE origin<>'test' AND status<>'running' AND "
                                                         "substr(replace(started_at,' ','T'),1,19)>=?", (utc,))}
        return [f"{p} without {f[0]}" for p, f in self.not_in(files).items() if not new and p not in ended]

    def busy(self, since: dt.datetime, looked: bool) -> list:
        utc, local = since.astimezone(dt.timezone.utc).isoformat()[:19], since.astimezone(self.zone).isoformat()[:19]
        b = [f"job {j['kind']}" for j in rows(self.inc, "SELECT kind FROM jobs WHERE status IN ('queued','running')")]
        last = {}
        for r in rows(self.db, "SELECT pipeline_id, status, error, started_at, finished_at FROM _pa_runs WHERE origin<>'test' AND "
                               "substr(replace(started_at,' ','T'),1,19)>=? ORDER BY started_at", (utc,)):
            last[r["pipeline_id"]] = r
        for pid, r in last.items():
            if r["status"] == "running":
                b.append(f"load of {pid}")
            elif r["status"] == "failed" and str(r["error"] or "").split(":", 1)[0].strip() not in NO_SECOND_TRY:
                end = dt.datetime.fromisoformat(str(r["finished_at"] or r["started_at"]).replace("Z", "+00:00"))
                if (dt.datetime.now(dt.timezone.utc) - (end if end.tzinfo else end.replace(tzinfo=dt.timezone.utc))).total_seconds() < AGAIN_S:
                    b.append(f"second try of {pid}")
        b += [f"finding {x['check_id']}" for x in rows(self.inc, "SELECT check_id, status, needs_human FROM incidents WHERE backlog=0 AND severity<>'info'")
              if x["status"] in WORKS and not x["needs_human"] and not x["check_id"].startswith(("run_health", "warehouse.content_differs"))]
        if looked and not rows(self.inc, "SELECT 1 FROM units WHERE evaluated_at>=? LIMIT 1", (local,)):
            b.append("the files are not looked at yet")
        q = subprocess.run(["docker", "exec", f"pa-{self.name}-postgres-1", "psql", "-U", "airflow", "-d", "airflow", "-At", "-c",
                            "select dag_id from dag_run where state in ('running','queued') and dag_id<>'detection_watch' and run_id not like 'test~%'"],
                           capture_output=True, text=True)
        return b + ([f"Airflow {x}" for x in q.stdout.split()] if q.returncode == 0 else ["Airflow's database"])

    def settle(self, since: dt.datetime, files: list) -> list:
        """Waits until nothing runs and nothing is about to; [] or what was still going on when the time was over."""
        end, calm, doing = time.monotonic() + self.limit, None, ["nothing yet"]
        while time.monotonic() < end:
            doing = self.busy(since, looked=bool(files))
            doing = doing or self.unanswered(since, files)
            if doing:
                calm = None
            else:
                calm = calm or time.monotonic()
                if time.monotonic() - calm >= QUIET_S:
                    return []
            time.sleep(3)
        return doing or ["it was never quiet"]

    def deliver(self, day: dt.date, files: list) -> None:
        at = dt.datetime.combine(day, self.plan["files_at"], self.zone).timestamp()
        for f in files:
            to = self.data / f
            to.parent.mkdir(parents=True, exist_ok=True)
            hidden = to.with_name(f".{to.name}.tmp")                  # a file is there whole or not at all
            shutil.copyfile(self.deliveries / f, hidden)
            os.utime(hidden, (at, at))
            os.replace(hidden, to)
        self.pa("clock", "set", dt.datetime.combine(day, self.plan["clock"]).isoformat())

    def run(self) -> dict:
        now = lambda: dt.datetime.now().astimezone()
        began, before = time.monotonic(), figures_now(self.db, self.plan)
        out = {"workspace": self.name, "began": now().isoformat(timespec="seconds"), "days": len(self.plan["days"]), "delivered": 0, "steps": []}
        stuck = ""
        try:
            t = now()
            self.pa("up", "--detach")
            left = self.settle(t, [])
            after = figures_now(self.db, self.plan)
            out["moved"] = [[t_, w, g, after[(t_, w)]] for (t_, w), g in before.items() if not (g is None and after[(t_, w)] is None) and (g is None or not same(after[(t_, w)], g))]
            self.standing = {(a["incident_id"], a["occurrence"]) for a in self.asks()}
            stuck = f"after the update: {', '.join(left)}" if left else ""
            self.say(f"{self.name}: up in {time.monotonic() - began:.0f} s, {len(out['moved'])} figures changed by the update, {len(self.standing)} findings stood already")
            for day, files in self.plan["days"] if not stuck else []:
                t, s = now(), time.monotonic()
                self.asked = {(a["incident_id"], a["occurrence"]) for a in self.asks()}
                self.deliver(day, files)
                left = self.settle(t, files)
                missing, asks = self.not_in(files), self.asks()
                out["steps"].append({"day": str(day), "files": len(files), "seconds": round(time.monotonic() - s), "not_in": missing, "asks": len(asks), "left": left})
                self.say(f"   {day}  {len(files)} files  {out['steps'][-1]['seconds']} s  {len(asks)} wait for a person" + (f"  NOT IN: {missing}" if missing else "") + (f"  STILL: {left}" if left else ""))
                if left or missing:
                    stuck = "" if asks and not left else f"{day}: {left or missing}"
                    break
                out["delivered"] += 1
            out["asks"] = [{k: a[k] for k in ("check_id", "pipeline_id", "source_id", "period", "status", "reason")} for a in self.asks()]
            out["differ"] = [list(x) for x in compare(figures_now(self.db, self.plan), self.plan)] if out["delivered"] == out["days"] else []
        finally:
            self.pa("down")
        out.update(stuck=stuck, seconds=round(time.monotonic() - began), figures=len(self.plan["figures"]),
                   ends=verdict(out["days"] - out["delivered"], out.get("asks") or [], out.get("moved") or [], out.get("differ") or [], stuck))
        return out


def in_words(name: str, r: dict) -> str:
    far = f"{r['delivered']} of {r['days']} deliveries, {r['seconds'] // 60} min {r['seconds'] % 60} s"
    lines = [f"{name}: {r['ends'].upper()}{' for a person' if r['ends'] == 'waits' else ''} ({far})"]
    if r["delivered"] == r["days"]:
        lines.append(f"   figures: {r['figures'] - len(r['differ'])} of {r['figures']} as in the plan")
    lines += [f"   differs: {t}, {w}: plan {a}, table {b}" for t, w, a, b in r.get("differ") or []]
    lines += [f"   changed by the update: {t}, {w}: {a} -> {b}" for t, w, a, b in r.get("moved") or []]
    seen = {}
    for a in r.get("asks") or []:
        seen.setdefault((a["check_id"].split(":")[0], a["pipeline_id"], a["period"], a["status"]), []).append(a)
    lines += [f"   waits: {k[0]} at {k[1]}, {k[2] or '-'} ({k[3]}{f', {len(v)} of them' if len(v) > 1 else ''}): {str(v[0]['reason'])[:220]}" for k, v in seen.items()]
    return "\n".join(lines + ([f"   stuck: {r['stuck']}"] if r["stuck"] else []))


def replay(name: str, zoo: Path, workspaces: Path, datasets: Path, limit: int) -> dict:
    home = zoo / name
    plan = read_plan((home / "plan.md").read_text())
    copied = home / "snapshot" / "workspace" / "workspace.yaml"
    if (yaml.safe_load(copied.read_text()).get("storage") or {}).get("backend", "local") != "local":
        raise ValueError("its tables are in a warehouse, and a copy of the folder does not bring them back: this snapshot is kept, not replayed")
    missing = [f for _, fs in plan["days"] for f in fs if not (home / "deliveries" / f).exists()]
    if missing:
        raise FileNotFoundError(f"the plan names files that are not there: {missing[:3]}")
    ws = restore(home / "snapshot", free_name(name, workspaces, datasets), workspaces, datasets)
    r = Replay(ws, plan, home / "deliveries", limit, say=lambda s: print(s, flush=True)).run()
    (home / "runs").mkdir(exist_ok=True)
    r["commit"] = subprocess.run(["git", "-C", str(REPO), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    (home / "runs" / f"{dt.datetime.now():%Y%m%d-%H%M%S}.json").write_text(json.dumps(r, indent=1, default=str))
    return r


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("names", nargs="+")
    p.add_argument("--zoo", type=Path, default=REPO.parent / "evaluation" / "zoo")
    p.add_argument("--workspaces", type=Path, default=REPO.parent / "workspaces")
    p.add_argument("--datasets", type=Path, default=REPO.parent / "datasets")
    p.add_argument("--limit", type=int, default=2400, help="seconds one delivery may take, the agent's work on a finding included")
    a = p.parse_args(argv)
    names = sorted(d.parent.name for d in a.zoo.glob("*/plan.md") if (d.parent / "snapshot").exists()) if a.names == ["all"] else a.names
    ends = []
    for n in names:
        try:
            r = replay(n, a.zoo, a.workspaces, a.datasets, a.limit)
            print(in_words(n, r), flush=True)
            ends.append((n, r["ends"]))
        except Exception as ex:                                      # noqa: BLE001  (one that cannot be replayed does not keep the others back)
            print(f"{n}: NOT REPLAYED: {type(ex).__name__}: {ex}", flush=True)
            ends.append((n, "not replayed"))
    print("\n" + "\n".join(f"{n:24} {e}" for n, e in ends))
    return 0 if all(e == "equal" for _, e in ends) else 1


if __name__ == "__main__":
    raise SystemExit(main())
