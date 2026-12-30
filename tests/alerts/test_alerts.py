"""Alert policy, ledger, backends. Temp dirs/DBs only; SMTP is mocked; nothing touches the network.

An alert follows an incident group and its occurrence: the life cycle decides it (an intent), the
alerter delivers each intent once."""
from __future__ import annotations

import email
import json
import smtplib

import pytest

from pipeline_agent.alerts.alerter import BROKE, HUMAN, STAGED, Alerter
from pipeline_agent.alerts.ledger import Ledger
from pipeline_agent.alerts.mailer import FileMailer, SmtpMailer, select_backend
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.lifecycle import DEFAULT_PREFIXES
from pipeline_agent.worker import Worker
from tests.healing.conftest import _out, finding, good_agent, unit

PFX = DEFAULT_PREFIXES
SECRET = "s3cr3t-app-password"
RENAMED = "schema.renamed:amount->amt"
MISSING = "freshness.missing_file"


def rh(check="run_health.table_empty", source="warehouse.toy", sev="critical", fingerprint="1"):
    """A run-health finding as the service's Airflow poller reports it."""
    return {"source_id": source, "check_id": check, "family": "run_health", "severity": sev,
            "expected": {}, "observed": {}, "files": [], "fingerprint": fingerprint}


@pytest.fixture
def mk(toy, tmp_path):
    outbox = tmp_path / "outbox"
    toy.fresh()

    def make(**kw):
        return Alerter(toy.settings, toy.store, mailer=kw.pop("mailer", FileMailer(outbox)),
                       ledger_path=tmp_path / "alerts.db", fallback_outbox=outbox, env={}, **kw)
    make.outbox = outbox
    return make


def _emls(outbox):
    return sorted(outbox.glob("*.eml")) if outbox.exists() else []


def _read(p):
    return email.message_from_bytes(p.read_bytes())


def _subjects(outbox):
    return sorted(" ".join(_read(p)["Subject"].split()) for p in _emls(outbox))


def _worker(toy, heal_fn):
    return Worker(None, toy.store, toy.life, toy.settings, heal_fn=heal_fn, log=lambda *_: None)


def _body(m) -> str:
    """The text of an email, decoded as a mail program shows it."""
    return m.get_payload(decode=True).decode()


def _agent_heal(toy, agent):
    def heal(job, ids):
        case, verdict = run_heal(toy.settings, ids, agent_fn=agent)
        return case.proposal_id, verdict
    return heal


# ------------------------------------------------------------ triggers
def test_a_unhealable_critical_sends_one_broke_email(toy, mk):
    a = mk()
    toy.detect(unit("toy_csv", findings=[finding(MISSING, "critical")]))
    toy.life.apply_run_health("toy", [rh()])
    assert a.deliver_pending() == 2 and a.deliver_pending() == 0
    msgs = [_read(p) for p in _emls(mk.outbox)]
    assert _subjects(mk.outbox) == ["[datAutonomic] A problem needs you: A file did not arrive: Toy csv, 14 August 2026",
                                    "[datAutonomic] A problem needs you: A table is empty: Toy"]
    [inc] = toy.store.incidents("check_id=?", (MISSING,))
    assert inc["incident_id"] in _body(msgs[0]) + _body(msgs[1])


def test_one_group_one_alert_however_many_incidents(toy, mk):
    """Several problems on the same source period in one pass are one group: one alert naming all."""
    a = mk()
    out = toy.detect(unit("toy_csv", findings=[finding(MISSING, "critical"), finding("freshness.late_file", "critical"),
                                               finding("stale.identical_to_previous", "warn")]))
    assert len(out.raised) == 3 and len(out.groups) == 1
    assert a.deliver_pending() == 1
    [m] = [_read(p) for p in _emls(mk.outbox)]
    assert " ".join(m["Subject"].split()) == "[datAutonomic] A problem needs you: 3 problems: Toy csv, 14 August 2026"
    assert all(c in _body(m) for c in (MISSING, "freshness.late_file", "stale.identical_to_previous"))


def test_b_ready_for_approval_email_has_diagnosis_proposal_and_link(toy, mk):
    a = mk(dashboard_url="http://dash.test:9")
    toy.detect(unit("toy_csv", findings=[finding(RENAMED)]))
    assert a.deliver_pending() == 0                                    # a heal is queued: nothing to tell yet
    assert _worker(toy, _agent_heal(toy, good_agent)).run_once()
    [inc] = toy.store.incidents("status='proposal_ready'")
    assert a.deliver_pending() == 1 and a.deliver_pending() == 0
    [p] = _emls(mk.outbox)
    m = _read(p)
    body = _body(m)
    assert " ".join(m["Subject"].split()) == "[datAutonomic] A fix is ready for your approval: A column was renamed: Toy csv, 14 August 2026"
    assert inc["proposal_id"] in body and "Vendor renamed amount to amt." in body
    assert f"http://dash.test:9/review/{inc['proposal_id']}" in body and "toy" in body


def test_c_escalate_failed_validation_and_failed_each_email_once(toy, mk):
    a = mk()

    def escalate(settings, case):
        _out(case, "ESCALATE", "Domain event, not a pipeline defect.")
        return {"ok": True, "error": None}

    def noop(settings, case):
        p = case.staging / "dags/toy/pipeline.py"
        p.write_text(p.read_text() + "\n# nothing\n")
        _out(case, "FIX", "pretend")
        return {"ok": True, "error": None}

    def crash(settings, case):
        return {"ok": False, "error": "boom"}

    for period, agent, want in [("2026-08-14", escalate, "ESCALATED"), ("2026-08-15", noop, "FAILED_VALIDATION"),
                                ("2026-08-16", crash, "FAILED_VALIDATION")]:
        toy.seen("toy_csv", period=period)
        (toy.data / f"crm/toy_{period}.csv").write_text("id,amt\na,1.5\nb,2.5\nc,3.5\n")
        toy.detect(unit("toy_csv", period, findings=[finding(RENAMED, files=(f"crm/toy_{period}.csv",))]))
        assert _worker(toy, _agent_heal(toy, agent)).run_once()
        [job] = [j for j in toy.store.jobs(kind="heal") if j["payload"]["period"] == period]
        assert job["result"]["verdict"] == want, (period, job)
        assert a.deliver_pending() == 1 and a.deliver_pending() == 0
        for i in job["payload"]["incident_ids"]:                        # over, so the next one is a case of its own
            toy.store.transition(i, "resolved", "looked at", needs_human=0)
    msgs = [_read(p) for p in _emls(mk.outbox)]
    assert len(msgs) == 3 and all("] The system could not fix this by itself: A column was renamed: Toy csv" in " ".join(m["Subject"].split()) for m in msgs)
    toy.seen("toy_csv", period="2026-08-17")                           # a heal that only ever crashes: also once
    toy.detect(unit("toy_csv", "2026-08-17", findings=[finding(RENAMED, files=("crm/toy_2026-08-17.csv",))]))
    w = _worker(toy, lambda job, ids: (_ for _ in ()).throw(RuntimeError("boom")))
    assert w.run_once() and a.deliver_pending() == 0                   # retried first: nothing to tell yet
    assert w.run_once() and a.deliver_pending() == 1 and a.deliver_pending() == 0


def test_no_email_for_warn_allowlisted_pending_applied_rejected(toy, mk):
    a = mk()
    toy.detect(unit("toy_csv", findings=[finding("freshness.late_file", "warn")]))                # warn: never
    toy.detect(unit("toy_csv", "2026-08-15", findings=[finding("freshness.late_file", "info")]))  # info: never
    toy.detect(unit("toyb_csv", findings=[finding("nulls.spike:amount", "critical",              # allowlisted critical,
                                                  files=("crm/toyb_2026-08-14.csv",))]))         # heal pending
    assert a.deliver_pending() == 0
    assert _worker(toy, lambda job, ids: ("p-1", "READY_FOR_APPROVAL")).run_once()
    assert a.deliver_pending() == 1                                    # the one FIX STAGED
    toy.life.rejected("p-1", "no")                                     # a human decision never mails
    assert a.deliver_pending() == 0
    toy.detect(unit("toyb_csv", sha="v2", findings=[finding("nulls.spike:amount", "critical",
                                                            files=("crm/toyb_2026-08-14.csv",))]))
    assert _worker(toy, lambda job, ids: ("p-2", "READY_FOR_APPROVAL")).run_once()
    assert a.deliver_pending() == 1                                    # the new occurrence's own FIX STAGED
    toy.life.applied("p-2", "toy")
    assert a.deliver_pending() == 0 and len(_emls(mk.outbox)) == 2


def test_no_email_when_the_problem_resolves_itself(toy, mk):
    a = mk()
    toy.detect(unit("toyb_csv", findings=[finding("nulls.spike:amount", files=("crm/toyb_2026-08-14.csv",))]))
    toy.detect(unit("toyb_csv", sha="v2"))                             # the file was corrected before the heal ran
    [job] = toy.store.jobs(kind="heal")
    assert job["status"] == "cancelled"
    assert not _worker(toy, lambda job, ids: 1 / 0).run_once()
    assert a.deliver_pending() == 0 and _emls(mk.outbox) == []


# ------------------------------------------------------------ ledger
def test_dedupe_survives_restart(toy, mk):
    a = mk()
    toy.detect(unit("toy_csv", findings=[finding(MISSING, "critical")]))
    assert a.deliver_pending() == 1
    b = mk()                                                          # "restart": new process, same ledger
    assert b.deliver_pending() == 0 and len(_emls(mk.outbox)) == 1
    [row] = b.ledger.rows()
    [inc] = toy.store.incidents("check_id=?", (MISSING,))
    assert (row["group_id"], row["occurrence"], row["stage"]) == (inc["group_id"], 1, "raised")
    assert (row["trigger"], row["outcome"], row["backend"]) == (BROKE, "sent", "file")
    assert row["sent_at"] and row["recipient"] is not None


def test_one_email_per_group_occurrence_across_triggers(toy, mk):
    a = mk()
    toy.detect(unit("toy_csv", findings=[finding(MISSING, "critical")]))
    a.deliver_pending()
    [inc] = toy.store.incidents("check_id=?", (MISSING,))
    toy.life.manual_result([inc["incident_id"]], "p-9", "ESCALATED")   # someone healed it by hand: no second mail
    toy.detect(unit("toy_csv", findings=[finding(MISSING, "critical")]))   # the same evidence, evaluated again
    assert a.deliver_pending() == 0 and len(_emls(mk.outbox)) == 1


def test_a_new_occurrence_alerts_again_once(toy, mk):
    a = mk()
    toy.detect(unit("toy_csv", findings=[finding(MISSING, "critical")]))
    assert a.deliver_pending() == 1
    toy.detect(unit("toy_csv", sha="v2", findings=[finding(MISSING, "critical")]))    # changed, still failing
    assert a.deliver_pending() == 1 and a.deliver_pending() == 0
    assert [s.rsplit(": ", 1)[1] for s in _subjects(mk.outbox)] == ["Toy csv, 14 August 2026", "Toy csv, 14 August 2026 (time 2)"]


def test_backlog_guard_seeds_existing_incidents(toy, mk):
    toy.fresh()
    toy.detect(unit("toy_csv", findings=[finding(MISSING, "critical")]))      # decided before alerting existed
    toy.life.apply_run_health("toy", [rh()])
    a = mk()
    assert a.ledger.seeded_count() == 2
    assert a.deliver_pending() == 0 and _emls(mk.outbox) == []
    toy.seen("toy_csv", period="2026-08-20")
    toy.detect(unit("toy_csv", "2026-08-20", findings=[finding(MISSING, "critical", files=("crm/toy_2026-08-20.csv",))]))
    assert a.deliver_pending() == 1                                           # first decided after enabling
    assert mk().deliver_pending() == 0
    [row] = a.ledger.rows()                                                   # seeded rows hidden by default
    assert row["stage"] == "raised" and Ledger(a.ledger.path).seen(row["key"])
    assert len(a.ledger.rows(include_seeded=True)) == 3


def test_incidents_found_at_the_first_evaluation_never_alert_or_heal(toy, mk):
    """Backlog: what a source already had wrong when it was first looked at (or after a contract
    change) is recorded, shown, and left to a human: no heal job, no alert."""
    a = mk()
    out = toy.detect(unit("new_csv", findings=[finding(MISSING, "critical"), finding(RENAMED)]))
    assert out.raised == [] or out.backlog == len(out.raised)
    assert toy.store.jobs(kind="heal") == [] and toy.store.alert_intents() == []
    assert a.deliver_pending() == 0


def test_each_source_period_alerts_on_its_own(toy, mk):
    """No date scopes alerting: every source period with a problem is its own group and alert."""
    a = mk()
    toy.seen("toy_csv", period="2026-10-01")
    toy.detect(unit("toy_csv", "2026-10-01", findings=[finding(MISSING, "critical", files=("crm/toy_2026-10-01.csv",))]),
               unit("toy_csv", findings=[finding(MISSING, "critical")]))
    assert a.deliver_pending() == 2
    assert _subjects(mk.outbox) == ["[datAutonomic] A problem needs you: A file did not arrive: Toy csv, 1 October 2026",
                                    "[datAutonomic] A problem needs you: A file did not arrive: Toy csv, 14 August 2026"]


# ------------------------------------------------------------ backends
def test_smtp_failure_falls_back_to_file_and_never_raises(toy, mk, monkeypatch, capsys):
    class Boom:
        def __init__(self, *a, **k): raise OSError("network unreachable")
    monkeypatch.setattr(smtplib, "SMTP", Boom)
    a = mk(mailer=SmtpMailer("smtp.test", 587, "u@test", SECRET, "to@test"))
    toy.detect(unit("toy_csv", findings=[finding(MISSING, "critical")]))
    assert a.deliver_pending() == 1                                   # did not raise
    assert len(_emls(mk.outbox)) == 1
    [row] = a.ledger.rows()
    assert row["backend"] == "file" and row["outcome"].startswith("smtp_failed:OSError")
    out = capsys.readouterr().out
    assert out.count("WARNING") == 1 and SECRET not in out and SECRET not in json.dumps(row)


def test_smtp_success_uses_starttls_587_and_ssl_465(monkeypatch):
    calls = []

    class Fake:
        def __init__(self, host, port, **k): calls.append(("init", port, type(self).__name__))
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def starttls(self, **k): calls.append(("starttls",))
        def login(self, u, p): calls.append(("login", u))
        def send_message(self, m): calls.append(("send", m["To"]))

    class FakeSSL(Fake): pass
    monkeypatch.setattr(smtplib, "SMTP", Fake)
    monkeypatch.setattr(smtplib, "SMTP_SSL", FakeSSL)
    from pipeline_agent.alerts.mailer import build_message
    m = build_message("s", "b", "to@test", "from@test")
    SmtpMailer("h", 587, "u", SECRET, "to@test").send(m)
    SmtpMailer("h", 465, "u", SECRET, "to@test").send(m)
    assert ("starttls",) in calls and ("init", 465, "FakeSSL") in calls
    assert sum(c[0] == "login" for c in calls) == 2


def test_backend_selection_from_env(tmp_path):
    full = {"ALERT_SMTP_HOST": "h", "ALERT_SMTP_PORT": "587", "ALERT_SMTP_USER": "u@x",
            "ALERT_SMTP_PASSWORD": SECRET, "ALERT_TO": "to@x"}
    m = select_backend(full)
    assert m.name == "smtp" and m.sender == "u@x" and SECRET not in repr(m) and SECRET not in m.describe()
    assert select_backend({**full, "ALERT_FROM": "alerts@x"}).sender == "alerts@x"
    for k in full:                                                    # any one missing -> file
        assert select_backend({kk: v for kk, v in full.items() if kk != k}, tmp_path).name == "file"
    assert select_backend({}, tmp_path).name == "file"
    assert select_backend({**full, "ALERT_SMTP_PORT": "abc"}, tmp_path).name == "file"


def test_file_backend_writes_eml(tmp_path):
    from pipeline_agent.alerts.mailer import build_message
    p = FileMailer(tmp_path / "ob").send(build_message("[datAutonomic] TEST: x", "hi", "", "a@b"))
    assert p.endswith(".eml") and _read(__import__("pathlib").Path(p))["Subject"] == "[datAutonomic] TEST: x"


# ------------------------------------------------------------ wiring: pass -> worker -> alerts
def test_pass_and_worker_decide_broke_and_staged(toy, mk):
    a = mk()
    toy.seen("toy_csv", period="2026-01-01")
    toy.detect(unit("toyb_csv", findings=[finding(MISSING, "critical", files=("crm/toyb_2026-08-14.csv",))]),
               unit("toy_csv", "2026-01-01", findings=[finding(RENAMED, files=("crm/toy_2026-01-01.csv",))]))
    assert _worker(toy, lambda job, ids: (f"p-{ids[0]}", "READY_FOR_APPROVAL")).run_once()
    assert a.deliver_pending() == 2
    subjects = _subjects(mk.outbox)
    assert any("A problem needs you: A file did not arrive: Toyb csv, 14 August 2026" in s for s in subjects)
    assert any("A fix is ready for your approval: A column was renamed: Toy csv, 1 January 2026" in s for s in subjects)
    assert len(subjects) == 2


def test_alerter_exceptions_never_break_the_service(toy, tmp_path):
    from pipeline_agent import workspace as W
    from pipeline_agent.service import Service
    from tests.dashboard.fake_airflow import FakeAirflow

    class Bad:
        def deliver_pending(self): raise RuntimeError("alerts down")

    (tmp_path / "d").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "d", name="x", timezone="UTC", git=False)
    healed = []
    svc = Service(ws, 0, log=lambda *_: None, airflow=FakeAirflow(),
                  heal_fn=lambda job, ids: (healed.extend(ids) or ("p-1", "READY_FOR_APPROVAL")))
    svc.alerter = Bad()
    assert svc.deliver_alerts() == 0                                  # swallowed
    from tests.healing.conftest import pass_result
    svc.apply_pass(pass_result([unit("s1")]))                         # a report still applies, alerts down or not
    assert "s1" in svc.store.sources_seen() and healed == []


def test_no_alerter_is_a_noop(toy):
    toy.fresh()
    toy.detect(unit("toy_csv", findings=[finding(RENAMED)]))
    w = _worker(toy, lambda job, ids: (None, "FAILED"))
    assert w.run_once() is True                                       # decided, recorded, nobody to tell
    assert [i["trigger"] for i in toy.store.alert_intents()] == [HUMAN]
    assert STAGED != HUMAN
