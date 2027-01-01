"""What the system does by itself, what it never does, and what each treatment really does: stated
from the code's own settings (lifecycle.Policy, the treatment policy, the storage keeper), so the
pages cannot say more or less than the code does (brief X1, F12). Every page that explains autonomy
reads it from here: Governance › Guarantees (everyday) and Rules › Governance audit (engineer).
"""
from __future__ import annotations

from . import lifecycle as L
from . import treatment as T

# What the system can never do. Each is enforced by the code named in `where` (shown to engineers).
NEVER = (
    ("Change how a table is built without a decision recorded with a person's name",
     "A change to a pipeline is installed only when a person approves it. Two standing rules a person can set "
     "beforehand act in that person's name and are logged as their decision: setting rows aside, and rebuilding a "
     "table from its sources when it was changed outside a load.",
     "healing/proposals.py apply_proposal is the only code that copies a proposed change over the live files. A "
     "person's approve calls it (dashboard/server.py, `pa heal apply`); for “set the affected rows aside” the "
     "treatment policy calls it through lifecycle.py, recorded as decided by whoever set that policy. "
     "“Rebuild the table” (warehouse checks only) reloads the table from its sources: service.py start_rebuild, "
     "logged with the policy setter's name. Nothing else writes contracts or pipeline code."),
    ("Install a fix it has not first tried in the test area",
     "A fix can be approved only after it loaded all the files and passed every check on a copy, away from the live tables. "
     "One that did, but to which there is an objection, is never installed by one click: a person must type, in the Engineer view, "
     "that they approve it all the same, and that is recorded.",
     "healing/proposals.py apply_proposal accepts READY_FOR_APPROVAL, given only by healing/verdict.py decide from the test "
     "loads and their control, and TRIED_NOT_PROVEN only with the typed words (healing/tried.py). An approval "
     "stands on that test only while the files of the change, the contracts, the delivered files and the day are still the same "
     "(healing/asbefore.py); otherwise the staged pipeline is loaded once more before it is installed."),
    ("Count a check the fix itself rewrote as proof that the fix works",
     "If a fix changes a check, that check is not evidence, and approving needs a confirmation that names it.",
     "healing/verdict.py decide (non_evidence) and the second confirmation in healing/proposals.py apply_proposal."),
    ("Use AI to decide whether something is wrong",
     "Fixed rules decide that. AI is used only afterwards, to explain what was found and to write a change.",
     "pipeline_agent/detection/ calls no model: its checks are fixed rules with thresholds from the contracts and "
     "from values learned from history."),
    ("Change data because of something that happened in the business",
     "A business alert tells you. It never changes a table.",
     "business.py evaluates its rules through runtime.storage.read, which opens the tables for reading only."),
    ("Throw away rows it sets aside",
     "Rows kept out of a table are kept, with the reason, until a person says they are bad or real.",
     "runtime/metadata.py keeps every row set aside with its original content; lifecycle.py confirm_contained and "
     "release_contained are the only ways out, and both need a person."),
)



def _dashboards() -> tuple:
    """What is true of dashboards (brief X3), stated from dashboards/checks.py and the definition's
    schema: the checks are listed as the code lists them, and the definition has no field for SQL."""
    from .dashboards import checks as CK
    from .dashboards import definition as DD
    fields = set(DD.SCHEMA["properties"]["charts"]["items"]["properties"])
    assert not {f for f in fields if "sql" in f.lower() or "query" in f.lower()}, "a chart definition must not carry SQL"
    checks = "; ".join(said[0].lower() + said[1:] for _, said in CK.CHECKS)
    return (
        ("Show a chart whose numbers it has not checked",
         f"Every chart passes {len(CK.CHECKS)} fixed checks before anyone sees it, among them that its numbers add "
         "up. A chart that fails one is left out, with the reason.",
         f"dashboards/checks.py CHECKS ({checks}); try_dashboard keeps only the charts that pass, and "
         "dashboards/serve.py chart_rows runs them again before it gives a chart's rows."),
        ("Use AI to write the query behind a chart",
         "AI suggests what a dashboard shows, as a structured description (a table, a measure, a grouping). The "
         "query is written by fixed rules from that description; AI never writes it.",
         "runtime/storage/charts.py compile_chart is the only code that makes a chart's SQL; a chart's definition "
         f"has the fields {', '.join(sorted(fields))} and none of them is SQL (dashboards/definition.py SCHEMA)."),
    )


NEVER = NEVER + _dashboards()


def policy_of(ws) -> L.Policy:
    if ws is None:
        return L.Policy()
    try:
        return L.Policy.from_workspace(ws)
    except (ValueError, AttributeError):
        return L.Policy()


def to_agent(check_kind: str, pol: L.Policy) -> bool:
    """Does a finding of this kind go to the healing agent at all (before the treatment policy)?"""
    if check_kind.startswith(L.NEVER_HEALED):
        return False
    if check_kind.startswith(tuple(pol.no_agent)):
        return False
    return pol.prefixes is None or check_kind.startswith(tuple(pol.prefixes))


def effective(kind: str, treatment: str, pol: L.Policy) -> str:
    """What a treatment really does for this kind, in plain words, where it differs from its label:
    "work out a fix" for a kind the agent never gets is checked and then given to a person."""
    if treatment == T.PROPOSE and not to_agent(kind, pol):
        return ("checked by fixed rules; no fix is written for this kind (a file that is late, missing or "
                "delivered twice is not mended by changing the pipeline), so it is given to you to decide")
    return T.LABEL.get(treatment, treatment)


def alone(ws) -> list:
    """[(what, detail for engineers)]: everything the system does without asking, as the code does it."""
    pol = policy_of(ws)
    no_agent = ", ".join(f"{p}*" for p in pol.no_agent) or "none"
    allow = ("every other kind" if pol.prefixes is None
             else "only " + ", ".join(f"{p}*" for p in pol.prefixes) + " (this workspace's allow-list)")
    hold = ", ".join(sorted({p.split(".")[0] + "." for p in pol.hold})) if pol.hold else ""
    out = [
        ("Look for problems in every file that arrives and every table it loads, with fixed rules.",
         "detection/ (no model); the warehouse checks in runtime/storage/watch.py."),
        ("Close a finding by itself when a test load proves the table comes out exactly the same with and without "
         "it. You see each one under Activity › Handled for you.",
         "healing/triage.py; lifecycle.py records it as no_change_needed."),
        ("Write a change and try it in the test area, for findings the treatment policy says to work out a fix "
         f"for. Kinds that go to the writing agent: {allow}. Never: {', '.join(p + '*' for p in L.NEVER_HEALED)}, "
         f"{no_agent} (checked, then given to you). The change waits for your approval; nothing is installed.",
         f"lifecycle.py Policy.to_agent and _after_raise; agent answers FIX, CONTAIN, CONTAIN_PENDING, NO_CHANGE or "
         f"ESCALATE into a staged proposal (healing/)."),
        ("Hold the loads of a table while a file it needs is missing, incomplete or a stale copy, so the table keeps "
         "what it had. The hold ends when the file comes or a person says load anyway.",
         f"lifecycle.py Policy.holds ({hold or 'switched off'}); runtime/holds.py."),
        ("Carry out the standing rules you set in the treatment policy: record only, notify, block, set the "
         "affected rows aside (within the share of a file you allowed), rebuild a table from its sources.",
         "treatment.py, carried out by lifecycle.py _by_policy, logged as decided by the person who set the rule."),
        ("Load a table again from its sources when the storage removed it (an expired table).",
         "service.py keep_storage, runtime/storage/keep.py."),
        ("Send alerts and the daily digest.", "alerts/, digest.py."),
    ]
    return out


def kinds_not_to_agent(ws) -> list:
    """The kinds of the treatment policy whose "work out a fix" is not carried out by the agent."""
    pol = policy_of(ws)
    return [k for k in T.kinds() if not to_agent(k, pol)]
