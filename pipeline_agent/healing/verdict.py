"""Pure verdict logic: compare before/after check results. No I/O, no LLM."""
from __future__ import annotations

READY = "READY_FOR_APPROVAL"
FAILED = "FAILED_VALIDATION"
TRIED = "TRIED_NOT_PROVEN"                # it loads and passes every check of the tables, and the trial did not prove it (tried.py)
ESCALATED = "ESCALATED"
NO_CHANGE = "NO_CHANGE_NEEDED"          # nothing to change: proven by triage, or found by the agent
BUSINESS_EVENT = "BUSINESS_EVENT"        # every flagged row is an event a business rule reports: recorded, never repaired
POLICY = "ESCALATED_BY_POLICY"          # the workspace policy sends this check to a human, no agent ran
FIX, CONTAIN, PENDING = "FIX", "CONTAIN", "CONTAIN_PENDING"
DECISIONS = ("FIX", "CONTAIN", "CONTAIN_PENDING", "NO_CHANGE", "ESCALATE")
CONTAINS = (CONTAIN, PENDING)           # both set rows aside; PENDING leaves the incident open for a person
CONTAIN_KEY = {CONTAIN: "contain:exactly_the_failing_rows", PENDING: "contain_pending:exactly_the_suspect_rows"}
BASIS_KEY = "fix:changed_values_have_a_stated_basis"
SHARED_KEY = "policy:shared_sources_unchanged"
COLUMN_KEY = "load_column:added_as_delivered_nothing_else_changed"
IDENTIFIER_KEY = "identifier:every_record_is_kept"      # a fix of what identifies a row, proven by a probe
DECLARED_KEY = "declared_key:tells_the_rows_apart"      # a wider key for a source, counted on the finding's files
CLOCK_KEY = "clock:counts_from_the_workspace_day"      # no step of the table reads the warehouse's own clock
WHOLE_KEY = "whole_data:every_check_passes"             # what the trial slice cannot show, shown on all the files
PASS, FAIL, SKIPPED = "pass", "fail", "skipped"


def select_targets(before: dict, incident_key) -> list:
    """Which checks must turn green for the incident(s) to count as resolved.

    The pipeline-level checks that *failed* at baseline (step:/validate:/contain:). If the
    pipeline itself was fine, the incident's own finding is the target: re-evaluated on the
    destination table the pipeline builds (output:*) where its row rule can be evaluated there,
    else the detection check(s) that raised the incident(s) on the source file.
    """
    failing = sorted(k for k, v in before.items()
                     if v == FAIL and not k.startswith(("detect:", "output:")))
    if failing:
        return failing
    # nothing was failing: the incident's own finding is the target, judged on what the pipeline
    # PRODUCES (output:<source>:<check>, healing/triage.py output_status) where it can be
    outputs = sorted(k for k, v in before.items() if k.startswith("output:") and v == FAIL)
    if outputs:
        return outputs
    keys = [incident_key] if isinstance(incident_key, str) or incident_key is None else list(incident_key)
    return [k for k in keys if k and k in before]


def excused_targets(target_keys: list, after: dict, scope_artifacts=()) -> list:
    """The targets a trial slice cannot judge: checks that fail there without the incident's files
    too (``scope_artifacts``) and still fail after the patch. Such a check is neither a target nor a
    blocker on the slice (brief X6, fault 3: no fix could ever pass one). It is not forgiven: what it
    asks must hold on all the files (``WHOLE_KEY``, healing/heal.py)."""
    artifacts = set(scope_artifacts)
    return sorted(k for k in target_keys if k in artifacts and after.get(k) != PASS)


def decide(before: dict, after: dict, target_keys: list, scope_artifacts=(),
           excuse_targets: bool = False, non_evidence=()) -> dict:
    """Verdict rules (all must hold for READY_FOR_APPROVAL):

    1. every target check passes after the patch;
    2. no check that passed at baseline is non-passing now (regression);
    3. no check that was skipped (or never ran) at baseline now fails (a masked failure surfaced),
       unless it also fails in the CONTROL run (same scope, incident files removed):
       such "scope artifacts" come from the case data being a partial slice, not the patch;
    4. there is at least one target (otherwise there is nothing to verify).

    ``excuse_targets`` is set only for an *emptied-source* control (the incident's files were the
    only files of their source, so the control had to run on emptied copies instead of absent
    ones). There, a baseline-failing check that also fails with the source emptied is not
    evidence about the patch, so such checks are removed from the targets (and from the
    required-green set) -- but at least one remaining target must still go green (rule 4), and
    rules 2-3 (no regressions, no new failures) are unchanged.

    ``non_evidence``: checks whose definition the patch itself changed (healing/redefined.py). A
    redefined check passing proves nothing about the fix, so it is never a target: if no other
    target remains, there is nothing to verify (rule 4) and the verdict is FAILED_VALIDATION.
    """
    artifacts = set(scope_artifacts)
    redefined_targets = sorted(k for k in target_keys if k in set(non_evidence))
    target_keys = [k for k in target_keys if k not in set(non_evidence)]
    if excuse_targets:
        target_keys = [k for k in target_keys if k not in artifacts]
    unresolved = [k for k in target_keys if after.get(k) != PASS]
    regressions = sorted(k for k, v in before.items()
                         if v == PASS and after.get(k, FAIL) != PASS)
    unmasked = sorted(k for k, v in before.items()
                      if v == SKIPPED and after.get(k) == FAIL and k not in artifacts)
    # checks that never ran at baseline (e.g. validate:* behind a failed step) count too
    unmasked = sorted(set(unmasked) | {k for k, v in after.items()
                                       if v == FAIL and k not in before and k not in artifacts})
    ok = bool(target_keys) and not unresolved and not regressions and not unmasked
    return {"verdict": READY if ok else FAILED, "target_keys": list(target_keys),
            "target_resolved": bool(target_keys) and not unresolved,
            "unresolved_targets": unresolved, "regressions": regressions,
            "unmasked_failures": unmasked, "redefined_targets": redefined_targets,
            "scope_artifacts": sorted(k for k in artifacts if after.get(k) == FAIL)}


def carry_contained(before: dict, after: dict, prefix: str, exact: bool) -> None:
    """A check that exists only while something is uncontained (``prefix``: the runtime reports it
    when lines cannot be parsed and no quarantine rule contains them) is no longer reported once a
    rule contains them. Such a check failing at baseline and absent after the patch passes when
    the containment proof is exact, and fails otherwise; ``after`` is changed in place."""
    for k, v in before.items():
        if k.startswith(prefix) and v == FAIL and k not in after:
            after[k] = PASS if exact else FAIL


def merge_detection(before: dict, after_failing: set, before_failing: set) -> tuple[dict, dict]:
    """Fold detection findings into before/after dicts (firing = fail, silent = pass)."""
    universe = before_failing | after_failing
    b = {f"detect:{k}": FAIL if k in before_failing else PASS for k in universe}
    a = {f"detect:{k}": FAIL if k in after_failing else PASS for k in universe}
    return b, a


def table_rows(before: dict, after: dict, target_keys: list, scope_artifacts=(), non_evidence=()) -> list:
    """(check, before, after, note) rows, sorted for display."""
    rows = []
    for k in sorted(set(before) | set(after)):
        b, a = before.get(k, "-"), after.get(k, "-")
        note = "TARGET" if k in target_keys else ""
        if k in non_evidence and not (b == PASS and a != PASS):
            note = "REDEFINED by this proposal: not evidence"
        elif b == PASS and a != PASS:
            note = "REGRESSION"
        elif a == FAIL and k in scope_artifacts:
            note = "scope artifact (also fails without the incident's files)"
        elif a == FAIL and b in (SKIPPED, "-"):
            note = "UNMASKED FAILURE"
        elif k.startswith("detect:") and b == a == FAIL:
            note = "source file still dirty (expected: the file itself is not changed)"
        elif b == FAIL and a == PASS and not note:
            note = "fixed"
        rows.append((k, b, a, note))
    return rows
