# The books (brief AC, stage 1)

Rules keep the books: what arrived, what was loaded, what was left out, what ran, what was approved. What they
cannot account for is itself a finding, and every state has a way out on a page.

| Book | Where it is kept | Where it is shown | What raises a finding |
|---|---|---|---|
| Files | `ledger.py`, worked out at every checking pass; set-asides in `<workspace>/policy/files.jsonl` | the page of the source, "Files" | a file no source reads: `files.unplaced`, one per source beside which it lies, naming the files |
| Rows | `dbt/flow.py`, counted by the storage engine at every load, kept in `_pa_row_flow` | the page of the table, "Rows" | nothing: the page says when the two ends do not meet, or why they could not be counted |
| Columns | `dashboard/jobs.py: column_loss` | the page of the job, and Home | a new version that loses or retypes a column waits for a yes or no |
| Checks | `detection/checks/not_run.py` | as findings | `checks.not_run`, `checks.waits`, `checks.failed` (a check that stopped with an error; tried again at every pass) |
| Approved changes | `worker.py: _run_verify` | the finding that is opened again | `run_health.change_unconfirmed`, when no finding is left to open again |
| Agent runs | `healing/heal.py` | the page of the finding | nothing: the last message is the answer; without one the page says so |

**States of a file.** loaded, waiting (for what), held (by which finding), refused (why), set aside (by whom),
unplaced. A file set aside goes by its name, or by names like it when the person ticks that, and can be taken back.

**A finding closes on evidence.** "A load failed" and "an approved change is not confirmed" close when a load of that
table which began later has succeeded.

**No dead ends.** `tools/dead_ends.py --workspace PATH [--url URL]` opens the page of everything that is not in order
and fails when a page offers no action and names no limit.
