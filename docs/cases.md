# One event is one case, and the results are watched too

## Cases (`pipeline_agent/cases.py`)

A file that is broken in one place is found by several checks. A source that changed for good is found again by every
delivery after the change. Each finding keeps its own evidence; what a person and the agent are asked, is asked once per case.

* Found in the same delivery of the same source: one case, one agent run.
* The same check about the same thing in a later delivery, while the earlier finding is still open: it joins that case and
  waits for its outcome. A delivery that shows something else too keeps a case of its own for that, so an old problem never
  hides a new one.
* When a change is confirmed, the other deliveries of the case are looked at again, and those whose condition is gone close
  with it. The page says how many. What is still there afterwards is looked at for itself.
* `/case/<id>` shows the case: one explanation, one decision, every finding in it. One note closes all that is owed no
  decision of its own (rows set aside, a change that waits for review, a new column: those are named).

These are rules about facts (same file, same check). They never say that one thing caused another.

## Along the deliveries (`detection/checks/lasting.py`)

`series.steps_missing`: when the records of a source come at an even step of time in nine of ten files, a step without a
record is told. What one delivery in ten left out before is ordinary. The hour a clock change skips is not missing.

`mix.changed`: when the shares of a category's values lie further from the usual than in any file before (and by at least a
fifth of the rows, more in a small file). It is told once, at its own delivery. The deliveries like it go with it; after
seven of them the new mix is the usual one.

## What a table works out (`dbt/derived.py`)

A difference, a sum or a rate exists only once the table is built, and passes every check of the files. Every load asks
the engine, of each number its query works out: is a figure more than 100 times the one that 99 of 100 stay below, and
does a sum of a source's column hold more than the source does (rows counted twice)? It is told from the first load on,
in setup before a dashboard is drafted, and never repaired by itself. "This is fine" holds up to the size it was given for.
Python pipelines are not looked at in this way.

## Alerts that are proposed (`setup/howmany.py`)

Beside each proposed alert stands how many it would raise on the files that are there. When it is about something the build
works out first, that number is known only after the load; if it is above `alert_rules.ask_beyond`, the alert is offered on the
Rules page with its number and not switched on.

The numbers are in `detection/config.yaml` (`steps`, `mix`, `results`, `alert_rules`), each with its reason; `steps`, `mix`
and `results` can be set for one source or table in `thresholds.yaml`.
