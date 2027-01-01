# pipeline-agent

Self-healing data pipelines. An agent **generates** a pipeline (code + contract) from a brief,
Airflow runs it, a rule-based detector **watches** the data against the contract, a healing agent
**proposes** fixes for a human to approve, and **alerts** go out by mail.

This repository holds system code only. Everything a dataset produces (pipelines, contracts,
learned baselines, proposals, incidents, warehouse, logs, Airflow files) lives in a **workspace**
folder outside it.

## Start

```bash
bin/pa init ~/work/acme --data-root ~/data/acme --name acme [--timezone Asia/Karachi] [--restricted 'error_manifest.*']
cd ~/work/acme
pa up                        # the only thing a person starts: Airflow, then one service process
                             # (dashboard, internal API, job worker, alerting, Airflow status poller)
pa up --detach               # the same in the background (state/service.pid, logs/service.log); here the
                             # service starts first, so a load Airflow runs at once finds it answering
pa workspaces list           # the workspaces the dashboard's menu offers (~/.datautonomic/workspaces.json);
                             # the menu switches between them (docs/dashboard.md)
pa workspaces remove <name>  # a stopped workspace: its menu entry, Docker containers and volumes (asks
                             # for the name); --delete-files also its folder and data root; says what
                             # it leaves (BigQuery datasets, Keychain entries) and how to remove them
pa pipelines enable --all    # unpause + first run of every pipeline, with row counts
pa status                    # each part, the job queue, the last detection pass, every DAG, the clock
pa down                      # stops the service and Airflow (docker compose down: no container and no network is left; the data stays)
```

## How it runs

* **Detection starts when a file is ready.** A file is *ready* when it has not changed for its
  settle time (`detection.settle_seconds`, default 10; or the contract's `ready.settle_seconds`, or
  its completion signal: a marker file, a checksum file, a stated record count) and the shared
  reader can read it whole. Until then it is *arriving*: detection runs no check on it, no pipeline
  run reads it (the run records it as left out), nothing is raised, and `pa status` and the
  ingestion page show it. Still not ready when its lateness tolerance has passed (workspace clock):
  an incident, and the load is held, until the file completes. The service watches the data root
  (`stat` every `detection.watch_seconds`) and, when files become ready, asks Airflow to run the
  system DAG `detection_watch` at once: one run for files that arrive together (released after
  `detection.coalesce_seconds` of quiet, at the latest `detection.max_wait_seconds` after the
  first). A file that was there and is gone starts a run the same way, and a file's arrival time is
  evidence like its content: the same bytes delivered again later are judged again.
  Each such run's latency, by stage, is in `pa status` and `state/internal/triggers.json`.
  The DAG also runs every `detection.interval_minutes` (default 15), for what only the clock can
  tell (missing, late, silent, incomplete past tolerance) and as a safety net. A pass evaluates only the (source, period) units whose
  files, contract, learned values or schedule state changed since the last pass (a content-hash
  ledger); nobody passes a date in. Schedule checks (missing, late, silent) are judged against the
  workspace clock: the wall clock, or a frozen replay time (`pa clock show | set <time> |
  advance <duration> | live`). An undated source is one period and raises one incident.
* **A pipeline loads what arrived, when it arrived.** When a pass has evaluated newly ready files,
  the pipelines that consume them run at once through Airflow, unless their load is held
  (`loads.on_arrival`, default on); each pipeline's own schedule stays as the safety net. No run
  parses a file it parsed before (a parse cache keyed by content and reader settings). A pipeline
  whose periods are proven independent loads incrementally: `pa pipelines load-mode <id>
  incremental` runs the independence test and switches only if it passes; a run then builds only
  the periods whose files are new or changed and replaces exactly their rows.
  `pa pipelines backfill <id> [--periods ...]` reprocesses on request. See docs/runtime.md,
  "Loading what arrived".
* **One owner of state.** The service on the host owns incidents, the job queue, the proposals
  index and the alert ledger (`state/incidents.db`, `proposals/index.json`, `state/alerts.db`).
  Airflow reads data, contracts and learned values read-only and reports findings to the service's
  internal API (`/internal/...` on the dashboard port, token in `state/internal/api.json`, handed to
  the container read-only). Service down: the task fails and Airflow retries; nothing is lost
  because the pass is only recorded when the service accepts it.
* **Incidents have a life cycle.** `open → heal queued → healing → proposal ready | escalated |
  heal failed → applied → verifying → resolved`. Rejecting leaves the incident open and marked
  *needs a human*. An incident whose condition disappears resolves by itself (with the reason);
  when the evidence changes and the check still fails, that is a new occurrence. Findings on the
  same source period in the same pass form one group: one heal job per group and pipeline, one
  alert per group and occurrence. After an approval the fix is verified (Airflow run, periods
  re-evaluated) before the incident is resolved; otherwise it is reopened and needs a human.
* **How an incident ends.** Every warn or critical incident is first **triaged** without an
  agent: the unpatched pipeline runs on the incident's data as delivered and read without the
  deviation the finding describes; if every check passes and both builds of the table are the
  same, the incident is closed as *no change needed* (informational, no proposal, no alert).
  Schedule findings (`freshness.*`, `stale.*`) and failed runs never go to the agent: they are
  escalated, and a source period that is missing, incomplete or stale **holds the loads** of the
  pipelines reading it until the incident resolves or a person chooses "load anyway". Everything
  else goes to the healing agent, which answers **FIX** (code or contract), **CONTAIN** (a
  quarantine rule: the bad rows are set aside, the good rows load), **CONTAIN PENDING
  CONFIRMATION**, **NO CHANGE** or **ESCALATE**. FIX and both CONTAINs are proposals a person
  approves; a proposal that changes nothing is never ready for approval. `workspace.yaml`
  `autonomy:` sets the policy: `triage` (default true), `no_agent_prefixes`, `hold_prefixes`, and
  optionally `auto_heal_prefixes` (an allowlist of the checks that may go to the agent).
  Five rules sit above the policy:
  * **Contain pending confirmation.** Rows that break a rule but may be genuine are set aside by
    an approved rule (proven like any containment: exactly those rows, nothing else changed), and
    the incident stays open (`contained_pending`) until a person decides: `pa heal confirm <id>`
    (they are bad; they stay set aside) or `pa heal release <id> --note "..."` (they are real: the
    rule is taken out of the contract again, validated on the full data first, and the rows load;
    if a check of the pipeline rejects them, nothing changes and the refusal names the check).
    Both are recorded on the incident with who and why.
  * **A fix must not invent.** A FIX for a finding about cell values (out of range, null, frozen)
    is ready for approval only when the delivery itself states the basis: the agent names the
    column that says so, and validation checks that it is not the flagged column, does not merely
    identify the entity or time, and takes on the flagged rows only values no other row has.
    Otherwise the proposal fails validation; the right endings are contain pending confirmation
    or escalate.
  * **An incident a person raised is never closed by the system.** `pa heal report --pipeline P
    --source S --period D --text "..."` files one. Triage does not apply; the agent diagnoses and
    recommends (its "no change" is a recommendation, a verified fix leaves the incident waiting);
    no detection pass resolves it; only `pa heal resolve <id>` does.
  * **Nothing is healed while its load is held.** A finding on a source period whose load the
    circuit breaker holds is escalated, not sent to triage or the agent.
  * **Heal this.** Incidents found when a source was first evaluated (backlog) are recorded, not
    healed. `pa heal this <id>` (or the button on the incidents page) sends one through the
    normal queue and life cycle.
* **A shared source is declared once.** A source several pipelines read lives in
  `contracts/shared/sources.yaml`; each contract references it as `- {shared: <id>}`
  ([docs/contract.md](docs/contract.md#shared-sources)). Two declarations of the same source or
  the same files are rejected, generation references what exists instead of declaring it again,
  and `pa contracts share` converts a workspace deterministically. Replacing one pipeline never
  leaves the contract set invalid.
* **One job queue, one worker.** generate, replace, heal, learn and verify jobs are rows in the
  same durable queue, run by the worker inside the service (agent jobs one at a time unless
  `limits.agent_jobs` says otherwise, each with a time limit). Jobs survive a restart: they are
  retried or marked interrupted, never duplicated.
* **A conversion is proven on messy data too** (docs/dbt.md). A converted pipeline that equals live
  is compared with the Python pipeline again on variants of the real files (white space of every
  kind, letter case, empty and absent values, repeated rows, reordered columns, other spellings of
  numbers and dates): they must load the same table or both refuse the files. `pa pipelines messy`
  runs it for pipelines already converted.
* **A proposal's test loads run side by side.** Every proof of a healing proposal is a load into
  its own scope of the test area, built on the warehouse the pipeline runs on and compared there.
  Loads that do not need each other's result run at the same moment (`limits.test_loads_at_once`,
  default 3; 1 runs them one after another): the unpatched run beside the triage's counterfactual
  and the control, the patched run beside the containment's comparison load and the load of all
  files. A load started before it is known to be needed is ended when it is not (the control once
  triage says "no change needed", the load of all files once a proposal is not ready). Where a
  heal's seconds went is in `state/heal_jobs/<job>/timeline.jsonl`; `python -m
  pipeline_agent.timeline <file>` prints it (each load, its phases, every dbt start with its
  models, every warehouse call, the agent's turns).
* **Health pages.** The dashboard's *Health* area answers four questions without a terminal:
  **Ingestion** (per source: what arrived, on time, late, missing, incomplete or held, as a grid
  of sources by period; rows, bytes and files per period against the learned normal band; pipeline
  runs and held loads), **Storage** (tables, rows, growth across loads, schema and its history,
  quarantine, warehouse size and free disk), **Quality** (validation pass rates and failing checks,
  incidents by age, family and how they ended, time to resolve, healing outcomes, check coverage
  per source) and **Querying** (a table browser, a read-only query box and the log of what was
  asked). Charts are drawn with Chart.js, one file kept in the package (`dashboard/static/chart.umd.min.js`), and the Inter font is kept there too; nothing is loaded from elsewhere, and every page works without the charts. What is
  due, late or missing is judged against the workspace clock, runs and incidents are on the wall
  clock, and every chart says which. The query box runs one statement on a read-only connection
  whose authorizer allows only reads (no write, no second statement, no ATTACH, no PRAGMA), stops
  at a row limit and a time limit, and logs every attempt in `state/query_log.db`.
* **Three alerts.** `PIPELINE BROKE` (something failed and is not being fixed by itself),
  `FIX STAGED` (a proposal waits for approval), `NEEDS A HUMAN` (healing gave up, a fix failed
  verification or was rejected and the problem remains).
* **Healing never grades its own test.** A proposal lists every check definition it changes, before
  and after; such a check never counts as evidence; approving needs a second confirmation naming
  each one (`pa heal apply <id> --confirm-redefined <check> ...`, or the checkboxes on the card).

`bin/pa` works from any directory and uses `../.venv` (override with `PA_PYTHON`). Link it onto your
PATH or call it by path. No environment variables are needed. The workspace is `--workspace`, else
`$PA_WORKSPACE`, else the nearest `workspace.yaml` above the current directory.

Other commands: `pa contracts validate --all` (contracts vs the schema, docs/contract.md, and the
data), `pa learn` (learn every value detection needs from the data history), `pa check calibration`
(replay the history: must be 0 incidents),
`pa alerts test|list`, `pa secrets set smtp-password`, `pa detect ...`, `pa heal ...`,
`pa clock ...`, `pa dashboard ...`, `pa evaluation ...`.
Each `python -m pipeline_agent.<component>` still works.

Replays that run by themselves: `../.venv/bin/python tools/zoo.py <name> | all` makes a new workspace from a copy taken right
after a first load, brings it forward with `pa up`, lays down the files that came later and compares the tables with a plan. It
ends as equal, differs, waits for a person, or stuck. It answers and approves nothing.

## Workspace

```
workspace.yaml     name, data_root, timezone, user, warehouse, airflow, dashboard, alerts, limits, restricted_files,
                   detection (interval_minutes, settle_seconds, trigger_on_ready, watch_seconds,
                   coalesce_seconds, max_wait_seconds), loads (on_arrival, parse_cache_days), autonomy (workspace policy: triage, no_agent_prefixes,
                   hold_prefixes, auto_heal_prefixes; see "How an incident ends")
clock.yaml         the workspace clock when it is not the wall clock (written by `pa clock`)
thresholds.yaml    optional overrides of the generic detection thresholds (global or per source)
pipelines/         <id>/pipeline.py + <id>_dag.py per pipeline (mounted into Airflow)
contracts/         <id>.yaml: contract v2 (docs/contract.md), everything dataset-specific detection needs
learned/           <source_id>.yaml per source, written by `pa learn` (with provenance)
proposals/         reviewable healing records + index.json (bulky working copies: state/proposals)
history/           generation_history.jsonl
state/             incidents.db (incidents, groups, jobs, detection ledger), alerts.db, outbox/, jobs/,
                   internal/api.json, runtime/ (scratch for the container), service.pid   (git-ignored)
warehouse/  logs/  airflow/                                                       (git-ignored)
```

The workspace is its own git repository. `data_root` is read-only to every component. Files whose
names match `restricted_files` (e.g. an evaluation answer key) are never read, listed or shown by
any component or agent; only the evaluation scorer opens them.

**Alerts.** Set `alerts.backend: smtp` and `alerts.smtp` (host, port, user, from, to) in
`workspace.yaml`. The password comes from `ALERT_SMTP_PASSWORD`, else the macOS Keychain (service
`pipeline-agent`, account `<name>:smtp`, set with `pa secrets set smtp-password`), else a mode-0600
`secrets.env` in the workspace. Without a password, mail is written to `state/outbox/`.

**Airflow.** `pa up` writes `airflow/docker-compose.yaml` from `pipeline_agent/airflow/compose.yaml.tmpl`.
It mounts the workspace pipelines, the package's system DAGs (`detection_watch`, `smoke_test`), the
data root (read-only) and the warehouse, and sets `DATA_ROOT`/`WAREHOUSE_DB` so pipelines and
detection read the same data. The compose project is `pa-<name>`. Only workspace pipelines can be
paused, triggered or deleted from the dashboard.

## Layout

```
pipeline_agent/   runtime/ (what every generated pipeline is built on, docs/runtime.md)
                  generation/  profiling/  detection/  healing/  alerts/  dashboard/
                  state.py (the store)  lifecycle.py  worker.py  internal_api.py  clock.py  service.py
                  airflow/ (compose template, system DAGs)  evaluation/  workspace.py  cli.py
tests/            self-contained (fixtures under tests/fixtures); ../.venv/bin/python -m pytest
bin/pa            launcher
```

## Evaluation

`pa evaluation --home <dir>` (or `evaluation_dir` in `workspace.yaml`). The home holds `evaluation.yaml`
(generator_dir, workspace, seed, end_date), `mapping.yaml`, `scenarios/` and `results/`. The generator
folder is only ever copied. `pa evaluation score --mapped-sources-only` limits precision to the sources
the generator injects into.

`pa evaluation healing --types all` is the healing evaluation: one case per failure type (the first
injection detection raised an incident on) goes through the production path in a scratch workspace
(detection pass, triage, the worker's heal job, held loads) and the end state is judged against the
tables the unpatched pipeline builds from clean data. The expected outcome per type is
`types.<type>.expected` in `mapping.yaml`; the result is `results/healing_eval/table.md` with the
evidence of every case beside it (`pipeline_agent/evaluation/healing_eval.py` states the rules).
`--stage prepare|heal|judge|report` runs one step, `--max-agent-runs N` caps the agent runs.

`pa evaluation demo list | inject <type> | restore` shows one of those cases on a running workspace.
`list` gives, per type, the case, its source and period, and how it ended in the newest healing
results. `inject` saves the originals and delivers the case's files from the built scenario into the
workspace's data root (written beside the destination and moved into place, with the arrival time
the scenario gives them; a file the scenario lacks is removed), prints what to watch for, and for a
case judged against time the `pa clock` command to run. `restore` puts the originals back with
their times and verifies that every file of the data root is what it was. One injection at a time;
the answer key is never opened.

Requirements: Python 3.11+ (`requirements.txt` pins the tested environment), Docker for Airflow.
