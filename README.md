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
pa up                        # generates Airflow files, starts Airflow, waits until healthy, then runs
                             # the dashboard, alert scanner and generation workers (Ctrl+C: Airflow keeps running)
pa pipelines enable --all    # unpause + first run of every pipeline, with row counts
pa status
pa down                      # docker compose stop (nothing is removed)
```

`bin/pa` works from any directory and uses `../.venv` (override with `PA_PYTHON`). Link it onto your
PATH or call it by path. No environment variables are needed. The workspace is `--workspace`, else
`$PA_WORKSPACE`, else the nearest `workspace.yaml` above the current directory.

Other commands: `pa contracts validate --all` (contracts vs the schema, docs/contract.md, and the
data), `pa learn` (learn every value detection needs from the data history), `pa check calibration`
(replay the history: must be 0 incidents),
`pa alerts test|list`, `pa secrets set smtp-password`, `pa detect ...`, `pa heal ...`,
`pa orchestrator watch` (auto-healing, run separately), `pa dashboard ...`, `pa evaluation ...`.
Each `python -m pipeline_agent.<component>` still works.

## Workspace

```
workspace.yaml     name, data_root, timezone, user, warehouse, airflow, dashboard, alerts, limits, restricted_files,
                   orchestrator.auto_heal_prefixes (optional: which check ids may be healed automatically)
thresholds.yaml    optional overrides of the generic detection thresholds (global or per source)
pipelines/         <id>/pipeline.py + <id>_dag.py per pipeline (mounted into Airflow)
contracts/         <id>.yaml: contract v2 (docs/contract.md), everything dataset-specific detection needs
learned/           <source_id>.yaml per source, written by `pa learn` (with provenance)
proposals/         reviewable healing records + index.json (bulky working copies: state/proposals)
history/           generation_history.jsonl
state/             incidents.db, alerts.db, outbox/, jobs/, airflow_runs.json      (git-ignored)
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
                  generation/  profiling/  runtime/  detection/  healing/  orchestrator/  alerts/  dashboard/
                  airflow/ (compose template, system DAGs)  evaluation/  workspace.py  cli.py  service.py
tests/            self-contained (fixtures under tests/fixtures); ../.venv/bin/python -m pytest
bin/pa            launcher
```

## Evaluation

`pa evaluation --home <dir>` (or `evaluation_dir` in `workspace.yaml`). The home holds `evaluation.yaml`
(generator_dir, workspace, seed, end_date), `mapping.yaml`, `scenarios/` and `results/`. The generator
folder is only ever copied. `pa evaluation score --mapped-sources-only` limits precision to the sources
the generator injects into.

Requirements: Python 3.11+ (`requirements.txt` pins the tested environment), Docker for Airflow.
