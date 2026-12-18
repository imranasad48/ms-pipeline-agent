# The dashboard (datAutonomic)

One service process serves it on `http://localhost:<dashboard.port>` (8099), with the internal API
under `/internal/`. Code: `pipeline_agent/dashboard/` — `server.py` (routes, buttons),
`ui/kit.py` (the one page frame and its parts), `ui/*.py` (pages), `static/` (one stylesheet
`datautonomic.css`, `app.js`, Chart.js as one file, the Inter font, the three logos). Nothing is
loaded from the internet; every page works without JavaScript except the charts and "Load more".

## Two views of one workspace

Everyday (light, the default) and Engineer (dark; cookie `pa_engineer=1`, the switch at the foot of
the menu). Turning the view on or off keeps a person at the same place (`ui/serve.py` TO_ENGINEER).

| Everyday     | what it answers                                   | Engineer    | what it adds                                         |
|--------------|---------------------------------------------------|-------------|------------------------------------------------------|
| Home `/`     | does anything need me; is my data in              | Overview    | six figures, what needs a decision, the system parts |
| Data         | the tables and the sources, one row opens each    | Pipelines   | schedule, checks, last new data, Airflow state      |
| Health       | ingestion, storage, quality, querying             | Incidents   | Open / Resolved / Handled, filters, one row opens    |
| Activity     | what happened, in words                           | Proposals   | awaiting approval, and every attempt (history)       |
| Governance   | the business rules, the record, the guarantees    | Health      | the same four Health pages                           |
| Settings     | sources, storage, notifications, people           | Rules       | policy, business rules, audit                        |
|              |                                                   | System      | jobs, service, evaluation, storage                   |

A decision (approve, reject, set aside, close) is asked in two steps on the page of the thing
itself (`/review/<proposal>`, an incident's row), never from a list. The older addresses still answer
and send a person to the new place (`REDIRECTS`: `/handled`, `/policy`, `/business`, `/governance/audit`,
`/jobs`, `/evaluation`). The older technical pages stay under `/classic/<path>`, unlinked, for the
evaluation's live sweep.

Lists come in pages: "Load more" fetches the next rows of the same list (`?part=<list>`), and the
filters above a list answer in place.

## Speed

The pages read one gathering of the workspace's records (`ui/model.py` `world`, 1–5 s to gather on
supply_chain). How long it is reused:

- younger than 8 s: reused;
- up to 5 minutes, while nothing it read has changed: shown at once, and a new one is gathered in
  the background for the next page;
- something it read has changed (a load, a detection pass that found something, a decision): the
  page waits for a fresh gathering. "Changed" is `model.inputs`: the times of the contracts,
  pipelines, learned limits, clock, settings, proposals and run records, and the *contents* that
  pages show of the incident store and the Airflow run snapshot (both are rewritten every minute by
  the poller when nothing a person sees has changed, so their file times say nothing);
- after any button press the next page is gathered afresh and waits for it, and a gathering begun
  before the press is thrown away, so what a page shows after a change is true.

The service also keeps it ready (`model.keep_fresh`, started after the page warm-up): every 5 s,
when something has changed or the gathering nears 5 minutes, it gathers again in the background, so
a page rarely waits. The older technical pages (pipeline detail, Business rules, set aside, policy,
handled, incidents) keep their parsed contracts and limits while those files are unchanged
(`pages._kept`), read only pipeline ids where that is all they need (on BigQuery, reading row counts
asks for a 2 s refresh of the run records), and show their last gathering while a new one is made,
as above.

Measured on supply_chain (18 Dec 2026, `tools/ui_proof.py`, 44 pages at 1440 and 390 px): the median
page loads in 26 ms; the slowest median is 263 ms (New pipeline). Sampled every 15 s for 9 minutes
across detection passes: median 37 ms, 95th percentile 0.54 s.

## Workspaces and switching

The menu's workspace card lists every workspace this computer knows (`~/.datautonomic/workspaces.json`;
`pa workspaces list | add | remove`, and `pa init` / `pa up` add theirs). Only one workspace runs at a
time. Pressing another starts `python -m pipeline_agent.switcher` and shows a progress page that
follows it (`/switching`, `/switch/status`):

1. Stop the running workspace: wait for loads in flight (up to 10 minutes), stop its Airflow, then its
   service. Meanwhile a small holder answers on the port with the progress page.
2. Start the other workspace's service.
3. Start its Airflow (skipped while its setup is not done).
4. Open Home.

The service always starts before Airflow and stops after it, because a load writes through the
service and fails when nothing answers. If a step fails, the first workspace is started again and
the page says what went wrong. "Add workspace" makes a new workspace in a chosen folder and switches
to it; its setup conversation opens there.

## Proving the pages (tools/)

| script                      | what it does                                                                                      |
|-----------------------------|---------------------------------------------------------------------------------------------------|
| `tools/ui_proof.py`         | every page at 1440 and 390 px beside its reference picture; sideways scrolling, cut text, load times |
| `tools/ui_clickthrough.py`  | presses every link, tab, filter, row, section, copy button and "Load more" in Chrome; `--write` also presses the buttons that change something, and refuses a workspace kept in BigQuery |
| `tools/ui_switch.py`        | switches workspace through the menu as a person does, and times it                               |
| `tools/data_root_check.py`  | compares a data root with the clean testbed, file by file (path, size, time, content)            |

They drive the Chrome already installed (`channel="chrome"`, Playwright from `../.venv`).
