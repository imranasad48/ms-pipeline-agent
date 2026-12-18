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

## Brief X2, stage 1: what the owner found on 18 Dec

- **Stale tables are judged against what was due** (`detection/refresh_due.py`). A refresh is due
  when a dated source's period comes due on the *workspace* clock (live: the wall clock; replay:
  everything due by the frozen time counts as due from the moment the clock was set), and, for a
  pipeline with an undated source, at each tick of its own Airflow schedule (wall clock, UTC). The
  table is stale when it has not been refreshed since, once `max_load_lag_hours` (36 h) has passed
  after the first tick at or after that moment. A frozen clock never makes a table stale by itself; a
  live table that missed its file, or a replaying pipeline whose schedule stopped running, still is.
  The replayed evaluation (`engine.py`) keeps the day's-end rule.
- **Every page is checked with every value** of its filters, ranges and tabs, at 1440 and 390 px,
  in both views, with rows and sections opened (`tools/ui_clickthrough.py`, the layout sweep;
  `tools/ui_checks.py` says what fails: sideways scrolling, cut text, a grid or table wider than its
  card, wrapped button words, stacked or overlapping controls, blank or unstyled controls, uneven
  rows). `--layout-only` runs only the sweep. The arrival grid shrinks its cells with its card and
  groups days into one cell when more than 45 would be drawn; a date axis runs under it.
- **Close with a note / Send back with an instruction** on an opened Incidents row and on the
  Evidence page (`ui/acts.py`), refused where `lifecycle.person_can` says why: never while a change
  is worked out or awaits review, never in place of a decision the finding owes (new column, rows set
  aside, a changed table). Closing changes nothing in the data; the same evidence is not raised again.
  The Evidence page also says what would close the finding by itself (`plain.goes_away`) and has one
  "For engineers" block.
- **Count boxes** (`kit.tile(..., href, on)`) filter the list below them, or open the page with the
  list; a box that leads nowhere is drawn flat.
- **Lists**: "Load more" and "Load all" (`?all=1`); above 2,000 remaining rows "Load all" says how many
  and asks first.
- **The frame**: no page name in the top bar (the big heading is the name); a detail page has
  "← Parent" above its heading; the replay pill opens an explanation (only in replay); "New pipeline"
  is only on the Pipelines page.

### Email: who it is from

Everything about sending is in workspace.yaml (`alerts`), changed with `pa alerts set` (validated,
one line rewritten, logged in state/settings.log.jsonl); the password only with `pa secrets`:

    pa alerts show
    pa alerts set --backend smtp --host smtp.gmail.com --port 587 --user sender@example.org
    pa alerts set --from alerts@example.org          # the From address ('' = the account's own)
    pa alerts set --from-name "Data team"             # default: datAutonomic
    pa alerts set --to "a@example.org, b@example.org"
    pa secrets set smtp-password                      # hidden prompt -> macOS Keychain
    pa alerts test                                    # one labelled test email
