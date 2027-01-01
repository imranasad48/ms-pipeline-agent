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
- **Leave out rows** on the Evidence page of an open finding about a file (`pa heal leave-out ID --rows "3, 7-9"`): the person
  ticks rows or writes their numbers. No agent: the rule is staged for every table that reads the source, tested (exactly
  these rows go, every other row stays) and waits for approval. What was found and not named stays open with its count.
- **Open it again** on a closed finding (`pa heal reopen ID`): it waits for the person, only a person closes it, and what its
  closing had made normal is taken back.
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

## Brief X2, stage 2: the decisions left partly done in X1

- **How tables relate** (`ui/relmap.py`, the Data page): one map, two kinds of line. "Built from"
  joins a source to each table built from it. "Points to" joins a table to a reference table, and
  only where a check stands behind it: a contract's reference check, or a dbt `relationships` test.
  The check's sources are carried to tables: the child side to the contract's own table, the parent
  side to the table built from that source alone, or the only table built from it. A picker (and
  pressing a box) shows one table or source with its links; the choice is in the address
  (`?pick=t:<table>` / `?pick=s:<source>`). The map is one SVG scaled to the card; below 700 px the
  picked item's links are a list instead.
- **Preview rows** (D6): `?preview=1` on a table's page; the first 20 rows through
  `Storage.head`, a LIMIT on this computer and BigQuery's row-listing API (no query job, nothing
  billed). Six columns at a time, so a wide table never scrolls sideways.
- **Pipelines** (D14): each column header sorts, by the server (`sort=<col>` / `sort=-<col>`), so
  every row is sorted, not only those loaded.
- **Incidents** (D15): rows under column headers (`kit.gridhead` / `kit.gridrow`), each opening in
  place; "More filters" holds kind of check, source and when seen.
- **Proposals** (D16): a group opens in the list with its three newest attempts; the earlier ones are
  a press away. The date filter stays at "Any time", so the line above the list counts everything.
- **Business** (D18, `ui/businesspage.py`): Rules / Alerts / Rule changes; alerts grouped by rule,
  ticked and closed together with one note.
- **Governance audit** (D20, `ui/auditpage.py`): Contracts / Provenance / Guarantees / Audit trail.
- **Policy** (D19): a choice is held until "Save changes" in the bar (`/policy/save` applies only
  what differs from what is in force); "changed from default · reset" on each changed rule.
- **Health** (D7/D17): Sources is a section that opens; the engineer view adds the coverage grid.
- **Home**: a trend line under each vital, drawn from recorded history only (`home.trends`); no line
  with fewer than two recorded days. **"Checked … ago"** is on every page (`Service.checked`).

## Brief X2, stage 3: the assistant

"Ask" (top bar, left of the bell, in both views) opens a panel (`ui/asstpanel.py`, the `.asst` parts
of datautonomic.css). It floats over the page below 1680 px, sits beside it from 1680 px, and fills
a phone. It stays open from page to page in the same tab. Without a script, "Ask" is a link to
`/assistant`, where the panel is open and its forms post and come back.

- **One agent session per conversation** (`assistant/session.py`): `python -m pipeline_agent.assistant
  agent --workspace <root>` is started at a conversation's first question and kept for the next. At
  most two run at once, and one idle for 15 minutes is closed. Any Anthropic API key is removed
  from its environment: it runs on the Claude subscription sign-in.
- **Read-only tools** (`assistant/tools.py`): overview, needs_you, tables, table, sources, incidents,
  incident, handled, proposals, health, business, policy, pipelines, sources_to_build_from. They
  read what the pages read (`ui/model.World`), with friendly names, and each result names its page.
  The session has no built-in tool at all (no files, no shell, no web). Text from the data comes
  under `data_text`, and the agent is told never to follow it.
- **The rules on every reply** (`assistant/check.py`): a sentence with a figure that neither a tool
  nor the person gave in this conversation, or naming an incident or proposal that does not exist, is
  left out. Figures are compared as plain numbers: "2,148" is 2148, and a date or time counts by its
  parts ("18 December, 03:33" matches "2026-12-18T03:33"). Digits inside an id never count. A source chip
  must be a page a tool returned, and no outside link is kept. An answer left with nothing says
  "I do not know".
- **Actions** (`assistant/actions.py`) are proposed from a fixed list and checked twice: when the
  card is shown, and again on Confirm. Each runs through the page's own function, with the channel
  "assistant". The list: build a pipeline (opens `/new` filled in, and the person presses Generate),
  close a finding with a note, send one back, mark handled entries seen, add a business rule, change
  how one kind of finding is treated, close a rule's open alerts, and run a pipeline now. Never through
  the assistant: approving or rejecting a proposal, a new column's load or ignore, removing a
  pipeline or a rule, storage, secrets, switching workspace. For those, the answer gives the page.
- **The record**: `<workspace>/assistant/record.jsonl` holds every question, answer (with its
  seconds, tools used and what was dropped), proposed card, confirmation, refusal and dismissal.
  Confirmations appear in the decision record as "through the assistant, by <person>".
- Addresses: `GET /assistant`, `GET /assistant/body?c=`, `POST /assistant/ask`,
  `POST /assistant/confirm` (`dashboard/asstroutes.py`).

## Brief X2, stage 4: proof tools

- `tools/ui_clickthrough.py` opens and closes the assistant panel once on every page of the layout
  sweep (`assistant_panel` in layout.json), presses "Ask" as an open-look-close control, and never
  sends a question or a Confirm (`/assistant/` is in NEVER_POST: a question starts a real agent session).
- `tools/ui_proof.py` also shoots the pages this brief added (the map with a pick, Preview rows, the
  assistant page, sorted Pipelines, the Business and Governance audit parts).
- Results of the X2 proof: `../evaluation/ui_x2/`.

## Brief X9: limits, what is worth knowing, and sentences from the state

**Limits** (`detection/limits.py`, numbers and reasons in `detection/config.yaml`, all of them copied into a new
workspace's `thresholds.yaml`). A source is judged against its own recent deliveries: the usual level follows a steady
trend, and the distance allowed on either side is a multiple of how much this source goes up and down by itself (median
distance, so one odd delivery does not widen it). No fixed share decides a fall. A value that a person accepts moves
only the limit it was outside of, and exactly to itself; the Rules page shows from where to where, and takes it back.

**Worth knowing** (`detection/notable.py`, `worth.py`). Unusual and still inside the limits: far fewer or more rows than
usual, or a value larger or smaller than every one before it; a column no table uses that loses its values or stops coming;
and, while a source is too new for limits of its own, more empty values than the usual margin lets pass (brief AC2, stage 2). One line in Activity and in the daily summary. No job, no
hold, no colour, no count as a fault. Each kind can be switched off on Rules; it is still recorded and counted.

**Sentences.** What a page or a mail says is read from the state it speaks of:

| sentence | read from |
|---|---|
| a file is late, missing or incomplete | the file's own arrival, not whether something in it is being looked at |
| every table is up to date | also whether a file is there that no check has looked at yet |
| what comes after a failed load | the schedule of the system's own tries (`runtime/settle.py next_try`), the same on every page and in mails |
| a person is needed for a failed load | only when no try comes within `loading.tell_after_minutes`, or the promised one did not start |
| the system is working on it | a job that is queued or running |

## A workspace that was moved or restored (brief X9)

A workspace is a folder; the scheduler's database is a Docker volume of one computer. `pa up` asks the database itself
whether Airflow was set up in it (`airflow/compose.py database_state`), not the mark in the folder. An empty one is set up,
and the pipelines that were on when the service last saw the scheduler (`state/airflow_runs.json`) are switched on again;
one that was off stays off. The runs the scheduler listed before are not in the new database; the loads' own record is in
the warehouse and is kept. `pa workspaces add FOLDER` puts an existing workspace on this computer's list.

## What a chart may add up, and which day it asks for (brief X9, E1)
- **A running total is not added over days.** Before a new chart is shown, `dashboards/running.py` looks at the table's own
  rows: a number that never falls, or whose change another column holds, is a running total. Adding it over several days
  is refused. Adding up its changes is refused when they do not lead to the total that stands on the latest day.
  The table's contract must say what identifies a row; when it does not, the check says that it could not be made.
- **"latest"** and "latest-7" in a condition are the newest day the data has, and days before it. A new chart that asks
  for "= today-1" on a column that never goes past today is refused. The draft says which day "latest" is.
- The numbers behind this are in `thresholds.yaml` under `running`. An accepted dashboard is asked the same after every load (below).
- **The time range of an accepted dashboard goes on with the data.** After a load the service moves its end to the newest day the
  charts show, forwards only (`dashboards/agent.py` `follow`), and logs it. Nothing else of what a person accepted changes.

## Which figures may be used once more (brief AC2, stage 2)
- **What kind of figure a column is** is read from the query that builds the table (`dbt/figures.py`): a value of a row, a count or
  a sum, the smallest or largest, a number of different things, an average, a middle value, a rate. It is kept with every load
  (`_pa_result_figures`). What the query does not show is not guessed: nothing is said about such a column. A workspace made
  before this knows it from its next load on.
- **The rule** (`dashboards/again.py`): counts and sums may be added. An average, a middle value, a rate or a number of different
  things stands for a group of rows, so it is not added up, averaged, or made a middle of again, unless every group of the chart
  holds exactly one of them. A number that names a row only together with other columns is not counted alone: the measure names
  them (`"with"`), or the chart is grouped or filtered by them.
- **"median"** is a measure: the middle value, worked out from the rows, the same on both storages.
- **One delivery**: a chart whose condition names one delivery (its year, its day) either says which one in its title or sentence,
  or uses "latest", which in a number column is the newest delivery. Otherwise it would go on showing an old year unsaid.
- **After every load** all charts of the accepted dashboards go through their checks again (`dashboards/agent.py` `follow`). One
  that fails is not shown: a note stands in its place in Grafana, its page says why and offers a change, the reporting endpoint
  gives no figure, and it is a finding (`run_health.chart_not_right`) until the chart is right again, changed or taken away. A
  storage that does not answer says nothing about a chart: what was known of it stays.
