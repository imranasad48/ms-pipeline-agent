# Generating a pipeline

```
pa profile KEY ...                                   what the agent decides from (deterministic)
pa pipelines generate --id ID --sources KEY ... --prompt TEXT
pa pipelines replace ID [--prompt TEXT] [--sources KEY ...]
pa pipelines remove ID --yes
```

The dashboard's New pipeline page, Replace and Remove buttons start the same jobs
(`pipeline_agent/dashboard/jobs.py`, files in `pipeline_agent/generation/job.py`).

## The job

1. **Prepare** `state/jobs/<job>/staging/`: empty `contracts/` and `pipelines/<id>/`, and a read-only
   `context/` with the profile of the selected sources (`profiling/profile.py`, the same code as
   `pa profile` and the dashboard's catalog) and copies of the workspace's other contracts.
2. **Agent** (`python -m pipeline_agent.generation agent`). Its instructions come from
   `generation/instructions.py` (generic conventions: no dataset, folder or container names),
   `docs/contract.md`, `docs/runtime.md`, the profile and the user's prompt. It writes
   `contracts/<id>.yaml` and `pipelines/<id>/pipeline.py` in staging. Then it runs the self-test,
   which is exactly step 3 against the copies in `context/`.
3. **Validate** (`generation/validate.py`):
   - the file set;
   - the contract against the schema and as a set with the workspace's contracts (shared sources
     identical, references resolve). A replace keeps its table;
   - the contract against the data (patterns match, files read with the declared options);
   - the code rules;
   - a full run through the runtime into a scratch warehouse, with every declared check reported
     on its own. Rows must be > 0.
4. **Install** the pipeline's own three files: the contract, the module, and the DAG file
   `make_dag("<id>")`, which the platform writes. For a replace, back up the old ones first.
5. **Airflow**: parse, check catch-up, unpause, trigger, wait. The run loads the table atomically.
6. **History**: one line in `history/generation_history.jsonl`.

A failure before step 4 leaves the workspace untouched, because nothing was written there. A
failure after it uninstalls exactly the installed files and restores the backup. A table being
replaced keeps serving throughout. The workspace is never snapshotted or restored as a whole.

## Containment of the agent (generation and healing)

`generation/containment.py`; the same class contains the healing agent.

| what | how | strength |
|---|---|---|
| tools: Read, Write, Edit, Glob, Grep, Bash only; no web, sub-agents, MCP; no user/project settings | `tools`, `allowed_tools`, `setting_sources=[]`, `permission_mode="dontAsk"` | enforced by Claude Code |
| Write/Edit only inside staging, never in `context/` | PreToolUse hook (`on_failure="block"`) | enforced on every call |
| Read only inside staging and the data root | PreToolUse hook | enforced |
| Glob/Grep only inside staging (no listing of the data root) | PreToolUse hook | enforced |
| restricted file names never read, listed or written by a file tool | PreToolUse hook (path and pattern) | enforced |
| shell commands run sandboxed; `dangerouslyDisableSandbox` refused; no network | sandbox `enabled`, `allowUnsandboxedCommands: false`, `network.allowedDomains: []`; hook | enforced by the OS sandbox |
| shell writes only in staging (and the temp folder) | sandbox `filesystem.allowWrite` | enforced by the OS sandbox |
| shell cannot read restricted files under the data root, or the workspace's live contracts, pipelines, proposals, learned values, warehouse, history, state databases, Airflow folder, secrets, evaluation home | sandbox `filesystem.denyRead` (concrete paths) + Read deny rules | enforced for the listed paths |
| shell cannot read anything else on the machine | — | **best-effort only**: reads are deny-listed, not allow-listed (the self-test must read the data root and the Python environment) |
| a command naming a restricted file, docker or airflow, or stopping programs by their name (pkill, killall) is refused | hook, string match | best-effort (a command can be obfuscated; the sandbox carries the weight) |

Every refusal is logged (`<job>/refusals.json`) and printed at the end of the agent's log.
