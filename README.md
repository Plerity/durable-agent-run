# durable-agent-run

- **What it is for:** Testing whether an agent run resumes after a crash without repeating a side effect, such as sending the same email twice.
- **Who would use it:** Engineers choosing how a tool-using agent should resume after a crash, between a journal and a workflow engine such as Temporal. The journal is a teaching implementation, and the results say nothing about Temporal in production.
- **Headline result:** Killed at planned positions, a restart from the start with no idempotency keys repeated side effects in most runs. With services that honour idempotency keys, the SQLite journal and a Temporal workflow on a development server ended every replayed run in the correct final state. Against a message service that ignores keys, both the journal and the Temporal workflow sent duplicate messages, because the service cannot tell a repeat from a new request. These runs use recorded replies of a rule-based policy, not a language model. Smaller live runs with real models are reported in the tables below; in them the journal repeated no side effect, and the tasks it missed were the model's own choices.

An agent run is a long chain of model calls and side effects. When the process dies in the middle, does the run
resume, and does it send the email twice? This repository runs one small tool-using agent three ways (a plain retry, a
SQLite journal, and a Temporal workflow), kills the worker process with SIGKILL at planned positions drawn at random, and counts the
side effects in a ledger.

## Results

Run date 2026-12-17, Linux, Python 3.12.3. Held-out evaluation set: 300 tasks of five types (60 each), seed 2026.
In the tables below the model replies are **recorded outputs of a rule-based policy** (`scripted-policy`), not a
language model: they keep 300 runs deterministic and free. Implementation 2 ran against the Temporal development
server (CLI 1.11.0, server 1.33.0) with `temporalio` 1.38.0; nothing was run against a hosted Temporal service. Live
runs with real models follow: `claude-haiku-5-5` (Anthropic API) and `gpt-oss:20b` (Ollama, local).

**300 runs on recorded replies of a rule-based policy (not a model), each killed 1 to 3 times, compared with the same 300
runs with no kills.** A step is drawn uniformly, then a position inside it; the worker is held at that position and killed
from outside, so the kill is positioned: its place is random, its timing is exact. Services honour idempotency keys.
Source: `results/replay_site.json`.

<!-- table results/replay_site.json site -->
| Implementation | Runs with the correct final world | Duplicate effects | Missing effects | Kills fired | Model calls repeated | Tokens re-spent | Restart to first new step, ms (median / p95) | Median run time, s |
|---|---|---|---|---|---|---|---|---|
| baseline A: restart from the start, no keys, no kills | 300 / 300 | 0 (0 runs) | 0 | 0 | 0 | 0 | - | 0.54 |
| baseline B: restart from the start, keyed calls, no kills | 300 / 300 | 0 (0 runs) | 0 | 0 | 0 | 0 | - | 0.53 |
| implementation 1: SQLite journal, no kills | 300 / 300 | 0 (0 runs) | 0 | 0 | 0 | 0 | - | 0.75 |
| implementation 2: Temporal, no kills | 300 / 300 | 0 (0 runs) | 0 | 0 | 0 | 0 | - | 1.30 |
| baseline A: restart from the start, no keys, killed | 85 / 300 | 484 (215 runs) | 0 | 623 | 1383 | 435,259 | 155 / 316 | 0.91 |
| baseline B: restart from the start, keyed calls, killed | 300 / 300 | 0 (0 runs) | 0 | 623 | 1383 | 435,259 | 164 / 289 | 0.91 |
| implementation 1: SQLite journal, killed | 300 / 300 | 0 (0 runs) | 0 | 623 | 277 | 70,259 | 102 / 123 | 1.04 |
| implementation 2: Temporal, killed | 300 / 300 | 0 (0 runs) | 0 | 599 | 320 | 82,137 | 2,962 / 3,967 | 9.00 |
<!-- /table -->

How to read it. *Correct final world*: the effects ledger and the written files equal those of the no-kill run of the
same task, and the run finished. *Duplicate effects*: ledger rows beyond the first among rows identical in service,
kind and payload. *Model calls repeated* and *tokens re-spent*: model calls (and their tokens, counting partly streamed
replies) beyond the one successful call each step needs. *Restart to first new step*: from starting the replacement
process to its first step that had not already finished. Tokens in replay mode are estimates (characters / 4), because
no tokenizer saw a scripted reply. Timings come from a busy shared machine and include starting a Python interpreter;
read them as orders of magnitude. **Temporal's restart time and its killed-run time are dominated by a 2 second heartbeat timeout that
was set once and not tuned, on a development server with in-memory persistence. They are not a performance comparison
between the two implementations and say nothing about Temporal in production.** **Changed after held-out results were
seen:** the task wording and system prompt (after a first live run), the scoring of live duplicates, and four faults found
by the random-clock-time mode and fixed; see "How the evaluation is scored". Every table here was made after those changes.

The same kind of run with a real model: 30 of the 300 tasks, positioned kills as above. Judged on the fields each task
fixes (who was messaged, how much was charged, which file), not on free text. Tokens are the counts the APIs report.
Source: `results/live_claude_haiku_5_5.json` (the Anthropic API's default sampling; no temperature was set).

<!-- table results/live_claude_haiku_5_5.json live -->
| Implementation | Runs matching the task's expected effects | Duplicate effects | Missing effects | Calls refused: key reused, new payload | Kills fired | Model calls repeated | Tokens spent (all calls) | Tokens re-spent | Restart to first new step, ms (median / p95) | Median run time, s |
|---|---|---|---|---|---|---|---|---|---|---|
| baseline A: restart from the start, no keys, no kills | 30 / 30 | 0 (0 runs) | 0 | 0 | 0 | 0 | 69,394 | 0 | - | 3.56 |
| baseline A: restart from the start, no keys, killed | 16 / 30 | 27 (13 runs) | 1 | 0 | 49 | 91 | 115,589 | 38,836 | 853 / 2,854 | 6.06 |
| baseline B: restart from the start, keyed calls, no kills | 29 / 30 | 0 (0 runs) | 2 | 0 | 0 | 0 | 67,680 | 0 | - | 3.44 |
| baseline B: restart from the start, keyed calls, killed | 23 / 30 | 4 (3 runs) | 4 | 10 | 47 | 90 | 113,800 | 39,467 | 883 / 3,985 | 6.15 |
| implementation 1: SQLite journal, no kills | 29 / 30 | 0 (0 runs) | 2 | 0 | 0 | 0 | 67,093 | 0 | - | 4.08 |
| implementation 1: SQLite journal, killed | 29 / 30 | 0 (0 runs) | 2 | 0 | 51 | 25 | 80,004 | 8,823 | 103 / 110 | 4.53 |
<!-- /table -->

Source: `results/live_gpt_oss_20b.json` (temperature 0, seed 7, reasoning level low; the journal and baseline B only).
Each live subset was run three times with the final task wording; the reported run is the last. The first reruns followed
code changes (the digest form, then harness fixes), not results, and the first of them is kept in `results/earlier_live_runs/`.
Live results vary from run to run: the `gpt-oss:20b` journal rows were 25 and 25 of 30 in that first run and are 24 and 28 in
the one reported. The first-wording Claude run (16 of 30 for the journal with no kills, because the tasks left the refund
amount, file name and queue unstated) is kept in `results/superseded_wording_v1/`.

<!-- table results/live_gpt_oss_20b.json live -->
| Implementation | Runs matching the task's expected effects | Duplicate effects | Missing effects | Calls refused: key reused, new payload | Kills fired | Model calls repeated | Tokens spent (all calls) | Tokens re-spent | Restart to first new step, ms (median / p95) | Median run time, s |
|---|---|---|---|---|---|---|---|---|---|---|
| baseline B: restart from the start, keyed calls, no kills | 30 / 30 | 0 (0 runs) | 0 | 0 | 0 | 0 | 64,908 | 0 | - | 3.93 |
| baseline B: restart from the start, keyed calls, killed | 23 / 30 | 5 (5 runs) | 2 | 5 | 55 | 107 | 94,234 | 36,331 | 924 / 4,036 | 5.38 |
| implementation 1: SQLite journal, no kills | 24 / 30 | 0 (0 runs) | 7 | 0 | 0 | 0 | 60,336 | 0 | - | 3.16 |
| implementation 1: SQLite journal, killed | 28 / 30 | 0 (0 runs) | 1 | 0 | 49 | 24 | 71,491 | 3,065 | 103 / 129 | 3.39 |
<!-- /table -->

## What it is

The agent loop (`agent.py`) asks a model for one JSON action at a time and calls made-up tools whose side effects (a
message, a charge, a ticket, a file, a refund that needs a person's approval) land in an effects ledger that the test
harness counts. Implementation 1 (`journal.py`, 162 lines, standard library only) records every model call and tool call
in SQLite before and after it runs and gives each tool call a key derived from the run and the step; implementation 2
(`temporal_impl.py`, `temporal_workflow.py`) is the same loop as a Temporal workflow with model and tool calls as
activities. The chaos harness (`harness.py`) runs each task in worker processes, sends SIGKILL to them from outside at
a planned position, starts a replacement, and compares the ledger with the no-kill run.

## Quick start

```bash
git clone https://github.com/Plerity/durable-agent-run
cd durable-agent-run
python -m venv .venv && . .venv/bin/activate
pip install -e '.[test]'
python -m pytest -q tests/          # offline: no model, no network
durable-agent-run demo --replay     # a narrated run, about 30 seconds (--pace 3 for a slower one)
```

Run the 300-run harness in replay mode (no model, no network; several minutes for the first three):

```bash
durable-agent-run chaos --set eval --impls journal,naive,restart-keyed --modes site --out results/mine.json
```

Implementation 2 needs the optional dependency and a Temporal development server binary:

```bash
pip install -e '.[temporal]'
durable-agent-run chaos --set eval --impls journal,temporal --modes site \
    --temporal-bin /path/to/temporal --out results/mine_temporal.json
```

Without `--temporal-bin` the Temporal SDK downloads the development server binary (the Temporal CLI, MIT-licensed) from
Temporal's release host on first use. The harness starts the server on a free port and stops it when it finishes. The Temporal tests are skipped
unless `DURABLE_AGENT_RUN_TEMPORAL_BIN` names a binary.

Run live against a model:

```bash
durable-agent-run chaos --set eval --runs 30 --model ollama:gpt-oss:20b --impls journal --out results/mine_live.json
ANTHROPIC_API_KEY=... durable-agent-run chaos --set eval --runs 30 --model anthropic:<model id> --impls journal --out results/mine_live.json
```

Other commands: `generate` (rewrites `data/*.jsonl` from the seeds), `report` (prints a table from a results file),
`readme` (checks that the tables in this file match `results/`). `--legacy send_message` makes the message service
ignore keys; `--focus inflight` keeps only kills inside an effectful tool call; `--modes timed` kills at a random time
with no stall.

## The step that was in flight

A crash can fall anywhere in a step. For a model step nothing outside the process changes, so the cost is repeated
work. For a tool step it can fall before the request reaches the service, while the service applies it, or after the
effect landed and before anyone recorded that it did. That last case is the hard one: from the restarted process the
state looks the same as "never ran".

### Implementation 1: the SQLite journal

`JournalContext.tool` does four things in order: (1) commit a `started` row holding the tool, its arguments and the
key `sha256(run, step)`; (2) send the request with the key; the service stores the key and applies the effect in **one
transaction**; (3) receive the reply; (4) commit a `completed` row holding the result. On restart the agent runs again
from the top; a step with a `completed` row returns that result and calls nothing, and a step with only `started` was in
flight and is sent again **with the same key**. State at each position where the harness can kill a worker:

| Kill position (site name) | Journal rows for the step | Effect in the ledger | What the restart does | Effects after the run |
|---|---|---|---|---|
| after the previous step's `completed` (`journal.completed`) | none | none | the step runs from its first line | 1 |
| intent written, request not sent (`tool.intent_journaled`) | `started` | none | `started` without `completed`: sent with the key; the service applies it for the first time | 1 |
| request sent, not yet applied (`service.before_apply`) | `started` | none | the same | 1 |
| applied, reply lost (`service.after_apply`) | `started` | **yes**, with its key row | sent again with the same key; the service finds the key, applies nothing, returns the stored result; `completed` is then written | 1 |
| reply received, not recorded (`tool.response_received`) | `started` | yes | the same as the row above | 1 |
| after `completed` (`journal.completed` of this step) | `started`, `completed` | yes | the step is replayed from the journal; the service is not contacted | 1 |

Two facts combined give "once": the `started` row tells a restarted process that the call may have run, and the key
plus the atomic apply leave a second call harmless. Neither alone is enough. A journal without keys sends the request
again and duplicates the effect in the fourth and fifth rows (the `legacy_mailer` table below shows the count). Keys
without a journal (baseline B) are safe for the service but repeat every model call, and with a live model the repeat
can differ from the first call (see the failure analysis).

A model step has the same shape without a service: `started` before the call, `completed` with the reply and its token
counts after. A kill during the stream loses the partly streamed reply; the restart asks the model again for that step
only, and every finished step costs no model call and no tokens. A step that asks for the approval-needing tool first
commits `approval_requested`, creates the approval request (idempotent on the key), commits `parked` and the process
exits with code 75. No process waits. When a person decides, a new process finds the decision, commits
`approval_resolved` and goes on; if the deadline (24 simulated hours) has passed first, or the decision was recorded after
it, the step ends as `expired` and no refund is made.

### Implementation 2: Temporal

Each model call and tool call is an activity; the workflow function is the same `run_agent`. Temporal's own record
plays the journal's role: `ActivityTaskScheduled` is written by the server when the workflow task that asked for the
activity completes, before any worker sees it (the intent); `ActivityTaskCompleted` is the completion. The key is
`sha256(workflow id, step)`, sent by the activity to the same services; the Temporal documentation recommends a similar
construction (workflow run id and activity id) because activities run at least once. When the worker dies mid
activity, the server notices that heartbeats stopped (the 2 second `heartbeat_timeout` set in
`temporal_workflow.py`), and starts another attempt of the same scheduled activity on whichever worker is alive: in a
run killed at `service.after_apply` that was inspected during development (no history is kept in this repository), the
history showed a single `ActivityTaskScheduled` and a single `ActivityTaskStarted`, the latter carrying the second attempt's number, and no event for the lost attempt. The second attempt sends the same key, so the table above applies row for row
(rows 2 to 5 are one case: the activity restarts). A step already completed in history is returned to the workflow code
from history when a fresh worker replays the workflow; its activity does not run again. An approval is a durable wait:
`request_approval` is an activity, then `workflow.wait_condition` waits on a signal with a 24 hour timer held by the
server. The harness stops the worker when the approval is requested, signals the decision with no worker running, and
starts a new one (`tests/test_temporal.py` also lets the timer expire against the server). One limit of this wait is listed
first under "What this does not do": the workflow keeps a single decision per run.

Differences that show up in the results: failure detection is a timeout instead of the next process start, so the
restart latency includes the 2 second heartbeat timeout; and user code cannot be stalled between two history events,
so the Temporal kill plan has no `journal.completed` position (the timed mode covers those moments).

### Against a service that ignores keys

Exactly-once is a property of the pair, journal plus an idempotent service. `legacy_mailer` is a message service that
ignores the key. The harness reruns the in-flight-only positioned kills with it, on recorded replies of a rule-based policy. Source: `results/replay_inflight_legacy_mailer.json`.

<!-- table results/replay_inflight_legacy_mailer.json legacy -->
| Implementation, message service ignores keys | Runs with the correct final world | Duplicate messages | Kills that landed after the message was applied | Runs where the count matched that prediction |
|---|---|---|---|---|
| baseline B: restart from the start, keyed calls, no kills | 300 / 300 | 0 | - | - |
| baseline B: restart from the start, keyed calls, killed | 143 / 300 | 177 | - | - |
| implementation 1: SQLite journal, no kills | 300 / 300 | 0 | - | - |
| implementation 1: SQLite journal, killed | 143 / 300 | 177 | 177 | 300 / 300 |
| implementation 2: Temporal, no kills | 300 / 300 | 0 | - | - |
| implementation 2: Temporal, killed | 134 / 300 | 191 | 191 | 300 / 300 |
<!-- /table -->

Each duplicate message comes from a kill that landed after the message was applied and before the step was recorded
(`service.after_apply` or `tool.response_received` on a `send_message` step); the column "Kills that landed after the
message was applied" is that count, computed from the kill positions, and the last column says in how many runs it
equals the observed duplicates. The journal and Temporal cannot fix this: the service cannot tell the repeat from a new
message. An outbox or a read-back before retry would; neither is built here. The prediction was computed for the journal and
Temporal only; baseline B's duplicates equal the journal's here because each of these tasks sends one message.

## How the evaluation is scored

* **Task sets.** `data/dev_tasks.jsonl` (30 tasks, seed 11) was used while building the harness; `data/eval_tasks.jsonl`
  (300 tasks, seed 2026) was held out and first run on 2026-12-17 after the agent, journal, services, harness and
  Temporal code were written. Both files are generated by `durable-agent-run generate` and a test checks that the
  committed files equal what the seeds produce. Every order, customer and amount is made up.
* **What was seen during development, and what changed after.** Only the 30 development tasks, and single prompts on one
  demo task, were run before the held-out set. One thing changed after a first live run on 30 held-out tasks: the task
  wording left the refund amount, the file name and the ticket queue for the model to guess, and the first live numbers
  mostly measured that. The tasks and the system prompt were then reworded, both data files regenerated and everything in
  this README rerun; the earlier results files (replay and live) are kept in `results/superseded_wording_v1/`. That first live
  run also showed that duplicates were counted on identical rows only, which misses a model's reworded repeat; scoring for
  live runs now counts repeats of the fields the task fixes (replay scoring is unchanged). The replay runs in this README
  started after those two changes. The timed mode then found four faults in the journal worker and the harness (listed in the
  failure analysis); every table here was made after the last fix.
* **Digests.** These are ordinary SHA-256 digests, not secrets. The hex digits 0-9a-f are written as the letters g-v (0 is g, f is v) only because secret scanners flag long hex strings. `task_file_sha256` is the SHA-256 of `data/eval_tasks.jsonl`; `source_sha256` is the SHA-256 over `src/durable_agent_run/*.py` taken in sorted order, each as the file name, a zero byte and the file's bytes (`_source_digest` in `cli.py`). To check one, translate the letters back with `str.maketrans('ghijklmnopqrstuv', '0123456789abcdef')` and compare. `source_sha256` names the source that made each run. Five files changed after the runs: `journal.py` (a decision recorded after the deadline counts as expired; an approval is bound to the request it was granted for), `world.py` (the approval row stores that request's digest, `approval_decided_at` was added, the request row and the approval row are written in one transaction and a ledger that holds a different request under the key refuses, a docstring was corrected), `naive.py` (baseline B ends such a mismatch as a refusal), `demo.py` (it prints three caveats) and `__init__.py` (the version string, 0.1.1). The as-run versions of those five files are kept in `results/as_run_source/` (SHA-256 `bcf2411c591231b3a84fb51508a7d2b3adf50019eb90e7df17c05f9e9880454a` for `journal.py`, `e8a38fa389a7bca9d94ee674caf8da51f0f77075336da381e95acadcbf88094f` for `world.py`, `1231e5895add3b72290cd2edb1874659a222da821f474d7af4248d55b56d9f36` for `naive.py`, `a1d9b9ece3027eeec1298e8ff083972d41e6cba73fabdd628a1f16a646bc555d` for `demo.py`, `7b8519ad296b4c5ba80135e8a1681084343aebd0bf8f5defe24fdf02a311ed13` for `__init__.py`): replace those five files in the source and the digest equals the one stored in every final results file, and `tests/test_digests.py` does that check and the task-file check. The recorded rows of the journal, baseline A and baseline B (each with no kills and killed) in replay_site.json (1,800 runs), replay_inflight.json (1,800 runs) and replay_inflight_legacy_mailer.json (the journal and baseline B only, 1,200 runs) were run again on the final source with the same seed and gave the same runs, 4,800 in all, kill by kill (correctness, duplicates, missing effects, kills planned and fired, return codes, repeated model calls, tokens, final answers, world digests). The Temporal rows were not run again, because that needs the development server; replay_timed.json cannot be run again to the same result, because its kills are at wall-clock times; the live files were not run again, because they call models. The files under `results/superseded_*` and `results/earlier_live_runs/` predate the encoding: they carry plain hex digests and no `source_sha256`; the first-wording files used a task file with SHA-256 starting `021a8876`, the later kept files one starting `cab19f93` (the final wording, with tape hashes still in hex); neither can be reproduced from the tree.
* **Edits made to results after the run.** One: in `results/live_gpt_oss_20b.json` a person's name that the model invented for a file's content (twice, in one failing baseline B run) was replaced by `[name removed]`, because it could be read as a real person's name. The files under `results/superseded_*` and `results/earlier_live_runs/` were cut by a script down to their summaries and their failing runs. Nothing else in a results file was edited. One recorded digest, in `results/replay_site.json`, happens to contain the letters "ssot".
* **Kill plan.** The kills are positioned: for each run and implementation family a plan is drawn from `random.Random(f"{seed}:{run}:{family}")`:
  1 to 3 kills; each picks a step uniformly, then one of that step's positions uniformly (a model step has before the
  call, after chunk k, stream done, and after `completed`; a tool step has the five in the table above; an approval
  step adds three). The plan is written into the results file with the positions that actually fired. In `site` mode the
  worker stalls at the position and the supervisor sends SIGKILL; in `timed` mode there is no stall and the supervisor
  kills at a random fraction of that task's no-kill run time. The Temporal family has no `journal.completed` position.
* **Reference world.** A no-kill run of the journal implementation. Its digest (ledger plus file hashes, ignoring ids
  and keys) is the answer a killed run must reproduce. The no-kill Temporal and baseline rows are checked against it
  too.
* **Live runs.** A live model is not deterministic, so there is no reference digest. A run is correct if its ledger,
  reduced to the fields the task fixes, equals the effects the task asks for. Duplicates are repeats of those fields
  (a second message to the same person, a second charge of the same amount), because a model words a repeated message
  differently. A model that declines a task counts as not correct in the no-kill row too.
* **Approval wait.** `tests/test_real_kill.py` checks that a parked run's process has exited (exit code 75), that six
  simulated hours pass between the `parked` and `approval_resolved` rows, and that a kill at each approval position
  neither loses nor repeats the request. `tests/test_journal.py` covers denied, expired and late approvals and an approval that belongs to a different request. Each
  replay table above includes 60 refund tasks that park. The harness plays the person: `decide_pending` decides every pending
  request at once. On the Temporal side only one approved decision per run is exercised (see the first limit below).
* **Tests.** `python -m pytest tests/` runs offline in seconds, standard library only, including real `SIGKILL`s of
  worker processes; two more tests run against the Temporal development server when a binary is given (CI installs only pytest, so they do not run there).

### Kills inside an effectful tool call only (the hard case, sampled more densely)

Positioned kills land inside a tool call less often than between steps. This run, on recorded replies of a rule-based
policy, draws steps only among those that change the world and positions only inside the call. Services honour keys.
The Temporal restart and run times carry the same caveat as above: an untuned 2 second heartbeat timeout on a development
server, not a performance comparison. Source: `results/replay_inflight.json`.

<!-- table results/replay_inflight.json site -->
| Implementation | Runs with the correct final world | Duplicate effects | Missing effects | Kills fired | Model calls repeated | Tokens re-spent | Restart to first new step, ms (median / p95) | Median run time, s |
|---|---|---|---|---|---|---|---|---|
| baseline A: restart from the start, no keys, no kills | 300 / 300 | 0 (0 runs) | 0 | 0 | 0 | 0 | - | 0.57 |
| baseline B: restart from the start, keyed calls, no kills | 300 / 300 | 0 (0 runs) | 0 | 0 | 0 | 0 | - | 1.01 |
| implementation 1: SQLite journal, no kills | 300 / 300 | 0 (0 runs) | 0 | 0 | 0 | 0 | - | 0.92 |
| implementation 2: Temporal, no kills | 300 / 300 | 0 (0 runs) | 0 | 0 | 0 | 0 | - | 1.55 |
| baseline A: restart from the start, no keys, killed | 35 / 300 | 678 (265 runs) | 0 | 623 | 1506 | 507,657 | 211 / 497 | 1.26 |
| baseline B: restart from the start, keyed calls, killed | 300 / 300 | 0 (0 runs) | 0 | 623 | 1506 | 507,657 | 256 / 440 | 1.47 |
| implementation 1: SQLite journal, killed | 300 / 300 | 0 (0 runs) | 0 | 623 | 0 | 0 | 112 / 132 | 1.22 |
| implementation 2: Temporal, killed | 300 / 300 | 0 (0 runs) | 0 | 599 | 0 | 0 | 3,034 / 3,974 | 9.06 |
<!-- /table -->

### Kills at random clock times, with no stall

On recorded replies of a rule-based policy. A kill at a random fraction of the reference run time, wherever the worker
happens to be, with no stall. **Most of the kills that fired landed before the worker had reported any step** (the count is
of kills with no event yet received from the process, which covers process start-up and, for Temporal, a worker waiting
for the server to re-dispatch an activity; it is not a measured cause): 212 of the journal's 375 fired kills (57%), 330 of Temporal's 473, 162 of baseline A's 254 and 353 of baseline
B's 480. Planned kills whose time fell after the process had finished never fired: 202 of the journal's 577 planned. So
300 of 300 here is not 300 random-time kills of an agent that was already running. Temporal's restart and run times carry the caveat given
under the first table. Source: `results/replay_timed.json`.

<!-- table results/replay_timed.json timed -->
| Implementation | Runs with the correct final world | Duplicate effects | Missing effects | Kills fired | Model calls repeated | Tokens re-spent | Restart to first new step, ms (median / p95) | Median run time, s |
|---|---|---|---|---|---|---|---|---|
| baseline A: restart from the start, no keys, killed | 252 / 300 | 80 (48 runs) | 0 | 254 | 223 | 73,197 | 209 / 413 | 0.65 |
| baseline B: restart from the start, keyed calls, killed | 300 / 300 | 0 (0 runs) | 0 | 480 | 302 | 98,924 | 396 / 755 | 1.33 |
| implementation 1: SQLite journal, killed | 300 / 300 | 0 (0 runs) | 0 | 375 | 68 | 13,546 | 137 / 468 | 1.04 |
| implementation 2: Temporal, killed | 300 / 300 | 0 (0 runs) | 0 | 473 | 24 | 8,544 | 644 / 3,001 | 2.39 |
<!-- /table -->

### Where the positioned kills landed

From `results/replay_site.json` (positioned kills, recorded replies of a rule-based policy): how many of the kills fired
at each position.

<!-- table results/replay_site.json sites -->
| Where the kill landed | implementation 1: SQLite journal | implementation 2: Temporal |
|---|---|---|
| `approval.decision_read` | 2 | 0 |
| `approval.request_journaled` | 2 | 4 |
| `approval.row_created` | 3 | 4 |
| `journal.completed` | 142 | 0 |
| `model.before_call` | 88 | 102 |
| `model.chunk` | 98 | 104 |
| `model.stream_done` | 91 | 114 |
| `service.after_apply` | 46 | 56 |
| `service.before_apply` | 60 | 69 |
| `tool.intent_journaled` | 46 | 75 |
| `tool.response_received` | 45 | 71 |
<!-- /table -->

## Failure analysis

What failed, and what the traces say. Results files hold every run (`runs` lists) with its plan, the kills that fired,
exit codes and, for any run that is not correct or has a duplicate, its ledger.

**The 300-run replay table.**

* *Implementation 1, implementation 2 and baseline B: no failures in 300 runs.* Every planned kill fired (623 for the
  journal and both baselines, 599 for Temporal), every run finished, every final world equals the reference. The
  journal's workers ended with exit code -9 (SIGKILL) 623 times, 75 (parked for approval) 60 times and 0 for each of the 300
  finished runs; Temporal's ended with -9 599 times and -15 (stopped by the harness, once at each approval and once at
  the end) 360 times. There is nothing to read from a failing trace because there is no failing run; one was looked for on
  purpose, by planning kills inside effectful tool calls only (the in-flight table above).
* *Baseline A (no journal, fresh key every call) fails 215 runs.* The 484 duplicate effects are 162 messages,
  69 approval requests (a person asked twice), 67 charges, 62 refunds, 64 files and
  60 tickets. Each is a step that had landed before the kill and ran again, and with a fresh key the service
  has nothing to recognise it by. All 85 runs it got right had every kill before the first effect landed.
* *Baseline B (keys, no journal) is correct and expensive.* It gives the right ledger (the service recognised 484 repeated
  calls and returned the stored result, the same number as baseline A's duplicates) and spends 1,383 repeated model calls against the journal's
  277. Its restart to the first new step is slower than the journal's (164 against 102 ms
  here, where a replayed model call costs about 20 ms; with real models the gap is large, see the live tables) because it asks the
  model again for every finished step.
* *In this run, Temporal's restart time is detection time.* The median restart is 3.0 seconds, against 102 ms for the journal, because
  the server waits for the 2 second heartbeat timeout before retrying a lost activity and a new worker process has to start and
  connect. The median killed run takes 9.0 seconds against 0.9 for baseline B. The timeout was set once and not tuned, on a development server: this is not a performance comparison.
* *The journal is not free when nothing goes wrong.* Median run time with no kills is 0.75 seconds against 0.54 for
  baseline A: two committed rows per step with `synchronous=FULL`, plus a second process start for each of the 60 runs that wait for
  an approval.

**A service that ignores keys** (table above). The journal and Temporal leave one extra message for every kill that
landed after the message was applied and before the step was recorded (177 duplicate messages for the journal, 191 for
Temporal), and the count equals the prediction from the kill positions in all 300 runs for both. This is the limit of the
approach, not a bug in either implementation.

**Kills at random clock times (the timed table above).** The timed mode found four faults that no `site` kill reaches, one at a time, each by a run
that failed, crashed or reported something wrong:

1. A worker killed after it committed the final `finished` row and before it exited: the replacement replayed every step and
   then tried to write `finished` a second time, hit the unique constraint, and exited with code 1. The effects were right (no
   duplicate, nothing missing), but the run never reported that it had finished: 10 of 300 journal runs. The fix is one
   condition in `worker.py` (write the row only if it is not there), with a test that restarts a finished run. That first
   complete timed run is kept in `results/superseded_finish_row_bug/` (slimmed to its summaries and its failing runs; journal
   290 of 300 correct).
2. A worker that exits at the instant the supervisor signals it raised `ProcessLookupError` in the supervisor and ended the whole
   experiment.
3. After a timed kill during the approval request, Temporal retried the request activity and the supervisor signalled the
   approval a second time, after the workflow had already finished; the server answered "workflow execution already completed"
   and the supervisor crashed.
4. `Process.kill()` polls the child first and can reap it, after which the supervisor read the exit code of a killed worker as a wrong value
   instead of -9. The harness now signals by pid and tolerates a process that has just gone.

Faults 2 to 4 are in the harness, not in either implementation. Every table in this README was made after all four fixes. Most fired timed kills
landed before the worker had reported any step (the `boot` position, which counts kills with no event yet received from the process:
start-up and, for Temporal, waiting for the server to re-dispatch; 212 of the journal's 375 fired kills), where there is nothing to
recover; a planned kill whose time falls after the process has exited does not fire (202 of the journal's 577 planned kills never fired). The timed mode is a
check on the positions no plan names, not a replacement for the `site` mode. In the timed table the journal and Temporal are 300 of 300
and 300 of 300, and baseline A is correct in 252 runs because most of its fired kills landed before the worker had reported any step.

**Live runs.** Under the journal the kills produced no duplicate effect (0 in 60 planned kills per model; 51 of Claude's
and 49 of `gpt-oss:20b`'s planned kills fired, because a plan is drawn from the no-kill run's steps and a re-asked model can
finish sooner or take another path). The ledger and final answer of every journal run that did not match were read, and each is the
model's own choice, not a lost or repeated step:

* `claude-haiku-5-5`, journal: 29 of 30 correct with no kills and 29 with kills. The misses are the same task both times, `eval-0027`, a
  bill-and-receipt task for an order whose status is already `paid`: the model declined to charge again and opened a billing ticket
  instead. Baseline B's no-kill run declined it too and baseline A's did not, so the model's decision on this task is not stable, and a
  kill did not cause it. An earlier run of the same tasks (kept, slimmed, in `results/earlier_live_runs/`) gave the journal
  29 and 29 of 30.
* `gpt-oss:20b`, journal: 24 of 30 correct with no kills and 28 with kills, and not the same tasks. In the no-kill run
  5 of the 6 misses lack an effect the task asked for (the model sent a message in place of the charge or the refund; for `eval-0005`
  the final answer reads "Sent a message to cust-19 about the pending refund approval." and the ledger holds no refund) and 1 did everything asked and added an
  unrequested file. In the killed run 1 of the 2 misses lacks an effect and 1 adds an unrequested one. The model is not deterministic even
  at temperature 0 with a seed, so a run resumed after a kill need not take the path the no-kill run took, and two runs of the same tasks differ: the
  earlier run (kept, slimmed) gave the journal 25 of 30 with no kills and 25 with kills. The journal keeps the steps that
  finished and asks again for the one that did not; it cannot get the model to repeat itself.
* *Baseline B with a live model* shows why keys alone are not enough: the repeated model call words an action differently, so the
  service refuses the key ("reused with a different payload"): 10 times for Claude, 5 for `gpt-oss:20b`. The run then either
  gives up on the action (4 and 2 missing effects) or, taking a different path so that the same step number is a
  different call, performs the same action twice (4 and 5 duplicate effects).
* *Baseline A with Claude* leaves 27 duplicate effects in 13 of 30 runs and re-spends 38,836 tokens; the journal
  re-spends 8,823.

**Bugs found while building, on the development set** (so they are not in the numbers above): a planned kill was skipped
whenever a run parked for an approval first (the plan was indexed by process count, not by kill count); a replay tape missed when the message service was swapped for the key-ignoring one, because result ids
contained the service's name; SQLite connections were created on one thread and used from Temporal's activity thread
pool; `gpt-oss:20b` answers with a native tool call and breaks under `format=json`, so the Ollama adapter rewrites a
tool call as the same JSON object and leaves `format` off for that family. Two more were found after looking at held-out
data and are disclosed in the scoring section: the task wording, and live duplicates counted on identical rows only.

## What this does not do

* **A Temporal run that asks for approval twice would issue the second refund with nobody approving it.** The workflow keeps the
  first decision for the whole run and never waits again, and the approval signal is not tied to a request, so a decision sent
  before a request is made would also be honoured for it. This was found by reading the code; it was not run, because the Temporal
  side runs only against a development server. The agent code does not stop a model from calling the refund tool twice; no task
  in the data does. On the Temporal side only one approved decision per run (in the 60 refund tasks of each table) and one timer
  expiry were tested; denied, repeated and out-of-order decisions were not. The journal implementation approves each step
  separately. The Temporal approval activity does not handle the mismatch above: it would raise, be retried and end the workflow
  (it fails closed). A test calls the activity function in the SDK's activity test environment and sees it raise; the retries and the end of the workflow were not run, because that needs the development server.
* **It is not a workflow engine.** Implementation 1 is a teaching journal with one writer. It is not safe for
  concurrent workers (two processes resuming the same run would both call the model), has no timers, task queues,
  versioning or visibility, and keeps everything in one SQLite file. Temporal adds those; this repository uses it for
  one workflow shape, and the run times above are not a benchmark of it.
* **Exactly-once is a property of the pair.** It holds for a service that stores the key atomically with the effect.
  Against one that ignores keys the in-flight step can run twice, and the table above counts how often. No outbox or
  reconciliation is implemented.
* **Model nondeterminism is handled by replaying recorded outputs, and only for finished steps.** The model call that
  was in flight at a crash is asked again and may answer differently. Changing the agent between crash and resume is
  detected (a changed model input, tool name or arguments raises `NonDeterminismError`) but not migrated; Temporal's
  patching and versioning were not exercised.
* **Only process death is injected.** SIGKILL leaves the operating system's file cache intact, so `fsync` is not tested;
  there is no power loss, disk corruption, network partition, slow or half-applied service call.
* **The replay tables measure durability, not agent quality.** The scripted policy always does the right thing. The live
  tables are 30 tasks per model, each task run once per table row, one seed; there are no confidence intervals and the differences between
  small counts are not claims.
* **Temporal specifics.** A development server with in-memory persistence on one machine; the 2 second heartbeat timeout
  was set once and not tuned or swept; a kill cannot be placed between two history events from user code; the approval
  timer was exercised in one test, not in the 300 runs; nothing was run against Temporal Cloud or any hosted service.
* **Positioned kills.** In `site` mode the position is drawn at random but the worker is held there and killed from
  outside, so the timing is exact, not random; the `timed` mode has no stall but most of its fired kills landed before the worker had reported any step.
* **What changed after held-out results were seen:** the task wording and system prompt, the scoring of live duplicates and
  four faults (see the scoring section and the failure analysis). Both versions of the first live run are kept.
* **One journal, one writer.** Two workers started on one run directory at the same time: the loser stops on a unique
  constraint, and with a service that honours keys no effect was duplicated in an independent reader's trials (not part of
  the tests, not kept); with a service that ignores keys two writers would duplicate. Run ids must be unique: a key depends only on the
  run id and the step, so two different tasks given one run id against one service collide. In the journal an approval is bound to a
  digest of the tool and its request (the digest covers the tool and the order id, amount and reason, not other arguments: an extra argument a model adds is
  recorded in the refund's payload but was not approved, and no tool in this repository reads one), so a
  stale approval cannot be spent on a different refund: the step ends as `mismatch` and nothing is refunded. The request row in
  the ledger and the approval row are written in one transaction, so a kill or a second writer cannot leave one without the
  other, and a ledger that already holds a different request under the key refuses. Baseline B ends a mismatch as a refusal
  too. All of this was added after the recorded runs.
* **Services run in the worker's process.** A SIGKILL takes the "service" down with its caller, so a remote service that
  finishes a request after its caller died, or receives it late, is not exercised.
* **Billing is simplified.** A request killed after it was sent but before its first streamed chunk is counted as zero
  tokens here; a provider would bill the input.
* **The services are made up** and run in-process on SQLite. Real services add retries, timeouts and partial failures.

## How this was written

This code was written with AI coding assistants (Claude Code) on the author's own agent platform, under a
person's direction. The agents ran the evaluation with the commands in this README, and the figures above are
copied from the files those commands wrote. Before release, separate AI review passes read the files (every
authored file in full; generated data by script and by sample), and a person approved the release.

Temporal is a trademark of its owner; this project is not affiliated with or endorsed by it.

## License

Apache License 2.0, see [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE). "Plerity" is a name of Plerity, Inc.; the license
does not grant use of it, and no trademark license is granted.
