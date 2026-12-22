# Changelog

## 2.4 — 2026-12-19

Every booking says what it is: a name, the model it runs, and which containers are its own. Unfinished work is announced
outside gpub, not only inside it.

- **Job names are required**, with a grace period. A booking with no `job_name` is still accepted during the grace
  period: it is listed under a derived name and raises one yellow `JOB_NAME_MISSING` signal to its owner. Set
  `GPUB_JOB_NAME_REQUIRED_FROM=YYYY-MM-DD` on the coordinator to refuse unnamed bookings from that day (the signal quotes
  the date until then), or `GPUB_REQUIRE_JOB_NAME=1` to refuse them at once (HTTP 422). Queue requests already carry a
  name; recurrences take their template's. `gpub book/run --job-name NAME`.
- **Model.** `--model NAME` on `book`, `run` and `submit` (`model` in the request body, or `job.model`). Optional: a
  job with no model says "none declared". Shown as `[job-name · model]` in `gpub status` and `gpub ls`, returned by
  `/status` and `/bookings`, and given to the job as `GPUB_MODEL` (with `GPUB_JOB_NAME`).
- **Group roles and health.** A group booking's rows are `group`, `driver` (the member that runs the job) and `member`;
  the group row and passive members point at the driver (`driver_booking_id`). `/status` gives each active row a
  `health` (`ok`, `hold`, `down`, `pending`), and a group row or passive member reports its driver's, so a reader never
  calls a healthy group down.
- **Squatter detection knows the job's containers.** `--container NAME` (repeatable; `containers` in the body): a GPU
  process inside a container the booking named is the job, not a squatter, on every member of a group. A process that
  left the job's session but is still its descendant is the job too. `--own-started-in-slot` on the agent (off by default)
  also excuses anything started after the slot began.
- **Outside notifier.** With `GPUB_NOTIFY_CMD` set on the coordinator, each new signal whose type is in
  `GPUB_NOTIFY_TYPES` (default `FOLLOWUP_OPEN,FOLLOWUP_REBOOKED`) is handed to that command once, as one JSON object on
  stdin (no shell). Exit 0 marks it sent; a failing command is retried five times. Signals older than 24 hours are never
  sent, so switching it on does not replay history.
- A rebook keeps the job name, model and containers of the work it continues.
- A job booked with `--done-check` on a GPU whose agent is too old to run it no longer passes as finished on exit 0: it
  opens a follow-up that says the check was not run (and is not re-queued blindly).
- `GPUB_STATUS_ALIASES="old_key=new_key,..."` on the coordinator: each `/status` resource entry also carries `old_key`,
  for readers written against an earlier coordinator's field names.
- New: `sql/migration_07_named_jobs.sql`, `sql/migration_08_model_containers.sql` (both additive, safe to re-run),
  `gpub/health.py`, `tests/test_named.py`.
- Upgrade: apply migrations 07 and 08, restart the coordinator, then the agents. Older agents and clients keep working
  with a 2.4 coordinator during the grace period: their bookings get derived names and the signal above; an older agent
  ignores `containers`, so it flags as before.
- Versions: `gpub-coordinator 2.4`, `gpub-agent 2.4`. New gate: named (63 checks).

## 2.3 — 2026-12-19

Follow-ups: a job that did not finish can no longer pass for one that did.

- Every job end that is not a clean finish opens a **follow-up** (`cut_off`, `more_work`, `done_check`, `failed`, `lost`)
  that stays in `gpub followups`, at the top of `gpub status` and at the top of `/report` until a later attempt finishes
  the work or a person resolves it (`gpub followups --resolve ID --note ...`, recorded with who and why).
- `--rebook N` on `book` / `submit`: unfinished work re-queues itself (same command, GPU or group, length, priority), at
  most N times; `--rebook-on KINDS` (default `cut_off,more_work,done_check`). Queue requests waiting on the cut-off one
  wait for its rebook instead of being skipped.
- `--done-check CMD`: a quick command the agent runs after a clean exit; non-zero means the work is not complete.
- Exit code 75 means "stopped at a checkpoint, run me again". A job that catches the slot-end SIGTERM and exits 0 counts
  as cut off unless its done-check passes.
- A job whose booking ended long ago with no exit report opens a `lost` follow-up (once).
- New: `sql/migration_06_followups.sql` (additive, append-only, audited), `GET /followups`, `POST /followups/{id}/resolve`,
  signals `FOLLOWUP_OPEN` (red) / `FOLLOWUP_REBOOKED` (yellow) / `FOLLOWUP_RESOLVED` (green), `tests/test_followups.py`.
- Upgrade: apply migration 06 (`psql -d gpub -f sql/migration_06_followups.sql`; additive, safe to re-run), restart the
  coordinator, then the agents. A 2.1 or 2.2 agent still works with a 2.3 coordinator; it just never reports done-checks or slot-end terms, so
  a job it stops at slot end is classified by its exit code (143 / -15 = cut off).
- Versions: `gpub-coordinator 2.3`, `gpub-agent 2.3`. New gate: followups (34 checks).

## 2.2 — 2026-12-17

Each GPU says what it has; a queued job says what it needs. `--gpu any` now means "any GPU that can run this".

- **Capabilities.** The host agent reports what its GPU has every `--caps-every` seconds (default 300): `ollama` and
  `ollama:<model>` for each model in local Ollama (`:latest` dropped), `<PREFIX>/<name>` for each subfolder of a
  `--cap-dir PREFIX=DIR`, and each `--cap NAME`. Admins can add fixed entries in `resources.caps`. Migration 05 (additive).
- **`gpub submit --needs CAP[,CAP]`** (repeatable; `needs` in `POST /queue`, at most 20). The queue only places the job
  on a GPU with every entry. Unmet needs hold no place in line, so they never idle a GPU; the wait reason names each GPU
  and what it lacks. A group needs every member to have every entry. A silent agent's list does not count.
- **`gpub caps [--gpu X]`**, a `has` line in `gpub status`, `caps`/`caps_note` in `GET /status`, `gpub queue --needs`.
- **`gpub free --needs ...`** (`needs=` on `GET /free`) leaves out GPUs that lack one and lists why.
- **Horizon 14 → 21 days**: recurring bookings are written 21 days ahead, and `gpub free` searches up to 21 days.
- Agent 2.1.2 fix folded in: Ollama is unloaded once per exclusive booking, not on every poll for the whole slot
  (it kept unloading the model the booking itself had loaded).
- Compatible both ways: a 2.1 agent reports no list (requests without `--needs` behave as before); a 2.1 CLI keeps working.
- Versions: `gpub-coordinator 2.2`, `gpub-agent 2.2`. New gate: caps (24 checks).


## 2.1.2 — 2026-12-08

- Agent: the Ollama yield before an exclusive slot now happens once per booking, the first time the slot is within
  `--unload-lead`. Up to 2.1.1 it ran on every poll for the whole slot, so a model the booking's own job loaded was
  unloaded again every poll interval. Regression check T8b in `tests/test_agent.py`.
- Versions: `gpub-agent 2.1.2` (coordinator, CLI and schema unchanged; restart the agents to pick it up).

## 2.1.1 — 2026-12-02

Fixes from a code review of 2.0/2.1 (13 findings; each has a regression test).

- Cancel vs placement race: a request cancelled while a tick was placing it could still run, or show `cancelled` while
  its booking ran. Both updates now require `state='queued'`; the loser gets 409 or rolls its booking back.
- Junk telemetry (`"temp_c": "hot"`) no longer crashes the tick; the request waits with "bad ... reading". A failing
  queue pass can no longer stop bookings from starting and ending.
- `--all-members`: no rank releases on exit (the driver finishing first killed the other ranks); the coordinator releases
  the group once every rank exited, or one failed.
- A placed request whose booking ended with the agent gone resolves `failed` instead of blocking its chain forever.
- `gpub free`: later windows start on the next whole minute (the printed `--at` line could land inside the booking that
  ends there); `--shared 20G` puts `--shared 20G` in the book line; a group with a disabled member is skipped; the horizon
  is capped at 14 days (recurring bookings are expanded that far); local times use the real zone across DST.
- Agent: on a discrete GPU, `mem_avail_gb` is free VRAM, not host RAM (unified memory still reports MemAvailable).
- `mesh_to_sql`: gates are always written (removing them turns them off); `true`/`false` rejected as gate values.
- `GET /queue|/jobs|/signals?limit=-1` no longer 500.
- `gpub free` "queued ahead": a request for a pair now counts against each of its members, and member requests against the pair.
- Versions: `gpub-coordinator 2.1.1`, `gpub-agent 2.1.1`. Gates: queue 53, free 36 (178 checks in all).

## 2.1 — 2026-12-02

Know when the next block is free before you book it.

- **`gpub free [--gpu any|X|group] [--for 2h] [--within 2d] [-n 3] [--shared]`** and `GET /free`. Lists the next open
  windows long enough for the job on each GPU (a group needs every member free), says which GPU opens first, and prints
  the `gpub book --at ...` line that takes it. Read-only: it books nothing.
- Each GPU also shows how many queued requests would take its next opening first, and a start gate (heat, settle,
  memory, silent agent) that would hold a job right now even though the calendar is open.
- `/report` gains "Next free 1-hour block" per GPU.
- New gate `tests/test_free.py` (F1–F8) in `run_all.py`. `gpub-coordinator 2.1` (no schema change; agent unchanged).

## 2.0 — 2026-12-01

The work queue: GPUB now schedules a rolling series of jobs, not only time slots. It carries over the rules of `gpubook`,
the single-site queue it replaces.

- **`gpub submit` / `gpub queue` / `gpub dequeue`** and `POST /queue`, `GET /queue`, `POST /queue/{id}/cancel`.
  A queued request is turned into an ordinary exclusive booking starting now when it may start, so every v1 guarantee
  (EXCLUDE constraint, capacity trigger, leases, host-agent jobs, extensions, release on exit) applies unchanged.
- **Strict order.** Requests are taken by priority, then age; a request never takes a GPU an earlier waiting request wants.
- **Job chains.** `--after-ok` (start after these succeed; one failing skips the request and, in turn, its dependants)
  and `--after-end` (start after these end, however they end).
- **`--gpu any`.** The first free GPU in the pool set by `resources.any_order`.
- **Start gates per resource** (all off by default): `max_temp_c` (no start at or above it), `settle_s` (quiet time after a
  job starts there), `reserve_gb` (measured free memory minus this must cover `--need`). A gated GPU whose agent is silent
  takes no queued work.
- **Measured memory.** The agent reports `MemAvailable` as `gpu.mem_avail_gb`; on unified-memory machines (GB10) that is
  what says whether a job fits beside a resident model.
- **Multi-node jobs on a group.** `--all-members` runs the job on every member with `GPUB_RANK`, `GPUB_WORLD_SIZE` and
  `GPUB_MASTER_ADDR`; only the driver member releases the group when its job exits.
- `mesh.json` resources take `"gates": {...}` and `"any_order"`; `examples/mesh.two-sparks.json`.
- Status page, `/report` and `/status` show the queue with the reason each request is waiting.
- `sql/migration_03_queue.sql` (additive; `initdb` applies it). New gate `tests/test_queue.py` (Q1–Q13) in `run_all.py`.
- Versions: `gpub-coordinator 2.0`, `gpub-agent 2.0`.

Upgrading a v1 install: stop the coordinator, `python gpub/coordinator.py --db gpub initdb` (idempotent; adds the queue
table and resource columns, seeds nothing new over existing rows), restart the coordinator and the agents. Nothing else
changes until you set gates or submit to the queue.

## 1.0

First release: bookings with Postgres-enforced conflicts, RRULE recurrences, leases and heartbeats, host agents that run
jobs, group ("pair") resources, signals, the status page and gpubdash.
