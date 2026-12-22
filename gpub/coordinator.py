#!/usr/bin/env python3
"""coordinator.py — GPUB (GPU Booker) coordinator: one small FastAPI service in front of a Postgres ledger.

  coordinator.py initdb   [--db gpub] [--hosts hosts.json] [--lock-path PATH]   create db + schema + migrations + seed
  coordinator.py register <machine> --ip <machine's private IP> [--os linux] [--db gpub]   issue a token (printed ONCE)
  coordinator.py serve    [--db gpub] [--bind 127.0.0.1] [--port 8766] [--tick 10]

Host agent contract:
  GET  /agents/{resource}/plan      (host agent) 7-day plan incl. full job payloads + resource row -> the agent's local cache
  POST /agents/{resource}/report    (host agent) telemetry sample (nvidia-smi fields that exist; N/A -> null) + Ollama state
  POST /bookings/{id}/job           (host agent) job started/exited -> jobs table + JOB_* signals
  POST /bookings/{id}/extend        (owner or host agent) +N min while a job is still running; the DB decides
  POST /signals                     (any machine) emit an allow-listed signal (SQUATTER_DETECTED, OLLAMA_UNLOADED, ...)
  heartbeat/release accept the resource's HOST machine as well as the owner (the agent acts for the slot it runs).
  Public GET /bookings redacts job.env VALUES (keys only); the full job goes to the host agent alone.
  Coordinator flags AGENT_DOWN / AGENT_UP from telemetry age.  Still soft: this process never kills anything.

Group ("pair") resources: resources.members marks a group; booking it inserts one exclusive member booking per member in
the same transaction (the job rides on the DRIVER member = the member hosted by the group's host_machine, so host agents
are unchanged); release/expiry/slot-end/cancel/extend act on the whole group; a taken member slot refuses the group outright.

Follow-ups (2.3, migration_06): every job end that is not a clean finish (cut off at slot end, exit 75, a failing
job.done_check, any other non-zero exit, or no exit ever reported) opens one follow-up that stays listed until a later
attempt finishes the work or a person resolves it. job.rebook = N re-queues unfinished work automatically, at most N times.

Work queue (v2, migration_03): POST /queue takes work that should run as soon as it is safe rather than at a set time.
Each tick, queued requests are taken strictly in order (priority, then first queued); a request never jumps ahead of an
earlier one that wants the same GPU. It is placed (= an ordinary booking starting now) only when:
  * its --after-ok requests all succeeded (one failing skips it) and its --after-end requests have ended;
  * target 'any' = the first free GPU in the resources.any_order pool; a group target needs every member;
  * no queued job is already running on that GPU and nothing booked overlaps [now, now + duration);
  * the start gates of each GPU pass: temperature under resources.max_temp_c, resources.settle_s since the last job
    started there, and MEASURED free memory (agent-reported MemAvailable) minus resources.reserve_gb covers need_gb.
Gates are off when their column is NULL/0, so a v1 mesh behaves as before. A request waiting on a dependency holds no
place in line. job.all_members=true on a group runs the job on every member with GPUB_RANK/GPUB_WORLD_SIZE/GPUB_MASTER_ADDR.

Purpose: a few GPUs, pre-scheduled, so bots/tools/LLM agents/renderers run back to back instead of colliding.
Design defaults:
  1. Optional external lockfile wrap: when a booking on a resource with gpu_lock_path goes active the coordinator takes
     that lockfile on the holder's behalf (JSON body, O_EXCL, coordinator pid) and releases it with the lease. A lock
     held by a legacy tool delays the slot (SLOT_DELAYED) — it never bumps it.
  2. Signals live here (stream + acks).
  3. Enforcement is soft/advisory only.  This process never kills anything.

The DATABASE prevents conflicts (EXCLUDE constraint + capacity trigger).  This API just translates errors.
Identity: Bearer token -> machine row, AND request source IP must equal that machine's registered IP (tailnet_ip column).
Nothing is ever deleted; DELETE is trigger-blocked in the schema.
"""

import argparse, asyncio, datetime as dt, hashlib, json, logging, os, re, secrets, socket, subprocess, sys, time
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

import psycopg
from psycopg import errors as pgerr
from psycopg.rows import dict_row
from psycopg.types.range import Range
from fastapi import FastAPI, HTTPException, Request, Depends, Query
from fastapi.responses import PlainTextResponse, HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

HERE = Path(__file__).resolve().parent
SQL_DIR = HERE.parent / "sql"
SCHEMA = SQL_DIR / "schema.sql"
MIGRATIONS = [SQL_DIR / "migration_01_agents.sql", SQL_DIR / "migration_02_pairs.sql",
              SQL_DIR / "migration_03_queue.sql", SQL_DIR / "migration_05_caps.sql",
              SQL_DIR / "migration_06_followups.sql", SQL_DIR / "migration_07_named_jobs.sql",
              SQL_DIR / "migration_08_model_containers.sql"]   # applied after SCHEMA, in order
              # (migration_04_audit_chain.sql is applied by hand where wanted; nothing here depends on it)
LOCK_MAX_HOLD_H = 6.0            # stale-lock age; must match the max-hold rule of any legacy tool sharing the lockfile
PRIORITY_RANK = {"critical": 0, "sweep": 1, "interactive": 2, "background": 3}
VERSION = "gpub-coordinator 2.4"
import importlib.util as _ilu
_hs = _ilu.spec_from_file_location("gpub_health", HERE / "health.py"); H = _ilu.module_from_spec(_hs); _hs.loader.exec_module(H)   # pure rules, no I/O
AGENT_STALE_S = float(os.environ.get("GPUB_AGENT_STALE_S", "300"))   # telemetry older than this -> AGENT_DOWN (yellow); env only for the gate fixture
AGENT_SIGNAL_TYPES = {"SQUATTER_DETECTED", "OLLAMA_UNLOADED", "COORDINATOR_DEGRADED", "JOB_OVERRUN", "JOB_SLOT_END_TERM",
                      "CLOCK_SKEW", "AGENT_UP", "AGENT_NOTE", "LANE_BLOCKED"}
# GPUB_STATUS_ALIASES="old_key=new_key,...": each /status resource entry also carries old_key with new_key's value, so a
# reader written against an earlier coordinator's field names does not break on upgrade. Unknown new_keys are ignored.
STATUS_ALIASES = dict(kv.split("=", 1) for kv in os.environ.get("GPUB_STATUS_ALIASES", "").replace(" ", "").split(",") if "=" in kv)
EXTEND_MAX_MIN = 240             # one extension request may not exceed this
HORIZON_DAYS = 21                # recurring bookings are written this far ahead; `free` searches no further (2.1.1: 14)
NEED_MAX = 20                    # entries per queue request's needs

log = logging.getLogger("gpub")


# ------------------------------------------------------------------ db helpers
def connect(db: str) -> psycopg.Connection:
    return psycopg.connect(f"dbname={db}", row_factory=dict_row, autocommit=False)


def ensure_db(db: str) -> None:
    with psycopg.connect("dbname=postgres", autocommit=True) as c:
        exists = c.execute("SELECT 1 FROM pg_database WHERE datname=%s", (db,)).fetchone()
        if not exists:
            c.execute(f'CREATE DATABASE "{db}"')
            print(f"[initdb] created database {db}")
        else:
            print(f"[initdb] database {db} exists")


def apply_schema(db: str) -> None:
    with connect(db) as c:
        c.execute(SCHEMA.read_text())
        for m in MIGRATIONS:
            c.execute(m.read_text())
        c.commit()
    print(f"[initdb] schema applied from {SCHEMA.name} + {', '.join(m.name for m in MIGRATIONS)}")


def seed(db: str, hosts_path: Optional[Path], lock_path: Optional[str]) -> None:
    """Seed the example resources + machines, optionally enriched from a hosts file (see examples/hosts.example.json).
    Idempotent, additive only. Edit these lists (or add rows with SQL, see examples/) to describe your own hardware."""
    hosts = json.loads(hosts_path.read_text())["hosts"] if hosts_path and hosts_path.exists() else []
    by_key = {h["key"]: h for h in hosts}
    machines = [  # (machine name, key in the hosts file)
        ("headnode", "headnode"), ("workstation", "workstation"), ("rtxbox", "rtxbox"), ("spark-a", "spark-a"),
    ]
    resources = [
        ("rtxbox-5090", "rtxbox", "NVIDIA GeForce RTX 5090", 32, lock_path,
         "32 GB VRAM. If the host is WSL2 (not native Linux), per-process GPU attribution is not available from WSL."),
        ("spark-a-gb10", "spark-a", "NVIDIA GB10 (DGX Spark)", 110, None,
         "Unified ~121 GB; nvidia-smi reports memory N/A. 110 GB budget leaves OS headroom. Configured, not measured."),
    ]
    with connect(db) as c:
        for m, key in machines:
            h = by_key.get(key, {})
            c.execute(
                """INSERT INTO machines (machine, tailnet_name, tailnet_ip, os)
                   VALUES (%s, %s, %s, %s)
                   ON CONFLICT (machine) DO UPDATE SET tailnet_name = EXCLUDED.tailnet_name,
                        tailnet_ip = COALESCE(EXCLUDED.tailnet_ip, machines.tailnet_ip)""",
                (m, h.get("tailnet_name"), h.get("tailnet_ip"), (h.get("runtime") or h.get("role") or "")[:60]),
            )
        for rid, host, model, cap, lock, notes in resources:
            c.execute(
                """INSERT INTO resources (resource_id, host_machine, model, capacity_gb, gpu_lock_path, notes)
                   VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (resource_id) DO NOTHING""",
                (rid, host, model, cap, lock, notes),
            )
        c.commit()
    print(f"[initdb] seeded {len(machines)} machines, {len(resources)} resources")


def register(db: str, machine: str, ip: Optional[str], os_name: Optional[str]) -> str:
    token = "gpub_" + secrets.token_urlsafe(32)
    h = hashlib.sha256(token.encode()).hexdigest()
    with connect(db) as c:
        c.execute(
            """INSERT INTO machines (machine, tailnet_ip, os, token_hash) VALUES (%s, %s, %s, %s)
               ON CONFLICT (machine) DO UPDATE SET token_hash = EXCLUDED.token_hash,
                    tailnet_ip = COALESCE(EXCLUDED.tailnet_ip, machines.tailnet_ip),
                    os = COALESCE(EXCLUDED.os, machines.os)""",
            (machine, ip, os_name, h),
        )
        c.commit()
    return token


# ------------------------------------------------------------------ optional external lockfile wrap
def _lock_read(path: str) -> Optional[dict]:
    try:
        return json.loads(Path(path).read_text())
    except Exception:
        return None


def _lock_age_h(info: dict) -> float:
    try:
        t = dt.datetime.fromisoformat(info["started"])
        return (dt.datetime.now() - t).total_seconds() / 3600.0
    except Exception:
        return 1e9


def lock_holder_name(booking_id: int) -> str:
    return f"gpub:{booking_id}"


def lock_acquire(path: str, holder: str, note: str) -> tuple[bool, Optional[dict]]:
    """Non-blocking lockfile acquire (JSON body, O_EXCL) with the coordinator's own pid as the recorded pid.
    Returns (acquired, blocking_info). Reclaims only STALE (>6h) locks, never a live foreign holder."""
    info = _lock_read(path)
    if info and info.get("holder") == holder:
        return True, None
    if info and _lock_age_h(info) > LOCK_MAX_HOLD_H:
        log.warning("gpu_lock: reclaiming STALE lock from %r (%.1fh)", info.get("holder"), _lock_age_h(info))
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        info = None
    if info:
        return False, info
    payload = json.dumps({
        "holder": holder, "host": socket.gethostname(), "pid": os.getpid(),
        "started": dt.datetime.now().isoformat(timespec="seconds"), "note": note,
    })
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        os.write(fd, payload.encode())
        os.close(fd)
        return True, None
    except FileExistsError:
        return False, _lock_read(path)


def lock_release(path: str, holder: str) -> bool:
    """Stricter than the legacy release: only remove a lock WE hold."""
    info = _lock_read(path)
    if not info:
        return True
    if info.get("holder") != holder:
        log.warning("gpu_lock: NOT releasing lock held by %r (we are %r)", info.get("holder"), holder)
        return False
    try:
        os.remove(path)
    except FileNotFoundError:
        pass
    return True


# ------------------------------------------------------------------ signals
def emit(c: psycopg.Connection, *, type_: str, severity: str, message: str, from_machine: str = "coordinator",
         to: Optional[list[str]] = None, resource_id: Optional[str] = None, booking_id: Optional[int] = None,
         ack_required: bool = False) -> str:
    n = c.execute("SELECT nextval('signal_seq') AS n").fetchone()["n"]
    sid = f"DS-{dt.datetime.now(dt.UTC).year}-{n:06d}"
    c.execute(
        """INSERT INTO signals (signal_id, from_machine, to_machines, type, severity, resource_id, booking_id,
                                message, ack_required) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (sid, from_machine, to or ["*"], type_, severity, resource_id, booking_id, message, ack_required),
    )
    log.info("signal %s %s %s: %s", sid, severity.upper(), type_, message)
    return sid


def signal_exists(c, type_: str, booking_id: int) -> bool:
    return c.execute("SELECT 1 FROM signals WHERE type=%s AND booking_id=%s LIMIT 1",
                     (type_, booking_id)).fetchone() is not None


# ------------------------------------------------------------------ scheduler loop
def rrule_expand(c: psycopg.Connection, horizon_days: int = HORIZON_DAYS) -> None:
    """Materialise occurrences of 'template' bookings into child 'booked' rows, in the owner's tz."""
    from dateutil.rrule import rrulestr
    now = dt.datetime.now(dt.UTC)
    horizon = now + dt.timedelta(days=horizon_days)
    for t in c.execute("SELECT * FROM bookings WHERE state='template'").fetchall():
        tres = c.execute("SELECT * FROM resources WHERE resource_id=%s", (t["resource_id"],)).fetchone() or {}
        try:
            tz = ZoneInfo(t["tz"])
        except Exception:
            tz = dt.UTC
        slot: Range = t["slot"]
        start_local = slot.lower.astimezone(tz)
        dur = slot.upper - slot.lower
        try:
            rule = rrulestr(t["rrule"], dtstart=start_local.replace(tzinfo=None))
        except Exception as e:
            log.error("template %s has bad rrule %r: %s", t["id"], t["rrule"], e)
            continue
        for occ in rule.between(now.astimezone(tz).replace(tzinfo=None) - dt.timedelta(minutes=1),
                                horizon.astimezone(tz).replace(tzinfo=None), inc=True):
            occ_utc = occ.replace(tzinfo=tz).astimezone(dt.UTC)    # wall-clock in tz -> UTC: DST-correct
            if c.execute("SELECT 1 FROM bookings WHERE parent_id=%s AND lower(slot)=%s",
                         (t["id"], occ_utc)).fetchone():
                continue
            try:
                with c.transaction():
                    c.execute("SELECT set_config('gpub.actor', 'coordinator', true)")
                    occ = c.execute(
                        """INSERT INTO bookings (resource_id, owner_machine, mode, vram_budget_gb, priority, state,
                             purpose, slot, tz, parent_id, job, enforce, grace_min, job_name, job_name_source, role, model, containers)
                           VALUES (%s,%s,%s,%s,%s,'booked',%s,tstzrange(%s,%s,'[)'),%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                        (t["resource_id"], t["owner_machine"], t["mode"], t["vram_budget_gb"], t["priority"],
                         t["purpose"], occ_utc, occ_utc + dur, t["tz"], t["id"], json.dumps(t["job"]) if t["job"] else None,
                         t["enforce"], t["grace_min"], t.get("job_name") or H.derive_job_name(t["job"], t["purpose"]),
                         t.get("job_name_source") or "derived", "group" if tres.get("members") else "single",
                         t.get("model"), t.get("containers") or []),
                    ).fetchone()
                    if tres.get("members"):
                        pair_members_insert(c, occ, tres)
            except (pgerr.ExclusionViolation, pgerr.RaiseException, pgerr.ForeignKeyViolation) as e:
                emit(c, type_="BOOKING_CONFLICT", severity="yellow", resource_id=t["resource_id"], booking_id=t["id"],
                     to=[t["owner_machine"]],
                     message=f"recurrence of template #{t['id']} at {occ_utc:%Y-%m-%d %H:%MZ} could not be placed: "
                             f"{str(e).splitlines()[0]}")


# ------------------------------------------------------------------ v2 work queue
QUEUE_LIVE = ("queued", "placed")
QUEUE_BAD = ("failed", "skipped", "cancelled")


def _latest_telemetry(c, rid: str) -> Optional[dict]:
    return c.execute("SELECT * FROM telemetry WHERE resource_id=%s ORDER BY ts DESC LIMIT 1", (rid,)).fetchone()


def _fnum(v) -> Optional[float]:
    """Telemetry is posted by hosts as free-form JSON: a number, a numeric string, or junk. Junk -> None."""
    if isinstance(v, bool): return None
    try: return float(v)
    except (TypeError, ValueError): return None


def _cap_norm(x: str) -> str:
    """'ollama:qwen3:8b' and 'ollama:qwen3:8b:latest' are the same; Ollama's implied ':latest' tag is dropped."""
    x = x.strip()
    return x[:-7] if x.startswith("ollama:") and x.endswith(":latest") else x


def resource_caps(c, r: dict, now: dt.datetime, t: Optional[dict] = None) -> tuple[set[str], Optional[str]]:
    """What resource r has: resources.caps (fixed) plus the caps in its agent's latest report while that report is fresh.
    Returns (caps, note); note says why the agent's part is unknown (no report, silent, or an agent older than 2.2)."""
    caps = {_cap_norm(x) for x in (r.get("caps") or [])}
    t = t if t is not None else _latest_telemetry(c, r["resource_id"])
    if not t:
        return caps, "no agent report yet"
    age = (now - t["ts"]).total_seconds()
    if age > AGENT_STALE_S:
        return caps, f"agent silent {int(age)} s"
    reported = (t.get("agent") or {}).get("caps")
    if not isinstance(reported, list):
        return caps, "agent does not report capabilities (older than 2.2)"
    return caps | {_cap_norm(x) for x in reported if isinstance(x, str)}, None


def needs_reason(c, r: dict, needs: list[str], now: dt.datetime) -> Optional[str]:
    """Why resource r cannot satisfy needs, or None. A group needs every member to have every entry."""
    if not needs:
        return None
    members = list(r.get("members") or [])
    if members:
        why = []
        for m in members:
            mr = c.execute("SELECT * FROM resources WHERE resource_id=%s", (m,)).fetchone()
            w = needs_reason(c, mr, needs, now) if mr else "unknown member"
            if w: why.append(f"{m} {w}")
        return "; ".join(why) or None
    have, note = resource_caps(c, r, now)
    lack = [n for n in needs if _cap_norm(n) not in have]
    if not lack:
        return None
    return f"lacks {', '.join(lack)}" + (f" ({note})" if note else "")


def gate_reason(c, r: dict, need_gb: float, duration_min: int, now: dt.datetime, mode: str = "exclusive") -> Optional[str]:
    """Why a queued request cannot start on ordinary resource r right now, or None. Checked in this order: enabled,
    a queued job already running there, the calendar, then the start gates (agent freshness, temperature, settle, memory)."""
    rid = r["resource_id"]
    if not r["enabled"]:
        return "disabled"
    busy = c.execute("""SELECT q.id, q.name FROM queue q JOIN bookings b ON (b.id=q.booking_id OR b.pair_id=q.booking_id)
                         WHERE q.state='placed' AND b.resource_id=%s AND b.state IN ('booked','active') LIMIT 1""",
                     (rid,)).fetchone()
    if busy:
        return f"GPU busy (queue #{busy['id']} {busy['name']})"
    end = now + dt.timedelta(minutes=duration_min)
    clash_modes = ("exclusive", "shared") if mode == "exclusive" else ("exclusive",)
    clash = c.execute("""SELECT id, purpose, mode, lower(slot) AS s, upper(slot) AS e FROM bookings
                          WHERE resource_id=%s AND state IN ('booked','active') AND mode = ANY(%s)
                            AND slot && tstzrange(%s,%s,'[)') ORDER BY lower(slot) LIMIT 1""",
                      (rid, list(clash_modes), now, end)).fetchone()
    if clash:
        when = "now" if clash["s"] <= now else f"at {clash['s']:%H:%MZ}"
        return f"booked {when} by #{clash['id']} until {clash['e']:%H:%MZ} ({clash['purpose'][:40]})"
    gates_on = r.get("max_temp_c") is not None or r.get("reserve_gb") is not None
    t = _latest_telemetry(c, rid) if gates_on else None
    if gates_on:
        if not t:
            return "no agent report yet"
        if (now - t["ts"]).total_seconds() > AGENT_STALE_S:
            return f"agent silent {int((now - t['ts']).total_seconds())} s"
    gpu = (t or {}).get("gpu") or {}
    if r.get("max_temp_c") is not None:
        if gpu.get("temp_c") is None:
            return "no temperature reading"
        temp = _fnum(gpu.get("temp_c"))
        if temp is None:
            return "bad temperature reading"
        if temp >= float(r["max_temp_c"]):
            return f"GPU {temp:g} C (limit {float(r['max_temp_c']):g})"
    if r.get("settle_s"):
        last = c.execute("""SELECT max(x) AS t FROM (
                              SELECT j.started_at AS x FROM jobs j JOIN bookings b ON b.id=j.booking_id WHERE b.resource_id=%s
                              UNION ALL
                              SELECT q.placed_at FROM queue q JOIN bookings b ON (b.id=q.booking_id OR b.pair_id=q.booking_id)
                               WHERE b.resource_id=%s) y""", (rid, rid)).fetchone()["t"]
        if last and (now - last).total_seconds() < r["settle_s"]:
            return f"a job just started ({int((now - last).total_seconds())} s ago, settle {r['settle_s']} s)"
    if r.get("reserve_gb") is not None:
        if gpu.get("mem_avail_gb") is None:
            return "no free-memory reading"
        avail = _fnum(gpu.get("mem_avail_gb"))
        if avail is None:
            return "bad free-memory reading"
        usable = avail - float(r["reserve_gb"])
        if usable < need_gb:
            return f"needs {need_gb:g} GB, {usable:.0f} usable"
    return None


def queue_result(c, q: dict) -> Optional[tuple[str, Optional[int], str]]:
    """For a placed request: ('done'|'failed', exit_code, note) once its job(s) finished, else None (still running)."""
    grp = c.execute("""SELECT id, state, job, ended_at FROM bookings WHERE id=%s OR pair_id=%s""",
                    (q["booking_id"], q["booking_id"])).fetchall()
    members = [b for b in grp if b["id"] != q["booking_id"]]
    # a group's job runs on its member bookings (the group row only carries the request); otherwise on the booking itself
    expected = [b["id"] for b in (members or grp) if b["job"]]
    jobs = c.execute("""SELECT DISTINCT ON (booking_id) booking_id, state, exit_code FROM jobs
                         WHERE booking_id = ANY(%s) ORDER BY booking_id, id DESC""", ([b["id"] for b in grp],)).fetchall()
    bad = [j for j in jobs if j["state"] in ("failed", "killed")]
    if bad:
        return "failed", bad[0]["exit_code"], f"job on booking #{bad[0]['booking_id']} {bad[0]['state']} rc={bad[0]['exit_code']}"
    ok = [j for j in jobs if j["state"] == "exited"]
    if expected and len(ok) >= len(expected):
        return "done", 0, ""
    live = any(b["state"] in ("booked", "active") for b in grp)
    running = any(j["state"] == "running" for j in jobs)
    if not live and not running:
        ended = next((b for b in grp if b["id"] == q["booking_id"]), grp[0] if grp else None)
        return "failed", None, f"booking ended ({(ended or {}).get('state')}) before its job finished"
    if not live and running:
        last = max((b["ended_at"] for b in grp if b["ended_at"]), default=None)
        if last and (dt.datetime.now(dt.UTC) - last).total_seconds() > 2 * AGENT_STALE_S:
            return "failed", None, "booking ended and the agent never reported the job's exit"
    return None


def queue_tick(c, now: Optional[dt.datetime] = None) -> None:
    """Resolve finished requests, skip broken chains, then place what may start, strictly in order."""
    now = now or dt.datetime.now(dt.UTC)
    c.execute("SELECT set_config('gpub.actor', 'coordinator:queue', false)")
    for q in c.execute("SELECT * FROM queue WHERE state='placed' ORDER BY id").fetchall():
        res = queue_result(c, q)
        if res:
            st, rc, note = res
            c.execute("UPDATE queue SET state=%s, exit_code=%s, ended_at=now(), wait_reason=%s WHERE id=%s",
                      (st, rc, note or None, q["id"]))
            emit(c, type_="QUEUE_DONE" if st == "done" else "QUEUE_FAILED", severity="green" if st == "done" else "yellow",
                 booking_id=q["booking_id"], resource_id=q["placed_on"], to=[q["owner_machine"], "*"],
                 message=f"queue #{q['id']} {q['name']} {st} on {q['placed_on']}" + (f": {note}" if note else ""))
            if (q.get("job") or {}).get("all_members"):   # no rank releases on exit; the group ends here, as one
                g = c.execute("""SELECT b.*, r.gpu_lock_path FROM bookings b JOIN resources r USING (resource_id)
                                  WHERE b.id=%s AND b.state IN ('booked','active')""", (q["booking_id"],)).fetchone()
                if g:
                    _end(c, g, "released", "all_ranks_exited" if st == "done" else "rank_failed")
    c.commit()

    allq = {q["id"]: q for q in c.execute("SELECT id, state FROM queue").fetchall()}
    resources = {r["resource_id"]: r for r in c.execute("SELECT * FROM resources").fetchall()}
    pool = [r["resource_id"] for r in sorted((r for r in resources.values() if r.get("any_order") is not None
                                              and not r.get("members") and r["enabled"]),
                                             key=lambda r: (r["any_order"], r["resource_id"]))]
    claimed: set[str] = set()
    queued = c.execute("SELECT * FROM queue WHERE state='queued'").fetchall()
    queued.sort(key=lambda q: (PRIORITY_RANK.get(q["priority"], 9), q["id"]))
    for q in queued:
        ends = [allq.get(x) for x in q["after_end"]]
        pending_end = [str(x["id"]) for x in ends if x and x["state"] in QUEUE_LIVE]
        if pending_end:
            _wait(c, q, f"waiting for queue #{','.join(pending_end)} to end"); continue
        deps = [allq.get(x) for x in q["after_ok"]]
        if any(x is None or x["state"] in QUEUE_BAD for x in deps):
            c.execute("UPDATE queue SET state='skipped', ended_at=now(), wait_reason=%s WHERE id=%s",
                      ("an --after-ok request did not succeed", q["id"]))
            allq[q["id"]] = {"id": q["id"], "state": "skipped"}
            emit(c, type_="QUEUE_SKIPPED", severity="yellow", to=[q["owner_machine"], "*"],
                 message=f"queue #{q['id']} {q['name']} skipped: an --after-ok request did not succeed")
            continue
        notdone = [str(x["id"]) for x in deps if x["state"] != "done"]
        if notdone:   # waiting on a dependency holds no place in line, or it would idle a GPU while it waits
            _wait(c, q, f"waiting for queue #{','.join(notdone)} to succeed"); continue

        if q["target"] == "any":
            want = pool
        elif q["target"] in resources:
            want = [q["target"]]
        else:
            _wait(c, q, f"unknown target {q['target']!r}"); continue
        if not want:
            _wait(c, q, "no resource is in the 'any' pool (resources.any_order)"); continue
        needs = list(q.get("needs") or [])
        if needs:   # a GPU that lacks a need is not a candidate; like a dependency, unmet needs hold no place in line
            lacking = {rid: needs_reason(c, resources[rid], needs, now) for rid in want}
            want = [rid for rid in want if not lacking[rid]]
            if not want:
                _wait(c, q, "; ".join(f"{k}: {v}" for k, v in lacking.items())); continue

        tr = resources.get(want[0]) if len(want) == 1 else None
        if tr and tr.get("members"):                      # a group: every member must pass, need split evenly
            mem = list(tr["members"])
            if any(m in claimed for m in mem + [tr["resource_id"]]):
                _wait(c, q, "an earlier request is first in line"); claimed.update(mem + [tr["resource_id"]]); continue
            per = float(q["need_gb"]) / max(1, len(mem))
            reasons = {m: gate_reason(c, resources[m], per, q["duration_min"], now) for m in mem if m in resources}
            missing = [m for m in mem if m not in resources]
            if missing:
                _wait(c, q, f"group names unknown member(s) {missing}"); continue
            if not tr["enabled"]:
                reasons[tr["resource_id"]] = "disabled"
            if any(reasons.values()):
                _wait(c, q, "; ".join(f"{k}: {v}" for k, v in reasons.items() if v))
                claimed.update(mem + [tr["resource_id"]]); continue
            _place(c, q, tr, now); claimed.update(mem + [tr["resource_id"]]); continue

        free = [rid for rid in want if rid not in claimed]
        reasons = {rid: gate_reason(c, resources[rid], float(q["need_gb"]), q["duration_min"], now, q["mode"]) for rid in free}
        go = next((rid for rid in free if not reasons[rid]), None)
        if go is None:
            why = {**reasons, **{rid: "an earlier request is first in line" for rid in want if rid in claimed}}
            _wait(c, q, "; ".join(f"{k}: {v}" for k, v in why.items() if v)); claimed.update(want); continue
        if not _place(c, q, resources[go], now):
            claimed.update(want); continue
        claimed.add(go)
    c.commit()


def _wait(c, q: dict, reason: str) -> None:
    if q.get("wait_reason") != reason:
        c.execute("UPDATE queue SET wait_reason=%s WHERE id=%s", (reason[:300], q["id"]))


class _QueueRowGone(Exception):
    """The request stopped being 'queued' (cancelled) between reading it and placing it."""


def _place(c, q: dict, r: dict, now: dt.datetime) -> bool:
    """Turn request q into an ordinary booking on r starting now. The EXCLUDE constraint / capacity trigger still decide."""
    start = now.replace(microsecond=0)
    end = start + dt.timedelta(minutes=q["duration_min"])
    mode = "exclusive" if r.get("members") else q["mode"]
    budget = (float(q["need_gb"]) or 1.0) if mode == "shared" else None
    try:
        with c.transaction():
            row = c.execute(
                """INSERT INTO bookings (resource_id, owner_machine, mode, vram_budget_gb, priority, state, purpose, slot, tz,
                     job, enforce, grace_min, job_name, job_name_source, role, model, containers)
                   VALUES (%s,%s,%s,%s,%s,'booked',%s,tstzrange(%s,%s,'[)'),'UTC',%s,'soft',%s,%s,%s,%s,%s,%s) RETURNING *""",
                (r["resource_id"], q["owner_machine"], mode, budget, q["priority"], f"[queue #{q['id']}] {q['name']}: {q['purpose']}"[:300],
                 start, end, json.dumps(q["job"]), q["grace_min"],
                 # a rebook keeps the name of the work it continues (the queue row's own name is "rebook 1/2 of #N")
                 H.normalize_job_name((q["job"] or {}).get("_rebook_job_name")) or H.normalize_job_name(q.get("name")) or H.derive_job_name(q["job"], q["purpose"]),
                 ((q["job"] or {}).get("_rebook_job_name_source") or "caller") if H.normalize_job_name((q["job"] or {}).get("_rebook_job_name"))
                 else ("caller" if H.normalize_job_name(q.get("name")) else "derived"),
                 "group" if r.get("members") else "single",
                 H.normalize_model((q["job"] or {}).get("model")), H.normalize_containers((q["job"] or {}).get("containers")))).fetchone()
            if r.get("members"):
                pair_members_insert(c, row, r)
            if not c.execute("""UPDATE queue SET state='placed', booking_id=%s, placed_on=%s, placed_at=now(), wait_reason=NULL
                                 WHERE id=%s AND state='queued' RETURNING id""", (row["id"], r["resource_id"], q["id"])).fetchone():
                raise _QueueRowGone()          # rolls the booking back with the savepoint

            emit(c, type_="QUEUE_PLACED", severity="green", resource_id=r["resource_id"], booking_id=row["id"],
                 to=[q["owner_machine"], "*"],
                 message=f"queue #{q['id']} {q['name']} placed on {r['resource_id']} as booking #{row['id']} "
                         f"({mode}, {q['duration_min']} min estimate, need {float(q['need_gb']):g} GB)")
        return True
    except _QueueRowGone:
        return True                            # nothing placed; the GPU stays claimed for this pass only
    except (pgerr.ExclusionViolation, pgerr.RaiseException, pgerr.CheckViolation, pgerr.ForeignKeyViolation) as e:
        _wait(c, q, f"{r['resource_id']}: {str(e).splitlines()[0][:200]}")
        return False


def free_windows(c, rid: str, duration_min: int, now: dt.datetime, horizon_h: int = 168, limit: int = 3,
                 mode: str = "exclusive") -> dict:
    """Read-only: the next calendar gaps on resource rid (a group needs every member free) long enough for duration_min,
    searched over [now, now+horizon_h]. Nothing is booked. A window whose 'end' is None stays open past the horizon.
    Shared requests only clash with exclusive bookings (the VRAM budget is checked at booking time, not here).
    'queued_ahead' = waiting queue requests that would take this GPU's next opening before a new request."""
    r = c.execute("SELECT * FROM resources WHERE resource_id=%s", (rid,)).fetchone()
    if not r:
        return {"resource_id": rid, "error": "no such resource"}
    out: dict = {"resource_id": rid, "duration_min": duration_min, "windows": []}
    if not r["enabled"]:
        out["skipped"] = "disabled"; return out
    rids = [rid] + list(r.get("members") or [])
    if r.get("members"):
        off = [x["resource_id"] for x in c.execute("SELECT resource_id FROM resources WHERE resource_id = ANY(%s) AND NOT enabled",
                                                   (list(r["members"]),)).fetchall()]
        if off:
            out["skipped"] = f"member disabled: {', '.join(off)}"; return out
    horizon = now + dt.timedelta(hours=horizon_h)
    clash_modes = ["exclusive", "shared"] if mode == "exclusive" else ["exclusive"]
    busy = c.execute("""SELECT lower(slot) AS s, upper(slot) AS e FROM bookings
                         WHERE resource_id = ANY(%s) AND state IN ('booked','active') AND mode = ANY(%s)
                           AND slot && tstzrange(%s,%s,'[)') ORDER BY lower(slot)""",
                     (rids, clash_modes, now, horizon)).fetchall()
    need = dt.timedelta(minutes=duration_min)

    def at(t):   # a later window starts on the next whole minute, so the printed `--at HH:MM` never lands inside the
        if t <= now or (t.second == 0 and t.microsecond == 0):   # booking that ends at HH:MM:ss
            return t
        return t.replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
    cursor = now
    for b in busy:
        st = at(cursor)
        if b["s"] > st and b["s"] - st >= need:
            out["windows"].append({"start": st, "end": b["s"]})
            if len(out["windows"]) >= limit: break
        cursor = max(cursor, b["e"])
    st = at(cursor)
    if len(out["windows"]) < limit and st < horizon and horizon - st >= need:
        out["windows"].append({"start": st, "end": None})
    pools = [rid] + (["any"] if r.get("any_order") is not None and not r.get("members") else [])
    if r.get("members"):                      # a request for any member takes part of the group's next opening
        pools += list(r["members"])
    else:                                     # a request for a group containing this GPU takes its next opening too
        pools += [g["resource_id"] for g in c.execute("SELECT resource_id FROM resources WHERE %s = ANY(members)", (rid,)).fetchall()]
    out["queued_ahead"] = c.execute("SELECT count(*) AS n FROM queue WHERE state='queued' AND target = ANY(%s)",
                                    (pools,)).fetchone()["n"]
    if out["windows"] and out["windows"][0]["start"] <= now:
        why = gate_reason(c, r, 0, duration_min, now, mode) if not r.get("members") else None
        if why and not why.startswith("booked"):
            out["gate_now"] = why          # the calendar is open now, but a start gate would hold a queued job
    return out


# ------------------------------------------------------------------ follow-ups (2.3, migration_06)
CUT_OFF_RCS = {-15, 143, 124}          # SIGTERM seen directly / through a shell, and timeout(1)'s exit code
MORE_WORK_RC = 75                      # EX_TEMPFAIL: the job stopped cleanly at a checkpoint and wants another slot
DEFAULT_REBOOK_ON = ("cut_off", "more_work", "done_check")
FOLLOWUP_KINDS = ("cut_off", "more_work", "done_check", "failed", "lost")


def classify_exit(rc: Optional[int], slot_end_term: bool, done_check_rc: Optional[int]) -> Optional[str]:
    """None = the work is finished. Otherwise the follow-up kind."""
    if rc is None:
        return "lost"
    if rc == 0 and slot_end_term:      # it caught the slot-end SIGTERM and exited cleanly: finished only if its check says so
        return None if done_check_rc == 0 else ("done_check" if done_check_rc is not None else "cut_off")
    if rc == 0:
        return None if done_check_rc in (None, 0) else "done_check"
    if rc == MORE_WORK_RC:
        return "more_work"
    if slot_end_term or rc in CUT_OFF_RCS:
        return "cut_off"
    return "failed"


def _work_booking(c, b: dict) -> dict:
    """The booking that stands for the work: a group's own row for a driver member, else the booking itself."""
    if b.get("pair_id"):
        g = c.execute("SELECT * FROM bookings WHERE id=%s", (b["pair_id"],)).fetchone()
        if g:
            return g
    return b


def _rebook(c, w: dict, job: dict, root: int, attempt: int, max_n: int, kind: str) -> dict:
    """Queue the same work again: same command, same GPU or group, same slot length, same priority. Dependents of the
    queue request that placed the cut-off booking now wait for the rebook instead of being skipped."""
    minutes = max(1, min(10080, int((w["slot"].upper - w["slot"].lower).total_seconds() // 60)))
    shared = w["mode"] == "shared"
    purpose = re.sub(r"^(\[rebook [^\]]*\] )+", "", w["purpose"] or "")
    q = c.execute(
        """INSERT INTO queue (owner_machine, name, target, mode, need_gb, duration_min, priority, job, purpose, grace_min)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
        (w["owner_machine"], f"rebook {attempt}/{max_n} of #{root}", w["resource_id"], "shared" if shared else "exclusive",
         float(w["vram_budget_gb"] or 0) if shared else 0, minutes, w["priority"],
         json.dumps(({"model": w["model"]} if w.get("model") else {}) | ({"containers": w["containers"]} if w.get("containers") else {}) | job
                    | {"_rebook_root": root, "_rebook_attempt": attempt, "_rebook_job_name": w.get("job_name"),
                       "_rebook_job_name_source": w.get("job_name_source") or "derived"}),
         f"[rebook {attempt}/{max_n} of #{root}: {kind}] {purpose}"[:300], w["grace_min"])).fetchone()
    old = c.execute("SELECT id FROM queue WHERE booking_id=%s", (w["id"],)).fetchone()
    if old:
        c.execute("""UPDATE queue SET after_ok = array_replace(after_ok, %s::bigint, %s::bigint),
                                      after_end = array_replace(after_end, %s::bigint, %s::bigint)
                      WHERE state='queued' AND (%s::bigint = ANY(after_ok) OR %s::bigint = ANY(after_end))""",
                  (old["id"], q["id"], old["id"], q["id"], old["id"], old["id"]))
    return q


def followup_on_exit(c, b: dict, job_id: Optional[int], rc: Optional[int], slot_end_term: bool,
                     done_check_rc: Optional[int], log_path: Optional[str], note: str = "") -> Optional[dict]:
    """Called inside the job-exit transaction. A finished job resolves its earlier attempts' follow-ups; an unfinished one
    opens a follow-up (once per booking) and, if the job asked for it, is re-queued. Returns the follow-up row or None."""
    w = _work_booking(c, b)
    job = w.get("job") or b.get("job") or {}
    root = int(job.get("_rebook_root") or w["id"])
    attempt = int(job.get("_rebook_attempt") or 0)
    kind = classify_exit(rc, slot_end_term, done_check_rc)
    # 2.4: the job asked for a done-check but the agent reported none (an agent older than 2.3 does not run them). An exit 0
    # nobody checked must not pass for finished work: open a follow-up for a person, and do not re-run the job blindly.
    unverified = kind is None and rc == 0 and bool(job.get("done_check")) and done_check_rc is None
    if unverified:
        kind = "done_check"
    if kind is None:
        done = c.execute("""UPDATE followups SET state='resolved', resolved_at=now(), resolved_by='coordinator',
                                   resolved_note=%s WHERE root_booking_id=%s AND state IN ('open','rebooked') RETURNING id""",
                         (f"attempt {attempt} finished as booking #{w['id']}", root)).fetchall()
        if done:
            emit(c, type_="FOLLOWUP_RESOLVED", severity="green", resource_id=w["resource_id"], booking_id=w["id"],
                 to=[w["owner_machine"], "*"],
                 message=f"work of #{root} finished on attempt {attempt} (booking #{w['id']}); "
                         f"follow-up(s) {', '.join('f' + str(x['id']) for x in done)} resolved")
        return None

    detail = {"cut_off": "stopped before it finished" + (" (SIGTERM at slot end)" if slot_end_term else f" (exit {rc})"),
              "more_work": "stopped at a checkpoint and asked for another slot (exit 75)",
              "done_check": f"exited 0 but its done-check says the work is not complete (check rc={done_check_rc})",
              "failed": f"failed (exit {rc})",
              "lost": "ended with no exit code reported (agent down or restarted)"}[kind]
    if unverified:
        detail = "exited 0 but its done-check was NOT RUN (the agent on this GPU is older than 2.3), so nobody checked the work is complete"
    if note:
        detail += f"; {note}"
    f = c.execute("""INSERT INTO followups (booking_id, job_id, root_booking_id, attempt, resource_id, owner_machine, kind,
                                            exit_code, detail, log_path)
                     VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (booking_id) DO NOTHING RETURNING *""",
                  (w["id"], job_id, root, attempt, w["resource_id"], w["owner_machine"], kind, rc, detail[:500], log_path)).fetchone()
    if not f:
        return None                                    # already recorded for this booking (a repeated exit report)

    max_n = int(job.get("rebook") or 0)
    on = job.get("rebook_on") or DEFAULT_REBOOK_ON
    if max_n > 0 and kind in on and attempt < max_n and not unverified:
        q = _rebook(c, w, {k: v for k, v in job.items() if not k.startswith("_rebook_")}, root, attempt + 1, max_n, kind)
        f = c.execute("UPDATE followups SET state='rebooked', rebook_queue_id=%s WHERE id=%s RETURNING *", (q["id"], f["id"])).fetchone()
        emit(c, type_="FOLLOWUP_REBOOKED", severity="yellow", resource_id=w["resource_id"], booking_id=w["id"],
             to=[w["owner_machine"], "*"],
             message=f"f{f['id']}: #{w['id']} on {w['resource_id']} {detail}. Re-queued as q{q['id']} "
                     f"(attempt {attempt + 1} of {max_n}, {q['duration_min']} min); it starts as soon as the GPU is free."
                     + (f" Log {log_path}" if log_path else ""))
    else:
        why = ("upgrade the agent on this GPU, or check the output by hand" if unverified else
               "no automatic rebook was asked for (book with --rebook N)" if max_n == 0 else
               f"rebook limit reached ({attempt} of {max_n})" if attempt >= max_n else
               f"{kind} is not in this job's rebook_on {list(on)}")
        emit(c, type_="FOLLOWUP_OPEN", severity="red", resource_id=w["resource_id"], booking_id=w["id"],
             to=[w["owner_machine"], "*"], ack_required=True,
             message=f"f{f['id']}: #{w['id']} on {w['resource_id']} {detail}. NEEDS A PERSON: {why}. "
                     f"`gpub followups` to see it, `gpub followups resolve {f['id']} --note ...` once handled."
                     + (f" Log {log_path}" if log_path else ""))
    return f


def followup_lost_sweep(c, now: dt.datetime) -> None:
    """A job still 'running' whose booking ended long ago, and whose agent never reported an exit, is a 'lost' follow-up."""
    rows = c.execute("""SELECT j.id AS job_id, j.log_path, b.* FROM jobs j JOIN bookings b ON b.id=j.booking_id
                         WHERE j.state='running' AND b.state NOT IN ('booked','active') AND b.ended_at IS NOT NULL
                           AND b.ended_at < %s
                           AND NOT EXISTS (SELECT 1 FROM followups f WHERE f.booking_id = coalesce(b.pair_id, b.id))""",
                     (now - dt.timedelta(seconds=2 * AGENT_STALE_S),)).fetchall()
    for r in rows:
        followup_on_exit(c, r, r["job_id"], None, False, None, r["log_path"])


# ------------------------------------------------------------------ outside notifier (2.4)
NOTIFY_TYPES_DEFAULT = "FOLLOWUP_OPEN,FOLLOWUP_REBOOKED"
NOTIFY_MAX_AGE_H = 24            # a signal older than this is never sent (so switching the notifier on does not replay history)
NOTIFY_PER_TICK = 5
NOTIFY_TRIES = 5                 # per signal, per coordinator process
NOTIFY_TIMEOUT_S = 15
_notify_tries: dict[int, int] = {}


def notify_sweep(c) -> int:
    """gpub's signals live in its own database; nobody outside sees them unless they ask. With GPUB_NOTIFY_CMD set, each new
    signal whose type is in GPUB_NOTIFY_TYPES (default: follow-ups that need a person or were re-queued) is handed to that
    command ONCE as one JSON object on stdin (no shell; the command line is split like a shell would). Exit 0 marks the
    signal sent (signals.mirrored). A failing command is retried on later ticks, NOTIFY_TRIES times, then left alone and
    logged. Returns how many were sent. Runs after everything else in the tick and never raises into it."""
    cmd = os.environ.get("GPUB_NOTIFY_CMD", "").strip()
    if not cmd:
        return 0
    import shlex
    types = [t.strip() for t in os.environ.get("GPUB_NOTIFY_TYPES", NOTIFY_TYPES_DEFAULT).split(",") if t.strip()]
    rows = c.execute("""SELECT s.*, b.job_name, b.model, b.owner_machine, b.purpose FROM signals s LEFT JOIN bookings b ON b.id = s.booking_id
                         WHERE NOT s.mirrored AND s.type = ANY(%s) AND s.ts > now() - make_interval(hours => %s)
                         ORDER BY s.id LIMIT 200""", (types, NOTIFY_MAX_AGE_H)).fetchall()
    sent = tried = 0
    for s in rows:
        if _notify_tries.get(s["id"], 0) >= NOTIFY_TRIES:
            continue
        if tried >= NOTIFY_PER_TICK:
            break
        tried += 1
        body = {"signal_id": s["signal_id"], "ts": s["ts"].isoformat(), "type": s["type"], "severity": s["severity"],
                "from_machine": s["from_machine"], "to_machines": s["to_machines"], "resource_id": s["resource_id"],
                "booking_id": s["booking_id"], "ack_required": s["ack_required"], "message": s["message"],
                "job_name": s.get("job_name"), "model": s.get("model"), "owner_machine": s.get("owner_machine"),
                "purpose": s.get("purpose"), "coordinator": VERSION}
        try:
            rc = subprocess.run(shlex.split(cmd), input=json.dumps(body).encode(), stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, timeout=NOTIFY_TIMEOUT_S).returncode
        except (OSError, ValueError, subprocess.TimeoutExpired) as e:
            rc = f"{type(e).__name__}: {e}"
        if rc == 0:
            c.execute("UPDATE signals SET mirrored=true WHERE id=%s", (s["id"],)); c.commit(); sent += 1
        else:
            n = _notify_tries[s["id"]] = _notify_tries.get(s["id"], 0) + 1
            (log.error if n >= NOTIFY_TRIES else log.warning)("notifier did not take %s (%s), try %s of %s%s", s["signal_id"], rc, n,
                                                              NOTIFY_TRIES, "; giving up on it" if n >= NOTIFY_TRIES else "")
    return sent


def tick(db: str) -> None:
    now = dt.datetime.now(dt.UTC)
    with connect(db) as c:
        c.execute("SELECT set_config('gpub.actor', 'coordinator', false)")
        rrule_expand(c)
        try:
            queue_tick(c, now)
        except Exception:                     # a queue fault must never stop bookings from starting/ending below
            c.rollback()
            log.exception("queue tick failed; bookings continue")
        c.execute("SELECT set_config('gpub.actor', 'coordinator', false)")

        # 1. booked -> active at slot start (take the external lockfile first where the resource has one)
        due = c.execute(
            """SELECT b.*, r.gpu_lock_path FROM bookings b JOIN resources r USING (resource_id)
                WHERE b.state='booked' AND lower(b.slot) <= %s AND upper(b.slot) > %s
                ORDER BY lower(b.slot)""", (now, now)).fetchall()
        for b in due:
            held = False
            if b["gpu_lock_path"]:
                ok, blocker = lock_acquire(b["gpu_lock_path"], lock_holder_name(b["id"]),
                                           f"gpub booking {b['id']} {b['owner_machine']}: {b['purpose'][:60]}")
                if not ok:
                    if not signal_exists(c, "SLOT_DELAYED", b["id"]):
                        emit(c, type_="SLOT_DELAYED", severity="yellow", resource_id=b["resource_id"],
                             booking_id=b["id"], to=[b["owner_machine"]],
                             message=f"booking #{b['id']} cannot start: external lockfile held by "
                                     f"'{(blocker or {}).get('holder')}' on {(blocker or {}).get('host')} "
                                     f"since {(blocker or {}).get('started')}. Will retry each tick.")
                    continue
                held = True
            c.execute("UPDATE bookings SET state='active' WHERE id=%s", (b["id"],))
            c.execute("INSERT INTO leases (booking_id, holder_machine, gpu_lock_held) VALUES (%s,%s,%s)",
                      (b["id"], b["owner_machine"], held))
            emit(c, type_="SLOT_STARTED", severity="green", resource_id=b["resource_id"], booking_id=b["id"],
                 to=[b["owner_machine"], "*"],
                 message=f"#{b['id']} {b['mode']} {b['resource_id']} for {b['owner_machine']} started "
                         f"({b['purpose'][:60]}); ends {b['slot'].upper:%H:%MZ}"
                         + (f"; heartbeat required within {b['grace_min']} min" if b["grace_min"] else ""))
        c.commit()

        # 2. heartbeat loss / no-show -> expired
        stale = c.execute(
            """SELECT b.*, l.last_heartbeat, l.heartbeats, r.gpu_lock_path
                 FROM bookings b JOIN leases l ON l.booking_id=b.id JOIN resources r USING (resource_id)
                WHERE b.state='active' AND b.grace_min > 0
                  AND l.last_heartbeat < %s - make_interval(mins => b.grace_min)""", (now,)).fetchall()
        for b in stale:
            reason = "no_show" if b["heartbeats"] == 0 else "heartbeat_lost"
            _end(c, b, "expired", reason)
            emit(c, type_="LEASE_EXPIRED", severity="yellow", resource_id=b["resource_id"], booking_id=b["id"],
                 to=[b["owner_machine"], "*"],
                 message=f"#{b['id']} on {b['resource_id']} expired ({reason}): last heartbeat "
                         f"{b['last_heartbeat']:%H:%M:%SZ}, grace {b['grace_min']} min. Slot released.")
        c.commit()

        # 3. slot end -> released
        over = c.execute(
            """SELECT b.*, r.gpu_lock_path FROM bookings b JOIN resources r USING (resource_id)
                WHERE b.state='active' AND upper(b.slot) <= %s""", (now,)).fetchall()
        for b in over:
            _end(c, b, "released", "slot_end")
            emit(c, type_="SLOT_RELEASED", severity="green", resource_id=b["resource_id"], booking_id=b["id"],
                 to=[b["owner_machine"], "*"], message=f"#{b['id']} on {b['resource_id']} reached slot end; released.")
        # 4. booked slots that are already entirely in the past (coordinator was down) -> expired, flagged
        missed = c.execute("SELECT * FROM bookings WHERE state='booked' AND upper(slot) <= %s", (now,)).fetchall()
        for b in missed:
            c.execute("UPDATE bookings SET state='expired', end_reason='missed_while_coordinator_down', ended_at=now() "
                      "WHERE id=%s", (b["id"],))
            emit(c, type_="SLOT_MISSED", severity="yellow", resource_id=b["resource_id"], booking_id=b["id"],
                 to=[b["owner_machine"]], message=f"#{b['id']} was never activated (coordinator down during slot).")
        c.commit()
        # 5. agents: stale telemetry -> AGENT_DOWN / AGENT_UP
        agent_watch(c)
        c.commit()
        # 6. jobs whose exit was never reported -> 'lost' follow-ups
        try:
            followup_lost_sweep(c, now)
            c.commit()
        except Exception:
            c.rollback()
            log.exception("follow-up sweep failed")
        # 7. hand new follow-up signals to the outside notifier, if one is configured
        try:
            notify_sweep(c)
        except Exception:
            c.rollback()
            log.exception("notify sweep failed")


_agent_state: dict[str, str] = {}      # resource_id -> 'up' | 'down' (process-local; re-derived on restart)


def agent_watch(c) -> None:
    """AGENT_DOWN once when a resource's telemetry goes stale; AGENT_UP when it returns. Never for resources that
    have never reported (no agent installed yet is not an error)."""
    rows = c.execute("""SELECT r.resource_id, r.host_machine, max(t.ts) AS last FROM resources r
                        JOIN telemetry t USING (resource_id) GROUP BY 1,2""").fetchall()
    now = dt.datetime.now(dt.UTC)
    for r in rows:
        age = (now - r["last"]).total_seconds()
        st = "down" if age > AGENT_STALE_S else "up"
        prev = _agent_state.get(r["resource_id"])
        if prev is None:
            _agent_state[r["resource_id"]] = st
            if st == "down":
                emit(c, type_="AGENT_DOWN", severity="yellow", resource_id=r["resource_id"], to=[r["host_machine"], "*"],
                     message=f"{r['resource_id']} agent on {r['host_machine']} silent for {age:.0f} s "
                             f"(last report {r['last']:%m-%d %H:%M}Z). Jobs on this GPU will not start.")
        elif st != prev:
            _agent_state[r["resource_id"]] = st
            if st == "down":
                emit(c, type_="AGENT_DOWN", severity="yellow", resource_id=r["resource_id"], to=[r["host_machine"], "*"],
                     message=f"{r['resource_id']} agent on {r['host_machine']} silent for {age:.0f} s "
                             f"(last report {r['last']:%m-%d %H:%M}Z). Jobs on this GPU will not start.")
            else:
                emit(c, type_="AGENT_UP", severity="green", resource_id=r["resource_id"], to=["*"],
                     message=f"{r['resource_id']} agent on {r['host_machine']} reporting again.")


# ------------------------------------------------------------------ group ("pair") resources
def pair_group(c, b: dict) -> list[dict]:
    """Every OTHER live row in b's pair group: for a member, its pair row + sibling members; for a pair row, its
    members. Empty for an ordinary booking. Live = booked|active."""
    pid = b.get("pair_id")
    if pid:
        return c.execute("""SELECT b.*, r.gpu_lock_path FROM bookings b JOIN resources r USING (resource_id)
                             WHERE (b.id=%s OR b.pair_id=%s) AND b.id<>%s AND b.state IN ('booked','active')""",
                         (pid, pid, b["id"])).fetchall()
    return c.execute("""SELECT b.*, r.gpu_lock_path FROM bookings b JOIN resources r USING (resource_id)
                         WHERE b.pair_id=%s AND b.state IN ('booked','active')""", (b["id"],)).fetchall()


def pair_members_insert(c, pr: dict, r: dict) -> list[dict]:
    """Insert one EXCLUSIVE member booking per member of pair resource r for pair row pr, same slot/owner/purpose.
    The job (if any) rides on the DRIVER member (the member hosted by the pair's host_machine) so the existing host
    agent runs it unchanged; that member keeps the heartbeat grace, every other row in the group gets grace 0
    (nobody heartbeats a hold). Without a job the pair row keeps the grace (an interactive `gpub run` heartbeats it).
    Any member slot already taken raises from the members' own EXCLUDE/capacity checks -> the caller's transaction
    rolls back -> no partial hold."""
    hosts = {x["resource_id"]: x["host_machine"] for x in
             c.execute("SELECT resource_id, host_machine FROM resources WHERE resource_id = ANY(%s)", (r["members"],)).fetchall()}
    missing = [m for m in r["members"] if m not in hosts]
    if missing:
        raise pgerr.ForeignKeyViolation(f"gpub: pair {r['resource_id']} names unknown member(s) {missing}")
    driver = next((m for m in r["members"] if hosts[m] == r["host_machine"]), r["members"][0])
    job = pr.get("job")
    # v2: job.all_members=true runs the job on EVERY member (multi-node training), driver first as rank 0. Each copy gets
    # GPUB_RANK / GPUB_WORLD_SIZE / GPUB_MASTER_ADDR (the driver host's registered IP). No rank releases on exit (a rank that
    # finishes a moment early, the driver included, never cuts the others off); queue_tick ends the group once every
    # rank has exited, or one has failed.
    all_members = bool(job) and bool(job.get("all_members"))
    order = [driver] + [m for m in r["members"] if m != driver]
    master = None
    if all_members:
        mrow = c.execute("SELECT tailnet_ip FROM machines WHERE machine=%s", (r["host_machine"],)).fetchone()
        master = str(mrow["tailnet_ip"]) if mrow and mrow["tailnet_ip"] else None
    out = []
    for mid in r["members"]:
        carries_job = bool(job) and (mid == driver or all_members)
        mjob = job
        if carries_job and all_members:
            mjob = dict(job)
            mjob["env"] = dict(job.get("env") or {}) | {"GPUB_RANK": str(order.index(mid)), "GPUB_WORLD_SIZE": str(len(order)),
                                                         "GPUB_MASTER_ADDR": master or ""}
            mjob["release_on_exit"] = False
        row = c.execute(
            """INSERT INTO bookings (resource_id, owner_machine, mode, priority, state, purpose, slot, tz, pair_id, job,
                 enforce, grace_min, job_name, job_name_source, role, model, containers)
               VALUES (%s,%s,'exclusive',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
            (mid, pr["owner_machine"], pr["priority"], pr["state"], f"[{r['resource_id']} #{pr['id']}] {pr['purpose']}",
             pr["slot"], pr["tz"], pr["id"], json.dumps(mjob) if carries_job else None, pr["enforce"],
             pr["grace_min"] if carries_job else 0, pr.get("job_name"), pr.get("job_name_source"),
             "driver" if (bool(job) and mid == driver) else "member", pr.get("model"), pr.get("containers") or [])).fetchone()
        out.append(row)
    # 2.4: the group row and every non-driver member point at the DRIVER's booking; without a job the group row is its own driver
    driver_id = next((x["id"] for x in out if x["role"] == "driver"), pr["id"])
    c.execute("""UPDATE bookings SET driver_booking_id=%s, role = CASE WHEN id=%s THEN 'group' ELSE role END
                  WHERE id=%s OR (pair_id=%s AND role='member')""", (driver_id, pr["id"], pr["id"], pr["id"]))
    if job:   # the driver member's agent heartbeats; the pair row must not expire for want of one
        c.execute("UPDATE bookings SET grace_min=0 WHERE id=%s", (pr["id"],))
    return out


def _end(c, b: dict, state: str, reason: str) -> None:
    _end_one(c, b, state, reason)
    for sib in pair_group(c, b):            # a pair ends as one (member release/expiry/slot end -> whole group)
        _end_one(c, sib, state, reason if reason.endswith("_pair") else reason + "_pair")


def _end_one(c, b: dict, state: str, reason: str) -> None:
    c.execute("UPDATE bookings SET state=%s, end_reason=%s, ended_at=now() WHERE id=%s", (state, reason, b["id"]))
    c.execute("UPDATE leases SET state=%s, ended_at=now() WHERE booking_id=%s AND state='active'",
              ("released" if state == "released" else "expired", b["id"]))
    if b.get("gpu_lock_path"):
        lock_release(b["gpu_lock_path"], lock_holder_name(b["id"]))


# ------------------------------------------------------------------ API
def build_app(db: str):
    app = FastAPI(title="GPU Booker coordinator", version=VERSION)

    def conn():
        return connect(db)

    async def auth(request: Request) -> dict:
        hdr = request.headers.get("authorization", "")
        if not hdr.lower().startswith("bearer "):
            raise HTTPException(401, "missing bearer token")
        h = hashlib.sha256(hdr[7:].strip().encode()).hexdigest()
        with conn() as c:
            m = c.execute("SELECT * FROM machines WHERE token_hash=%s AND enabled", (h,)).fetchone()
            if not m:
                raise HTTPException(401, "unknown token")
            src = request.client.host if request.client else None
            if m["tailnet_ip"] is None or str(m["tailnet_ip"]) != src:
                log.warning("identity mismatch: token of %r presented from %s", m["machine"], src)
                raise HTTPException(403, f"token belongs to '{m['machine']}' but request came from {src}")
            c.execute("UPDATE machines SET last_seen=now() WHERE machine=%s", (m["machine"],))
            c.commit()
        return m

    def to_json(row: dict) -> dict:
        out = {}
        for k, v in row.items():
            if isinstance(v, Range):
                out["start"] = v.lower.isoformat(); out["end"] = v.upper.isoformat()
            elif isinstance(v, (dt.datetime,)):
                out[k] = v.isoformat()
            elif hasattr(v, "__float__") and not isinstance(v, (int, float, bool)):
                out[k] = float(v)
            else:
                out[k] = v
        out.pop("slot", None)
        return out

    class BookingIn(BaseModel):
        resource_id: str
        mode: str = "exclusive"
        vram_budget_gb: Optional[float] = None
        priority: str = "interactive"
        start: Optional[dt.datetime] = None           # None = now (used by /bookings/earliest)
        duration_min: int = Field(gt=0, le=7 * 24 * 60)
        purpose: str = ""
        rrule: Optional[str] = None
        tz: str = "UTC"
        enforce: str = "soft"
        grace_min: int = 5
        job: Optional[dict] = None
        job_name: Optional[str] = None                # short human name. Required (see H.job_name_policy); in the grace period one is derived
        model: Optional[str] = None                   # 2.4: the model the job runs, if any (job.model is read when this is empty)
        containers: list[str] = []                    # 2.4: containers that belong to this booking (job.containers likewise)

    def insert_booking(c, m: dict, p: BookingIn, start: dt.datetime, state: str = "booked") -> dict:
        end = start + dt.timedelta(minutes=p.duration_min)
        c.execute("SELECT set_config('gpub.actor', %s, true)", (m["machine"],))
        r = c.execute("SELECT * FROM resources WHERE resource_id=%s", (p.resource_id,)).fetchone()
        jn = H.normalize_job_name(getattr(p, "job_name", None)); jsrc = "caller" if jn else "derived"
        unnamed_until = None
        if not jn:
            policy, since = H.job_name_policy(os.environ, dt.datetime.now().date())
            if policy == "require":
                raise HTTPException(422, "job_name is required" + (f" (since {since})" if since else "")
                                    + ": name the job, e.g. --job-name nightly-eval")
            jn = H.derive_job_name(p.job, p.purpose); unnamed_until = since or ""
        model = H.normalize_model(p.model) or H.normalize_model((p.job or {}).get("model"))
        containers = H.normalize_containers(p.containers) or H.normalize_containers((p.job or {}).get("containers"))
        row = c.execute(
            """INSERT INTO bookings (resource_id, owner_machine, mode, vram_budget_gb, priority, state, purpose,
                 slot, tz, rrule, job, enforce, grace_min, job_name, job_name_source, role, model, containers)
               VALUES (%s,%s,%s,%s,%s,%s,%s,tstzrange(%s,%s,'[)'),%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
            (p.resource_id, m["machine"], p.mode, p.vram_budget_gb, p.priority, state, p.purpose, start, end,
             p.tz, p.rrule, json.dumps(p.job) if p.job else None, p.enforce, p.grace_min,
             jn, jsrc, "group" if (r and r.get("members")) else "single", model, containers)).fetchone()
        if unnamed_until is not None:
            emit(c, type_="JOB_NAME_MISSING", severity="yellow", from_machine="coordinator", resource_id=p.resource_id,
                 booking_id=row["id"], to=[m["machine"]],
                 message=f"#{row['id']} on {p.resource_id} was booked by {m['machine']} without a job name; it is listed as "
                         f"'{jn}' (derived). Add --job-name (\"job_name\" in the request body)."
                         + (f" From {unnamed_until} a booking without one is refused." if unnamed_until else ""))
        if r and r.get("members"):                      # a pair is booked exclusive, as one, or not at all
            if p.mode != "exclusive":
                raise HTTPException(422, f"{p.resource_id} is a pair resource: exclusive bookings only")
            if state != "template":
                pair_members_insert(c, row, r)
                row = c.execute("SELECT * FROM bookings WHERE id=%s", (row["id"],)).fetchone()   # driver_booking_id is set by now
        return row

    def redact(b: dict) -> dict:
        """Public views never carry job.env VALUES (no secrets on the unauthenticated surface); keys stay visible."""
        j = b.get("job")
        if isinstance(j, dict) and isinstance(j.get("env"), dict):
            b = b | {"job": j | {"env": {k: "<redacted>" for k in j["env"]}}}
        return b

    def conflict(e: Exception) -> HTTPException:
        msg = str(e).splitlines()[0]
        if isinstance(e, pgerr.ExclusionViolation) and "no_exclusive_overlap" in msg:
            msg = "exclusive slot overlaps a live exclusive booking (Postgres EXCLUDE constraint)"
        return HTTPException(409, msg)

    @app.get("/time")
    def time_():
        return {"utc": dt.datetime.now(dt.UTC).isoformat(), "version": VERSION}

    @app.get("/resources")
    def resources():
        with conn() as c:
            return [to_json(r) for r in c.execute("SELECT * FROM resources ORDER BY resource_id").fetchall()]

    def _status(c) -> list[dict]:
        now = dt.datetime.now(dt.UTC)
        out = []
        for r in c.execute("SELECT * FROM resources ORDER BY resource_id").fetchall():
            active = c.execute(
                """SELECT b.id, b.owner_machine, b.mode, b.vram_budget_gb, b.priority, b.purpose, b.slot,
                          l.last_heartbeat, l.heartbeats,
                          b.job_name, b.role, b.pair_id, b.driver_booking_id, b.grace_min, b.state, b.model, b.containers
                     FROM bookings b LEFT JOIN leases l ON l.booking_id=b.id
                    WHERE b.resource_id=%s AND b.state='active' ORDER BY lower(b.slot)""", (r["resource_id"],)).fetchall()
            nxt = c.execute(
                """SELECT id, owner_machine, mode, vram_budget_gb, priority, purpose, slot, job_name, role, pair_id, driver_booking_id, model FROM bookings
                    WHERE resource_id=%s AND state='booked' AND lower(slot) > %s ORDER BY lower(slot) LIMIT 3""",
                (r["resource_id"], now)).fetchall()
            lock = _lock_read(r["gpu_lock_path"]) if r["gpu_lock_path"] else None
            t = c.execute("SELECT * FROM telemetry WHERE resource_id=%s ORDER BY ts DESC LIMIT 1", (r["resource_id"],)).fetchone()
            gpu = agent = None
            if t:
                age = (now - t["ts"]).total_seconds()
                gpu = (t["gpu"] or {}) | {"ts": t["ts"].isoformat(), "age_s": round(age), "stale": age > AGENT_STALE_S,
                                          "ollama": t["ollama"]}
                agent = (t["agent"] or {}) | {"machine": t["machine"], "last_report": t["ts"].isoformat(), "age_s": round(age),
                                              "stale": age > AGENT_STALE_S}
            have, cap_note = resource_caps(c, r, now, t) if not r.get("members") else (set(r.get("caps") or []), None)
            jobs = c.execute("""SELECT j.booking_id, j.pid, j.state, j.started_at, j.from_cache FROM jobs j
                                JOIN bookings b ON b.id=j.booking_id WHERE b.resource_id=%s AND j.state='running'
                                ORDER BY j.started_at""", (r["resource_id"],)).fetchall()
            # 2.4: health per active row; a group row or passive member mirrors its DRIVER's lease and job, so a reader never calls it down
            _running = {j["booking_id"] for j in jobs}; _now_ts = now.timestamp()
            def _lf(b):
                lh = b.get("last_heartbeat"); sl = b.get("slot")
                return {"id": b["id"], "role": b.get("role") or "single", "state": b.get("state") or "active", "grace_min": b.get("grace_min") or 0,
                        "heartbeats": b.get("heartbeats") or 0, "last_heartbeat_ts": lh.timestamp() if lh else None,
                        "slot_start_ts": sl.lower.timestamp() if sl is not None and getattr(sl, "lower", None) else None}
            enriched = []
            for a in active:
                drv = None; drv_running = False; did = a.get("driver_booking_id")
                if did and did != a["id"]:
                    d = c.execute("""SELECT b.id, b.role, b.state, b.grace_min, b.slot, l.last_heartbeat, l.heartbeats
                                       FROM bookings b LEFT JOIN leases l ON l.booking_id=b.id WHERE b.id=%s""", (did,)).fetchone()
                    if d:
                        drv = _lf(d); drv_running = bool(c.execute("SELECT 1 FROM jobs WHERE booking_id=%s AND state='running'", (did,)).fetchone())
                hf = H.health(_lf(a), drv, _now_ts, a["id"] in _running, drv_running)
                enriched.append(to_json(a) | {"health": hf["health"], "effective_heartbeats": hf["effective_heartbeats"],
                                              "effective_last_heartbeat": dt.datetime.fromtimestamp(hf["effective_last_heartbeat_ts"], dt.UTC).isoformat() if hf["effective_last_heartbeat_ts"] else None,
                                              "health_via": hf["via"]})
            entry = {"resource": to_json(r), "active": enriched,
                        "next": [to_json(n) for n in nxt],
                        "shared_in_use_gb": float(sum((a["vram_budget_gb"] or 0) for a in active)),
                        "external_lock": lock, "gpu": gpu, "agent": agent, "jobs_running": [to_json(j) for j in jobs],
                        "caps": sorted(have), "caps_note": cap_note}
            for alias, src in STATUS_ALIASES.items():      # readers written against an older /status keep working
                if src in entry and alias not in entry:
                    entry[alias] = entry[src]
            out.append(entry)
        return out

    @app.get("/status")
    def status():
        with conn() as c:
            qs = c.execute("SELECT * FROM queue WHERE state IN ('queued','placed') ORDER BY id").fetchall()
            fs = c.execute("SELECT * FROM followups WHERE state IN ('open','rebooked') ORDER BY id").fetchall()
            return {"utc": dt.datetime.now(dt.UTC).isoformat(), "resources": _status(c),
                    "queue": [redact(to_json(q)) for q in qs], "followups": [to_json(f) for f in fs]}

    @app.get("/bookings")
    def list_bookings(resource: Optional[str] = None, state: Optional[str] = None,
                      from_: Optional[dt.datetime] = Query(None, alias="from"), to: Optional[dt.datetime] = None,
                      limit: int = 200):
        q = "SELECT * FROM bookings WHERE true"; args: list[Any] = []
        if resource: q += " AND resource_id=%s"; args.append(resource)
        if state: q += " AND state = ANY(%s)"; args.append(state.split(","))
        else: q += " AND state IN ('booked','active','template')"
        if from_: q += " AND upper(slot) > %s"; args.append(from_)
        if to: q += " AND lower(slot) < %s"; args.append(to)
        q += " ORDER BY lower(slot) LIMIT %s"; args.append(limit)
        with conn() as c:
            return [redact(to_json(b)) for b in c.execute(q, args).fetchall()]

    @app.get("/bookings/{bid}")
    def get_booking(bid: int):
        with conn() as c:
            b = c.execute("SELECT * FROM bookings WHERE id=%s", (bid,)).fetchone()
            if not b: raise HTTPException(404, "no such booking")
            l = c.execute("SELECT * FROM leases WHERE booking_id=%s", (bid,)).fetchone()
            j = c.execute("SELECT * FROM jobs WHERE booking_id=%s ORDER BY id DESC LIMIT 1", (bid,)).fetchone()
            return {"booking": redact(to_json(b)), "lease": to_json(l) if l else None, "job": to_json(j) if j else None}

    @app.post("/bookings", status_code=201)
    def create_booking(p: BookingIn, m: dict = Depends(auth)):
        start = (p.start or dt.datetime.now(dt.UTC)).astimezone(dt.UTC)
        if p.mode not in ("exclusive", "shared"): raise HTTPException(422, "mode must be exclusive|shared")
        if p.priority not in PRIORITY_RANK: raise HTTPException(422, f"priority must be one of {list(PRIORITY_RANK)}")
        if p.rrule:
            try: ZoneInfo(p.tz)
            except Exception: raise HTTPException(422, f"unknown tz {p.tz!r}")
        with conn() as c:
            try:
                with c.transaction():
                    row = insert_booking(c, m, p, start, state="template" if p.rrule else "booked")
                    emit(c, type_="BOOKING_CREATED", severity="green", from_machine=m["machine"],
                         resource_id=p.resource_id, booking_id=row["id"], to=["*"],
                         message=f"#{row['id']} {p.mode} {p.resource_id} {start:%m-%d %H:%MZ}+{p.duration_min}m "
                                 f"by {m['machine']}: {p.purpose[:60]}" + (f" (RRULE {p.rrule})" if p.rrule else ""))
            except (pgerr.ExclusionViolation, pgerr.RaiseException, pgerr.CheckViolation,
                    pgerr.ForeignKeyViolation) as e:
                raise conflict(e)
            c.commit()
            if p.rrule:
                rrule_expand(c); c.commit()
            return to_json(row)

    class EarliestIn(BookingIn):
        max_wait_min: int = Field(default=0, ge=0, le=7 * 24 * 60)

    @app.post("/bookings/earliest", status_code=201)
    def earliest(p: EarliestIn, m: dict = Depends(auth)):
        """Book the earliest slot that fits within [now, now+max_wait]. The DB is the oracle: candidate starts are
        tried in order and the first INSERT that survives the constraint+trigger wins. No duplicated conflict logic."""
        now = dt.datetime.now(dt.UTC).replace(microsecond=0)
        deadline = now + dt.timedelta(minutes=p.max_wait_min)
        with conn() as c:
            res = c.execute("SELECT members FROM resources WHERE resource_id=%s", (p.resource_id,)).fetchone()
            rids = [p.resource_id] + list((res or {}).get("members") or [])     # a pair waits for all its members
            ends = c.execute(
                """SELECT DISTINCT upper(slot) AS t FROM bookings
                    WHERE resource_id = ANY(%s) AND state IN ('booked','active') AND upper(slot) > %s AND upper(slot) <= %s
                    ORDER BY 1""", (rids, now, deadline)).fetchall()
            candidates = [now] + [e["t"] for e in ends]
            last_err = None
            for start in candidates:
                try:
                    with c.transaction():
                        row = insert_booking(c, m, p, start)
                        emit(c, type_="BOOKING_CREATED", severity="green", from_machine=m["machine"],
                             resource_id=p.resource_id, booking_id=row["id"],
                             message=f"#{row['id']} {p.mode} {p.resource_id} earliest-fit {start:%m-%d %H:%MZ}"
                                     f"+{p.duration_min}m by {m['machine']}: {p.purpose[:60]}")
                    c.commit()
                    return to_json(row) | {"waited_from": now.isoformat()}
                except (pgerr.ExclusionViolation, pgerr.RaiseException, pgerr.CheckViolation,
                        pgerr.ForeignKeyViolation) as e:
                    last_err = e
                    continue
            raise HTTPException(409, f"no {p.duration_min}-minute slot on {p.resource_id} opens within "
                                     f"{p.max_wait_min} min ({str(last_err).splitlines()[0] if last_err else 'busy'})")

    def _owned(c, bid: int, m: dict, host_ok: bool = False) -> dict:
        """The owner may act on its booking. With host_ok, so may the machine that HOSTS the resource (its agent
        runs the slot: heartbeat, job reports, extension, release-on-job-exit). Cancel stays owner-only."""
        b = c.execute("SELECT b.*, r.gpu_lock_path, r.host_machine FROM bookings b JOIN resources r USING (resource_id) WHERE b.id=%s",
                      (bid,)).fetchone()
        if not b: raise HTTPException(404, "no such booking")
        if b["owner_machine"] == m["machine"]: return b
        if host_ok and b["host_machine"] == m["machine"]: return b
        raise HTTPException(403, f"booking #{bid} belongs to {b['owner_machine']}" + (f" (host {b['host_machine']})" if host_ok else ""))

    def _host_resource(c, rid: str, m: dict) -> dict:
        r = c.execute("SELECT * FROM resources WHERE resource_id=%s", (rid,)).fetchone()
        if not r: raise HTTPException(404, f"no such resource {rid!r}")
        if r["host_machine"] != m["machine"]:
            raise HTTPException(403, f"{rid} is hosted by {r['host_machine']}, not {m['machine']}")
        return r

    @app.post("/bookings/{bid}/heartbeat")
    def heartbeat(bid: int, m: dict = Depends(auth)):
        with conn() as c:
            b = _owned(c, bid, m, host_ok=True)
            if b["state"] == "active":
                c.execute("UPDATE leases SET last_heartbeat=now(), heartbeats=heartbeats+1 WHERE booking_id=%s", (bid,))
                c.commit()
            return {"id": bid, "state": b["state"], "end_reason": b["end_reason"],
                    "ends": b["slot"].upper.isoformat(), "utc": dt.datetime.now(dt.UTC).isoformat()}

    @app.post("/bookings/{bid}/release")
    def release(bid: int, m: dict = Depends(auth)):
        with conn() as c:
            b = _owned(c, bid, m, host_ok=True)
            if b["state"] != "active": raise HTTPException(409, f"booking #{bid} is {b['state']}, not active")
            c.execute("SELECT set_config('gpub.actor', %s, false)", (m["machine"],))
            _end(c, b, "released", "holder_release")
            emit(c, type_="SLOT_RELEASED", severity="green", from_machine=m["machine"], resource_id=b["resource_id"],
                 booking_id=bid, message=f"#{bid} on {b['resource_id']} released early by {m['machine']}; "
                                         f"{(b['slot'].upper - dt.datetime.now(dt.UTC)).total_seconds()/60:.0f} min freed")
            c.commit()
            return {"id": bid, "state": "released"}

    @app.post("/bookings/{bid}/cancel")
    def cancel(bid: int, m: dict = Depends(auth)):
        with conn() as c:
            b = _owned(c, bid, m)
            if b["state"] not in ("booked", "template"):
                raise HTTPException(409, f"booking #{bid} is {b['state']}; use release for an active slot")
            c.execute("SELECT set_config('gpub.actor', %s, false)", (m["machine"],))
            c.execute("UPDATE bookings SET state='cancelled', end_reason='cancelled', ended_at=now() WHERE id=%s", (bid,))
            n = c.execute("UPDATE bookings SET state='cancelled', end_reason='template_cancelled', ended_at=now() "
                          "WHERE parent_id=%s AND state='booked' RETURNING id", (bid,)).fetchall()
            grp = [g["id"] for g in pair_group(c, b) if g["state"] == "booked"]   # the pair group goes too
            occ_members = [x["id"] for x in c.execute("SELECT id FROM bookings WHERE pair_id = ANY(%s) AND state='booked'",
                                                      ([x["id"] for x in n] or [0],)).fetchall()]
            if grp or occ_members:
                c.execute("UPDATE bookings SET state='cancelled', end_reason='cancelled_pair', ended_at=now() WHERE id = ANY(%s)",
                          (grp + occ_members,))
            emit(c, type_="BOOKING_CANCELLED", severity="green", from_machine=m["machine"], resource_id=b["resource_id"],
                 booking_id=bid, message=f"#{bid} cancelled by {m['machine']}" + (f" (+{len(n)} occurrences)" if n else ""))
            c.commit()
            return {"id": bid, "state": "cancelled", "occurrences_cancelled": len(n)}

    class ExtendIn(BaseModel):
        minutes: int = Field(gt=0, le=EXTEND_MAX_MIN)
        reason: str = ""

    @app.post("/bookings/{bid}/extend")
    def extend(bid: int, p: ExtendIn, m: dict = Depends(auth)):
        """Push the slot end out by N minutes. Only an ACTIVE booking; the EXCLUDE constraint and capacity trigger
        fire on UPDATE OF slot, so a refusal (409) means someone else holds that time. Nothing is moved for them."""
        with conn() as c:
            b = _owned(c, bid, m, host_ok=True)
            if b["state"] != "active": raise HTTPException(409, f"booking #{bid} is {b['state']}, not active")
            new_end = b["slot"].upper + dt.timedelta(minutes=p.minutes)
            try:
                with c.transaction():
                    c.execute("SELECT set_config('gpub.actor', %s, true)", (m["machine"],))
                    row = c.execute("""UPDATE bookings SET slot=tstzrange(lower(slot), %s, '[)'), extended_min=extended_min+%s
                                       WHERE id=%s RETURNING *""", (new_end, p.minutes, bid)).fetchone()
                    for g in pair_group(c, b):          # the group keeps one slot; a taken member time refuses all
                        c.execute("""UPDATE bookings SET slot=tstzrange(lower(slot), %s, '[)'), extended_min=extended_min+%s
                                     WHERE id=%s""", (new_end, p.minutes, g["id"]))
                    emit(c, type_="SLOT_EXTENDED", severity="green", from_machine=m["machine"], resource_id=b["resource_id"],
                         booking_id=bid, to=[b["owner_machine"], "*"],
                         message=f"#{bid} on {b['resource_id']} extended +{p.minutes} min to {new_end:%H:%MZ}"
                                 + (f" ({p.reason[:60]})" if p.reason else "") + f"; total +{row['extended_min']} min")
            except (pgerr.ExclusionViolation, pgerr.RaiseException, pgerr.CheckViolation) as e:
                raise conflict(e)
            c.commit()
            return to_json(row)

    class JobEvent(BaseModel):
        event: str                                   # started | exited
        pid: Optional[int] = None
        log_path: Optional[str] = None
        exit_code: Optional[int] = None
        from_cache: bool = False
        cmd: Optional[str] = None
        cwd: Optional[str] = None
        run_user: Optional[str] = None
        started_at: Optional[dt.datetime] = None
        ended_at: Optional[dt.datetime] = None
        note: str = ""
        slot_end_term: bool = False                  # 2.3: the agent SIGTERMed it at slot end
        done_check_rc: Optional[int] = None          # 2.3: job.done_check's exit code after a clean exit (None = no check)

    @app.post("/bookings/{bid}/job")
    def job_event(bid: int, p: JobEvent, m: dict = Depends(auth)):
        """The HOST agent reports its job for this booking. started -> jobs row (running); exited -> exit code recorded,
        JOB_EXITED (green, rc 0) / JOB_FAILED (yellow). Idempotent per (booking, pid)."""
        with conn() as c:
            b = _owned(c, bid, m, host_ok=True)
            if b["host_machine"] != m["machine"]:
                raise HTTPException(403, f"only the host agent ({b['host_machine']}) reports jobs for {b['resource_id']}")
            job = b["job"] or {}
            cmd = p.cmd or (job.get("cmd") if isinstance(job.get("cmd"), str) else json.dumps(job.get("cmd")))
            if p.event == "started":
                existing = c.execute("SELECT id FROM jobs WHERE booking_id=%s AND pid=%s", (bid, p.pid)).fetchone()
                if existing:
                    return {"id": existing["id"], "booking_id": bid, "state": "running", "dup": True}
                row = c.execute("""INSERT INTO jobs (booking_id, host_machine, cmd, cwd, run_user, state, pid, log_path,
                                      started_at, from_cache, agent_machine, note)
                                   VALUES (%s,%s,%s,%s,%s,'running',%s,%s,%s,%s,%s,%s) RETURNING id""",
                                (bid, b["host_machine"], cmd or "", p.cwd or job.get("cwd"), p.run_user, p.pid, p.log_path,
                                 p.started_at or dt.datetime.now(dt.UTC), p.from_cache, m["machine"], p.note)).fetchone()
                emit(c, type_="JOB_STARTED", severity="green", from_machine=m["machine"], resource_id=b["resource_id"],
                     booking_id=bid, to=[b["owner_machine"], "*"],
                     message=f"#{bid} job started on {b['resource_id']} (pid {p.pid}"
                             + (", FROM CACHE: coordinator was unreachable" if p.from_cache else "") + f"): {(cmd or '')[:80]}")
                c.commit()
                return {"id": row["id"], "booking_id": bid, "state": "running"}
            if p.event == "exited":
                rc = p.exit_code
                state = "exited" if rc == 0 else ("killed" if (rc is not None and rc < 0) else "failed")
                row = c.execute("""UPDATE jobs SET state=%s, exit_code=%s, ended_at=%s, log_path=coalesce(%s, log_path),
                                      note=concat_ws(' | ', nullif(note,''), nullif(%s,''))
                                   WHERE booking_id=%s AND pid=%s AND state='running' RETURNING id""",
                                (state, rc, p.ended_at or dt.datetime.now(dt.UTC), p.log_path, p.note, bid, p.pid)).fetchone()
                if not row:   # a started report never arrived (agent offline the whole time): record the whole thing now
                    row = c.execute("""INSERT INTO jobs (booking_id, host_machine, cmd, cwd, run_user, state, pid, log_path,
                                          started_at, ended_at, exit_code, from_cache, agent_machine, note)
                                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                                    (bid, b["host_machine"], cmd or "", p.cwd or job.get("cwd"), p.run_user, state, p.pid,
                                     p.log_path, p.started_at or dt.datetime.now(dt.UTC), p.ended_at or dt.datetime.now(dt.UTC),
                                     rc, p.from_cache, m["machine"], p.note)).fetchone()
                emit(c, type_="JOB_EXITED" if rc == 0 else "JOB_FAILED", severity="green" if rc == 0 else "yellow",
                     from_machine=m["machine"], resource_id=b["resource_id"], booking_id=bid, to=[b["owner_machine"], "*"],
                     message=f"#{bid} job on {b['resource_id']} {state} rc={rc} (pid {p.pid})"
                             + (f"; log {p.log_path}" if p.log_path else "") + (f"; {p.note[:80]}" if p.note else ""))
                f = followup_on_exit(c, b, row["id"], rc, p.slot_end_term, p.done_check_rc, p.log_path,
                                     "" if p.note == "terminated at slot end (SIGTERM)" else p.note)
                c.commit()
                return {"id": row["id"], "booking_id": bid, "state": state,
                        "followup": (to_json(f) if f else None)}
            raise HTTPException(422, "event must be started|exited")

    @app.get("/agents/{rid}/plan")
    def agent_plan(rid: str, days: int = 7, m: dict = Depends(auth)):
        """Everything the host agent needs to act alone for `days` if this coordinator dies: the resource row (lock path),
        live bookings with FULL job payloads, and the server clock for skew. The agent caches this verbatim."""
        now = dt.datetime.now(dt.UTC)
        with conn() as c:
            r = _host_resource(c, rid, m)
            rows = c.execute("""SELECT * FROM bookings WHERE resource_id=%s AND state IN ('booked','active')
                                  AND upper(slot) > %s AND lower(slot) < %s ORDER BY lower(slot)""",
                             (rid, now, now + dt.timedelta(days=days))).fetchall()
            return {"utc": now.isoformat(), "version": VERSION, "resource": to_json(r),
                    "bookings": [to_json(b) for b in rows]}

    class Report(BaseModel):
        gpu: Optional[dict] = None
        ollama: Optional[dict] = None
        agent: Optional[dict] = None

    @app.post("/agents/{rid}/report", status_code=201)
    def agent_report(rid: str, p: Report, m: dict = Depends(auth)):
        busy = bool((p.gpu or {}).get("apps")) or bool((p.ollama or {}).get("loaded"))
        with conn() as c:
            _host_resource(c, rid, m)
            c.execute("INSERT INTO telemetry (resource_id, machine, gpu, ollama, agent, busy) VALUES (%s,%s,%s,%s,%s,%s)",
                      (rid, m["machine"], json.dumps(p.gpu) if p.gpu is not None else None,
                       json.dumps(p.ollama) if p.ollama is not None else None,
                       json.dumps(p.agent) if p.agent is not None else None, busy))
            c.commit()
        return {"ok": True, "utc": dt.datetime.now(dt.UTC).isoformat()}

    class SignalIn(BaseModel):
        type: str
        severity: str = "yellow"
        message: str
        resource_id: Optional[str] = None
        booking_id: Optional[int] = None
        to: Optional[list[str]] = None
        dedupe: bool = True            # skip if an identical (type, booking_id, message) already exists

    @app.post("/signals", status_code=201)
    def post_signal(p: SignalIn, m: dict = Depends(auth)):
        if p.type not in AGENT_SIGNAL_TYPES:
            raise HTTPException(422, f"type must be one of {sorted(AGENT_SIGNAL_TYPES)}")
        if p.severity not in ("green", "yellow", "red"):
            raise HTTPException(422, "severity must be green|yellow|red")
        with conn() as c:
            if p.dedupe and c.execute("SELECT 1 FROM signals WHERE type=%s AND booking_id IS NOT DISTINCT FROM %s AND message=%s LIMIT 1",
                                      (p.type, p.booking_id, p.message)).fetchone():
                return {"signal_id": None, "dup": True}
            sid = emit(c, type_=p.type, severity=p.severity, from_machine=m["machine"], resource_id=p.resource_id,
                       booking_id=p.booking_id, to=p.to, message=p.message[:500])
            c.commit()
            return {"signal_id": sid}

    # ---- v2.1 free-time finder (read-only)
    @app.get("/free")
    def free(resource: str = "any", duration_min: int = 60, horizon_h: int = 168, limit: int = 3,
             mode: str = "exclusive", needs: str = ""):
        """When is the next block of duration_min free? resource = a GPU, a group, or 'any' (the any_order pool,
        else every enabled single GPU). Books nothing; to take a window, `gpub book --at <start>`. The horizon is capped
        at HORIZON_DAYS, the distance recurring bookings are expanded ahead (beyond it a recurring slot would look free).
        needs = comma-separated capabilities (2.2): GPUs lacking one are left out of 'any', and listed with the reason."""
        if duration_min <= 0 or duration_min > 7 * 24 * 60: raise HTTPException(422, "duration_min must be 1..10080")
        if mode not in ("exclusive", "shared"): raise HTTPException(422, "mode must be exclusive or shared")
        horizon_h = max(1, min(horizon_h, 24 * HORIZON_DAYS)); limit = max(1, min(limit, 20))
        need_l = [x for x in (n.strip() for n in needs.split(",")) if x]
        if len(need_l) > NEED_MAX: raise HTTPException(422, f"at most {NEED_MAX} needs")
        now = dt.datetime.now(dt.UTC).replace(microsecond=0)
        with conn() as c:
            if resource == "any":
                rs = c.execute("SELECT * FROM resources WHERE enabled AND (members IS NULL OR cardinality(members)=0)").fetchall()
                pool = [x for x in rs if x.get("any_order") is not None] or rs
                rids = [x["resource_id"] for x in sorted(pool, key=lambda x: (x.get("any_order") if x.get("any_order")
                                                                              is not None else 1e9, x["resource_id"]))]
            else:
                rids = [resource]
            lacking = {}
            if need_l:
                for rid in rids:
                    rr = c.execute("SELECT * FROM resources WHERE resource_id=%s", (rid,)).fetchone()
                    if rr:
                        w = needs_reason(c, rr, need_l, now)
                        if w: lacking[rid] = w
            res = [free_windows(c, rid, duration_min, now, horizon_h, limit, mode) for rid in rids if rid not in lacking]
        if len(res) == 1 and res[0].get("error"): raise HTTPException(404, res[0]["error"])
        firsts = [(x["windows"][0]["start"], i) for i, x in enumerate(res) if x.get("windows")]
        nxt = None
        if firsts:
            t, i = min(firsts)
            nxt = {"resource_id": res[i]["resource_id"], "start": t.isoformat()}
        for x in res:
            x["windows"] = [{"start": w["start"].isoformat(), "end": w["end"].isoformat() if w["end"] else None}
                            for w in x.get("windows", [])]
        return {"now": now.isoformat(), "duration_min": duration_min, "horizon_h": horizon_h, "next": nxt,
                "resources": res, "needs": need_l, "lacking": lacking}

    # ---- v2 work queue
    class QueueIn(BaseModel):
        name: str = Field(min_length=1, max_length=120)
        target: str = "any"                           # a resource_id, a group resource_id, or 'any'
        mode: str = "exclusive"                       # shared = beside a standing shared booking, budget = need_gb
        need_gb: float = Field(default=0, ge=0)
        duration_min: int = Field(gt=0, le=7 * 24 * 60)
        priority: str = "background"
        after_ok: list[int] = []
        after_end: list[int] = []
        job: dict
        purpose: str = ""
        grace_min: int = Field(default=5, ge=0)
        needs: list[str] = []                         # 2.2: capabilities the GPU must have (see migration_05)
        model: Optional[str] = None                   # 2.4: stored as job.model; becomes the booking's model when placed
        containers: list[str] = []                    # 2.4: stored as job.containers

    def queue_json(q: dict, public: bool = True) -> dict:
        d = to_json(q)
        return redact(d) if public else d

    @app.post("/queue", status_code=201)
    def queue_submit(p: QueueIn, m: dict = Depends(auth)):
        if p.priority not in PRIORITY_RANK: raise HTTPException(422, f"priority must be one of {list(PRIORITY_RANK)}")
        if p.mode not in ("exclusive", "shared"): raise HTTPException(422, "mode must be exclusive|shared")
        if not p.job.get("cmd"): raise HTTPException(422, "job.cmd is required")
        needs = list(dict.fromkeys(_cap_norm(x) for x in p.needs if x and x.strip()))
        if len(needs) > NEED_MAX: raise HTTPException(422, f"at most {NEED_MAX} needs")
        if any(len(x) > 200 or any(ch.isspace() for ch in x) or "," in x for x in needs):
            raise HTTPException(422, "a need is one word up to 200 characters (no spaces or commas)")
        with conn() as c:
            if p.target != "any":
                r = c.execute("SELECT * FROM resources WHERE resource_id=%s", (p.target,)).fetchone()
                if not r: raise HTTPException(404, f"no such resource {p.target!r}")
                if r.get("members") and p.mode != "exclusive":
                    raise HTTPException(422, f"{p.target} is a group resource: exclusive only")
            elif p.job.get("all_members"):
                raise HTTPException(422, "job.all_members needs a group target")
            for x in p.after_ok + p.after_end:
                if not c.execute("SELECT 1 FROM queue WHERE id=%s", (x,)).fetchone():
                    raise HTTPException(404, f"--after: no queue request #{x}")
            c.execute("SELECT set_config('gpub.actor', %s, true)", (m["machine"],))
            row = c.execute(
                """INSERT INTO queue (owner_machine, name, target, mode, need_gb, duration_min, priority, after_ok, after_end,
                     job, purpose, grace_min, needs) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (m["machine"], p.name, p.target, p.mode, p.need_gb, p.duration_min, p.priority, p.after_ok, p.after_end,
                 json.dumps(p.job | ({"model": H.normalize_model(p.model)} if H.normalize_model(p.model) else {})
                            | ({"containers": H.normalize_containers(p.containers)} if H.normalize_containers(p.containers) else {})),
                 p.purpose, p.grace_min, needs)).fetchone()
            emit(c, type_="QUEUE_SUBMITTED", severity="green", from_machine=m["machine"], to=["*"],
                 message=f"queue #{row['id']} {p.name} -> {p.target} ({p.priority}, {p.need_gb:g} GB, {p.duration_min} min)"
                         + (f" after-ok {p.after_ok}" if p.after_ok else "") + (f" after-end {p.after_end}" if p.after_end else "")
                         + (f" needs {','.join(needs)}" if needs else ""))
            c.commit()
            return queue_json(row)

    @app.get("/queue")
    def queue_list(state: Optional[str] = None, limit: int = 100):
        q = "SELECT * FROM queue WHERE true"; args: list[Any] = []
        if state: q += " AND state = ANY(%s)"; args.append(state.split(","))
        q += " ORDER BY (state IN ('queued','placed')) DESC, id DESC LIMIT %s"; args.append(max(1, min(limit, 500)))
        with conn() as c:
            out = [queue_json(x) for x in c.execute(q, args).fetchall()]
        live = sorted((x for x in out if x["state"] == "queued"), key=lambda x: (PRIORITY_RANK.get(x["priority"], 9), x["id"]))
        for i, x in enumerate(live, 1):
            x["line"] = i
        return out

    @app.get("/queue/{qid}")
    def queue_get(qid: int):
        with conn() as c:
            q = c.execute("SELECT * FROM queue WHERE id=%s", (qid,)).fetchone()
            if not q: raise HTTPException(404, "no such queue request")
            return queue_json(q)

    @app.post("/queue/{qid}/cancel")
    def queue_cancel(qid: int, m: dict = Depends(auth)):
        """A queued request only. A placed one is an ordinary booking: release/cancel that (its job is never killed here)."""
        with conn() as c:
            q = c.execute("SELECT * FROM queue WHERE id=%s", (qid,)).fetchone()
            if not q: raise HTTPException(404, "no such queue request")
            if q["owner_machine"] != m["machine"]: raise HTTPException(403, f"queue #{qid} belongs to {q['owner_machine']}")
            if q["state"] != "queued":
                raise HTTPException(409, f"queue #{qid} is {q['state']}" + (f"; it runs as booking #{q['booking_id']}" if q["booking_id"] else ""))
            c.execute("SELECT set_config('gpub.actor', %s, true)", (m["machine"],))
            if not c.execute("""UPDATE queue SET state='cancelled', ended_at=now(), wait_reason='cancelled by owner'
                                 WHERE id=%s AND state='queued' RETURNING id""", (qid,)).fetchone():
                c.rollback()                   # placed meanwhile: it is a booking now
                now_q = c.execute("SELECT state, booking_id FROM queue WHERE id=%s", (qid,)).fetchone()
                raise HTTPException(409, f"queue #{qid} is {now_q['state']}"
                                         + (f"; it runs as booking #{now_q['booking_id']}" if now_q["booking_id"] else ""))
            emit(c, type_="QUEUE_CANCELLED", severity="green", from_machine=m["machine"], to=["*"],
                 message=f"queue #{qid} {q['name']} cancelled by {m['machine']}")
            c.commit()
            return {"id": qid, "state": "cancelled"}

    # ---- follow-ups (2.3): work that did not finish stays visible until it is finished or a person resolves it
    @app.get("/followups")
    def followups_list(state: Optional[str] = "open,rebooked", machine: Optional[str] = None, limit: int = 100):
        q = "SELECT * FROM followups WHERE true"; args: list[Any] = []
        if state and state != "all": q += " AND state = ANY(%s)"; args.append(state.split(","))
        if machine: q += " AND owner_machine=%s"; args.append(machine)
        q += " ORDER BY (state='open') DESC, id DESC LIMIT %s"; args.append(max(1, min(limit, 500)))
        with conn() as c:
            return [to_json(x) for x in c.execute(q, args).fetchall()]

    class ResolveIn(BaseModel):
        note: str = Field(min_length=1, max_length=500)

    @app.post("/followups/{fid}/resolve")
    def followup_resolve(fid: int, p: ResolveIn, m: dict = Depends(auth)):
        """Any registered machine may resolve (the person deciding may sit at any of them); who and why are recorded."""
        with conn() as c:
            c.execute("SELECT set_config('gpub.actor', %s, true)", (m["machine"],))
            f = c.execute("""UPDATE followups SET state='resolved', resolved_at=now(), resolved_by=%s, resolved_note=%s
                              WHERE id=%s AND state IN ('open','rebooked') RETURNING *""", (m["machine"], p.note, fid)).fetchone()
            if not f:
                cur = c.execute("SELECT state FROM followups WHERE id=%s", (fid,)).fetchone()
                raise HTTPException(404 if not cur else 409, "no such follow-up" if not cur else f"f{fid} is already {cur['state']}")
            emit(c, type_="FOLLOWUP_RESOLVED", severity="green", from_machine=m["machine"], resource_id=f["resource_id"],
                 booking_id=f["booking_id"], to=[f["owner_machine"], "*"],
                 message=f"f{fid} (#{f['booking_id']} {f['kind']}) resolved by {m['machine']}: {p.note[:120]}")
            c.commit()
            return to_json(f)

    @app.get("/jobs")
    def list_jobs(resource: Optional[str] = None, state: Optional[str] = None, limit: int = 50):
        q = "SELECT j.*, b.resource_id, b.owner_machine, b.purpose FROM jobs j JOIN bookings b ON b.id=j.booking_id WHERE true"
        args: list[Any] = []
        if resource: q += " AND b.resource_id=%s"; args.append(resource)
        if state: q += " AND j.state = ANY(%s)"; args.append(state.split(","))
        q += " ORDER BY j.id DESC LIMIT %s"; args.append(max(1, min(limit, 500)))
        with conn() as c:
            return [to_json(j) for j in c.execute(q, args).fetchall()]

    @app.get("/signals")
    def signals(limit: int = 50, machine: Optional[str] = None, severity: Optional[str] = None,
                since: Optional[dt.datetime] = None):
        q = "SELECT * FROM signals WHERE true"; args: list[Any] = []
        if machine: q += " AND (%s = ANY(to_machines) OR '*' = ANY(to_machines))"; args.append(machine)
        if severity: q += " AND severity = ANY(%s)"; args.append(severity.split(","))
        if since: q += " AND ts > %s"; args.append(since)
        q += " ORDER BY ts DESC LIMIT %s"; args.append(max(1, min(limit, 500)))
        with conn() as c:
            return [to_json(s) for s in c.execute(q, args).fetchall()]

    @app.post("/signals/{sid}/ack")
    def ack(sid: str, m: dict = Depends(auth), note: str = ""):
        with conn() as c:
            if not c.execute("SELECT 1 FROM signals WHERE signal_id=%s", (sid,)).fetchone():
                raise HTTPException(404, "no such signal")
            c.execute("INSERT INTO signal_acks (signal_id, acked_by, note) VALUES (%s,%s,%s)", (sid, m["machine"], note))
            c.commit()
            return {"signal_id": sid, "acked_by": m["machine"]}

    # ---- read-only views for a browser on the private network (no token; the private bind IS the perimeter)
    def _report_text(c, days: int) -> str:
        now = dt.datetime.now(dt.UTC)
        since = now - dt.timedelta(days=days)
        lines = [f"# GPU Booker report — {now:%Y-%m-%d %H:%M}Z (last {days} d)", ""]
        fol = c.execute("SELECT * FROM followups WHERE state IN ('open','rebooked') ORDER BY (state='open') DESC, id").fetchall()
        if fol:
            lines.append(f"## Follow-ups: {sum(f['state'] == 'open' for f in fol)} need a person, "
                         f"{sum(f['state'] == 'rebooked' for f in fol)} re-queued")
            for f in fol:
                lines.append(f"- f{f['id']} {f['state'].upper():8} #{f['booking_id']} {f['resource_id']} {f['kind']} "
                             f"(attempt {f['attempt']}, {f['created_at']:%m-%d %H:%M}Z): {f['detail']}"
                             + (f" -> q{f['rebook_queue_id']}" if f["rebook_queue_id"] else ""))
            lines.append("")
        for s in _status(c):
            r = s["resource"]
            lines.append(f"## {r['resource_id']}  ({r['model']}, {r['capacity_gb']:.0f} GB budget)")
            if s["active"]:
                for a in s["active"]:
                    lines.append(f"- ACTIVE #{a['id']} {a['mode']} {a['owner_machine']} until {a['end'][11:16]}Z — {a['purpose']}")
            else:
                lines.append("- idle (no active booking)")
            if s["external_lock"]:
                lines.append(f"- external lockfile: HELD by {s['external_lock'].get('holder')} since {s['external_lock'].get('started')}")
            for n in s["next"]:
                lines.append(f"- next #{n['id']} {n['mode']} {n['owner_machine']} {n['start'][5:16]}Z — {n['purpose']}")
            agg = c.execute(
                """SELECT state, end_reason, count(*) AS n,
                          coalesce(sum(extract(epoch from (least(upper(slot), coalesce(ended_at, upper(slot))) - lower(slot)))/3600),0) AS h
                     FROM bookings WHERE resource_id=%s AND lower(slot) >= %s AND state NOT IN ('template')
                    GROUP BY 1,2 ORDER BY 1,2""", (r["resource_id"], since)).fetchall()
            for a in agg:
                lines.append(f"- {a['state']}{'/' + a['end_reason'] if a['end_reason'] else ''}: {a['n']} booking(s), {float(a['h']):.1f} h")
            g, ag = s.get("gpu"), s.get("agent")
            if ag:
                ol = ", ".join(x.get("name", "?") for x in ((g or {}).get("ollama") or {}).get("loaded") or []) or "none"
                lines.append(f"- agent {ag.get('machine')} {ag.get('version','')} last report {ag['age_s']} s ago"
                             + (" (STALE)" if ag.get("stale") else "")
                             + f"; util {g.get('util_pct')}% temp {g.get('temp_c')}C mem {g.get('mem_used_gb')}/{g.get('mem_total_gb')} GB"
                               f" power {g.get('power_w')} W; compute apps {len(g.get('apps') or [])}; ollama loaded: {ol}")
            else:
                lines.append("- agent: none reporting (telemetry null until the gpub agent runs on the host)")
            for j in s.get("jobs_running") or []:
                lines.append(f"- job running for #{j['booking_id']} pid {j['pid']} since {str(j['started_at'])[11:16]}Z"
                             + (" (from cache)" if j.get("from_cache") else ""))
            jt = c.execute("""SELECT j.state, count(*) AS n FROM jobs j JOIN bookings b ON b.id=j.booking_id
                              WHERE b.resource_id=%s AND j.started_at >= %s GROUP BY 1 ORDER BY 1""", (r["resource_id"], since)).fetchall()
            if jt:
                lines.append("- jobs: " + ", ".join(f"{x['state']} {x['n']}" for x in jt))
            ub = c.execute("""SELECT count(*) AS n FROM telemetry t WHERE t.resource_id=%s AND t.ts >= %s AND t.busy
                              AND NOT EXISTS (SELECT 1 FROM bookings b WHERE b.resource_id=t.resource_id
                                              AND b.state IN ('active','released','expired','preempted') AND b.slot @> t.ts)""",
                           (r["resource_id"], since)).fetchone()["n"]
            tot = c.execute("SELECT count(*) AS n FROM telemetry WHERE resource_id=%s AND ts >= %s", (r["resource_id"], since)).fetchone()["n"]
            if tot:
                lines.append(f"- unbooked GPU use observed in {ub} of {tot} samples ({100*ub/tot:.0f}%): compute apps or loaded models with no booking")
            lines.append("")
        qrows = c.execute("""SELECT * FROM queue WHERE state IN ('queued','placed') OR ended_at >= %s
                             ORDER BY (state IN ('queued','placed')) DESC, id DESC LIMIT 40""", (since,)).fetchall()
        if qrows:
            lines.append("## Queue")
            for q in qrows:
                where = f" on {q['placed_on']} as #{q['booking_id']}" if q["booking_id"] else f" -> {q['target']}"
                lines.append(f"- q{q['id']} {q['state'].upper():9} {q['name']}{where} ({q['priority']}, {float(q['need_gb']):g} GB)"
                             + (f" — {q['wait_reason']}" if q["wait_reason"] else ""))
            lines.append("")
        nowr = dt.datetime.now(dt.UTC).replace(microsecond=0)
        singles = c.execute("SELECT resource_id FROM resources WHERE enabled ORDER BY resource_id").fetchall()
        if singles:
            lines.append("## Next free 1-hour block")
            for x in singles:
                fw = free_windows(c, x["resource_id"], 60, nowr, 168, 1)
                w = (fw.get("windows") or [None])[0]
                when = ("none in 7 days" if not w else "now" if w["start"] <= nowr else f"{w['start']:%a %m-%d %H:%M}Z")
                lines.append(f"- {x['resource_id']}: {when}" + (f" ({fw['queued_ahead']} queued ahead)" if fw.get("queued_ahead") else ""))
            lines.append("")
        lines.append("## Signals (yellow/red, newest first)")
        for s in c.execute("SELECT * FROM signals WHERE severity IN ('yellow','red') AND ts >= %s ORDER BY ts DESC LIMIT 40",
                           (since,)).fetchall():
            lines.append(f"- {s['ts']:%m-%d %H:%M}Z {s['severity'].upper():6} {s['type']:18} {s['message']}")
        lines.append("")
        lines.append(f"_{VERSION} on {socket.gethostname()} · soft enforcement: nothing is ever killed; agents SIGTERM only their own job at slot end_")
        return "\n".join(lines)

    @app.get("/report", response_class=PlainTextResponse)
    def report(days: int = 7):
        with conn() as c:
            return _report_text(c, days)

    @app.get("/dash", response_class=HTMLResponse)
    def dash():
        # gpubdash, served same-origin so its read-only Live mode can call /resources, /bookings and /status
        page = HERE.parent / "viz" / "gpubdash.html"
        if not page.exists():
            raise HTTPException(404, "viz/gpubdash.html not found next to the gpub package")
        return HTMLResponse(page.read_text())

    @app.get("/", response_class=HTMLResponse)
    def index():
        import html
        with conn() as c:
            st = _status(c)
            sigs = c.execute("SELECT * FROM signals ORDER BY ts DESC LIMIT 50").fetchall()
            upcoming = c.execute("""SELECT * FROM bookings WHERE state IN ('booked','active')
                                    ORDER BY lower(slot) LIMIT 60""").fetchall()
            queue_rows = c.execute("""SELECT * FROM queue WHERE state IN ('queued','placed') OR ended_at >= now() - interval '1 day'
                                      ORDER BY (state IN ('queued','placed')) DESC, id DESC LIMIT 40""").fetchall()
        now = dt.datetime.now(dt.UTC)
        col = {"green": "#2e7d32", "yellow": "#b26a00", "red": "#c62828"}
        h = [f"<!doctype html><meta charset=utf-8><meta http-equiv=refresh content=30><title>GPU Booker</title>"
             "<style>body{font:14px/1.4 system-ui,sans-serif;margin:16px;background:#111;color:#ddd}"
             "h1,h2{font-weight:600}table{border-collapse:collapse;width:100%}td,th{padding:4px 8px;border-bottom:1px solid #333;text-align:left;vertical-align:top}"
             ".card{background:#1b1b1b;border:1px solid #333;border-radius:8px;padding:12px;margin:8px 0}"
             ".pri-critical{color:#ff6b6b}.pri-sweep{color:#ffd166}.pri-interactive{color:#8ecae6}.pri-background{color:#999}"
             "small{color:#888}</style>",
             f"<h1>GPU Booker <small>{now:%Y-%m-%d %H:%M:%S}Z · {VERSION} · <a href=/report style='color:#8ecae6'>text report</a></small></h1>"]
        for s in st:
            r = s["resource"]
            h.append(f"<div class=card><h2>{html.escape(r['resource_id'])} <small>{html.escape(r['model'] or '')} · "
                     f"{r['capacity_gb']:.0f} GB budget · shared in use {s['shared_in_use_gb']:.0f} GB</small></h2>")
            if s["active"]:
                for a in s["active"]:
                    h.append(f"<div>&#9654; <b>#{a['id']}</b> {a['mode']} <span class=pri-{a['priority']}>{a['priority']}</span> "
                             f"{html.escape(a['owner_machine'])} until {a['end'][11:16]}Z — {html.escape(a['purpose'])}"
                             f" <small>hb {a.get('heartbeats')} last {str(a.get('last_heartbeat') or '')[11:19]}</small></div>")
            else:
                h.append("<div>idle</div>")
            if s["external_lock"]:
                h.append(f"<div><small>external lockfile HELD by {html.escape(str(s['external_lock'].get('holder')))} "
                         f"since {html.escape(str(s['external_lock'].get('started')))}</small></div>")
            g, ag = s.get("gpu"), s.get("agent")
            if ag:
                ol = ", ".join(x.get("name", "?") for x in ((g or {}).get("ollama") or {}).get("loaded") or []) or "none"
                h.append(f"<div><small>agent {html.escape(str(ag.get('machine')))} {ag['age_s']} s ago"
                         f"{' <b style=color:#b26a00>STALE</b>' if ag.get('stale') else ''} · util {g.get('util_pct')}% · "
                         f"{g.get('temp_c')}°C · {g.get('power_w')} W · mem {g.get('mem_used_gb')}/{g.get('mem_total_gb')} GB · "
                         f"apps {len(g.get('apps') or [])} · ollama: {html.escape(ol)}</small></div>")
            else:
                h.append("<div><small>no agent reporting</small></div>")
            for j in s.get("jobs_running") or []:
                h.append(f"<div><small>job #{j['booking_id']} pid {j['pid']} running{' (from cache)' if j.get('from_cache') else ''}</small></div>")
            h.append("</div>")
        h.append("<div class=card><h2>Upcoming</h2><table><tr><th>#</th><th>start (UTC)</th><th>end</th><th>GPU</th><th>mode</th><th>pri</th><th>owner</th><th>state</th><th>purpose</th></tr>")
        for b in upcoming:
            h.append(f"<tr><td>{b['id']}</td><td>{b['slot'].lower:%m-%d %H:%M}</td><td>{b['slot'].upper:%m-%d %H:%M}</td>"
                     f"<td>{html.escape(b['resource_id'])}</td><td>{b['mode']}{' ' + str(int(b['vram_budget_gb'])) + 'G' if b['vram_budget_gb'] else ''}</td>"
                     f"<td class=pri-{b['priority']}>{b['priority']}</td><td>{html.escape(b['owner_machine'])}</td><td>{b['state']}</td>"
                     f"<td>{html.escape(b['purpose'])}</td></tr>")
        h.append("</table></div>")
        if queue_rows:
            h.append("<div class=card><h2>Queue</h2><table><tr><th>q</th><th>state</th><th>name</th><th>where</th><th>pri</th>"
                     "<th>need</th><th>why waiting / result</th></tr>")
            for q in queue_rows:
                where = f"{q['placed_on']} #{q['booking_id']}" if q["booking_id"] else q["target"]
                h.append(f"<tr><td>{q['id']}</td><td>{q['state']}</td><td>{html.escape(q['name'])}</td><td>{html.escape(where)}</td>"
                         f"<td class=pri-{q['priority']}>{q['priority']}</td><td>{float(q['need_gb']):g} GB</td>"
                         f"<td><small>{html.escape(q['wait_reason'] or '')}</small></td></tr>")
            h.append("</table></div>")
        h.append("<div class=card><h2>Last 50 signals</h2><table>")
        for s in sigs:
            h.append(f"<tr><td><small>{s['ts']:%m-%d %H:%M:%S}</small></td><td style='color:{col[s['severity']]}'>{s['severity']}</td>"
                     f"<td>{html.escape(s['type'])}</td><td>{html.escape(s['from_machine'])}</td><td>{html.escape(s['message'])}</td></tr>")
        h.append("</table></div>")
        return "".join(h)

    return app


async def scheduler(db: str, tick_s: float):
    while True:
        try:
            await asyncio.to_thread(tick, db)
        except Exception:
            log.exception("scheduler tick failed")
        await asyncio.sleep(tick_s)


def serve(db: str, bind: str, port: int, tick_s: float) -> None:
    import uvicorn
    app = build_app(db)

    @app.on_event("startup")
    async def _start():
        asyncio.create_task(scheduler(db, tick_s))
        with connect(db) as c:
            emit(c, type_="COORDINATOR_UP", severity="green",
                 message=f"{VERSION} serving on {bind}:{port} (pid {os.getpid()}, tick {tick_s:g}s)")
            c.commit()

    uvicorn.run(app, host=bind, port=port, log_level="warning", proxy_headers=False)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=os.environ.get("GPUB_DB", "gpub"))
    sub = ap.add_subparsers(dest="cmd", required=True)
    i = sub.add_parser("initdb"); i.add_argument("--hosts", type=Path, default=None,
                                                  help="optional JSON hosts file to fill machine IPs (examples/hosts.example.json)")
    i.add_argument("--lock-path", default="",
                   help="optional external lockfile wrapped for the seeded rtxbox-5090, e.g. /var/lock/gpub_gpu.lock ('' = none)")
    r = sub.add_parser("register"); r.add_argument("machine"); r.add_argument("--ip"); r.add_argument("--os")
    s = sub.add_parser("serve"); s.add_argument("--bind", default="127.0.0.1",
                                                help="bind address: a private LAN/VPN interface, never a public one")
    s.add_argument("--port", type=int, default=8766)
    s.add_argument("--tick", type=float, default=10.0)
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if a.cmd == "initdb":
        ensure_db(a.db); apply_schema(a.db); seed(a.db, a.hosts, a.lock_path or None); return 0
    if a.cmd == "register":
        tok = register(a.db, a.machine, a.ip, a.os)
        print(f"TOKEN for {a.machine} (shown once, store 0600 at ~/.config/gpub/config.json):\n{tok}")
        return 0
    if a.cmd == "serve":
        serve(a.db, a.bind, a.port, a.tick); return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
