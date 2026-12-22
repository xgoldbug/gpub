#!/usr/bin/env python3
"""health.py — the pure rules behind named jobs, group roles and booking health. No I/O here; imported by the coordinator and
unit-tested without a database.

A job must be NAMED, and a group booking must say which member is its driver, so that a reader of /status never calls a
healthy group down just because the group row and its passive members carry no heartbeat of their own.
"""
from __future__ import annotations
import os, re
from typing import Any, Optional

ROLES = ("single", "group", "driver", "member")
HEALTH = ("ok", "hold", "down", "pending")


def derive_job_name(job: Optional[dict], purpose: str) -> str:
    """A short name when the caller gave none: the job script's basename (without .sh/.py and date suffixes kept), else the purpose head."""
    cmd = (job or {}).get("cmd")
    if isinstance(cmd, list) and cmd: cmd = " ".join(str(x) for x in cmd)
    if isinstance(cmd, str) and cmd.strip():
        parts = cmd.strip().split()
        cand = parts[1] if parts[0] in ("bash", "sh", "python3", "python", "zsh") and len(parts) > 1 else parts[0]
        base = os.path.basename(cand.strip('"\''))
        base = re.sub(r"\.(sh|py)$", "", base)
        if base: return base[:64]
    p = re.sub(r"^\[[^\]]*\]\s*", "", purpose or "").strip()
    p = re.sub(r"\s+", " ", p)
    return (p[:64] or "unnamed")


def job_name_policy(env: dict, today: Any) -> tuple[str, Optional[str]]:
    """How a booking with no job name is treated: ('require', why) = refused, ('grace', date-or-None) = accepted with a
    derived name and a yellow JOB_NAME_MISSING signal. GPUB_REQUIRE_JOB_NAME=1 refuses now; GPUB_JOB_NAME_REQUIRED_FROM=
    YYYY-MM-DD refuses from that day on (and is quoted in the signal before it). A date that cannot be read is ignored."""
    if str(env.get("GPUB_REQUIRE_JOB_NAME", "")).strip() == "1":
        return "require", None
    raw = str(env.get("GPUB_JOB_NAME_REQUIRED_FROM", "")).strip()
    if raw:
        try:
            import datetime as _dt
            d = _dt.date.fromisoformat(raw)
            return ("require", raw) if today >= d else ("grace", raw)
        except (ValueError, TypeError):
            pass
    return "grace", None


def normalize_model(name: Any) -> Optional[str]:
    if not isinstance(name, str): return None
    n = re.sub(r"\s+", " ", name.strip())[:120]
    return n or None


CONTAINER_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


def normalize_containers(names: Any) -> list[str]:
    """Container names as the runtime prints them; anything that is not a plain name is dropped. At most 16, order kept."""
    if isinstance(names, str): names = [names]
    out: list[str] = []
    for n in names or []:
        n = str(n).strip().lstrip("/")
        if CONTAINER_NAME.match(n) and n not in out:
            out.append(n)
    return out[:16]


def normalize_job_name(name: Optional[str]) -> Optional[str]:
    if not name: return None
    n = re.sub(r"\s+", "-", name.strip())[:64]
    return n or None


def health(row: dict, driver: Optional[dict], now_ts: float, job_running: bool, driver_job_running: bool = False) -> dict:
    """row: {role, state, grace_min, heartbeats, last_heartbeat_ts, slot_start_ts}; driver: the driver row's same fields or None.
    Returns {health, effective_heartbeats, effective_last_heartbeat_ts, via}.
      single/driver : ok   = a job is running, or a heartbeat arrived within grace;
                      hold = no lease required (grace 0) and inside the slot;
                      down = grace elapsed since slot start (or last heartbeat) with no job and no heartbeat.
      group/member  : mirrors the DRIVER (via=driver_booking_id); without a driver row it is a hold.
      not active    : pending."""
    role = row.get("role") or "single"
    if row.get("state") != "active":
        return {"health": "pending", "effective_heartbeats": 0, "effective_last_heartbeat_ts": None, "via": None}
    if role in ("group", "member") and driver is not None:
        d = health(driver, None, now_ts, driver_job_running)
        return {"health": d["health"], "effective_heartbeats": d["effective_heartbeats"], "effective_last_heartbeat_ts": d["effective_last_heartbeat_ts"], "via": driver.get("id")}
    hb = int(row.get("heartbeats") or 0); last = row.get("last_heartbeat_ts"); grace = int(row.get("grace_min") or 0) * 60
    if job_running: h = "ok"
    elif grace == 0: h = "hold"
    elif last is not None and now_ts - float(last) <= grace: h = "ok"
    else:
        ref = float(last) if last is not None else float(row.get("slot_start_ts") or now_ts)
        h = "down" if now_ts - ref > grace else "ok"
    return {"health": h, "effective_heartbeats": hb, "effective_last_heartbeat_ts": last, "via": None}
