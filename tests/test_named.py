#!/usr/bin/env python3
"""test_named.py — gate for named jobs, group roles, health, head-box reports, squatter ownership, and the 2.4 pieces (job name
required after a grace period, model and container fields, the outside notifier). Exits NON-ZERO on any failure. Fixture db (gpub_test, DROPPED and recreated), coordinator on 127.0.0.1:8767.
No GPU, no production database.

  H*  health.py rules (the mesh's gpub_tests_1207 unit checks, unchanged in meaning)
  N1  a booking with no name gets one DERIVED from its job script; role single
  N2  a caller's name is normalised and marked 'caller'
  N3  a group booking: group row role 'group', one 'driver' member, the rest 'member', all pointing at the driver; names copied
  N4  /status: an active group row and its passive member report the DRIVER's health (health_via = the driver's booking)
  N5  a queue request's name becomes the booking's job_name
  N6  a recurring template's occurrences carry its job_name
  N7  head-box report: only the group's host machine may POST /agents/<group>/report; /status then shows that agent
  N8  a 2.2-style client (no job_name in the body) still books
  N9  model and containers are stored, cleaned, copied to every group member and shown in /status; job.model is read too
  N10 grace period: a booking with no name is accepted, named by derivation, and raises ONE yellow JOB_NAME_MISSING to its owner
  N11 a rebook keeps the job name, model and containers of the work it continues
  N12 notifier: a new FOLLOWUP_OPEN goes to GPUB_NOTIFY_CMD once as JSON; other types, old signals and a second sweep send nothing;
      a failing command is retried NOTIFY_TRIES times and then left alone
  N13 a coordinator with GPUB_REQUIRE_JOB_NAME=1, or a GPUB_JOB_NAME_REQUIRED_FROM date that has passed, refuses a booking with
      no name (422) and takes one with a name; a date still ahead only warns; queue requests and recurrences keep working
  N15 a job with a done-check, run by an agent too old to run it, opens a follow-up instead of passing as finished
  N14 GPUB_STATUS_ALIASES gives /status readers written against older field names the key they expect
  S*  agent: proc_ancestors / proc_start_ts / container helpers (squatter ownership)
"""
from __future__ import annotations
import datetime as dt, json, os, subprocess, sys, tempfile, time
from pathlib import Path
import httpx, psycopg
from psycopg.rows import dict_row

HERE = Path(__file__).resolve().parent
PKG = HERE.parent / "gpub"
sys.path.insert(0, str(PKG))
import coordinator as co  # noqa: E402
import agent as ag  # noqa: E402
import health as H  # noqa: E402

PY = sys.executable; DB = "gpub_test"; PORT = 8767; BIND = "127.0.0.1"; URL = f"http://{BIND}:{PORT}"
S1, S2, DUO = "spark1-gb10", "spark2-gb10", "spark-duo"
results: list[tuple[str, bool, str]] = []


def check(name, ok, detail=""):
    results.append((name, bool(ok), detail)); print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""), flush=True)


def api(tok, method, path, **kw):
    h = {"Authorization": f"Bearer {tok}"} if tok else {}
    return httpx.request(method, URL + path, headers=h, timeout=20, **kw)


def sql(q, *args):
    with psycopg.connect(f"dbname={DB}", autocommit=True, row_factory=dict_row) as c:
        cur = c.execute(q, args)
        return cur.fetchall() if cur.description else None


def _up():
    try: return httpx.get(URL + "/time", timeout=2).status_code == 200
    except Exception: return False


def unit() -> None:
    check("H name from bash job script", H.derive_job_name({"cmd": "bash /a/b/eval_box_job.sh box 17100"}, "x") == "eval_box_job")
    check("H name from python job (list cmd)", H.derive_job_name({"cmd": ["python3", "/a/b/deepread_1126.py", "run"]}, "") == "deepread_1126")
    check("H name from purpose, group prefix stripped", H.derive_job_name(None, "[spark-duo #19] batch 2 deep read") == "batch 2 deep read")
    check("H unnamed when nothing", H.derive_job_name(None, "") == "unnamed")
    check("H normalize collapses spaces, caps at 64", H.normalize_job_name("  batch  l2 ") == "batch-l2" and len(H.normalize_job_name("x" * 100)) == 64)
    now = time.time()
    drv = {"id": 30, "role": "driver", "state": "active", "grace_min": 5, "heartbeats": 601, "last_heartbeat_ts": now - 30, "slot_start_ts": now - 3600}
    grp = {"id": 29, "role": "group", "state": "active", "grace_min": 0, "heartbeats": 0, "last_heartbeat_ts": None, "slot_start_ts": now - 3600}
    mem = dict(grp, id=31, role="member")
    check("H driver with a fresh heartbeat is ok", H.health(drv, None, now, False)["health"] == "ok")
    g = H.health(grp, drv, now, False)
    check("H group row mirrors its driver", g["health"] == "ok" and g["via"] == 30 and g["effective_heartbeats"] == 601, str(g))
    check("H passive member mirrors its driver", H.health(mem, drv, now, False)["health"] == "ok")
    dead = dict(drv, last_heartbeat_ts=now - 3600, heartbeats=3)
    check("H driver silent past grace is down, and so is its group", H.health(dead, None, now, False)["health"] == "down" and H.health(grp, dead, now, False)["health"] == "down")
    check("H running job, no heartbeat yet: ok", H.health(dict(drv, heartbeats=0, last_heartbeat_ts=None, slot_start_ts=now - 10), None, now, True)["health"] == "ok")
    check("H no-lease single booking is a hold", H.health(dict(grp, role="single"), None, now, False)["health"] == "hold")
    check("H not active is pending", H.health({"id": 2, "role": "single", "state": "booked", "grace_min": 5}, None, now, False)["health"] == "pending")
    check("H single, grace elapsed, nothing: down", H.health({"id": 4, "role": "single", "state": "active", "grace_min": 5, "heartbeats": 0, "last_heartbeat_ts": None, "slot_start_ts": now - 900}, None, now, False)["health"] == "down")
    # squatter ownership helpers
    p = subprocess.Popen(["sleep", "30"])
    try:
        check("S proc_ancestors of a child holds this process", os.getpid() in ag.proc_ancestors(p.pid), str(ag.proc_ancestors(p.pid)))
        st = ag.proc_start_ts(p.pid)
        check("S proc_start_ts of a new child is now (within 5 s)", st is not None and abs(st - time.time()) < 5, str(st))
        mine = ag.proc_start_ts(os.getpid())
        check("S a process older than the child starts earlier", mine is not None and st is not None and mine <= st)
    finally:
        p.kill(); p.wait()
    check("S a pid that does not exist: no ancestors, no start time", ag.proc_ancestors(2 ** 30) == set() and ag.proc_start_ts(2 ** 30) is None)
    cid = "ab12" * 16
    check("S container id read from cgroup v2 (docker scope), cgroup v1 path and podman scope",
          ag.container_id_from_cgroup(f"0::/system.slice/docker-{cid}.scope\n") == cid
          and ag.container_id_from_cgroup(f"12:devices:/docker/{cid}\n11:cpu:/docker/{cid}\n") == cid
          and ag.container_id_from_cgroup(f"0::/machine.slice/libpod-{cid}.scope/container\n") == cid)
    check("S a process in no container has no container id", ag.container_id_from_cgroup("0::/user.slice/user-1000.slice/session-3.scope\n") is None
          and ag.container_id_from_cgroup("") is None and ag.proc_container_id(2 ** 30) is None)
    check("S this test process is in no declared container", ag.in_declared_container(os.getpid(), {"vllm-main"}, {cid: "vllm-main"}) is False
          or ag.proc_container_id(os.getpid()) == cid)
    real = ag.proc_container_id
    try:
        ag.proc_container_id = lambda pid: cid
        check("S a process in a declared container is the job; in another container, or with nothing declared, it is not",
              ag.in_declared_container(1234, {"vllm-main"}, {cid: "vllm-main"}) is True
              and ag.in_declared_container(1234, {"vllm-main"}, {cid: "someone-else"}) is False
              and ag.in_declared_container(1234, set(), {cid: "vllm-main"}) is False
              and ag.in_declared_container(1234, {"vllm-main"}, {}) is False)
    finally:
        ag.proc_container_id = real
    check("S running_containers answers a dict even with no runtime to ask", isinstance(ag.running_containers(2.0), dict))
    d = dt.date
    check("H name policy: default is grace with no date", H.job_name_policy({}, d(2026, 1, 1)) == ("grace", None))
    check("H name policy: GPUB_REQUIRE_JOB_NAME=1 refuses now", H.job_name_policy({"GPUB_REQUIRE_JOB_NAME": "1"}, d(2026, 1, 1))[0] == "require")
    check("H name policy: before the date warns and quotes it, on and after the date refuses",
          H.job_name_policy({"GPUB_JOB_NAME_REQUIRED_FROM": "2026-02-01"}, d(2026, 1, 31)) == ("grace", "2026-02-01")
          and H.job_name_policy({"GPUB_JOB_NAME_REQUIRED_FROM": "2026-02-01"}, d(2026, 2, 1)) == ("require", "2026-02-01")
          and H.job_name_policy({"GPUB_JOB_NAME_REQUIRED_FROM": "2026-02-01"}, d(2027, 1, 1))[0] == "require")
    check("H name policy: a date that cannot be read is ignored (grace)", H.job_name_policy({"GPUB_JOB_NAME_REQUIRED_FROM": "soon"}, d(2026, 1, 1)) == ("grace", None))
    check("H model cleaned: spaces collapsed, empty is None, capped at 120",
          H.normalize_model("  qwen3   32b ") == "qwen3 32b" and H.normalize_model("  ") is None and H.normalize_model(None) is None and len(H.normalize_model("m" * 300)) == 120)
    check("H containers cleaned: plain names kept in order, duplicates and unsafe names dropped, at most 16",
          H.normalize_containers(["vllm-main", "/vllm-main", "a b", "x;rm", "rank_1", ""]) == ["vllm-main", "rank_1"]
          and H.normalize_containers("one") == ["one"] and H.normalize_containers(None) == [] and len(H.normalize_containers([f"c{i}" for i in range(40)])) == 16)


def run() -> None:
    with psycopg.connect("dbname=postgres", autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    co.ensure_db(DB); co.apply_schema(DB); co.seed(DB, None, None)
    sql("INSERT INTO machines (machine, tailnet_ip) VALUES ('spark1','198.51.100.10'), ('spark2','198.51.100.11') ON CONFLICT DO NOTHING")
    sql("""INSERT INTO resources (resource_id, host_machine, model, capacity_gb) VALUES
           ('spark1-gb10','spark1','GB10',105), ('spark2-gb10','spark2','GB10',105) ON CONFLICT DO NOTHING""")
    sql("""INSERT INTO resources (resource_id, host_machine, model, capacity_gb, members) VALUES
           ('spark-duo','spark2','PAIR',210, ARRAY['spark1-gb10','spark2-gb10']) ON CONFLICT DO NOTHING""")
    tok = co.register(DB, "headnode", BIND, "linux")
    scratch = Path(tempfile.mkdtemp(prefix="gpub_named_test_"))
    srv = subprocess.Popen([PY, str(PKG / "coordinator.py"), "--db", DB, "serve", "--bind", BIND, "--port", str(PORT),
                            "--tick", "3600"], stdout=open(scratch / "co.log", "w"), stderr=subprocess.STDOUT)
    try:
        t0 = time.time()
        while not _up() and time.time() - t0 < 30: time.sleep(0.3)
        assert _up(), "coordinator did not come up"
        now = dt.datetime.now(dt.UTC)
        at = lambda h: (now + dt.timedelta(hours=h)).isoformat()

        r = api(tok, "POST", "/bookings", json={"resource_id": S1, "start": at(1), "duration_min": 30, "purpose": "p",
                                                "job": {"cmd": "bash /x/y/eval_box_job.sh a 1"}})
        b = r.json() if r.status_code == 201 else {}
        check("N1 no name given: derived from the job script, role single",
              r.status_code == 201 and b.get("job_name") == "eval_box_job" and b.get("job_name_source") == "derived" and b.get("role") == "single", r.text[:200])

        r = api(tok, "POST", "/bookings", json={"resource_id": S1, "start": at(2), "duration_min": 30, "job_name": "  nightly   eval "})
        b = r.json() if r.status_code == 201 else {}
        check("N2 caller's name normalised, source caller", b.get("job_name") == "nightly-eval" and b.get("job_name_source") == "caller", r.text[:200])

        r = api(tok, "POST", "/bookings", json={"resource_id": DUO, "duration_min": 30, "purpose": "duo work", "job_name": "duo-job",
                                                "job": {"cmd": "echo hi"}})
        g = r.json() if r.status_code == 201 else {}
        mem = sql("SELECT * FROM bookings WHERE pair_id=%s ORDER BY resource_id", g.get("id", -1))
        drv = [m for m in mem if m["role"] == "driver"]; pas = [m for m in mem if m["role"] == "member"]
        check("N3 group row: role group, points at its driver", g.get("role") == "group" and len(drv) == 1 and g.get("driver_booking_id") == drv[0]["id"], r.text[:300])
        check("N3 driver is the host's member (spark2-gb10) and carries the job; the other is a passive member pointing at it",
              len(drv) == 1 and drv[0]["resource_id"] == S2 and drv[0]["job"] is not None and len(pas) == 1 and pas[0]["job"] is None
              and pas[0]["driver_booking_id"] == drv[0]["id"], str([(m["resource_id"], m["role"], m["driver_booking_id"]) for m in mem]))
        check("N3 members carry the group's job name", all(m["job_name"] == "duo-job" for m in mem), str([m["job_name"] for m in mem]))

        ids = [g.get("id", -1)] + [m["id"] for m in mem]
        sql("UPDATE bookings SET state='active' WHERE id = ANY(%s)", ids)
        sql("INSERT INTO leases (booking_id, holder_machine, last_heartbeat, heartbeats) VALUES (%s, 'headnode', now(), 7) ON CONFLICT (booking_id) DO UPDATE SET last_heartbeat=now(), heartbeats=7", drv[0]["id"])
        st = {x["resource"]["resource_id"]: x for x in api(None, "GET", "/status").json()["resources"]}
        ga = (st[DUO]["active"] or [{}])[0]; pa = (st[S1]["active"] or [{}])[0]; da = (st[S2]["active"] or [{}])[0]
        check("N4 driver row is ok on its own heartbeat", da.get("health") == "ok" and da.get("health_via") is None and da.get("job_name") == "duo-job", json.dumps(da)[:300])
        check("N4 group row reports the driver's health (via the driver, 7 heartbeats)",
              ga.get("health") == "ok" and ga.get("health_via") == drv[0]["id"] and ga.get("effective_heartbeats") == 7, json.dumps(ga)[:300])
        check("N4 passive member reports the driver's health", pa.get("health") == "ok" and pa.get("health_via") == drv[0]["id"], json.dumps(pa)[:300])
        sql("UPDATE leases SET last_heartbeat = now() - interval '2 hours' WHERE booking_id=%s", drv[0]["id"])
        sql("UPDATE bookings SET slot = tstzrange(now() - interval '3 hours', upper(slot), '[)') WHERE id = ANY(%s)", ids)
        st = {x["resource"]["resource_id"]: x for x in api(None, "GET", "/status").json()["resources"]}
        check("N4 driver silent past its grace: driver, group row and passive member all read down",
              [(st[k]["active"] or [{}])[0].get("health") for k in (S2, DUO, S1)] == ["down", "down", "down"],
              str([(st[k]["active"] or [{}])[0].get("health") for k in (S2, DUO, S1)]))
        sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")

        r = api(tok, "POST", "/queue", json={"name": "My Job", "duration_min": 30, "target": S1, "job": {"cmd": "echo hi"}})
        with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:
            co.queue_tick(c); c.commit()
        qb = sql("SELECT b.* FROM queue q JOIN bookings b ON b.id=q.booking_id WHERE q.id=%s", r.json().get("id", -1)) if r.status_code == 201 else []
        check("N5 a queue request's name is its booking's job_name", bool(qb) and qb[0]["job_name"] == "My-Job" and qb[0]["job_name_source"] == "caller",
              r.text[:200] + " " + str([(x["job_name"], x["job_name_source"]) for x in qb]))
        sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")
        sql("UPDATE queue SET state='cancelled', ended_at=now() WHERE state IN ('queued','placed')")

        r = api(tok, "POST", "/bookings", json={"resource_id": S1, "start": at(3), "duration_min": 10, "rrule": "FREQ=DAILY", "tz": "UTC", "job_name": "daily-x"})
        tid = r.json().get("id", -1) if r.status_code == 201 else -1
        with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:
            co.rrule_expand(c); c.commit()
        occ = sql("SELECT job_name, job_name_source, role FROM bookings WHERE parent_id=%s", tid)
        check("N6 a template's occurrences carry its job_name", len(occ) >= 2 and all(o["job_name"] == "daily-x" and o["role"] == "single" for o in occ),
              r.text[:160] + f" occurrences={len(occ)}")

        body = {"gpu": {"members": {S1: {"stale": False}}}, "ollama": {"loaded": []}, "agent": {"role": "head", "version": "gpub_head_agent_1206"}}
        r1 = api(tok, "POST", f"/agents/{DUO}/report", json=body)            # the duo is hosted by spark2: headnode is refused
        sql("UPDATE resources SET host_machine='headnode' WHERE resource_id=%s", DUO)   # make this machine the head box
        r2 = api(tok, "POST", f"/agents/{DUO}/report", json=body)
        check("N7 head-box report: refused from a machine that does not host the group (403), accepted from the host (201)",
              r1.status_code == 403 and r2.status_code == 201, f"{r1.status_code} {r2.status_code}")
        st = {x["resource"]["resource_id"]: x for x in api(None, "GET", "/status").json()["resources"]}
        check("N7 /status shows the group's head agent", (st[DUO].get("agent") or {}).get("role") == "head" and (st[DUO]["agent"] or {}).get("stale") is False, json.dumps(st[DUO].get("agent"))[:200])

        r = api(tok, "POST", "/bookings", json={"resource_id": S2, "start": at(5), "duration_min": 15, "purpose": "old client"})
        check("N8 a body with no job_name (2.2 client) still books; name from the purpose", r.status_code == 201 and r.json().get("job_name") == "old client", r.text[:200])
        sg = sql("SELECT severity, to_machines FROM signals WHERE type='JOB_NAME_MISSING' AND booking_id=%s", r.json().get("id", -1) if r.status_code == 201 else -1)
        check("N10 grace period: that unnamed booking raised ONE yellow JOB_NAME_MISSING addressed to its owner",
              len(sg) == 1 and sg[0]["severity"] == "yellow" and sg[0]["to_machines"] == ["headnode"], str(sg))
        named = sql("SELECT count(*) AS n FROM signals s JOIN bookings b ON b.id=s.booking_id WHERE s.type='JOB_NAME_MISSING' AND b.job_name_source='caller'")
        occs = sql("SELECT count(*) AS n FROM signals s JOIN bookings b ON b.id=s.booking_id WHERE s.type='JOB_NAME_MISSING' AND b.parent_id IS NOT NULL")
        check("N10 no JOB_NAME_MISSING for a booking that was named, nor for a recurrence of a template", named[0]["n"] == 0 and occs[0]["n"] == 0, f"{named} {occs}")
        sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active','template')")

        sql("UPDATE resources SET host_machine='spark2' WHERE resource_id=%s", DUO)
        r = api(tok, "POST", "/bookings", json={"resource_id": DUO, "duration_min": 30, "purpose": "serve", "job_name": "serve-big",
                                                "model": "  qwen3   32b ", "containers": ["vllm-main", "/vllm-main", "bad name", "rank1"],
                                                "job": {"cmd": "echo hi"}})
        g = r.json() if r.status_code == 201 else {}
        mem = sql("SELECT resource_id, model, containers FROM bookings WHERE pair_id=%s ORDER BY resource_id", g.get("id", -1))
        check("N9 model and containers stored cleaned on the group row", g.get("model") == "qwen3 32b" and g.get("containers") == ["vllm-main", "rank1"], r.text[:300])
        check("N9 every member carries the same model and containers (a rank on a passive member is recognised there)",
              len(mem) == 2 and all(m["model"] == "qwen3 32b" and m["containers"] == ["vllm-main", "rank1"] for m in mem), str(mem))
        sql("UPDATE bookings SET state='active' WHERE id=%s OR pair_id=%s", g.get("id", -1), g.get("id", -1))
        st = {x["resource"]["resource_id"]: x for x in api(None, "GET", "/status").json()["resources"]}
        check("N9 /status shows the model on the active rows", (st[DUO]["active"] or [{}])[0].get("model") == "qwen3 32b" and (st[S1]["active"] or [{}])[0].get("model") == "qwen3 32b",
              json.dumps((st[DUO]["active"] or [{}])[0])[:200])
        sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")
        r = api(tok, "POST", "/bookings", json={"resource_id": S1, "start": at(6), "duration_min": 15, "job_name": "j", "job": {"cmd": "echo hi", "model": "from-job", "containers": ["c1"]}})
        check("N9 job.model / job.containers are read when the body gives none; no model stays empty",
              r.status_code == 201 and r.json().get("model") == "from-job" and r.json().get("containers") == ["c1"], r.text[:200])
        r = api(tok, "POST", "/queue", json={"name": "q-model", "duration_min": 30, "target": S2, "model": "glm-x", "containers": ["qc"], "job": {"cmd": "echo hi"}})
        with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:
            co.queue_tick(c); c.commit()
        qb = sql("SELECT b.* FROM queue q JOIN bookings b ON b.id=q.booking_id WHERE q.id=%s", r.json().get("id", -1)) if r.status_code == 201 else []
        check("N9 a queue request's model and containers reach its booking", bool(qb) and qb[0]["model"] == "glm-x" and qb[0]["containers"] == ["qc"] and qb[0]["job_name"] == "q-model",
              r.text[:200] + str([(x["model"], x["containers"]) for x in qb]))
        sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")
        sql("UPDATE queue SET state='cancelled', ended_at=now() WHERE state IN ('queued','placed')")

        # N11: a job that asks for another slot (exit 75) with rebook 1 -> the rebooked booking keeps name, model, containers
        r = api(tok, "POST", "/bookings", json={"resource_id": S1, "duration_min": 20, "purpose": "long work", "job_name": "long-work", "model": "m-1",
                                                "containers": ["lw"], "job": {"cmd": "echo hi", "rebook": 1}})
        b0 = r.json() if r.status_code == 201 else {}
        with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:
            row = c.execute("SELECT * FROM bookings WHERE id=%s", (b0.get("id", -1),)).fetchone()
            c.execute("UPDATE bookings SET state='released', end_reason='holder_release', ended_at=now() WHERE id=%s", (row["id"],))
            f = co.followup_on_exit(c, row, None, 75, False, None, None); c.commit()
            co.queue_tick(c); c.commit()
        nb = sql("SELECT b.* FROM queue q JOIN bookings b ON b.id=q.booking_id WHERE q.id=%s", (f or {}).get("rebook_queue_id") or -1)
        check("N11 the rebooked booking keeps the job name (and its source), model and containers",
              bool(nb) and nb[0]["id"] != b0.get("id") and nb[0]["job_name"] == "long-work" and nb[0]["job_name_source"] == "caller"
              and nb[0]["model"] == "m-1" and nb[0]["containers"] == ["lw"], str(f)[:200] + " " + str([(x["job_name"], x["job_name_source"], x["model"], x["containers"]) for x in nb]))
        sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")
        sql("UPDATE queue SET state='cancelled', ended_at=now() WHERE state IN ('queued','placed')")

        # N15: a done-check the agent never ran (older agent) must not pass for finished work, and must not loop
        r = api(tok, "POST", "/bookings", json={"resource_id": S2, "duration_min": 20, "purpose": "checked work", "job_name": "checked-work",
                                                "job": {"cmd": "echo hi", "rebook": 2, "done_check": "test -f /tmp/x"}})
        b5 = r.json() if r.status_code == 201 else {}
        with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:
            row = c.execute("SELECT * FROM bookings WHERE id=%s", (b5.get("id", -1),)).fetchone()
            c.execute("UPDATE bookings SET state='released', end_reason='holder_release', ended_at=now() WHERE id=%s", (row["id"],))
            f5 = co.followup_on_exit(c, row, None, 0, False, None, None); c.commit()
            row6 = c.execute("""INSERT INTO bookings (resource_id, owner_machine, mode, state, purpose, slot, job, job_name, end_reason, ended_at)
                                VALUES (%s,'headnode','exclusive','released','checked ok', tstzrange(now() - interval '3 hours', now() - interval '2 hours','[)'),
                                        %s, 'checked-ok', 'holder_release', now()) RETURNING *""", (S2, json.dumps({"cmd": "echo hi", "done_check": "true"}))).fetchone()
            f6 = co.followup_on_exit(c, row6, None, 0, False, 0, None); c.commit()
        check("N15 exit 0 with a done-check the agent never ran: an OPEN follow-up for a person, not re-queued, and it says why",
              bool(f5) and f5["kind"] == "done_check" and f5["state"] == "open" and f5["rebook_queue_id"] is None and "NOT RUN" in f5["detail"], str(f5)[:300])
        check("N15 exit 0 with a done-check that ran and passed is finished (no follow-up)", f6 is None, str(f6)[:200])
        sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")

        # N12: the outside notifier
        out = scratch / "notified.jsonl"; hook = scratch / "hook.py"
        hook.write_text("import sys\nopen(sys.argv[1], 'a').write(sys.stdin.read().strip() + '\\n')\n")
        sql("UPDATE signals SET mirrored=true")                               # everything so far counts as already handled
        with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:
            s1 = co.emit(c, type_="FOLLOWUP_OPEN", severity="red", message="f1: needs a person", booking_id=b0.get("id"), resource_id=S1, ack_required=True)
            co.emit(c, type_="BOOKING_CREATED", severity="green", message="not a notify type")
            s3 = co.emit(c, type_="FOLLOWUP_OPEN", severity="red", message="old one")
            c.execute("UPDATE signals SET ts = now() - interval '30 hours' WHERE signal_id=%s", (s3,)); c.commit()
            os.environ.pop("GPUB_NOTIFY_CMD", None)
            n0 = co.notify_sweep(c)
            os.environ["GPUB_NOTIFY_CMD"] = f"{PY} {hook} {out}"
            n1 = co.notify_sweep(c); n2 = co.notify_sweep(c)
            lines = [json.loads(x) for x in out.read_text().splitlines()] if out.exists() else []
            check("N12 no command configured: nothing is sent", n0 == 0)
            check("N12 the new FOLLOWUP_OPEN is sent once as JSON, with the booking's job name and model; other types and old signals are not",
                  n1 == 1 and n2 == 0 and len(lines) == 1 and lines[0].get("signal_id") == s1 and lines[0].get("type") == "FOLLOWUP_OPEN"
                  and lines[0].get("job_name") == "long-work" and lines[0].get("model") == "m-1" and lines[0].get("booking_id") == b0.get("id"),
                  f"n1={n1} n2={n2} lines={json.dumps(lines)[:300]}")
            check("N12 that signal is marked sent; the old one is not", sql("SELECT mirrored FROM signals WHERE signal_id=%s", s1)[0]["mirrored"] is True
                  and sql("SELECT mirrored FROM signals WHERE signal_id=%s", s3)[0]["mirrored"] is False)
            s4 = co.emit(c, type_="FOLLOWUP_REBOOKED", severity="yellow", message="re-queued"); c.commit()
            os.environ["GPUB_NOTIFY_CMD"] = f"{PY} -c 'import sys; sys.exit(3)'"
            fails = [co.notify_sweep(c) for _ in range(co.NOTIFY_TRIES + 3)]
            row4 = sql("SELECT id, mirrored FROM signals WHERE signal_id=%s", s4)[0]
            check("N12 a failing command: never marked sent, tried NOTIFY_TRIES times and then left alone",
                  sum(fails) == 0 and row4["mirrored"] is False and co._notify_tries.get(row4["id"]) == co.NOTIFY_TRIES, f"tries={co._notify_tries.get(row4['id'])}")
            os.environ["GPUB_NOTIFY_CMD"] = "/nonexistent/notifier --x"
            co._notify_tries.clear()
            check("N12 a command that does not exist does not raise", co.notify_sweep(c) == 0)
            os.environ.pop("GPUB_NOTIFY_CMD", None); co._notify_tries.clear()

        # N13: coordinators that refuse unnamed bookings
        def second(env_extra: dict, port: int):
            env = dict(os.environ) | env_extra
            p = subprocess.Popen([PY, str(PKG / "coordinator.py"), "--db", DB, "serve", "--bind", BIND, "--port", str(port), "--tick", "3600"],
                                 stdout=open(scratch / f"co{port}.log", "w"), stderr=subprocess.STDOUT, env=env)
            u = f"http://{BIND}:{port}"; t1 = time.time()
            while time.time() - t1 < 30:
                try:
                    if httpx.get(u + "/time", timeout=2).status_code == 200: break
                except Exception: time.sleep(0.3)
            return p, u
        hdr = {"Authorization": f"Bearer {tok}"}
        yday = (dt.date.today() - dt.timedelta(days=1)).isoformat(); ahead = (dt.date.today() + dt.timedelta(days=30)).isoformat()
        for label, env_extra, port, refuse in (("GPUB_REQUIRE_JOB_NAME=1", {"GPUB_REQUIRE_JOB_NAME": "1", "GPUB_STATUS_ALIASES": "old_lock=external_lock, nope=missing_key"}, PORT + 1, True),
                                               ("a required-from date that has passed", {"GPUB_JOB_NAME_REQUIRED_FROM": yday}, PORT + 2, True),
                                               ("a required-from date still ahead", {"GPUB_JOB_NAME_REQUIRED_FROM": ahead}, PORT + 3, False)):
            p2, u = second(env_extra, port)
            try:
                ra = httpx.post(u + "/bookings", headers=hdr, timeout=20, json={"resource_id": S1, "start": at(8), "duration_min": 10, "purpose": "no name"})
                rb = httpx.post(u + "/bookings", headers=hdr, timeout=20, json={"resource_id": S1, "start": at(9), "duration_min": 10, "purpose": "named", "job_name": "named-one"})
                rq = httpx.post(u + "/queue", headers=hdr, timeout=20, json={"name": "q-ok", "duration_min": 10, "target": S2, "job": {"cmd": "echo hi"}})
                if port == PORT + 1:
                    e0 = httpx.get(u + "/status", timeout=20).json()["resources"][0]; e1 = api(None, "GET", "/status").json()["resources"][0]
                    check("N14 GPUB_STATUS_ALIASES: /status entries also carry the old key with the new key's value; unknown sources add nothing; off by default",
                          "old_lock" in e0 and e0["old_lock"] == e0["external_lock"] and "nope" not in e0 and "old_lock" not in e1, str(sorted(e0))[:200])
                if refuse:
                    check(f"N13 {label}: no name is refused (422, says job_name), a named booking and a queue request are taken",
                          ra.status_code == 422 and "job_name" in ra.text and rb.status_code == 201 and rq.status_code == 201, f"{ra.status_code} {rb.status_code} {rq.status_code} {ra.text[:120]}")
                else:
                    msg = sql("SELECT message FROM signals WHERE type='JOB_NAME_MISSING' AND booking_id=%s", ra.json().get("id", -1) if ra.status_code == 201 else -1)
                    check(f"N13 {label}: no name is still taken, and the signal quotes the date", ra.status_code == 201 and rb.status_code == 201 and bool(msg) and ahead in msg[0]["message"],
                          f"{ra.status_code} {rb.status_code} {msg}")
            finally:
                p2.terminate()
                try: p2.wait(10)
                except subprocess.TimeoutExpired: p2.kill()
            sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")
            sql("UPDATE queue SET state='cancelled', ended_at=now() WHERE state IN ('queued','placed')")
        r = api(tok, "POST", "/bookings", json={"resource_id": S1, "start": at(10), "duration_min": 10, "rrule": "FREQ=DAILY", "tz": "UTC", "purpose": "old template"})
        tid2 = r.json().get("id", -1) if r.status_code == 201 else -1
        os.environ["GPUB_REQUIRE_JOB_NAME"] = "1"
        try:
            with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:
                co.rrule_expand(c); c.commit()
        finally:
            os.environ.pop("GPUB_REQUIRE_JOB_NAME", None)
        occ2 = sql("SELECT job_name FROM bookings WHERE parent_id=%s", tid2)
        check("N13 a template made before names were required keeps producing its recurrences when they are", len(occ2) >= 2 and all(o["job_name"] == "old template" for o in occ2), f"{len(occ2)}")

        log = (scratch / "co.log").read_text() + "".join((scratch / f"co{PORT + i}.log").read_text() for i in (1, 2, 3))
        check("coordinator logs have no traceback", "Traceback" not in log, log[-600:] if "Traceback" in log else "")
    finally:
        srv.terminate()
        try: srv.wait(10)
        except subprocess.TimeoutExpired: srv.kill()


def main() -> int:
    print("=== test_named: named jobs, roles, health, head-box report, squatter ownership; 2.4 name policy, model, containers, notifier ===", flush=True)
    unit(); run()
    failed = [r for r in results if not r[1]]
    print(f"\nnamed: {len(results) - len(failed)}/{len(results)} checks passed")
    if failed:
        print("GATE: FAIL — " + "; ".join(n for n, _, _ in failed)); return 1
    print("GATE: PASS"); return 0


if __name__ == "__main__":
    sys.exit(main())
