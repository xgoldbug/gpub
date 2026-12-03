#!/usr/bin/env python3
"""test_queue.py — v2 work-queue gate for GPUB. Exits NON-ZERO on any failure.
Fixture db (gpub_test, DROPPED and recreated), coordinator on 127.0.0.1:8767 (API only: its own tick is slowed to an hour
and the test drives coordinator.queue_tick() directly so every step is deterministic). No GPU, no production database.
Agent telemetry and job results are written as the host agents would leave them (telemetry / jobs rows).

  Q1  'any' places on the first GPU of the pool (resources.any_order) and the booking starts now, exclusive, job attached
  Q2  strict order: a later request never takes a GPU an earlier waiting request wants; it may take one the earlier can't use
  Q3  --after-ok: waits while the dependency runs, starts when it succeeds; a failed dependency SKIPS the chain (transitively)
  Q4  --after-end: starts after the dependency ends however it ends
  Q5  heat gate: at/above max_temp_c waits ("GPU 80 C"), below it places
  Q6  measured-memory gate: MemAvailable - reserve_gb must cover need_gb
  Q7  settle: no queued start within settle_s of the last job start on that GPU
  Q8  gates on + no / stale telemetry -> waits; gates off (v1 resource) -> places without telemetry
  Q9  group target: every member gated with need split; job.all_members -> every member runs it with GPUB_RANK/WORLD/MASTER,
      only the driver releases on exit
  Q10 results: done when every expected job exited 0; failed on rc!=0; failed when the booking ended with no job result
  Q11 one queued job per GPU: a second request waits "GPU busy" while the first is placed
  Q12 API: submit validation (unknown --after, all_members without a group), cancel queued 200, cancel placed 409,
      GET /queue run order, /report shows the queue, audit rows written, DELETE on queue refused
  Q13 shared mode runs beside a standing shared booking; exclusive waits behind it
  Q14 (2.1.1) cancel vs place race: a cancelled request is never placed; a placed one cannot be cancelled to 'cancelled'
  Q15 (2.1.1) junk telemetry (temp "81", mem "lots") waits with a reason; a raising queue tick does not stop bookings
  Q16 (2.1.1) all_members: one rank failing ends the request failed and releases the whole group
  Q17 (2.1.1) a placed request whose booking ended long ago with its job still 'running' (agent gone) resolves failed
  Q18 (2.1.1) GET /queue?limit=-1 is not a 500
"""
from __future__ import annotations
import datetime as dt, json, subprocess, sys, tempfile, time
from pathlib import Path
import httpx, psycopg
from psycopg.rows import dict_row

HERE = Path(__file__).resolve().parent
PKG = HERE.parent / "gpub"
sys.path.insert(0, str(PKG))
import coordinator as co  # noqa: E402

PY = sys.executable; DB = "gpub_test"; PORT = 8767; BIND = "127.0.0.1"; URL = f"http://{BIND}:{PORT}"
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


def qtick():
    with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:
        co.queue_tick(c); c.commit()


def q(qid):
    return sql("SELECT * FROM queue WHERE id=%s", qid)[0]


def tel(rid, machine, temp=50, avail=100.0, age_s=0):
    sql("""INSERT INTO telemetry (ts, resource_id, machine, gpu, busy) VALUES (now() - make_interval(secs => %s), %s, %s, %s, false)""",
        age_s, rid, machine, json.dumps({"temp_c": temp, "mem_avail_gb": avail}))


def job_row(bid, state, rc=None, started_ago_s=0):
    sql("""INSERT INTO jobs (booking_id, host_machine, cmd, state, pid, exit_code, started_at, ended_at)
           VALUES (%s, 'x', 'echo', %s, 4242, %s, now() - make_interval(secs => %s), CASE WHEN %s <> 'running' THEN now() END)""",
        bid, state, rc, started_ago_s, state)


def end_booking(bid, state="released"):
    sql("UPDATE bookings SET state=%s, ended_at=now() WHERE (id=%s OR pair_id=%s) AND state IN ('booked','active')", state, bid, bid)


def reset_gpus():
    """End every live booking and settle every placed request so the next scenario starts clean."""
    sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")
    sql("UPDATE queue SET state='cancelled', ended_at=now() WHERE state IN ('queued','placed')")


def book_now(tok, rid):
    r = api(tok, "POST", "/bookings", json={"resource_id": rid, "duration_min": 30, "purpose": "due now", "grace_min": 0,
                                            "start": dt.datetime.now(dt.UTC).isoformat()})
    assert r.status_code == 201, r.text
    return r.json()["id"]


def gates(rid, temp=None, settle=0, reserve=None, order=None):
    sql("UPDATE resources SET max_temp_c=%s, settle_s=%s, reserve_gb=%s, any_order=%s WHERE resource_id=%s",
        temp, settle, reserve, order, rid)


def submit(tok, **kw):
    body = {"name": "t", "duration_min": 30, "job": {"cmd": "echo hi"}} | kw
    return api(tok, "POST", "/queue", json=body)


def run() -> None:
    with psycopg.connect("dbname=postgres", autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    co.ensure_db(DB); co.apply_schema(DB); co.seed(DB, None, None)
    sql("INSERT INTO machines (machine, tailnet_ip) VALUES ('spark1','192.168.100.10'), ('spark2','192.168.100.11') ON CONFLICT DO NOTHING")
    sql("""INSERT INTO resources (resource_id, host_machine, model, capacity_gb) VALUES
           ('spark1-gb10','spark1','GB10',105), ('spark2-gb10','spark2','GB10',105) ON CONFLICT DO NOTHING""")
    sql("""INSERT INTO resources (resource_id, host_machine, model, capacity_gb, members) VALUES
           ('spark-duo','spark2','PAIR',210, ARRAY['spark1-gb10','spark2-gb10']) ON CONFLICT DO NOTHING""")
    tok = co.register(DB, "headnode", BIND, "linux")
    scratch = Path(tempfile.mkdtemp(prefix="gpub_queue_test_"))
    srv = subprocess.Popen([PY, str(PKG / "coordinator.py"), "--db", DB, "serve", "--bind", BIND, "--port", str(PORT),
                            "--tick", "3600"], stdout=open(scratch / "co.log", "w"), stderr=subprocess.STDOUT)
    try:
        assert wait(_up, 30), "coordinator did not come up"
        S1, S2 = "spark1-gb10", "spark2-gb10"

        # Q1 any -> first in pool
        gates(S2, order=1); gates(S1, order=2)
        r = submit(tok, name="q1", target="any", need_gb=10)
        check("Q1 submit 201", r.status_code == 201, r.text[:120]); q1 = r.json()["id"]
        qtick(); x = q(q1)
        b = sql("SELECT * FROM bookings WHERE id=%s", x["booking_id"])[0] if x["booking_id"] else None
        check("Q1 placed on the first pool GPU (spark2)", x["state"] == "placed" and x["placed_on"] == S2, str((x["state"], x["placed_on"], x["wait_reason"])))
        check("Q1 booking: exclusive, starts now, job attached, tagged",
              b and b["mode"] == "exclusive" and b["job"] == {"cmd": "echo hi"} and abs((b["slot"].lower - dt.datetime.now(dt.UTC)).total_seconds()) < 30
              and b["purpose"].startswith(f"[queue #{q1}]"), str(b and (b["mode"], b["purpose"])))
        reset_gpus()

        # Q2 strict order
        blk = api(tok, "POST", "/bookings", json={"resource_id": S2, "mode": "exclusive", "duration_min": 120, "purpose": "Q2 hold",
                                                  "grace_min": 0}).json()["id"]
        a = submit(tok, name="q2a", target=S2).json()["id"]
        b2 = submit(tok, name="q2b", target=S2).json()["id"]
        c2 = submit(tok, name="q2c", target="any").json()["id"]
        qtick()
        check("Q2 earlier request waits on the held GPU", q(a)["state"] == "queued" and "booked now" in (q(a)["wait_reason"] or ""), q(a)["wait_reason"])
        check("Q2 later request for the same GPU waits behind it", q(b2)["state"] == "queued" and "first in line" in (q(b2)["wait_reason"] or ""), q(b2)["wait_reason"])
        check("Q2 'any' request takes the GPU the earlier ones cannot use (spark1)", q(c2)["state"] == "placed" and q(c2)["placed_on"] == S1,
              str((q(c2)["state"], q(c2)["placed_on"], q(c2)["wait_reason"])))
        api(tok, "POST", f"/bookings/{blk}/cancel"); end_booking(blk, "cancelled")
        qtick()
        check("Q2 hold gone -> first request placed, second still behind it", q(a)["state"] == "placed" and q(b2)["state"] == "queued",
              str((q(a)["state"], q(b2)["state"], q(b2)["wait_reason"])))
        reset_gpus()

        # Q3 after-ok
        a = submit(tok, name="q3-train", target=S2).json()["id"]
        b3 = submit(tok, name="q3-score", target=S1, after_ok=[a]).json()["id"]
        c3 = submit(tok, name="q3-merge", target=S1, after_ok=[b3]).json()["id"]
        qtick()
        check("Q3 dependent waits while the dependency runs", q(b3)["state"] == "queued" and "to succeed" in (q(b3)["wait_reason"] or ""), q(b3)["wait_reason"])
        job_row(q(a)["booking_id"], "exited", 0); end_booking(q(a)["booking_id"])
        qtick()
        check("Q3 dependency done -> dependent placed", q(a)["state"] == "done" and q(b3)["state"] == "placed", str((q(a)["state"], q(b3)["state"])))
        job_row(q(b3)["booking_id"], "failed", 3); end_booking(q(b3)["booking_id"])
        qtick()
        check("Q3 failed dependency -> failed with rc, chain skipped", q(b3)["state"] == "failed" and q(b3)["exit_code"] == 3 and q(c3)["state"] == "skipped",
              str((q(b3)["state"], q(b3)["exit_code"], q(c3)["state"])))
        reset_gpus()

        # Q4 after-end
        a = submit(tok, name="q4-job", target=S2).json()["id"]
        rep = submit(tok, name="q4-report", target=S1, after_end=[a]).json()["id"]
        qtick()
        check("Q4 after-end waits while the job runs", q(rep)["state"] == "queued" and "to end" in (q(rep)["wait_reason"] or ""), q(rep)["wait_reason"])
        job_row(q(a)["booking_id"], "failed", 1); end_booking(q(a)["booking_id"])
        qtick()
        check("Q4 job FAILED -> after-end request still runs", q(a)["state"] == "failed" and q(rep)["state"] == "placed", str((q(a)["state"], q(rep)["state"])))
        reset_gpus()

        # Q5 heat
        gates(S2, temp=75, order=1); gates(S1, order=None)
        tel(S2, "spark2", temp=80)
        h = submit(tok, name="q5", target="any").json()["id"]; qtick()
        check("Q5 at 80 C with limit 75 -> waits", q(h)["state"] == "queued" and "GPU 80 C" in (q(h)["wait_reason"] or ""), q(h)["wait_reason"])
        tel(S2, "spark2", temp=75); qtick()
        check("Q5 exactly at the limit still waits", q(h)["state"] == "queued", q(h)["wait_reason"])
        tel(S2, "spark2", temp=60); qtick()
        check("Q5 at 60 C -> placed", q(h)["state"] == "placed", q(h)["wait_reason"])
        reset_gpus()

        # Q6 measured memory
        gates(S2, reserve=16, order=1)
        tel(S2, "spark2", avail=50)
        m = submit(tok, name="q6", target=S2, need_gb=40).json()["id"]; qtick()
        check("Q6 50 GB free - 16 reserve < 40 needed -> waits", q(m)["state"] == "queued" and "needs 40 GB, 34 usable" in (q(m)["wait_reason"] or ""), q(m)["wait_reason"])
        tel(S2, "spark2", avail=70); qtick()
        check("Q6 70 GB free -> placed", q(m)["state"] == "placed", q(m)["wait_reason"])
        reset_gpus()

        # Q7 settle
        gates(S2, settle=600, order=1)
        prev = api(tok, "POST", "/bookings", json={"resource_id": S2, "mode": "exclusive", "duration_min": 1, "purpose": "Q7 prev", "grace_min": 0}).json()["id"]
        job_row(prev, "exited", 0, started_ago_s=120); end_booking(prev)
        s7 = submit(tok, name="q7", target=S2).json()["id"]; qtick()
        check("Q7 a job started 120 s ago, settle 600 -> waits", q(s7)["state"] == "queued" and "just started" in (q(s7)["wait_reason"] or ""), q(s7)["wait_reason"])
        sql("UPDATE jobs SET started_at = now() - interval '11 minutes'")       # every earlier start on this GPU, not just prev
        sql("UPDATE queue SET placed_at = now() - interval '11 minutes' WHERE placed_at IS NOT NULL")
        qtick()
        check("Q7 after the settle time -> placed", q(s7)["state"] == "placed", q(s7)["wait_reason"])
        reset_gpus()

        # Q8 telemetry freshness / v1 resources
        sql("UPDATE resources SET max_temp_c=75 WHERE resource_id=%s", S1)
        f8 = submit(tok, name="q8", target=S1).json()["id"]; qtick()
        check("Q8 gate on, no agent report -> waits", q(f8)["state"] == "queued" and "no agent report" in (q(f8)["wait_reason"] or ""), q(f8)["wait_reason"])
        tel(S1, "spark1", temp=40, age_s=3600); qtick()
        check("Q8 stale report -> waits", q(f8)["state"] == "queued" and "agent silent" in (q(f8)["wait_reason"] or ""), q(f8)["wait_reason"])
        tel(S1, "spark1", temp=40); qtick()
        check("Q8 fresh report -> placed", q(f8)["state"] == "placed", q(f8)["wait_reason"])
        reset_gpus()
        v1 = submit(tok, name="q8-v1", target="spark-a-gb10").json()["id"]; qtick()
        check("Q8 v1 resource (no gates, never reported) -> placed", q(v1)["state"] == "placed", q(v1)["wait_reason"])
        reset_gpus()

        # Q9 group
        for rid in (S1, S2): gates(rid, temp=75, reserve=16)
        tel(S1, "spark1", temp=40, avail=60); tel(S2, "spark2", temp=40, avail=100)
        g = submit(tok, name="q9-duo", target="spark-duo", need_gb=120, job={"cmd": "torchrun x", "all_members": True}).json()["id"]; qtick()
        check("Q9 duo needs 60 each; spark1 has 44 usable -> waits naming spark1",
              q(g)["state"] == "queued" and "spark1-gb10: needs 60 GB, 44 usable" in (q(g)["wait_reason"] or ""), q(g)["wait_reason"])
        tel(S1, "spark1", temp=40, avail=100); qtick()
        x = q(g)
        mem = sql("SELECT resource_id, job FROM bookings WHERE pair_id=%s ORDER BY resource_id", x["booking_id"]) if x["booking_id"] else []
        envs = {m["resource_id"]: ((m["job"] or {}).get("env") or {}) for m in mem}
        check("Q9 duo placed with a member booking on each Spark", x["state"] == "placed" and len(mem) == 2, str((x["state"], x["wait_reason"])))
        check("Q9 all_members: driver rank 0, other rank 1, world 2, master = driver IP",
              envs.get(S2, {}).get("GPUB_RANK") == "0" and envs.get(S1, {}).get("GPUB_RANK") == "1"
              and envs.get(S1, {}).get("GPUB_WORLD_SIZE") == "2" and envs.get(S1, {}).get("GPUB_MASTER_ADDR") == "192.168.100.11", str(envs))
        rel = {m["resource_id"]: (m["job"] or {}).get("release_on_exit", True) for m in mem}
        check("Q9 all_members: no rank releases on exit (the driver finishing first must not cut the others off)",
              rel.get(S2) is False and rel.get(S1) is False, str(rel))

        # Q10 results on the group: both ranks must exit 0
        ids = {m["resource_id"]: m for m in sql("SELECT id, resource_id FROM bookings WHERE pair_id=%s", x["booking_id"])}
        job_row(ids[S2]["id"], "exited", 0); qtick()
        check("Q10 one rank done, other still running -> still placed", q(g)["state"] == "placed", q(g)["state"])
        job_row(ids[S1]["id"], "exited", 0); qtick()
        check("Q10 every rank exited 0 -> done", q(g)["state"] == "done", q(g)["state"])
        live = sql("SELECT count(*) AS n FROM bookings WHERE (id=%s OR pair_id=%s) AND state IN ('booked','active')", x["booking_id"], x["booking_id"])[0]["n"]
        check("Q10 all_members done -> the coordinator releases the whole group", live == 0, f"{live} live rows")
        reset_gpus()
        for rid in (S1, S2): gates(rid)
        gates(S2, order=1)
        ns = submit(tok, name="q10-noshow", target=S2).json()["id"]; qtick()
        end_booking(q(ns)["booking_id"], "expired"); qtick()
        check("Q10 booking ended with no job result -> failed", q(ns)["state"] == "failed" and "before its job finished" in (q(ns)["wait_reason"] or ""),
              str((q(ns)["state"], q(ns)["wait_reason"])))
        reset_gpus()

        # Q14 cancel vs place race
        for rid in (S1, S2): gates(rid)
        gates(S2, order=1)
        rq = submit(tok, name="q14", target=S2).json()["id"]
        stale = sql("SELECT * FROM queue WHERE id=%s", rq)[0]          # the tick has read it as queued ...
        api(tok, "POST", f"/queue/{rq}/cancel")                          # ... then the owner cancels ...
        with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:  # ... then the tick tries to place it
            r_ = c.execute("SELECT * FROM resources WHERE resource_id=%s", (S2,)).fetchone()
            co._place(c, stale, r_, dt.datetime.now(dt.UTC)); c.commit()
        nb = sql("SELECT count(*) AS n FROM bookings WHERE purpose LIKE %s AND state IN ('booked','active')", f"[queue #{rq}]%")[0]["n"]
        check("Q14 cancelled while the tick held it -> stays cancelled, no booking", q(rq)["state"] == "cancelled" and nb == 0,
              str((q(rq)["state"], nb)))
        rq2 = submit(tok, name="q14b", target=S2).json()["id"]; qtick()
        r = api(tok, "POST", f"/queue/{rq2}/cancel")
        check("Q14 cancel after placement -> 409, row stays placed", r.status_code == 409 and q(rq2)["state"] == "placed",
              str((r.status_code, q(rq2)["state"])))
        reset_gpus()

        # Q15 junk telemetry
        gates(S2, temp=75, reserve=16, order=1)
        sql("""INSERT INTO telemetry (ts, resource_id, machine, gpu, busy) VALUES (now(), %s, 'spark2', %s, false)""",
            S2, json.dumps({"temp_c": "hot", "mem_avail_gb": 100}))
        j1 = submit(tok, name="q15", target=S2).json()["id"]; qtick()
        check("Q15 temp 'hot' -> waits 'bad temperature reading' (no crash)", q(j1)["state"] == "queued"
              and "bad temperature reading" in (q(j1)["wait_reason"] or ""), q(j1)["wait_reason"])
        sql("""INSERT INTO telemetry (ts, resource_id, machine, gpu, busy) VALUES (now(), %s, 'spark2', %s, false)""",
            S2, json.dumps({"temp_c": "40", "mem_avail_gb": "lots"}))
        qtick()
        check("Q15 numeric string temp accepted; mem 'lots' -> 'bad free-memory reading'",
              "bad free-memory reading" in (q(j1)["wait_reason"] or ""), q(j1)["wait_reason"])
        reset_gpus(); gates(S2, order=1)
        due = book_now(tok, S1)
        orig = co.queue_tick
        co.queue_tick = lambda c, now=None: (_ for _ in ()).throw(RuntimeError("boom"))
        try:
            co.tick(DB)
        finally:
            co.queue_tick = orig
        st = sql("SELECT state FROM bookings WHERE id=%s", due)[0]["state"]
        check("Q15 a queue tick that raises does not stop a due booking from going active", st == "active", st)
        reset_gpus()

        # Q16 all_members: a rank fails -> failed + group released
        g2 = submit(tok, name="q16-duo", target="spark-duo", job={"cmd": "torchrun x", "all_members": True}).json()["id"]; qtick()
        x2 = q(g2)
        ids2 = {m["resource_id"]: m for m in sql("SELECT id, resource_id FROM bookings WHERE pair_id=%s", x2["booking_id"])}
        job_row(ids2[S2]["id"], "running"); job_row(ids2[S1]["id"], "failed", 1); qtick()
        live2 = sql("SELECT count(*) AS n FROM bookings WHERE (id=%s OR pair_id=%s) AND state IN ('booked','active')", x2["booking_id"], x2["booking_id"])[0]["n"]
        check("Q16 one rank failed -> request failed and the group released", q(g2)["state"] == "failed" and live2 == 0,
              str((q(g2)["state"], live2)))
        reset_gpus()

        # Q17 agent gone: booking over, job still 'running'
        a1 = submit(tok, name="q17", target=S2).json()["id"]; qtick()
        b17 = q(a1)["booking_id"]; job_row(b17, "running"); end_booking(b17, "expired"); qtick()
        check("Q17 just ended, job still running -> still placed (the agent may report)", q(a1)["state"] == "placed", q(a1)["state"])
        sql("UPDATE bookings SET ended_at = now() - interval '2 hours' WHERE id=%s", b17); qtick()
        check("Q17 ended long ago, no exit report -> failed", q(a1)["state"] == "failed"
              and "never reported" in (q(a1)["wait_reason"] or ""), str((q(a1)["state"], q(a1)["wait_reason"])))
        reset_gpus()

        # Q18 limit
        r = api(None, "GET", "/queue", params={"limit": -1})
        check("Q18 GET /queue?limit=-1 -> 200", r.status_code == 200, str(r.status_code))

        # Q11 one queued job per GPU
        o1 = submit(tok, name="q11a", target=S2).json()["id"]; qtick()
        o2 = submit(tok, name="q11b", target=S2, mode="shared", need_gb=5).json()["id"]; qtick()
        check("Q11 second request waits 'GPU busy' while the first is placed", q(o1)["state"] == "placed" and q(o2)["state"] == "queued"
              and "GPU busy" in (q(o2)["wait_reason"] or ""), q(o2)["wait_reason"])
        reset_gpus()

        # Q12 API
        r = submit(tok, name="bad", target="any", after_ok=[999999])
        check("Q12 unknown --after -> 404", r.status_code == 404, r.text[:100])
        r = submit(tok, name="bad", target="any", job={"cmd": "x", "all_members": True})
        check("Q12 all_members without a group -> 422", r.status_code == 422, r.text[:100])
        r = submit(tok, name="bad", target="spark-duo", mode="shared", need_gb=4)
        check("Q12 shared on a group -> 422", r.status_code == 422, r.text[:100])
        r = api(None, "POST", "/queue", json={"name": "x", "duration_min": 5, "job": {"cmd": "x"}})
        check("Q12 no token -> 401", r.status_code == 401, r.text[:80])
        hold = api(tok, "POST", "/bookings", json={"resource_id": S2, "mode": "exclusive", "duration_min": 60, "purpose": "Q12 hold", "grace_min": 0}).json()["id"]
        w1 = submit(tok, name="q12-first", target=S2, priority="background").json()["id"]
        w2 = submit(tok, name="q12-urgent", target=S2, priority="critical").json()["id"]
        qtick()
        lst = api(None, "GET", "/queue", params={"state": "queued"}).json()
        line = {x["id"]: x.get("line") for x in lst}
        check("Q12 run order: critical before background", line.get(w2) == 1 and line.get(w1) == 2, str(line))
        r = api(tok, "POST", f"/queue/{w1}/cancel")
        check("Q12 cancel queued -> 200", r.status_code == 200 and q(w1)["state"] == "cancelled", r.text[:100])
        api(tok, "POST", f"/bookings/{hold}/cancel"); qtick()
        r = api(tok, "POST", f"/queue/{w2}/cancel")
        check("Q12 cancel placed -> 409 naming its booking", r.status_code == 409 and "booking #" in r.text, r.text[:120])
        rep = api(None, "GET", "/report").text
        check("Q12 /report has a Queue section", "## Queue" in rep and "q12-urgent" in rep)
        aud = sql("SELECT count(*) AS n FROM audit_log WHERE action LIKE 'queue_%%'")[0]["n"]
        check("Q12 queue changes are audited", aud >= 10, f"{aud} rows")
        try:
            sql("DELETE FROM queue WHERE id=%s", w1); deleted = True
        except psycopg.Error:
            deleted = False
        check("Q12 DELETE on queue refused (append-only)", not deleted)
        reset_gpus()

        # Q13 shared beside a standing shared booking
        stand = api(tok, "POST", "/bookings", json={"resource_id": S1, "mode": "shared", "vram_budget_gb": 85, "duration_min": 600,
                                                    "purpose": "Q13 staff model", "grace_min": 0}).json()["id"]
        ex = submit(tok, name="q13-excl", target=S1, need_gb=10).json()["id"]
        sh = submit(tok, name="q13-shared", target=S1, mode="shared", need_gb=15).json()["id"]
        qtick()
        check("Q13 exclusive waits behind the standing shared booking", q(ex)["state"] == "queued" and "booked now" in (q(ex)["wait_reason"] or ""), q(ex)["wait_reason"])
        api(tok, "POST", f"/queue/{ex}/cancel"); qtick()
        bs = sql("SELECT mode, vram_budget_gb FROM bookings WHERE id=%s", q(sh)["booking_id"]) if q(sh)["booking_id"] else []
        check("Q13 shared request placed beside it with budget = need", q(sh)["state"] == "placed" and bs and bs[0]["mode"] == "shared"
              and float(bs[0]["vram_budget_gb"]) == 15, str((q(sh)["state"], q(sh)["wait_reason"], bs)))
        api(tok, "POST", f"/bookings/{stand}/cancel")
    finally:
        srv.terminate()
        try: srv.wait(10)
        except Exception: srv.kill()


def wait(pred, timeout, step=1.0):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = pred()
        if v: return v
        time.sleep(step)
    return None


def _up():
    try: return httpx.get(URL + "/time", timeout=2).status_code == 200
    except Exception: return False


def main() -> int:
    print("=== test_queue: v2 work queue + start gates ===", flush=True)
    run()
    failed = [r for r in results if not r[1]]
    print(f"\nqueue: {len(results) - len(failed)}/{len(results)} checks passed")
    if failed:
        print("GATE: FAIL — " + "; ".join(n for n, _, _ in failed)); return 1
    print("GATE: PASS"); return 0


if __name__ == "__main__":
    sys.exit(main())
