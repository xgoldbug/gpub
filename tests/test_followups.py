#!/usr/bin/env python3
"""test_followups.py — 2.3 follow-up + rebook gate for GPUB. Exits NON-ZERO on any failure.
Fixture db (gpub_test, DROPPED and recreated), coordinator on 127.0.0.1:8767 (API only; its tick slowed to an hour, the test
drives queue_tick() / followup_lost_sweep() directly). Job exits are posted the way the host agent posts them. No GPU.

  F1  a clean exit (rc 0) opens nothing
  F2  cut off at slot end, no --rebook -> one OPEN follow-up (kind cut_off), a red FOLLOWUP_OPEN signal, shown in /status
      and /report; a repeated exit report does not open a second one
  F3  --rebook 2: cut off -> re-queued (same GPU, same length, attempt 1/2), placed by the queue; cut off again -> attempt 2;
      then a clean exit -> every follow-up of that work resolved, FOLLOWUP_RESOLVED
  F4  the rebook limit: the next cut-off after the last attempt stays OPEN (red), "limit reached"
  F5  a plain failure (rc 1) is NOT rebooked by default; with rebook_on including 'failed' it is
  F6  exit 75 = more work -> rebooked
  F7  done-check: rc 0 + failing check -> done_check (rebooked); caught SIGTERM + rc 0 without a check -> cut_off;
      caught SIGTERM + rc 0 + passing check -> finished
  F8  a group booking: the follow-up is on the group, the rebook targets the group
  F9  queue dependents of a cut-off request wait for its rebook instead of being skipped
  F10 lost: booking long over, job still 'running' -> one 'lost' follow-up, never duplicated
  F11 resolve: needs a token and a note; 409 the second time; audited; DELETE refused; ?state=all lists resolved
  F12 the agent's done-check runner (rc 0 / 1 / timeout) and the CLI payload (--rebook/--rebook-on/--done-check)
"""
from __future__ import annotations
import argparse, datetime as dt, json, subprocess, sys, tempfile, time, types
from pathlib import Path
import httpx, psycopg
from psycopg.rows import dict_row

HERE = Path(__file__).resolve().parent
PKG = HERE.parent / "gpub"
sys.path.insert(0, str(PKG))
import coordinator as co  # noqa: E402

PY = sys.executable; DB = "gpub_test"; PORT = 8767; BIND = "127.0.0.1"; URL = f"http://{BIND}:{PORT}"
results: list[tuple[str, bool, str]] = []
S1, S2, DUO = "spark1-gb10", "spark2-gb10", "spark-duo"
_pid = [5000]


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


def reset():
    sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")
    sql("UPDATE queue SET state='cancelled', ended_at=now() WHERE state IN ('queued','placed')")
    sql("UPDATE followups SET state='resolved', resolved_by='test', resolved_note='reset' WHERE state IN ('open','rebooked')")


def book(tok, rid, job, minutes=30):
    r = api(tok, "POST", "/bookings", json={"resource_id": rid, "duration_min": minutes, "purpose": "work", "grace_min": 0,
                                            "start": dt.datetime.now(dt.UTC).isoformat(), "job": job})
    assert r.status_code == 201, r.text
    return r.json()["id"]


def driver(bid):
    """The booking the job rides on: a group's driver member (hosted by the group's host machine), else itself."""
    m = sql("SELECT id FROM bookings WHERE pair_id=%s AND job IS NOT NULL ORDER BY id", bid)
    return m[0]["id"] if m else bid


def run_job(tok, bid, rc, slot_end_term=False, done_check_rc=None, note=""):
    """Post started + exited for booking bid's job as its host agent would. Returns the exit response JSON."""
    _pid[0] += 1; pid = _pid[0]; jb = driver(bid)
    api(tok, "POST", f"/bookings/{jb}/job", json={"event": "started", "pid": pid, "log_path": f"/logs/{jb}.log"})
    note = note or ("terminated at slot end (SIGTERM)" if slot_end_term else "")
    r = api(tok, "POST", f"/bookings/{jb}/job", json={"event": "exited", "pid": pid, "exit_code": rc, "log_path": f"/logs/{jb}.log",
                                                     "slot_end_term": slot_end_term, "done_check_rc": done_check_rc, "note": note})
    assert r.status_code == 200, r.text
    # the agent releases the slot after its job exits; do the same so the GPU is free for the next step
    sql("UPDATE bookings SET state='released', end_reason='job_exit', ended_at=now() WHERE (id=%s OR pair_id=%s) AND state IN ('booked','active')",
        bid, bid)
    return r.json(), pid


def fu(where="true", *args):
    return sql(f"SELECT * FROM followups WHERE {where} ORDER BY id", *args)


def queued_rebook(fid):
    f = fu("id=%s", fid)[0]
    return (sql("SELECT * FROM queue WHERE id=%s", f["rebook_queue_id"]) or [None])[0]


def sig(type_, bid):
    return sql("SELECT * FROM signals WHERE type=%s AND booking_id=%s ORDER BY ts", type_, bid)


def run() -> None:
    with psycopg.connect("dbname=postgres", autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    co.ensure_db(DB); co.apply_schema(DB); co.seed(DB, None, None)
    tok = co.register(DB, "headnode", BIND, "linux")        # owner AND host: one token posts bookings and job reports
    sql("""INSERT INTO resources (resource_id, host_machine, model, capacity_gb) VALUES
           ('spark1-gb10','headnode','GB10',105), ('spark2-gb10','headnode','GB10',105) ON CONFLICT DO NOTHING""")
    sql("""INSERT INTO resources (resource_id, host_machine, model, capacity_gb, members) VALUES
           ('spark-duo','headnode','PAIR',210, ARRAY['spark2-gb10','spark1-gb10']) ON CONFLICT DO NOTHING""")
    scratch = Path(tempfile.mkdtemp(prefix="gpub_followup_test_"))
    srv = subprocess.Popen([PY, str(PKG / "coordinator.py"), "--db", DB, "serve", "--bind", BIND, "--port", str(PORT),
                            "--tick", "3600"], stdout=open(scratch / "co.log", "w"), stderr=subprocess.STDOUT)
    try:
        assert wait(_up, 30), "coordinator did not come up"

        # F1
        b = book(tok, S1, {"cmd": "echo ok"}); out, _ = run_job(tok, b, 0)
        check("F1 clean exit -> no follow-up", out.get("followup") is None and not fu("booking_id=%s", b), str(out))
        reset()

        # F2
        b = book(tok, S1, {"cmd": "long work"}); out, pid = run_job(tok, b, -15, slot_end_term=True)
        f = fu("booking_id=%s", b)
        check("F2 cut off without --rebook -> one OPEN cut_off follow-up",
              len(f) == 1 and f[0]["state"] == "open" and f[0]["kind"] == "cut_off" and f[0]["attempt"] == 0 and f[0]["root_booking_id"] == b,
              str(f))
        s = sig("FOLLOWUP_OPEN", b)
        check("F2 red FOLLOWUP_OPEN naming the follow-up and the way to resolve it",
              len(s) == 1 and s[0]["severity"] == "red" and f"f{f[0]['id']}" in s[0]["message"] and "--rebook" in s[0]["message"], str(s))
        st = api(None, "GET", "/status").json()
        check("F2 /status lists it", any(x["id"] == f[0]["id"] for x in st.get("followups", [])), str(st.get("followups"))[:200])
        rep = api(None, "GET", "/report").text
        check("F2 /report opens with a Follow-ups section", "## Follow-ups: 1 need a person" in rep and f"f{f[0]['id']}" in rep, rep[:200])
        api(tok, "POST", f"/bookings/{b}/job", json={"event": "exited", "pid": pid, "exit_code": -15, "slot_end_term": True})
        check("F2 a repeated exit report opens no second follow-up", len(fu("booking_id=%s", b)) == 1)
        reset()

        # F3 rebook chain to success
        b = book(tok, S2, {"cmd": "resumable", "rebook": 2}, minutes=45)
        run_job(tok, b, 143, slot_end_term=True)
        f1 = fu("booking_id=%s", b)[0]; q1 = queued_rebook(f1["id"])
        check("F3 cut off with --rebook 2 -> follow-up 'rebooked' and a queue request",
              f1["state"] == "rebooked" and q1 is not None and q1["state"] == "queued", str((f1["state"], q1)))
        check("F3 rebook = same GPU, same length, same command, attempt 1 of 2",
              q1["target"] == S2 and q1["duration_min"] == 45 and q1["job"]["cmd"] == "resumable"
              and q1["job"]["_rebook_root"] == b and q1["job"]["_rebook_attempt"] == 1 and q1["name"] == f"rebook 1/2 of #{b}",
              str((q1["target"], q1["duration_min"], q1["job"], q1["name"])))
        check("F3 yellow FOLLOWUP_REBOOKED", len(sig("FOLLOWUP_REBOOKED", b)) == 1)
        qtick(); q1 = sql("SELECT * FROM queue WHERE id=%s", q1["id"])[0]
        check("F3 the queue places the rebook at once", q1["state"] == "placed" and q1["booking_id"], str((q1["state"], q1["wait_reason"])))
        b2 = q1["booking_id"]; run_job(tok, b2, -15, slot_end_term=True)
        f2 = fu("booking_id=%s", b2)[0]; q2 = queued_rebook(f2["id"])
        check("F3 attempt 1 cut off -> attempt 2 queued, same root",
              f2["attempt"] == 1 and f2["root_booking_id"] == b and f2["state"] == "rebooked" and q2["job"]["_rebook_attempt"] == 2
              and "_rebook" not in json.dumps({k: v for k, v in q2["job"].items() if not k.startswith("_rebook_")}),
              str((f2, q2["job"])))
        qtick(); b3 = sql("SELECT booking_id FROM queue WHERE id=%s", q2["id"])[0]["booking_id"]
        out, _ = run_job(tok, b3, 0)
        allf = fu("root_booking_id=%s", b)
        check("F3 attempt 2 finishes -> every follow-up of the work resolved by the coordinator",
              len(allf) == 2 and all(x["state"] == "resolved" and x["resolved_by"] == "coordinator" for x in allf), str(allf))
        check("F3 FOLLOWUP_RESOLVED emitted", len(sig("FOLLOWUP_RESOLVED", b3)) == 1)
        reset()

        # F4 limit
        b = book(tok, S2, {"cmd": "w", "rebook": 1}); run_job(tok, b, -15, slot_end_term=True)
        qa = queued_rebook(fu("booking_id=%s", b)[0]["id"]); qtick()
        ba = sql("SELECT booking_id FROM queue WHERE id=%s", qa["id"])[0]["booking_id"]; run_job(tok, ba, -15, slot_end_term=True)
        fl = fu("booking_id=%s", ba)[0]; s = sig("FOLLOWUP_OPEN", ba)
        check("F4 cut off after the last allowed attempt -> OPEN, red, 'limit reached'",
              fl["state"] == "open" and fl["rebook_queue_id"] is None and s and "limit reached (1 of 1)" in s[0]["message"], str((fl, s)))
        reset()

        # F5 failures
        b = book(tok, S1, {"cmd": "crashy", "rebook": 3}); run_job(tok, b, 1)
        f = fu("booking_id=%s", b)[0]
        check("F5 rc 1 with --rebook 3 (default kinds) -> failed, OPEN, not rebooked", f["kind"] == "failed" and f["state"] == "open", str(f))
        b = book(tok, S1, {"cmd": "flaky", "rebook": 3, "rebook_on": ["failed"]}); run_job(tok, b, 1)
        f = fu("booking_id=%s", b)[0]
        check("F5 rebook_on includes 'failed' -> rebooked", f["state"] == "rebooked", str(f))
        reset()

        # F6 exit 75
        b = book(tok, S1, {"cmd": "chunked", "rebook": 5}); run_job(tok, b, 75)
        f = fu("booking_id=%s", b)[0]
        check("F6 exit 75 -> more_work, rebooked", f["kind"] == "more_work" and f["state"] == "rebooked", str(f))
        reset()

        # F7 done-check
        b = book(tok, S1, {"cmd": "wrong queue", "rebook": 1, "done_check": "test -f done"}); run_job(tok, b, 0, done_check_rc=1)
        f = fu("booking_id=%s", b)
        check("F7 rc 0 but the done-check fails -> done_check, rebooked", f and f[0]["kind"] == "done_check" and f[0]["state"] == "rebooked", str(f))
        b = book(tok, S1, {"cmd": "traps TERM"}); run_job(tok, b, 0, slot_end_term=True)
        f = fu("booking_id=%s", b)
        check("F7 caught the slot-end SIGTERM and exited 0, no check -> cut_off", f and f[0]["kind"] == "cut_off", str(f))
        b = book(tok, S1, {"cmd": "traps TERM", "done_check": "true"}); out, _ = run_job(tok, b, 0, slot_end_term=True, done_check_rc=0)
        check("F7 caught SIGTERM, exit 0, check passes -> finished", not fu("booking_id=%s", b), str(out))
        reset()

        # F8 group
        g = book(tok, DUO, {"cmd": "duo work", "rebook": 1}); run_job(tok, g, -15, slot_end_term=True)
        f = fu("booking_id=%s", g); qg = queued_rebook(f[0]["id"]) if f else None
        check("F8 group: the follow-up is on the group booking, the rebook targets the group",
              f and f[0]["resource_id"] == DUO and qg and qg["target"] == DUO and qg["mode"] == "exclusive", str((f, qg)))
        reset()

        # F9 dependents follow the rebook
        a = api(tok, "POST", "/queue", json={"name": "f9a", "target": S1, "duration_min": 30, "job": {"cmd": "a", "rebook": 1}}).json()["id"]
        d = api(tok, "POST", "/queue", json={"name": "f9b", "target": S2, "duration_min": 30, "after_ok": [a], "job": {"cmd": "b"}}).json()["id"]
        qtick(); ab = sql("SELECT booking_id FROM queue WHERE id=%s", a)[0]["booking_id"]
        run_job(tok, ab, -15, slot_end_term=True)
        new = queued_rebook(fu("booking_id=%s", ab)[0]["id"])
        dq = sql("SELECT * FROM queue WHERE id=%s", d)[0]
        check("F9 the dependent now waits on the rebook", dq["after_ok"] == [new["id"]], str(dq["after_ok"]))
        qtick(); dq = sql("SELECT * FROM queue WHERE id=%s", d)[0]; aq = sql("SELECT state FROM queue WHERE id=%s", a)[0]["state"]
        check("F9 original request failed, dependent still queued (not skipped), rebook placed",
              aq == "failed" and dq["state"] == "queued" and sql("SELECT state FROM queue WHERE id=%s", new["id"])[0]["state"] == "placed",
              str((aq, dq["state"], dq["wait_reason"])))
        reset()

        # F10 lost
        b = book(tok, S1, {"cmd": "agent died"})
        api(tok, "POST", f"/bookings/{b}/job", json={"event": "started", "pid": 7777})
        sql("UPDATE bookings SET state='expired', ended_at=now() - interval '2 hours' WHERE id=%s", b)
        for _ in range(2):
            with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:
                co.followup_lost_sweep(c, dt.datetime.now(dt.UTC)); c.commit()
        f = fu("booking_id=%s", b)
        check("F10 booking long over, exit never reported -> exactly one 'lost' follow-up", len(f) == 1 and f[0]["kind"] == "lost", str(f))

        # F11 resolve
        fid = f[0]["id"]
        r = api(None, "POST", f"/followups/{fid}/resolve", json={"note": "x"})
        check("F11 resolve without a token -> 401", r.status_code == 401, str(r.status_code))
        r = api(tok, "POST", f"/followups/{fid}/resolve", json={"note": ""})
        check("F11 resolve without a note -> 422", r.status_code == 422, str(r.status_code))
        r = api(tok, "POST", f"/followups/{fid}/resolve", json={"note": "re-ran by hand as #123"})
        check("F11 resolve -> 200, who and why recorded", r.status_code == 200 and r.json()["resolved_by"] == "headnode"
              and r.json()["resolved_note"] == "re-ran by hand as #123", r.text[:200])
        r = api(tok, "POST", f"/followups/{fid}/resolve", json={"note": "again"})
        check("F11 resolving twice -> 409", r.status_code == 409, str(r.status_code))
        lst = api(None, "GET", "/followups").json(); lall = api(None, "GET", "/followups", params={"state": "all"}).json()
        check("F11 default list hides resolved; ?state=all shows it", all(x["id"] != fid for x in lst) and any(x["id"] == fid for x in lall))
        aud = sql("SELECT count(*) AS n FROM audit_log WHERE action LIKE 'followup_%%'")[0]["n"]
        check("F11 follow-up changes are audited", aud >= 10, f"{aud} rows")
        try:
            sql("DELETE FROM followups WHERE id=%s", fid); deleted = True
        except psycopg.Error:
            deleted = False
        check("F11 DELETE on followups refused (append-only)", not deleted)
    finally:
        srv.terminate()
        try: srv.wait(10)
        except Exception: srv.kill()

    # F12 agent done-check runner + CLI payload (no coordinator needed)
    import agent as ag, cli
    d = Path(tempfile.mkdtemp(prefix="gpub_dc_")); logf = d / "j.log"; logf.write_text("")
    fake = types.SimpleNamespace(a=types.SimpleNamespace(dry=False), rid="r")
    def dc(cmd):
        return ag.Agent.run_done_check(fake, 1, {"log": str(logf), "cwd": str(d), "snapshot": {"job": {"done_check": cmd}}})
    old = ag.DONE_CHECK_TIMEOUT_S; ag.DONE_CHECK_TIMEOUT_S = 1
    try:
        res = (dc("true"), dc("exit 3"), dc("sleep 5"), ag.Agent.run_done_check(fake, 1, {"log": str(logf), "snapshot": {"job": {}}}))
    finally:
        ag.DONE_CHECK_TIMEOUT_S = old
    check("F12 agent done-check: pass 0, fail 3, timeout 124, none configured -> None", res == (0, 3, 124, None), str(res))
    check("F12 done-check output is written to the job log", "# gpub done-check rc=3" in logf.read_text())
    ns = argparse.Namespace(job="python3 w.py", argv=[], cwd=None, env=None, no_extend=False, on_slot_end="term",
                            no_release_on_exit=False, rebook=3, rebook_on="cut_off,failed", done_check="test -f out/done")
    j = cli._job_payload(ns)
    check("F12 CLI: --rebook/--rebook-on/--done-check land in the job payload",
          j["rebook"] == 3 and j["rebook_on"] == ["cut_off", "failed"] and j["done_check"] == "test -f out/done", str(j))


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
    print("=== test_followups: 2.3 follow-ups + rebook ===", flush=True)
    run()
    failed = [r for r in results if not r[1]]
    print(f"\nfollowups: {len(results) - len(failed)}/{len(results)} checks passed")
    if failed:
        print("GATE: FAIL — " + "; ".join(n for n, _, _ in failed)); return 1
    print("GATE: PASS"); return 0


if __name__ == "__main__":
    sys.exit(main())
