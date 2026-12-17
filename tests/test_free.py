#!/usr/bin/env python3
"""test_free.py — v2.1 free-time finder gate for GPUB. Exits NON-ZERO on any failure.
Fixture db (gpub_test, DROPPED and recreated), coordinator on 127.0.0.1:8767 (its own tick slowed to an hour).
No GPU, no production database. Bookings are made through the API exactly as `gpub book` makes them.

  F1  an idle GPU: one window starting now, open past the horizon
  F2  gaps between bookings: a 1 h gap is offered for 1 h, skipped for 2 h; windows come in time order
  F3  'any': the earliest GPU wins; ties go to resources.any_order (spark2 first)
  F4  a group needs every member free: the window opens when the busiest member frees
  F5  mode: an exclusive request waits behind a shared booking, a shared request does not
  F6  notes: queued requests that would take the next opening are counted; a start gate that would hold a job now is shown
  F7  read-only and API edges: nothing is booked, unknown GPU 404, bad duration 422, disabled GPU skipped, /report section
  F8  CLI: `gpub free` prints the windows and a `gpub book --at ...` line; running that line books exactly that window
  F9  (2.1.1) a booking ending on an odd second: the window starts on the next whole minute and the book line works
  F10 (2.1.1) --shared 20G: the book line carries --shared 20G and books beside the shared booking
  F11 (2.1.1) a group with a disabled member is skipped; the horizon is capped at 21 days in 2.2 (recurring-booking expansion)
  F12 (2.1.1) mesh_to_sql: true/false rejected as gate values; gates always written so removing them turns them off
  F13 (2.1.1) agent: a discrete GPU reports free VRAM as mem_avail_gb (not host RAM); unified memory (N/A) reports MemAvailable
"""
from __future__ import annotations
import datetime as dt, json, os, re, shlex, subprocess, sys, tempfile, time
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


def check(name, ok, detail=""):
    results.append((name, bool(ok), detail)); print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""), flush=True)


def api(tok, method, path, **kw):
    h = {"Authorization": f"Bearer {tok}"} if tok else {}
    return httpx.request(method, URL + path, headers=h, timeout=20, **kw)


def sql(q, *args):
    with psycopg.connect(f"dbname={DB}", autocommit=True, row_factory=dict_row) as c:
        cur = c.execute(q, args)
        return cur.fetchall() if cur.description else None


def now():
    return dt.datetime.now(dt.UTC).replace(second=0, microsecond=0)


def book(tok, rid, start_min, dur_min, mode="exclusive", budget=None):
    body = {"resource_id": rid, "start": (now() + dt.timedelta(minutes=start_min)).isoformat(), "duration_min": dur_min,
            "mode": mode, "purpose": "fixture", "grace_min": 0}
    if budget is not None: body["vram_budget_gb"] = budget
    r = api(tok, "POST", "/bookings", json=body)
    assert r.status_code == 201, r.text
    return r.json()


def free(**params):
    r = httpx.get(URL + "/free", params=params, timeout=20)
    return r


def res(body, rid):
    return next(x for x in body["resources"] if x["resource_id"] == rid)


def t(iso):
    return dt.datetime.fromisoformat(iso) if iso else None


def mins_from_now(iso, ref):
    return round((t(iso) - t(ref)).total_seconds() / 60)


def reset():
    sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")
    sql("UPDATE queue SET state='cancelled', ended_at=now() WHERE state IN ('queued','placed')")
    sql("UPDATE resources SET max_temp_c=NULL, settle_s=0, reserve_gb=NULL, enabled=true")


def run() -> None:
    with psycopg.connect("dbname=postgres", autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    co.ensure_db(DB); co.apply_schema(DB); co.seed(DB, None, None)
    sql("INSERT INTO machines (machine, tailnet_ip) VALUES ('spark1','198.51.100.10'), ('spark2','198.51.100.11') ON CONFLICT DO NOTHING")
    sql("""INSERT INTO resources (resource_id, host_machine, model, capacity_gb) VALUES
           ('spark1-gb10','spark1','GB10',105), ('spark2-gb10','spark2','GB10',105) ON CONFLICT DO NOTHING""")
    sql("""INSERT INTO resources (resource_id, host_machine, model, capacity_gb, members) VALUES
           ('spark-duo','spark2','PAIR',210, ARRAY['spark1-gb10','spark2-gb10']) ON CONFLICT DO NOTHING""")
    sql("UPDATE resources SET any_order=1 WHERE resource_id=%s", S2)
    sql("UPDATE resources SET any_order=2 WHERE resource_id=%s", S1)
    tok = co.register(DB, "headnode", BIND, "linux")
    scratch = Path(tempfile.mkdtemp(prefix="gpub_free_test_"))
    srv = subprocess.Popen([PY, str(PKG / "coordinator.py"), "--db", DB, "serve", "--bind", BIND, "--port", str(PORT),
                            "--tick", "3600"], stdout=open(scratch / "co.log", "w"), stderr=subprocess.STDOUT)
    try:
        assert wait(_up, 30), "coordinator did not come up"

        # F1 idle
        b = free(resource=S1, duration_min=60).json()
        w = res(b, S1)["windows"]
        check("F1 idle GPU: one window, starts now, open-ended", len(w) == 1 and mins_from_now(w[0]["start"], b["now"]) <= 0
              and w[0]["end"] is None, str(w))
        check("F1 next = that GPU now", b["next"] and b["next"]["resource_id"] == S1, str(b["next"]))

        # F2 gaps: S2 busy [0,120) and [180,240)
        book(tok, S2, 0, 120); book(tok, S2, 180, 60)
        b = free(resource=S2, duration_min=60).json(); w = res(b, S2)["windows"]
        starts = [mins_from_now(x["start"], b["now"]) for x in w]
        check("F2 1 h: the 1 h gap is offered first, then after the last booking", len(w) == 2
              and 119 <= starts[0] <= 121 and 239 <= starts[1] <= 241 and w[0]["end"] and w[1]["end"] is None, str(starts))
        b = free(resource=S2, duration_min=120).json(); w = res(b, S2)["windows"]
        check("F2 2 h: the 1 h gap is skipped", len(w) == 1 and 239 <= mins_from_now(w[0]["start"], b["now"]) <= 241, str(w))
        b = free(resource=S2, duration_min=60, limit=1).json()
        check("F2 limit=1 returns one window", len(res(b, S2)["windows"]) == 1)
        b = free(resource=S2, duration_min=60, horizon_h=3).json(); w = res(b, S2)["windows"]
        check("F2 horizon: nothing after the horizon is offered", len(w) == 1 and w[0]["end"], str(w))

        # F3 any: S2 busy now (from F2), S1 free -> S1 now; then both free -> spark2 (any_order 1)
        b = free(resource="any", duration_min=60).json()
        check("F3 any: earliest GPU wins (spark1 now while spark2 is busy)",
              b["next"]["resource_id"] == S1 and mins_from_now(b["next"]["start"], b["now"]) <= 0, str(b["next"]))
        check("F3 any lists only single GPUs, in any_order", [x["resource_id"] for x in b["resources"]] == [S2, S1],
              str([x["resource_id"] for x in b["resources"]]))
        reset()
        b = free(resource="any", duration_min=60).json()
        check("F3 any: a tie goes to spark2 (any_order 1)", b["next"]["resource_id"] == S2, str(b["next"]))

        # F4 group: S1 busy [0,60), S2 busy [60,120) -> duo opens at 120
        book(tok, S1, 0, 60); book(tok, S2, 60, 60)
        b = free(resource=DUO, duration_min=60).json(); w = res(b, DUO)["windows"]
        check("F4 group opens when the busiest member frees (+120 min)",
              w and 119 <= mins_from_now(w[0]["start"], b["now"]) <= 121, str(w))
        b2 = free(resource=S1, duration_min=60).json()
        check("F4 the member alone opens sooner (+60 min)",
              59 <= mins_from_now(res(b2, S1)["windows"][0]["start"], b2["now"]) <= 61, str(res(b2, S1)["windows"]))
        reset()

        # F5 shared booking on S1 for 90 min
        book(tok, S1, 0, 90, mode="shared", budget=20)
        b = free(resource=S1, duration_min=60).json()
        check("F5 exclusive waits behind a shared booking", 89 <= mins_from_now(res(b, S1)["windows"][0]["start"], b["now"]) <= 91,
              str(res(b, S1)["windows"]))
        b = free(resource=S1, duration_min=60, mode="shared").json()
        check("F5 shared fits beside it now", mins_from_now(res(b, S1)["windows"][0]["start"], b["now"]) <= 0,
              str(res(b, S1)["windows"]))
        reset()

        # F6 notes: queued ahead + start gate
        sql("UPDATE resources SET max_temp_c=75 WHERE resource_id=%s", S1)          # gate on, no telemetry
        for tgt in (S1, "any"):
            r = api(tok, "POST", "/queue", json={"name": f"f6-{tgt}", "target": tgt, "duration_min": 30, "job": {"cmd": "echo"}})
            assert r.status_code == 201, r.text
        b = free(resource="any", duration_min=60).json()
        check("F6 queued ahead: spark1 counts its own + 'any' requests, spark2 counts 'any'",
              res(b, S1)["queued_ahead"] == 2 and res(b, S2)["queued_ahead"] == 1,
              str((res(b, S1)["queued_ahead"], res(b, S2)["queued_ahead"])))
        r = api(tok, "POST", "/queue", json={"name": "f6-duo", "target": DUO, "duration_min": 30, "job": {"cmd": "echo"}})
        assert r.status_code == 201, r.text
        b = free(resource="any", duration_min=60).json(); bd = free(resource=DUO, duration_min=60).json()
        check("F6 (2.1.1) a group request counts against each member, and member requests against the group",
              res(b, S1)["queued_ahead"] == 3 and res(b, S2)["queued_ahead"] == 2 and res(bd, DUO)["queued_ahead"] == 2,
              str((res(b, S1)["queued_ahead"], res(b, S2)["queued_ahead"], res(bd, DUO)["queued_ahead"])))
        check("F6 gate shown when the calendar is open but a gate holds", res(b, S1).get("gate_now") == "no agent report yet"
              and "gate_now" not in res(b, S2), str((res(b, S1).get("gate_now"), res(b, S2).get("gate_now"))))
        reset()

        # F7 read-only + edges
        n0 = sql("SELECT count(*) AS n FROM bookings")[0]["n"]
        for _ in range(3): free(resource="any", duration_min=60)
        check("F7 read-only: no booking created", sql("SELECT count(*) AS n FROM bookings")[0]["n"] == n0)
        check("F7 unknown GPU -> 404", free(resource="nope", duration_min=60).status_code == 404)
        check("F7 bad duration -> 422", free(resource=S1, duration_min=0).status_code == 422)
        check("F7 bad mode -> 422", free(resource=S1, duration_min=60, mode="weird").status_code == 422)
        sql("UPDATE resources SET enabled=false WHERE resource_id=%s", S1)
        b = free(resource=S1, duration_min=60).json()
        check("F7 disabled GPU reported as skipped", res(b, S1).get("skipped") == "disabled" and b["next"] is None, str(b))
        b = free(resource="any", duration_min=60).json()
        check("F7 'any' leaves a disabled GPU out", [x["resource_id"] for x in b["resources"]] == [S2])
        reset()
        rep = httpx.get(URL + "/report", timeout=20).text
        check("F7 /report has the next-free section", "## Next free 1-hour block" in rep and f"- {S2}: now" in rep, rep[:200])

        # F8 CLI round trip
        book(tok, S2, 0, 120); book(tok, S1, 0, 45)
        cfgp = scratch / "cfg.json"; cfgp.write_text(json.dumps({"url": URL, "machine": "headnode", "token": tok})); cfgp.chmod(0o600)
        env = os.environ | {"GPUB_CONFIG": str(cfgp)}
        out = subprocess.run([PY, str(PKG / "cli.py"), "free", "--for", "1h"], env=env, capture_output=True, text=True)
        print(out.stdout, flush=True)
        line = next((x for x in out.stdout.splitlines() if x.startswith("book it: ")), "")
        check("F8 CLI prints windows for both GPUs and a book line for spark1", out.returncode == 0 and S1 in out.stdout
              and S2 in out.stdout and f"--gpu {S1}" in line, out.stdout[-300:] + out.stderr[-300:])
        cmd = shlex.split(line[len("book it: "):].replace("'...'", "'f8 from gpub free'"))
        out2 = subprocess.run([PY, str(PKG / "cli.py")] + cmd[1:], env=env, capture_output=True, text=True)
        bk = sql("SELECT * FROM bookings WHERE purpose='f8 from gpub free' AND state='booked'")
        start_ok = bk and 44 <= (bk[0]["slot"].lower - now()).total_seconds() / 60 <= 46
        check("F8 the printed book line books that window (+45 min on spark1)", out2.returncode == 0 and bk and start_ok,
              out2.stdout[-200:] + out2.stderr[-300:])
        out3 = subprocess.run([PY, str(PKG / "cli.py"), "free", "--gpu", S1, "--for", "1h", "--within", "1h"],
                              env=env, capture_output=True, text=True)
        check("F8 nothing fits -> exit 3 and says so", out3.returncode == 3 and "nothing fits" in out3.stdout, out3.stdout[-200:])
        reset()

        # F9 odd-second end
        odd = (dt.datetime.now(dt.UTC) + dt.timedelta(minutes=50)).replace(microsecond=0)
        odd = odd.replace(second=23)
        sql("""INSERT INTO bookings (resource_id, owner_machine, mode, priority, state, purpose, slot, tz, enforce, grace_min)
               VALUES (%s,'headnode','exclusive','interactive','booked','odd end', tstzrange(now(), %s, '[)'), 'UTC','soft',0)""", S1, odd)
        b = free(resource=S1, duration_min=60).json(); w0 = t(res(b, S1)["windows"][0]["start"])
        check("F9 window after an odd-second end starts on the next whole minute",
              w0.second == 0 and w0 > odd and (w0 - odd).total_seconds() < 60, str((odd, w0)))
        out = subprocess.run([PY, str(PKG / "cli.py"), "free", "--gpu", S1, "--for", "1h"], env=env, capture_output=True, text=True)
        line = next((x for x in out.stdout.splitlines() if x.startswith("book it: ")), "")
        cmd = shlex.split(line[len("book it: "):].replace("'...'", "'f9'"))
        out2 = subprocess.run([PY, str(PKG / "cli.py")] + cmd[1:], env=env, capture_output=True, text=True)
        check("F9 the printed book line books (no 409)", out2.returncode == 0, out2.stdout[-200:] + out2.stderr[-200:])
        reset()

        # F10 shared
        book(tok, S1, 0, 90, mode="shared", budget=20)
        out = subprocess.run([PY, str(PKG / "cli.py"), "free", "--gpu", S1, "--for", "1h", "--shared", "20G"], env=env, capture_output=True, text=True)
        line = next((x for x in out.stdout.splitlines() if x.startswith("book it: ")), "")
        check("F10 --shared 20G: the book line carries --shared 20G", "--shared 20G" in line, line)
        cmd = shlex.split(line[len("book it: "):].replace("'...'", "'f10'"))
        out2 = subprocess.run([PY, str(PKG / "cli.py")] + cmd[1:], env=env, capture_output=True, text=True)
        check("F10 that line books beside the shared booking", out2.returncode == 0, out2.stdout[-200:] + out2.stderr[-200:])
        reset()

        # F11 disabled member, horizon cap
        sql("UPDATE resources SET enabled=false WHERE resource_id=%s", S1)
        b = free(resource=DUO, duration_min=60).json()
        check("F11 group with a disabled member -> skipped", "member disabled" in (res(b, DUO).get("skipped") or ""), str(res(b, DUO)))
        reset()
        b = free(resource=S2, duration_min=60, horizon_h=24 * 30).json()
        check("F11 horizon capped at 21 days (2.2; was 14)", b["horizon_h"] == 24 * co.HORIZON_DAYS == 24 * 21, str(b["horizon_h"]))

        # F12 mesh_to_sql
        sys.path.insert(0, str(HERE.parent / "tools")); import mesh_to_sql as m2s
        presets, links = m2s.load_presets()
        mesh = json.loads((HERE.parent / "examples" / "mesh.two-sparks.json").read_text())
        mesh["resources"][0]["gates"] = {"max_temp_c": True}
        errs = m2s.resolve(mesh, presets, links)[3]
        check("F12 a boolean gate value is rejected", any("max_temp_c must be a number" in e for e in errs), str(errs))
        mesh["resources"][0].pop("gates"); mesh["resources"][0].pop("any_order")
        _, res_, groups, errs = m2s.resolve(mesh, presets, links)
        sqltxt = m2s.to_sql(res_, groups)
        check("F12 no gates in mesh.json -> gates written as off", not errs and
              "max_temp_c=NULL, settle_s=0, reserve_gb=NULL, any_order=NULL WHERE resource_id='spark2-gb10'" in sqltxt,
              sqltxt[:300] + str(errs))

        # F13 agent memory source
        import agent as ag
        smi = scratch / "smi-discrete"
        smi.write_text("#!/bin/sh\ncase \"$1\" in --query-gpu*) echo '7, 50, 8192, 32768, 100';; *) : ;; esac\n"); smi.chmod(0o755)
        g = ag.sample_gpu(str(smi))
        check("F13 discrete GPU: mem_avail_gb = free VRAM (24 GB of 32)", g.get("mem_avail_gb") == 24.0, str(g))
        smi.write_text("#!/bin/sh\ncase \"$1\" in --query-gpu*) echo '7, 50, [N/A], [N/A], 100';; *) : ;; esac\n")
        g = ag.sample_gpu(str(smi))
        check("F13 unified memory (N/A): mem_avail_gb = host MemAvailable", abs((g.get("mem_avail_gb") or -99) - ag.mem_available_gb()) < 2, str(g))
    finally:
        srv.terminate()
        try: srv.wait(10)
        except subprocess.TimeoutExpired: srv.kill()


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
    print("=== test_free: v2.1 free-time finder ===", flush=True)
    run()
    failed = [r for r in results if not r[1]]
    print(f"\nfree: {len(results) - len(failed)}/{len(results)} checks passed")
    if failed:
        print("GATE: FAIL — " + "; ".join(n for n, _, _ in failed)); return 1
    print("GATE: PASS"); return 0


if __name__ == "__main__":
    sys.exit(main())
