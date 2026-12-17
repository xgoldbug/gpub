#!/usr/bin/env python3
"""test_caps.py — v2.2 capabilities gate for GPUB. Exits NON-ZERO on any failure.
Fixture db (gpub_test, DROPPED and recreated), coordinator on 127.0.0.1:8767 (its own tick slowed to an hour; the test
drives coordinator.queue_tick() directly). Agent reports are written as telemetry rows, as a 2.2 agent leaves them.
No GPU, no production database.

  C1  submit --needs: stored, ':latest' dropped, duplicates removed; bad needs (spaces, too many) refused 422
  C2  'any' + a need only Spark-2 has: placed on Spark-2 although Spark-1 is first in the pool and free
  C3  a need no GPU has: waits, the reason names each GPU and what it lacks
  C4  unmet needs hold no place in line: a later request for the same GPU still starts
  C5  freshness: a silent agent's caps do not count; resources.caps (fixed) always count
  C6  an agent older than 2.2 (no caps in its report): needs wait with that reason; a request without needs still places
  C7  a group target: every member must have every need
  C8  /status lists caps + caps_note; /free --needs leaves out a GPU that lacks one and says why
  C9  agent collect_caps: Ollama tags -> ollama + ollama:<model> (':latest' dropped), --cap-dir subfolders, --cap;
      Ollama not answering -> no ollama entries
  C10 CLI: gpub submit --needs (repeatable + comma), gpub queue --needs, gpub caps, gpub free --needs
  C11 recurring bookings are written 21 days ahead by default (HORIZON_DAYS)
"""
from __future__ import annotations
import datetime as dt, http.server, json, os, subprocess, sys, tempfile, threading, time
from pathlib import Path
import httpx, psycopg
from psycopg.rows import dict_row

HERE = Path(__file__).resolve().parent
PKG = HERE.parent / "gpub"
sys.path.insert(0, str(PKG))
import coordinator as co  # noqa: E402
import agent as ag  # noqa: E402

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


def qtick():
    with psycopg.connect(f"dbname={DB}", row_factory=dict_row) as c:
        co.queue_tick(c); c.commit()


def q(qid):
    return sql("SELECT * FROM queue WHERE id=%s", qid)[0]


def tel(rid, machine, caps=None, age_s=0):
    agent = {"version": "gpub-agent 2.2"} if caps is not None else {"version": "gpub-agent 2.1.2"}
    if caps is not None: agent["caps"] = caps
    sql("""INSERT INTO telemetry (ts, resource_id, machine, gpu, agent, busy)
           VALUES (now() - make_interval(secs => %s), %s, %s, %s, %s, false)""",
        age_s, rid, machine, json.dumps({"temp_c": 40, "mem_avail_gb": 100}), json.dumps(agent))


def reset():
    sql("UPDATE bookings SET state='cancelled', end_reason='test_reset', ended_at=now() WHERE state IN ('booked','active')")
    sql("UPDATE queue SET state='cancelled', ended_at=now() WHERE state IN ('queued','placed')")
    sql("UPDATE resources SET caps='{}'")


def submit(tok, **kw):
    body = {"name": "t", "duration_min": 30, "job": {"cmd": "echo hi"}} | kw
    return api(tok, "POST", "/queue", json=body)


class _Tags(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({"models": [{"name": "qwen4-35b-a3b-16k:latest"}, {"name": "qwen3:8b"}]}).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json"); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass


def run() -> None:
    with psycopg.connect("dbname=postgres", autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    co.ensure_db(DB); co.apply_schema(DB); co.seed(DB, None, None)
    sql("INSERT INTO machines (machine, tailnet_ip) VALUES ('spark1','198.51.100.10'), ('spark2','198.51.100.11') ON CONFLICT DO NOTHING")
    sql("""INSERT INTO resources (resource_id, host_machine, model, capacity_gb) VALUES
           ('spark1-gb10','spark1','GB10',105), ('spark2-gb10','spark2','GB10',105) ON CONFLICT DO NOTHING""")
    sql("""INSERT INTO resources (resource_id, host_machine, model, capacity_gb, members) VALUES
           ('spark-duo','spark2','PAIR',210, ARRAY['spark1-gb10','spark2-gb10']) ON CONFLICT DO NOTHING""")
    sql("UPDATE resources SET any_order=1 WHERE resource_id=%s", S1)     # Spark-1 first, as on the live mesh since 12/17
    sql("UPDATE resources SET any_order=2 WHERE resource_id=%s", S2)
    tok = co.register(DB, "headnode", BIND, "linux")
    scratch = Path(tempfile.mkdtemp(prefix="gpub_caps_test_"))
    srv = subprocess.Popen([PY, str(PKG / "coordinator.py"), "--db", DB, "serve", "--bind", BIND, "--port", str(PORT),
                            "--tick", "3600"], stdout=open(scratch / "co.log", "w"), stderr=subprocess.STDOUT)
    S2CAPS = ["ollama", "ollama:qwen4-35b-a3b-16k", "base/qwen3-14b"]
    S1CAPS = ["base/qwen3-14b", "base/qwen3-8b"]
    try:
        assert wait(_up, 30), "coordinator did not come up"

        # C1 storage + validation
        r = submit(tok, name="c1", target=S2, needs=["ollama:qwen4-35b-a3b-16k:latest", "ollama:qwen4-35b-a3b-16k", " base/qwen3-14b "])
        check("C1 submit with needs 201", r.status_code == 201, r.text[:200])
        check("C1 needs normalised (':latest' dropped, deduped, trimmed)",
              r.json().get("needs") == ["ollama:qwen4-35b-a3b-16k", "base/qwen3-14b"], str(r.json().get("needs")))
        r2 = submit(tok, name="c1b", needs=["has space"])
        r3 = submit(tok, name="c1c", needs=[f"x{i}" for i in range(co.NEED_MAX + 1)])
        check("C1 a need with a space -> 422; too many -> 422", r2.status_code == 422 and r3.status_code == 422,
              f"{r2.status_code} {r3.status_code}")
        reset()

        # C2 any + need only on Spark-2
        tel(S1, "spark1", S1CAPS); tel(S2, "spark2", S2CAPS)
        qa = submit(tok, name="c2", target="any", needs=["ollama:qwen4-35b-a3b-16k"]).json()["id"]
        qtick(); x = q(qa)
        check("C2 'any' + Ollama need: placed on Spark-2 (Spark-1 first in pool, but lacks it)",
              x["state"] == "placed" and x["placed_on"] == S2, str((x["state"], x["placed_on"], x["wait_reason"])))
        qb = submit(tok, name="c2b", target="any", needs=["base/qwen3-14b"]).json()["id"]
        qtick(); x = q(qb)
        check("C2 a need both have: Spark-1 (first in pool, free)", x["state"] == "placed" and x["placed_on"] == S1,
              str((x["state"], x["placed_on"], x["wait_reason"])))
        reset()

        # C3 nobody has it
        tel(S1, "spark1", S1CAPS); tel(S2, "spark2", S2CAPS)
        qc = submit(tok, name="c3", target="any", needs=["ollama:gemma4:12b"]).json()["id"]
        qtick(); x = q(qc)
        w = x["wait_reason"] or ""
        check("C3 nobody has it: waits, names both GPUs and the missing need",
              x["state"] == "queued" and S1 in w and S2 in w and "lacks ollama:gemma4:12b" in w, w)
        # C4 holds no place in line: a later request for Spark-2 still starts
        qd = submit(tok, name="c4", target=S2, needs=["ollama:gemma4:12b"]).json()["id"]
        qe = submit(tok, name="c4b", target=S2).json()["id"]
        qtick()
        check("C4 an earlier request with unmet needs does not block a later one on the same GPU",
              q(qd)["state"] == "queued" and q(qe)["state"] == "placed" and q(qe)["placed_on"] == S2,
              str((q(qd)["state"], q(qe)["state"], q(qe)["wait_reason"])))
        reset()

        # C5 freshness + fixed caps
        sql("UPDATE telemetry SET ts = ts - make_interval(secs => %s) WHERE resource_id=%s", int(co.AGENT_STALE_S) + 600, S2)
        tel(S2, "spark2", S2CAPS, age_s=int(co.AGENT_STALE_S) + 60)     # the newest report, and it is stale
        qf = submit(tok, name="c5", target=S2, needs=["ollama"]).json()["id"]
        qtick(); x = q(qf)
        check("C5 silent agent: its caps do not count", x["state"] == "queued" and "agent silent" in (x["wait_reason"] or ""),
              str(x["wait_reason"]))
        sql("UPDATE resources SET caps='{ollama}' WHERE resource_id=%s", S2)
        qtick(); x = q(qf)
        check("C5 resources.caps (fixed) counts even with the agent silent", x["state"] == "placed", str((x["state"], x["wait_reason"])))
        reset()

        # C6 old agent
        tel(S1, "spark1", None); tel(S2, "spark2", None)
        qg = submit(tok, name="c6", target=S1, needs=["base/qwen3-8b"]).json()["id"]
        qh = submit(tok, name="c6b", target=S2).json()["id"]
        qtick()
        check("C6 agent older than 2.2: needs wait, with that reason", q(qg)["state"] == "queued"
              and "older than 2.2" in (q(qg)["wait_reason"] or ""), str(q(qg)["wait_reason"]))
        check("C6 a request without needs places as in 2.1", q(qh)["state"] == "placed", str(q(qh)["wait_reason"]))
        reset()

        # C7 group
        tel(S1, "spark1", S1CAPS); tel(S2, "spark2", S2CAPS)
        qi = submit(tok, name="c7", target=DUO, needs=["base/qwen3-8b"]).json()["id"]
        qtick(); x = q(qi)
        check("C7 group: a need one member lacks -> waits, names that member",
              x["state"] == "queued" and S2 in (x["wait_reason"] or "") and "lacks base/qwen3-8b" in (x["wait_reason"] or ""),
              str(x["wait_reason"]))
        qj = submit(tok, name="c7b", target=DUO, needs=["base/qwen3-14b"]).json()["id"]
        qtick(); x = q(qj)
        check("C7 group: a need both members have -> placed", x["state"] == "placed" and x["placed_on"] == DUO,
              str((x["state"], x["wait_reason"])))
        reset()

        # C8 /status + /free
        tel(S1, "spark1", S1CAPS); tel(S2, "spark2", S2CAPS)
        st = httpx.get(URL + "/status", timeout=20).json()
        r1 = next(r for r in st["resources"] if r["resource"]["resource_id"] == S1)
        check("C8 /status lists caps, no note while fresh", r1["caps"] == sorted(S1CAPS) and r1["caps_note"] is None, str(r1.get("caps")))
        b = httpx.get(URL + "/free", params={"resource": "any", "duration_min": 60, "needs": "ollama:qwen4-35b-a3b-16k"}, timeout=20).json()
        ids = [x["resource_id"] for x in b["resources"]]
        check("C8 /free --needs: Spark-1 left out with the reason, Spark-2 searched",
              ids == [S2] and "lacks" in (b.get("lacking") or {}).get(S1, "") and b["next"]["resource_id"] == S2, str((ids, b.get("lacking"))))
        b = httpx.get(URL + "/free", params={"resource": "any", "duration_min": 60}, timeout=20).json()
        check("C8 /free without needs: unchanged (both searched, Spark-1 first)",
              [x["resource_id"] for x in b["resources"]] == [S1, S2] and b["lacking"] == {}, str(b.get("lacking")))

        # C9 agent collect_caps
        hs = http.server.HTTPServer(("127.0.0.1", 0), _Tags)
        threading.Thread(target=hs.serve_forever, daemon=True).start()
        base = scratch / "base"; (base / "qwen3-14b").mkdir(parents=True); (base / ".cache").mkdir(); (base / "notes.txt").write_text("x")
        caps = ag.collect_caps(f"http://127.0.0.1:{hs.server_port}", 3, ["vllm"], [f"base={base}", "bad-no-dir", "x=/nonexistent/dir"])
        check("C9 agent caps: ollama + models (':latest' dropped) + folder + fixed, hidden/files skipped",
              caps == sorted(["ollama", "ollama:qwen4-35b-a3b-16k", "ollama:qwen3:8b", "base/qwen3-14b", "vllm"]), str(caps))
        hs.shutdown()
        caps = ag.collect_caps("http://127.0.0.1:9", 1, [], [f"base={base}"])
        check("C9 Ollama not answering: no ollama entries", caps == ["base/qwen3-14b"], str(caps))

        # C10 CLI
        cfg = scratch / "cfg.json"; cfg.write_text(json.dumps({"url": URL, "machine": "headnode", "token": tok}))
        env = os.environ | {"GPUB_CONFIG": str(cfg)}
        cli = lambda *a: subprocess.run([PY, str(PKG / "cli.py"), *a], env=env, capture_output=True, text=True, timeout=60)
        out = cli("submit", "--name", "c10", "--gpu", "any", "--for", "30m", "--needs", "base/qwen3-14b,ollama",
                  "--needs", "ollama:qwen4-35b-a3b-16k", "--job", "echo hi")
        qk = sql("SELECT * FROM queue WHERE name='c10'")
        check("C10 gpub submit --needs (comma + repeat) stored and echoed",
              out.returncode == 0 and qk and qk[0]["needs"] == ["base/qwen3-14b", "ollama", "ollama:qwen4-35b-a3b-16k"]
              and "needs base/qwen3-14b,ollama,ollama:qwen4-35b-a3b-16k" in out.stdout, out.stdout + out.stderr)
        out = cli("queue", "--needs")
        check("C10 gpub queue --needs prints the needs", out.returncode == 0 and "needs base/qwen3-14b, ollama" in out.stdout,
              out.stdout[-300:] + out.stderr)
        out = cli("caps", "--gpu", S2)
        check("C10 gpub caps lists what Spark-2 has", out.returncode == 0 and "ollama:qwen4-35b-a3b-16k" in out.stdout
              and S1 not in out.stdout, out.stdout + out.stderr)
        out = cli("free", "--needs", "ollama")
        check("C10 gpub free --needs says Spark-1 is left out and offers Spark-2",
              f"{S1}" in out.stdout and "left out" in out.stdout and f"--gpu {S2}" in out.stdout, out.stdout + out.stderr)
        out = cli("status")
        check("C10 gpub status shows a 'has' line", out.returncode == 0 and "has    ollama 1 models" in out.stdout, out.stdout + out.stderr)
        reset()

        # C11 recurring horizon
        import inspect
        check("C11 recurring bookings expand 21 days ahead by default",
              co.HORIZON_DAYS == 21 and inspect.signature(co.rrule_expand).parameters["horizon_days"].default == 21)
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
    print("=== test_caps: v2.2 capabilities (--needs) ===", flush=True)
    run()
    failed = [r for r in results if not r[1]]
    print(f"\ncaps: {len(results) - len(failed)}/{len(results)} checks passed")
    if failed:
        print("GATE: FAIL — " + "; ".join(n for n, _, _ in failed)); return 1
    print("GATE: PASS"); return 0


if __name__ == "__main__":
    sys.exit(main())
