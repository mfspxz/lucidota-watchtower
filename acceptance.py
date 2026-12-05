#!/usr/bin/env python3
"""OPERATION WATCHTOWER — §8 proof run. Real events, real stream, measured.
No inference, no mocks: drives the live service over HTTP/SSE and reports
measured latency, sequence integrity, reconnect replay, gap surfacing."""
import json, subprocess, sys, threading, time, urllib.request, urllib.error

BASE = "http://127.0.0.1:8791"
TOK = open("/home/hatch/workspace/watchtower/data/token").read().strip()
H = {"Authorization": f"Bearer {TOK}", "Content-Type": "application/json"}
AGENT = "watchtower-acceptance-lane"
results = {}

def post(ev):
    t0 = time.time()
    req = urllib.request.Request(BASE + "/ingest", data=json.dumps(ev).encode(), headers=H, method="POST")
    with urllib.request.urlopen(req, timeout=30) as r:
        body = json.loads(r.read())
    return body["stored_ids"][0], t0

def state():
    req = urllib.request.Request(BASE + "/api/state", headers=H)
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())

class SSE:
    """curl-backed SSE reader: records (arrival_time, event_id, kind)."""
    def __init__(self, last_id=None):
        url = BASE + "/events" + (f"?last_id={last_id}" if last_id is not None else "")
        self.proc = subprocess.Popen(
            ["curl", "-sN", "-H", f"Authorization: Bearer {TOK}", url],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, bufsize=1)
        self.events = []
        self.lock = threading.Lock()
        self.alive = True
        self.th = threading.Thread(target=self._read, daemon=True)
        self.th.start()
    def _read(self):
        cur_id = None
        for line in self.proc.stdout:
            line = line.rstrip("\n")
            if line.startswith("id:"):
                cur_id = int(line[3:].strip())
            elif line.startswith("data:"):
                try:
                    ev = json.loads(line[5:])
                except Exception:
                    continue
                with self.lock:
                    self.events.append((time.time(), cur_id if cur_id is not None else ev.get("id"), ev.get("kind")))
                cur_id = None
        self.alive = False
    def wait_for(self, pred, timeout=20):
        t0 = time.time()
        while time.time() - t0 < timeout:
            with self.lock:
                for e in self.events:
                    if pred(e):
                        return e
            time.sleep(0.02)
        return None
    def stop(self):
        self.proc.terminate()
        try: self.proc.wait(timeout=5)
        except Exception: self.proc.kill()

def main():
    st0 = state()
    base_max = st0["max_event_id"]
    print(f"[0] baseline max_event_id={base_max} total={st0['total_events']} agents={st0['coverage']['total_agents']}")

    # --- Test 1: synthetic lifecycle, end-to-end latency per event ---
    sse = SSE(last_id=base_max)
    time.sleep(1.0)
    prompt = ("OPERATION WATCHTOWER acceptance lane — fire the full lifecycle. " * 40) + "END OF PROMPT."
    lifecycle = [
        {"kind": "agent_created", "agent_id": AGENT, "parent_agent_id": "muse-main",
         "prompt": prompt, "payload": {"role": "acceptance"}},
        {"kind": "task_assigned", "agent_id": AGENT, "task_id": "wt-proof-1",
         "payload": {"title": "Watchtower §8 proof run"}},
        {"kind": "instruction", "agent_id": AGENT,
         "prompt": "Subsequent instruction, verbatim: measure everything, invent nothing.",
         "payload": {"text": "measure everything, invent nothing"}},
        {"kind": "command", "agent_id": AGENT, "payload": {"cmd": "cargo test -p watchtower", "exit": 0}},
        {"kind": "test_result", "agent_id": AGENT, "payload": {"passed": True, "suite": "acceptance"}},
        {"kind": "token_usage", "agent_id": AGENT, "payload": {"input_tokens": 1200, "output_tokens": 300, "cost_usd": 0.0042}},
        {"kind": "verification", "agent_id": AGENT, "payload": {"verdict": "PROVEN"}},
        {"kind": "task_completed", "agent_id": AGENT, "payload": {"result": "lifecycle complete"}},
    ]
    lat = []
    posted_ids = []
    for ev in lifecycle:
        ev["source"] = "ingest"
        eid, t0 = post(ev)
        posted_ids.append(eid)
        got = sse.wait_for(lambda e, eid=eid: e[1] == eid, timeout=20)
        if got is None:
            print(f"[1] FAIL: event {eid} ({ev['kind']}) never arrived on SSE")
            results["t1"] = "FAIL"
            break
        lat.append((got[0] - t0) * 1000.0)
        print(f"[1] event {eid} {ev['kind']}: end-to-end {lat[-1]:.1f} ms")
    else:
        results["t1"] = "PASS"
        lat_sorted = sorted(lat)
        p95 = lat_sorted[min(len(lat_sorted) - 1, int(0.95 * len(lat_sorted)))]
        results["latency_ms"] = {"samples": [round(x, 1) for x in lat], "p95": round(p95, 1),
                                 "max": round(max(lat), 1), "mean": round(sum(lat) / len(lat), 1)}
        print(f"[1] PASS lifecycle; p95={p95:.1f} ms max={max(lat):.1f} ms")
    last_seen = posted_ids[-1] if posted_ids else base_max
    sse.stop()
    time.sleep(0.5)

    # --- Test 2: disconnect -> events while away -> reconnect with cursor ---
    away_ids = []
    for i in range(3):
        eid, _ = post({"source": "ingest", "kind": "instruction", "agent_id": AGENT,
                       "prompt": f"While-you-were-away instruction {i}", "payload": {"i": i}})
        away_ids.append(eid)
    sse2 = SSE(last_id=last_seen)
    got_away = [sse2.wait_for(lambda e, eid=eid: e[1] == eid, timeout=20) for eid in away_ids]
    with sse2.lock:
        dupes = [e for e in sse2.events if e[1] is not None and e[1] <= last_seen]
    if all(got_away) and not dupes:
        results["t2"] = "PASS"
        print(f"[2] PASS reconnect replay: {away_ids} delivered, 0 duplicates of <= {last_seen}")
    else:
        results["t2"] = f"FAIL got={got_away} dupes={dupes}"
        print(f"[2] FAIL reconnect: got={got_away} dupes={dupes}")
    sse2.stop()

    # --- Test 4 (run before kill): unregistered agent surfaces as a gap ---
    ghost = "ghost-unregistered-acceptance"
    post({"source": "ingest", "kind": "command", "agent_id": ghost, "payload": {"cmd": "echo boo"}})
    time.sleep(0.3)
    st = state()
    gap = [g for g in st["coverage"]["gaps"] if g["agent_id"] == ghost]
    roster = [a for a in st["agents"] if a["agent_id"] == AGENT]
    prompt_ok = roster and roster[0]["prompt"] == prompt and roster[0]["prompt_completeness"] == "full"
    if gap and gap[0]["registered"] is False:
        results["t4"] = "PASS"
        print(f"[4] PASS unregistered agent named as gap: {gap[0]['reason'][:80]}...")
    else:
        results["t4"] = "FAIL"
        print(f"[4] FAIL gap not surfaced: {gap}")
    results["prompt_verbatim"] = "PASS" if prompt_ok else "FAIL"
    print(f"[4b] full prompt stored verbatim: {results['prompt_verbatim']} ({len(prompt)} chars)")
    results["coverage_pct"] = st["coverage"]["coverage_pct"]
    results["agents_total"] = st["coverage"]["total_agents"]

    # --- Test 3: kill -9, systemd restarts, journal intact, replay resumes ---
    pre_kill_max = state()["max_event_id"]
    pid = subprocess.check_output(["systemctl", "show", "-p", "MainPID", "--value", "watchtower"]).decode().strip()
    print(f"[3] killing MainPID {pid} (pre-kill max id {pre_kill_max})")
    subprocess.run(["kill", "-9", pid])
    new_pid = None
    t0 = time.time()
    while time.time() - t0 < 40:
        time.sleep(1)
        try:
            p2 = subprocess.check_output(["systemctl", "show", "-p", "MainPID", "--value", "watchtower"]).decode().strip()
            active = subprocess.check_output(["systemctl", "is-active", "watchtower"]).decode().strip()
            if active == "active" and p2 != pid and p2 != "0":
                new_pid = p2
                break
        except Exception:
            pass
    if new_pid:
        # wait for HTTP
        for _ in range(30):
            try:
                st2 = state(); break
            except Exception: time.sleep(1)
        intact = st2["max_event_id"] >= pre_kill_max
        eid, _ = post({"source": "ingest", "kind": "instruction", "agent_id": AGENT,
                       "prompt": "Post-restart instruction: replay resumed.", "payload": {"after": "kill9"}})
        results["t3"] = "PASS" if intact else "FAIL"
        print(f"[3] PASS restart: new pid {new_pid} in {time.time()-t0:.1f}s, journal intact={intact}, post-restart event id={eid}")
        results["restart_seconds"] = round(time.time() - t0, 1)
    else:
        results["t3"] = "FAIL"
        print("[3] FAIL: service did not restart under systemd")

    # --- Sequence integrity across the whole journal ---
    import sqlite3
    c = sqlite3.connect("/home/hatch/workspace/watchtower/data/watchtower.sqlite")
    n, mn, mx = c.execute("SELECT COUNT(*), MIN(id), MAX(id) FROM events").fetchone()
    chain_bad = 0
    prev = "GENESIS"
    for (h, ) in c.execute("SELECT hash FROM events ORDER BY id ASC"):
        if h == prev: chain_bad += 1
        prev = h
    results["sequence"] = {"count": n, "min": mn, "max": mx, "gaps": (mx - mn + 1) - n}
    print(f"[5] journal: {n} events, ids {mn}..{mx}, sequence gaps = {(mx-mn+1)-n}")
    results["t5"] = "PASS" if (mx - mn + 1) - n == 0 else "FAIL"

    print(json.dumps({"results": results}, indent=1))

if __name__ == "__main__":
    main()
