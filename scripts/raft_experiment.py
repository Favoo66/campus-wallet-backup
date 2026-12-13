#!/usr/bin/env python3
"""B6: YugabyteDB / Raft failure experiment with real measurements.

Run from the repository root while the full stack is up (docker compose --profile cluster up -d):
    python3 scripts/raft_experiment.py | tee evidence/final/b6_raft_v2.log

A probe thread sends one 1.00 transfer every 0.2 s for the whole experiment.
Phases: baseline -> kill yb2 -> kill yb3 (quorum lost) -> start yb2 -> start yb3.
Only the Python standard library is used.
"""
import json
import os
import re
import statistics
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MASTERS = "yb1:7100,yb2:7100,yb3:7100"
TABLES = ["accounts", "transfers", "ledger_entries", "files", "backup_jobs"]
PHASE_SECONDS = int(os.getenv("PHASE_SECONDS", "30"))
T0 = time.time()


def load_env():
    env = {}
    with open(os.path.join(ROOT, ".env")) as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                env[key.strip()] = value.strip().strip('"').strip("'")
    return env


ENV = load_env()
API = os.getenv("API_URL", "http://localhost:8000")
TOKEN = ENV["ADMIN_TOKEN"]


def now():
    return time.time() - T0


def log(msg):
    print(f"[{now():6.1f}s] {msg}", flush=True)


def sh(cmd, timeout=60):
    try:
        r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
        return (r.stdout + r.stderr).strip()
    except subprocess.TimeoutExpired:
        return f"(command timed out after {timeout}s)"


def compose(*args, timeout=120):
    return sh(["docker", "compose", "--profile", "cluster", *args], timeout)


def yb_admin(*args, timeout=30):
    return compose("exec", "-T", "yb1", "bin/yb-admin", "-master_addresses", MASTERS,
                   "-timeout_ms", "8000", *args, timeout=timeout)


def ysql(query, timeout=60):
    return compose("exec", "-T", "yb1", "bin/ysqlsh", "-h", "yb1", "-U", "yugabyte",
                   "-d", "yugabyte", "-c", query, timeout=timeout)


def http(method, path, body=None, headers=None, timeout=5):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API + path, data=data, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")[:200]
    except Exception as e:  # timeout, connection refused/reset
        return "ERR:" + type(getattr(e, "reason", e)).__name__, None


def new_account(name, balance):
    code, body = http("POST", "/accounts",
                      {"owner_name": f"{name}-{uuid.uuid4().hex[:8]}", "initial_balance": str(balance)},
                      {"X-Admin-Token": TOKEN})
    if code != 201:
        raise SystemExit(f"cannot create account: {code} {body}")
    return body["account_id"]


def leaders(title):
    """Print, per table, how many tablet leaders each tablet server holds."""
    log(f"--- tablet leaders ({title})")
    total = {}
    for table in TABLES:
        out = yb_admin("list_tablets", "ysql.yugabyte", table, "0")
        hosts = re.findall(r"(\S+):9100", out)
        if not hosts:
            print(f"    {table:15s} could not list tablets: {out.splitlines()[-1] if out else 'no output'}")
            continue
        per_table = {}
        for h in hosts:
            per_table[h] = per_table.get(h, 0) + 1
            total[h] = total.get(h, 0) + 1
        print(f"    {table:15s} tablets={len(hosts)} leaders={dict(sorted(per_table.items()))}")
    print(f"    TOTAL leaders per tserver: {dict(sorted(total.items()))}")


class Probe(threading.Thread):
    def __init__(self, sender, receiver):
        super().__init__(daemon=True)
        self.sender, self.receiver = sender, receiver
        self.rows = []  # (t_start, result, latency_ms)
        self.running = True

    def run(self):
        while self.running:
            started = now()
            code, _ = http("POST", "/transfers",
                           {"from_account": self.sender, "to_account": self.receiver, "amount": "1.00"},
                           {"X-Admin-Token": TOKEN, "Idempotency-Key": f"raft-{uuid.uuid4()}"})
            self.rows.append((started, code, (now() - started) * 1000))
            time.sleep(0.2)

    def first_success_after(self, t):
        for started, code, ms in self.rows:
            if started >= t and code in (200, 201):
                return started + ms / 1000
        return None


def phase_stats(probe, name, start, end):
    rows = [r for r in probe.rows if start <= r[0] < end]
    ok = [r for r in rows if r[1] in (200, 201)]
    failures = {}
    for r in rows:
        if r[1] not in (200, 201):
            failures[str(r[1])] = failures.get(str(r[1]), 0) + 1
    # longest time without any successful transfer inside the phase
    marks = [start] + [r[0] + r[2] / 1000 for r in ok] + [end]
    gap = max(b - a for a, b in zip(marks, marks[1:]))
    lat = sorted(r[2] for r in ok)
    return {
        "phase": name, "seconds": round(end - start, 1), "requests": len(rows), "ok": len(ok),
        "failed": sum(failures.values()), "failure_kinds": failures,
        "median_ok_ms": round(statistics.median(lat), 1) if lat else None,
        "max_ok_ms": round(lat[-1], 1) if lat else None,
        "longest_gap_without_success_s": round(gap, 1),
    }


def wait_for_success(probe, since, limit):
    deadline = time.time() + limit
    while time.time() < deadline:
        t = probe.first_success_after(since)
        if t is not None:
            return t
        time.sleep(0.5)
    return None


def main():
    log(f"=== B6 Raft experiment | git {sh(['git', 'rev-parse', '--short', 'HEAD'])} | RUN_ID={ENV.get('RUN_ID')} ===")
    log(f"health: {http('GET', '/health')}")
    print(yb_admin("get_universe_config"))
    print(yb_admin("list_all_masters"))
    print(yb_admin("list_all_tablet_servers"))
    print("--- raw list_tablets for 'accounts' (Leader-IP column = Raft leader of each tablet)")
    print(yb_admin("list_tablets", "ysql.yugabyte", "accounts", "0"))
    leaders("baseline, 3 nodes up")

    sender, receiver = new_account("RaftSender", 100000), new_account("RaftReceiver", 0)
    log(f"probe accounts: sender={sender} (100000.00) receiver={receiver} (0.00)")
    probe = Probe(sender, receiver)
    probe.start()
    events, windows = {}, []  # stats are computed at the end, when every request has finished

    p0 = now(); time.sleep(15)
    windows.append(("0 baseline (3/3 up)", p0, now()))

    events["kill_yb2"] = now(); log("EVENT: docker compose kill yb2  (crash, SIGKILL)")
    compose("kill", "yb2")
    time.sleep(PHASE_SECONDS)
    windows.append(("1 yb2 down (2/3 up)", events["kill_yb2"], now()))
    print(yb_admin("list_all_masters"))
    leaders("yb2 down")

    events["kill_yb3"] = now(); log("EVENT: docker compose kill yb3  (majority lost)")
    compose("kill", "yb3")
    time.sleep(PHASE_SECONDS)
    windows.append(("2 yb2+yb3 down (1/3 up)", events["kill_yb3"], now()))
    log("yb-admin with 1/3 masters (expected to fail - no master leader):")
    print(yb_admin("list_all_masters", timeout=20))

    events["start_yb2"] = now(); log("EVENT: docker compose start yb2  (majority restored)")
    compose("start", "yb2")
    recovered = wait_for_success(probe, events["start_yb2"], 180)
    if recovered is None:
        log("RESULT: no successful transfer within 180 s after starting yb2")
    else:
        log(f"RESULT: first successful transfer {recovered - events['start_yb2']:.1f} s after starting yb2")
    time.sleep(10)
    windows.append(("3 yb2 back (2/3 up)", events["start_yb2"], now()))

    events["start_yb3"] = now(); log("EVENT: docker compose start yb3  (full cluster)")
    compose("start", "yb3")
    time.sleep(max(PHASE_SECONDS, 45))
    windows.append(("4 all back (3/3 up)", events["start_yb3"], now()))
    leaders("after recovery (leader balancer may need a few minutes)")

    probe.running = False
    probe.join(timeout=10)
    log("probe stopped; waiting 20 s for requests still in flight on the server")
    time.sleep(20)

    print("\n=== SUMMARY (client side, one request every 0.2 s, client timeout 5 s) ===")
    for name, start, end in windows:
        print(json.dumps(phase_stats(probe, name, start, end)))
    client_ok = sum(1 for r in probe.rows if r[1] in (200, 201))
    print(f"client saw {client_ok} successful transfers out of {len(probe.rows)} requests")

    print("\n=== RECONCILIATION (database side) ===")
    print(ysql(f"SELECT (SELECT count(*) FROM transfers WHERE from_account='{sender}') AS db_transfers, "
               f"(SELECT balance FROM accounts WHERE account_id='{sender}') AS sender_balance, "
               f"(SELECT balance FROM accounts WHERE account_id='{receiver}') AS receiver_balance, "
               f"(SELECT sum(balance) FROM accounts WHERE account_id IN ('{sender}','{receiver}')) AS pair_total_expect_100000;"))
    print("-- double-entry invariant over ALL transfers (expect 0 rows):")
    print(ysql("SELECT t.transfer_id, count(l.entry_id) AS entries, "
               "count(*) FILTER (WHERE l.direction='DEBIT') AS debits, "
               "count(*) FILTER (WHERE l.direction='CREDIT') AS credits, "
               "coalesce(sum(CASE WHEN l.direction='CREDIT' THEN l.amount ELSE -l.amount END),0) AS net "
               "FROM transfers t LEFT JOIN ledger_entries l ON l.transfer_id=t.transfer_id "
               "GROUP BY t.transfer_id "
               "HAVING count(l.entry_id)<>2 OR count(*) FILTER (WHERE l.direction='DEBIT')<>1 "
               "OR count(*) FILTER (WHERE l.direction='CREDIT')<>1 "
               "OR coalesce(sum(CASE WHEN l.direction='CREDIT' THEN l.amount ELSE -l.amount END),0)<>0;"))
    print("-- negative balances (expect 0):")
    print(ysql("SELECT count(*) AS negative_balances FROM accounts WHERE balance < 0;"))
    print("-- receipts of probe transfers (workers catch up after the outage):")
    print(ysql(f"SELECT status, count(*) FROM transfers WHERE from_account='{sender}' GROUP BY status;"))
    log("done")


if __name__ == "__main__":
    main()
