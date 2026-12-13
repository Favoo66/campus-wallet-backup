#!/usr/bin/env python3
"""B6: YugabyteDB / Raft failure experiment with real measurements (run 2).

Run from the repository root while the full stack is up (docker compose --profile cluster up -d):
    python3 scripts/raft_experiment.py | tee evidence/final/b6_raft_run2.log

A probe thread sends one 1.00 transfer every 0.2 s (client timeout 5 s) for the whole experiment.
Phases: baseline -> kill yb2 -> start yb2 -> kill yb2+yb3 (quorum lost) -> start yb2+yb3.
At the end:
  * requests that timed out or failed are retried ONCE with the SAME Idempotency-Key
    (200 = it had already committed on the server, 201 = it had not, now it has);
  * Raft "Becoming Leader" events are read from the master/tserver logs of every node;
  * the database is reconciled.
Only the Python standard library is used.
"""
import datetime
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
NODES = ["yb1", "yb2", "yb3"]
MASTERS = "yb1:7100,yb2:7100,yb3:7100"
TABLES = ["accounts", "transfers", "ledger_entries", "files", "backup_jobs"]
PHASE_SECONDS = int(os.getenv("PHASE_SECONDS", "30"))
CLIENT_TIMEOUT = 5
T0 = time.time()
T0_UTC = datetime.datetime.now(datetime.timezone.utc)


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


def in_node(node, command, timeout=60):
    return compose("exec", "-T", node, "bash", "-c", command, timeout=timeout)


def yb_admin(*args, timeout=30):
    return compose("exec", "-T", "yb1", "bin/yb-admin", "-master_addresses", MASTERS,
                   "-timeout_ms", "8000", *args, timeout=timeout)


def ysql(query, timeout=60):
    return compose("exec", "-T", "yb1", "bin/ysqlsh", "-h", "yb1", "-U", "yugabyte",
                   "-d", "yugabyte", "-c", query, timeout=timeout)


def http(method, path, body=None, headers=None, timeout=CLIENT_TIMEOUT):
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
    """Print, per table, which tablet server holds the Raft leader of each tablet."""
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
    master_out = yb_admin("list_all_masters")
    leader = re.search(r"(\S+):7100\s+\S+\s+LEADER", master_out)
    print(f"    master leader: {leader.group(1) if leader else 'NONE (' + master_out.splitlines()[-1][:80] + ')'}")


def ysql_ready(node):
    """True when the node's YSQL (PostgreSQL) layer answers a query; checked from yb1."""
    out = in_node("yb1", f"PGCONNECT_TIMEOUT=5 bin/ysqlsh -h {node} -U yugabyte -d yugabyte -c 'SELECT 1'",
                  timeout=20)
    return "(1 row)" in out


class Probe(threading.Thread):
    def __init__(self, sender, receiver):
        super().__init__(daemon=True)
        self.sender, self.receiver = sender, receiver
        self.rows = []  # (t_start, result, latency_ms, idempotency_key)
        self.running = True

    def run(self):
        while self.running:
            started, key = now(), f"raft-{uuid.uuid4()}"
            code, _ = http("POST", "/transfers",
                           {"from_account": self.sender, "to_account": self.receiver, "amount": "1.00"},
                           {"X-Admin-Token": TOKEN, "Idempotency-Key": key})
            self.rows.append((started, code, (now() - started) * 1000, key))
            time.sleep(0.2)

    def first_success_after(self, t):
        for started, code, ms, _ in list(self.rows):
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
    marks = sorted([start] + [min(r[0] + r[2] / 1000, end) for r in ok] + [end])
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


def wait_ysql(node, since, limit=180):
    deadline = time.time() + limit
    while time.time() < deadline:
        if ysql_ready(node):
            return now() - since
        time.sleep(1)
    return None


def raft_leader_events(events):
    """Read 'Becoming Leader' lines from every node's master and tserver logs, relative to T0."""
    day = T0_UTC.strftime("%m%d")
    start_of_day = T0_UTC.replace(hour=0, minute=0, second=0, microsecond=0)
    t0_sod = (T0_UTC - start_of_day).total_seconds()
    pattern = re.compile(r"I(\d{4}) (\d\d):(\d\d):(\d\d\.\d+).*?T (\w+) P (\w+).*?term (\d+)")
    found = []
    for node in NODES:
        for proc in ("master", "tserver"):
            out = in_node(node, f"grep -h 'Becoming Leader' /home/yugabyte/yb_data/logs/{proc}/*INFO* 2>/dev/null")
            for line in out.splitlines():
                m = pattern.search(line)
                if not m or m.group(1) != day:
                    continue
                sod = int(m.group(2)) * 3600 + int(m.group(3)) * 60 + float(m.group(4))
                rel = sod - t0_sod
                if 0 <= rel <= now() + 5:
                    found.append((rel, node, proc, m.group(5)[:8], m.group(7)))
    found.sort()
    print(f"{len(found)} leader elections during the experiment (t = seconds since start):")
    names = sorted(events.items(), key=lambda kv: kv[1])
    for rel, node, proc, tablet, term in found:
        before = [name for name, t in names if t <= rel]
        after = f"{rel - events[before[-1]]:+.1f}s after {before[-1]}" if before else ""
        print(f"    t={rel:6.1f}s  {node} {proc:7s} tablet {tablet}… term {term:>3}  ({after})")


def main():
    log(f"=== B6 Raft experiment run 2 | git {sh(['git', 'rev-parse', '--short', 'HEAD'])} | "
        f"RUN_ID={ENV.get('RUN_ID')} | start {T0_UTC:%Y-%m-%d %H:%M:%S} UTC ===")
    log(f"health: {http('GET', '/health')}")
    print(yb_admin("get_universe_config"))
    print(yb_admin("list_all_tablet_servers"))
    print("--- Raft timing flags (yb1 tserver /varz)")
    print(in_node("yb1", "curl -s 'http://yb1:9000/varz?raw' | grep -E "
                  "'raft_heartbeat_interval_ms|leader_failure_max_missed_heartbeat_periods|leader_lease_duration_ms'"))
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

    # --- one node fails and comes back: the majority (2/3) is never lost
    events["kill yb2"] = now(); log("EVENT: docker compose kill yb2  (crash, SIGKILL)")
    compose("kill", "yb2")
    time.sleep(PHASE_SECONDS)
    windows.append(("1 yb2 down (2/3 up)", events["kill yb2"], now()))
    leaders("yb2 down")

    events["start yb2"] = now(); log("EVENT: docker compose start yb2")
    compose("start", "yb2")
    ready = wait_ysql("yb2", events["start yb2"])
    log(f"yb2 YSQL accepting connections {ready:.1f} s after start" if ready else "yb2 YSQL not ready in 180 s")
    time.sleep(15)
    windows.append(("2 yb2 back (3/3 up)", events["start yb2"], now()))

    # --- majority lost: two of three nodes fail
    events["kill yb2+yb3"] = now(); log("EVENT: docker compose kill yb2 yb3  (majority lost)")
    compose("kill", "yb2", "yb3")
    time.sleep(PHASE_SECONDS)
    windows.append(("3 yb2+yb3 down (1/3 up)", events["kill yb2+yb3"], now()))
    log(f"yb-admin with 1/3 masters: {yb_admin('list_all_masters', timeout=20).splitlines()[-1][:150]}")

    events["start yb2+yb3"] = now(); log("EVENT: docker compose start yb2 yb3  (majority restored)")
    compose("start", "yb2", "yb3")
    recovered = wait_for_success(probe, events["start yb2+yb3"], 240)
    log(f"RESULT: first successful transfer {recovered - events['start yb2+yb3']:.1f} s after starting yb2+yb3"
        if recovered else "RESULT: no successful transfer within 240 s")
    time.sleep(30)
    windows.append(("4 yb2+yb3 back (3/3 up)", events["start yb2+yb3"], now()))
    leaders("after recovery (the leader balancer may need a few minutes)")

    probe.running = False
    probe.join(timeout=CLIENT_TIMEOUT + 5)
    log("probe stopped; waiting 20 s for requests still in flight on the server")
    time.sleep(20)

    print("\n=== SUMMARY (client side, one request every 0.2 s, client timeout 5 s) ===")
    for name, start, end in windows:
        print(json.dumps(phase_stats(probe, name, start, end)))
    rows = list(probe.rows)
    client_ok = sum(1 for r in rows if r[1] in (200, 201))
    print(f"client saw {client_ok} successful transfers out of {len(rows)} requests")

    print("\n=== RETRY OF UNCERTAIN REQUESTS WITH THE SAME Idempotency-Key ===")
    retry = {}
    for _, code, _, key in rows:
        if code in (200, 201):
            continue
        rc, _ = http("POST", "/transfers",
                     {"from_account": sender, "to_account": receiver, "amount": "1.00"},
                     {"X-Admin-Token": TOKEN, "Idempotency-Key": key}, timeout=15)
        retry[(str(code), str(rc))] = retry.get((str(code), str(rc)), 0) + 1
    for (first, second), n in sorted(retry.items()):
        meaning = {"200": "had ALREADY committed on the server", "201": "had NOT committed, created now"}.get(second, "")
        print(f"    first attempt {first:22s} -> retry {second}: {n:4d}  {meaning}")

    print("\n=== RAFT LEADER ELECTIONS FROM SERVER LOGS ===")
    raft_leader_events(events)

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
    time.sleep(10)
    print(ysql(f"SELECT status, count(*) FROM transfers WHERE from_account='{sender}' GROUP BY status;"))
    log("done")


if __name__ == "__main__":
    main()
