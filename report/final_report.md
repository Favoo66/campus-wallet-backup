---
title: "Campus Wallet — Final Project Report"
subtitle: "Atomic wallet, idempotent transfers, deterministic receipts with backup/recovery, YugabyteDB/Raft failure experiments, worker lease recovery and local deployment"
author: "Kaziyev Kazybek — CSS4004 Distributed and Cloud Computing"
date: "December 2026"
---

| | |
|---|---|
| **RUN_ID** | `CWFB-KAZIK-RUN01` |
| **Repository** | `github.com/Favoo66/campus-wallet-backup` (final tag: see §9) |
| **Host** | Apple M2, 8 CPUs (one laptop). All services run on this one Docker host |
| **Stack** | FastAPI (Python 3.12) · YugabyteDB `2026.1.3.2` (3 nodes, RF 3) · MinIO (S3-compatible) · 2 backup workers |
| **Evidence** | Every number in this report comes from a log committed under `evidence/`. The file name is given next to each result |

# 1. Problem

A campus wallet moves money between student accounts. The service must meet four requirements:

1. **Atomicity.** A transfer either fully happens (both balances, the transfer row, two ledger entries and a pending receipt) or does not happen at all.
2. **Idempotency and concurrency safety.** A client that retries after a timeout must not pay twice. Two parallel transfers must never overdraw an account.
3. **Durable receipts.** Every transfer gets a deterministic receipt, stored in object storage with a verified backup that can be restored.
4. **Fault tolerance.** The database keeps working when one of three nodes fails. A crashed background worker does not lose or duplicate work. The whole stack can be redeployed without losing data.

The endterm file backup/recovery subsystem (Part A) is part of the same service and must keep working inside the integrated system.

# 2. Architecture

```
 client / scripts
        │  HTTP: X-Admin-Token, Idempotency-Key
        ▼
 api (FastAPI) ── one SQL transaction per transfer ──┐
                                                      ▼
 ┌────────────── YugabyteDB universe, RF = 3 ──────────────┐
 │  yb1 (master+tserver)  yb2 (master+tserver)  yb3 (...)  │
 │  table → tablets; each tablet = its own Raft group (3)  │
 └─────────────────────────────────────────────────────────┘
        ▲  claim job (lease) / mark VERIFIED (fenced by worker_id)
        │
 backup-worker-1, backup-worker-2
        │  put / copy / get + SHA-256
        ▼
 MinIO bucket (private):  originals/   backups/   restored/
```

**Connection string.** The api and the workers use a multi-host libpq URL: `yb1:5433,yb2:5433,yb3:5433/yugabyte?target_session_attrs=any`. A new connection uses the first node that accepts it.

**Data model** (`app/schema.sql`):

| Table | Purpose | Key constraints |
|---|---|---|
| `accounts` | balance per owner | `CHECK (balance >= 0)`, `UNIQUE(run_id, owner_name)` |
| `transfers` | one row per money movement | `UNIQUE(run_id, idempotency_key)`, `CHECK (amount > 0)`, status `RECEIPT_PENDING → RECEIPT_READY` |
| `ledger_entries` | double-entry: one DEBIT + one CREDIT per transfer | FK to transfer and account, `amount > 0` |
| `files` | catalogue of objects (uploads and receipts): keys, SHA-256, status | unique index on `transfer_id` (one receipt per transfer) |
| `backup_jobs` | work queue for workers: status, `worker_id`, `attempts`, `lease_until` | `UNIQUE(file_id)` (one job per file) |

# 3. Design decisions

## 3.1 Atomic transfer and double-entry ledger (`POST /transfers`, `app/main.py`)

One database transaction does all of the following:

1. `SELECT … FROM accounts WHERE account_id IN (from, to) ORDER BY account_id FOR UPDATE`. This locks both rows.
2. Checks the balance: if `balance < amount`, the API returns **409 Insufficient balance**.
3. Runs two `UPDATE accounts` statements (debit sender, credit receiver).
4. `INSERT transfers` with status `RECEIPT_PENDING`.
5. Two `INSERT ledger_entries` (DEBIT, CREDIT, same amount).
6. `INSERT files` (kind `RECEIPT`, status `PENDING`). This row acts as the *outbox* for receipt generation.
7. `COMMIT`.

If any step raises an exception, the `with connect()` block exits with an error and psycopg rolls the whole transaction back. Nothing is half-written. `CHECK (balance >= 0)` is a second safety net in the database itself. Money is stored as `NUMERIC(14,2)` and handled as `Decimal` in Python, never as float.

## 3.2 Idempotency

* The client sends an `Idempotency-Key` header (3–100 characters).
* **Fast path:** if a transfer with `(run_id, key)` already exists, the API returns it with **200** and changes nothing.
* **Race path:** two requests with the same new key can both pass the fast path. The `UNIQUE(run_id, idempotency_key)` constraint lets only one `INSERT` succeed. The loser catches `UniqueViolation`, rolls back and returns the winner's transfer with 200.
* The first successful request returns **201**, a replay returns **200**, and both return the same `transfer_id`.

## 3.3 Concurrency control

Both account rows are locked with `FOR UPDATE` **in ascending `account_id` order**. A second transfer touching the same account waits for the first one to commit and then reads the new balance. That is how the "last balance" race ends with one success and one 409. The fixed lock order prevents deadlocks: A→B and B→A transfers never wait for each other in a cycle.

## 3.4 Deterministic receipts (`app/worker.py: generate_one_receipt`)

The receipt is generated asynchronously from the `files` outbox row. It contains `run_id`, `transfer_id`, both accounts, the amount and the ledger entries. It is serialized with `json.dumps(sort_keys=True)`, ledger entries are sorted by direction, and there are no timestamps. **The same transfer therefore always produces the same bytes and the same SHA-256.** The object key is also deterministic: `originals/<RUN_ID>/receipts/<transfer_id>.json`.

Retrying is safe. If a worker crashes after the S3 `put` but before the commit, the next attempt writes identical bytes to the same key. The catalogue update has the guard `WHERE original_key IS NULL`, and the backup job is created with `ON CONFLICT (file_id) DO NOTHING`. Generating a receipt twice therefore has no visible effect.

## 3.5 Backup and verification

For each job, the worker:

1. reads the original;
2. checks its SHA-256 against the catalogue;
3. copies it to `backups/<RUN_ID>/<file_id>/<name>`;
4. **re-reads the backup** and checks the SHA-256 again;
5. only then marks the job `VERIFIED` and the file `BACKED_UP`.

`POST /files/{id}/restore` accepts only a `VERIFIED` backup. It copies the backup to `restored/` and verifies the checksum once more.

## 3.6 Worker leases and fencing

* **Claim.** One `UPDATE … SET status='RUNNING', worker_id=me, lease_until=now()+15 s, attempts=attempts+1` moves the oldest job that is `PENDING` or `RUNNING` with an **expired** lease. The condition is re-checked inside the `UPDATE`, so only one worker can win a given job.
  *Correction to the first version of this report:* the claim does **not** use `FOR UPDATE SKIP LOCKED`. It is a conditional `UPDATE`, as described here.
* **Crash recovery.** A crashed worker never extends its lease. After `lease_until` passes, another worker can claim the job, and `attempts` records the takeover.
* **Fenced completion.** `UPDATE backup_jobs SET status='VERIFIED' … WHERE job_id=? AND worker_id=me AND status='RUNNING'`. If another worker has taken the job, this updates 0 rows, the transaction is rolled back, and the worker logs `completion ignored because another worker owns job`.
* **Failure.** On an error the job returns to `PENDING` while `attempts < 3`; after that it becomes `FAILED` (`fail_job`).

## 3.7 Distributed database

YugabyteDB splits each table into **tablets**. Every tablet is replicated to 3 nodes (replication factor 3) and has **its own Raft group with its own leader**. Writes go to the tablet leader and commit when a majority (2 of 3) has persisted them. The masters, which hold the system catalog, form one more Raft group. Leadership is therefore spread over the nodes per tablet. There is no single "primary node".

# 4. Results

## 4.1 Part A — file backup and recovery inside the integrated system (A1)

*`evidence/endterm/endterm_run.log`, `evidence/final/b7_pytest_v2.log`*

* An uploaded file (`sample.txt`, 46 bytes, file `b3767acf-…`) was uploaded, backed up and verified; catalogue SHA-256 `7d7ff70d…13df6`.
* The original object was deleted: `HeadObject` then returned 404. `POST /files/{id}/restore` copied the verified backup to `restored/` and checked that its SHA-256 equals the catalogue value (status `RESTORED`, same SHA-256).
* The same workflow runs automatically as `test_upload_backup_loss_and_restore` in the integration suite, which **passes on the final integrated system** (see §4.6).

## 4.2 Atomic transfer, idempotency and the last-balance race (A2, A3)

*`evidence/final/b3_idempotency_v2.log`, produced by `scripts/demo_idempotency.sh` on 2026-12-13*

| Check | Result |
|---|---|
| Transfer 25.00 Alice → Bob, key `idem-204805` | **201**, transfer `cc0ef9b6-…` |
| Same request, same key | **200**, the **same** `transfer_id` |
| Balances after both requests | Alice 1000.00 → **975.00**, Bob 100.00 → **125.00** (debited once) |
| Ledger entries for the transfer | **2** (one DEBIT, one CREDIT) |
| Race: account with 100.00, two **parallel** transfers of 80.00 | one **201**, one **409 Insufficient balance**; final balance **20.00** |

*Note:* in an earlier log (`b3_idempotency_clean.txt`, `b6_b7_raft_reconcile_pytest.log`, 2026-12-08) a replay returned 201 and one test failed. That run used a Docker image built before the 200-on-replay change in `app/main.py`. After `docker compose up --build`, the replay returns 200 and all tests pass.

## 4.3 Receipts and their backups (A4)

*`evidence/final/b2_b4_wallet_receipt.log`, `evidence/final/b8_redeploy_run2.log`*

* The receipt for transfer `79cc0ba4-…` (file `3c62a0a2-…`, 495 bytes) is canonical JSON with `run_id`, both accounts, the amount and the two ledger entries.
* The original and the backup have the same SHA-256 `0ef802be…62499be`.
* After a full redeploy (§4.7), the backup was downloaded again and still matched this SHA-256.
* All receipts created during the failure experiments eventually reached `RECEIPT_READY` (232 of 232 in Run 1, 307 of 307 in Run 2), because the workers simply retry after the database comes back.

## 4.4 Worker lease recovery (A6)

*`evidence/final/b5_lease_run2.log`, produced by `scripts/demo_worker_lease.sh`; `LEASE_SECONDS=15`, `WORKER_DELAY_SECONDS=12` (a slow job, so the worker can be stopped mid-job)*

**Crash (SIGKILL) mid-job:**

| Time (UTC) | Event |
|---|---|
| 16:41:15–16 | worker-1 claims the job: `RUNNING`, attempts = 1, `lease_until` 16:41:30 |
| ≈1 s later | `docker compose kill backup-worker-1` (mid-job) |
| 16:41:30 | lease expires |
| 16:41:32 | worker-2 claims the job: attempts = **2** (2 s after expiry, the worker polls every 2 s) |
| 16:41:44 | `VERIFIED` by worker-2 (12 s artificial delay) |

**Stale worker (frozen with `docker pause`, then resumed):**

| Time (UTC) | Event |
|---|---|
| 16:41:53 | worker-1 claims, lease until 16:42:07; ≈2 s later it is frozen with `docker compose pause` |
| 16:42:09 | worker-2 claims, attempts = 2 |
| 16:42:09.794 | worker-1 resumes and tries to complete. Log: `WARNING completion ignored because another worker owns job` |
| 16:42:21 | worker-2 marks the job `VERIFIED`. **Exactly one completion** |

Measured recovery time = lease length (15 s) + up to one poll interval (2 s). A shorter lease recovers faster but risks taking a job away from a worker that is only slow.

## 4.5 YugabyteDB / Raft failure experiments (A5)

*`scripts/raft_experiment.py`. Run 1: `evidence/final/b6_raft_v2.log` plus diagnostics `b6_raft_v2_*.txt`. Run 2: `evidence/final/b6_raft_run2.log`*

**Setup.** `get_universe_config` reports `numReplicas: 3`. `list_all_tablet_servers` shows yb1, yb2 and yb3 `ALIVE`. Each application table currently has **one tablet** (`hash_split [0x0000, 0xFFFF]`) with 3 replicas. A probe thread sent a 1.00 transfer every 0.2 s (client timeout 5 s) throughout each run. Nodes were stopped with `docker compose kill` (SIGKILL), which simulates a crash.

**Raft timing settings** (read from the tserver `/varz`): `raft_heartbeat_interval_ms=500`, `leader_failure_max_missed_heartbeat_periods=6`, `leader_lease_duration_ms=2000`. A follower therefore declares the leader dead after 6 × 0.5 s = **3.0 s**, and a new leader may serve only after the old leader's lease (up to 2 s) has expired.

### Per-tablet leadership (Run 2)

| Table | Baseline (3/3) | yb2 killed (2/3) | After full recovery |
|---|---|---|---|
| accounts | yb1 | yb1 | yb3 |
| transfers | yb1 | yb1 | yb3 |
| ledger_entries | **yb2** | **yb3** (re-elected) | yb3 |
| files | yb1 | yb1 | yb2 |
| backup_jobs | yb3 | yb3 | yb3 |
| master leader | yb1 | yb1 | yb3 |

Only the tablets whose leader was on the failed node need an election. In Run 1 the master leader was on yb2, and it moved yb2 → yb3 → yb1 during the run.

### Run 2 — main results

| Phase | Nodes up | Raft (server logs) | Client (probe) |
|---|---|---|---|
| 0 baseline (15 s) | 3/3 | — | 45/45 ok, median 117.6 ms, longest gap 0.5 s |
| 1 kill yb2 (30 s) | 2/3 | new tablet leaders **+2.9 … +3.5 s** after the kill (slowest +6.5 s) | 48/50 ok, 2 timeouts, max ok 4856 ms, longest gap without success **15.5 s** |
| 2 start yb2 (18 s) | 3/3 | YSQL on yb2 answers **2.6 s** after start; yb2 takes back leaderships +1.0 … +3.8 s | 52/52 ok |
| 3 kill yb2 + yb3 (30 s) | 1/3 | no majority: `yb-admin` "Could not locate the leader master"; no tablet can elect a leader | 1/11 ok, 5 timeouts, 5 × 500 |
| 4 start yb2 + yb3 (36 s) | 3/3 | master leader **+2.8 s**, tablet leaders +3.1 … +6.5 s | **first success 6.0 s after start**; 81/100 ok (18 × 500, 1 timeout) |

In total, 116 leader elections were found in the master and tserver logs during Run 2.

### Uncertain outcomes resolved with the same Idempotency-Key (Run 2)

The probe saw 238 of 307 requests succeed. After the run, each of the other 69 requests was **retried once with its original key**:

| First attempt | Retry | Count | Meaning |
|---|---|---|---|
| HTTP 500 | 201 | 61 | had not committed; created by the retry |
| client timeout | **200** | **3** | **had already committed** although the client saw a timeout |
| client timeout | 201 | 5 | had not committed; created by the retry |

Result: **307 keys correspond to exactly 307 transfers in the database**, with no duplicates and no lost transfers.

### Reconciliation after Run 2

| Check | Result |
|---|---|
| sender + receiver balance | 99 693.00 + 307.00 = **100 000.00** |
| transfers with ≠ 2 entries, ≠ 1 DEBIT, ≠ 1 CREDIT or net ≠ 0 (whole database) | **0 rows** |
| accounts with negative balance | **0** |
| probe transfers with a receipt | 307 / 307 `RECEIPT_READY` |

### Run 1 — what was different, and why there were two runs

Run 1 used the order kill yb2 → kill yb3 → start yb2 → start yb3. Measured results:

* After `kill yb2` the first elections appeared after about **8 s**. This time the master leader was also on yb2 and had to move. The client saw only 2 of 7 requests succeed in that phase.
* With 1/3 nodes up, there were no successful writes. yb1's PostgreSQL layer restarted itself (16:02:53–16:03:12) after authentication timeouts, because no master leader was available.
* **Anomaly.** yb2 was restarted *alone* while yb3 was still down. Its master and tserver processes started within 6 s, and the masters formed a quorum (`get_universe_config` succeeded 13 s after the start). However, **no tablet leader was elected and yb2's PostgreSQL did not start until yb3 came back about 3 minutes later**. The client saw no successful transfer for 190 s. The root cause could not be determined from the logs, so it is listed as a limitation (§6).
* The probe saw 192 successes, but the database contained **232** transfers: **40 requests committed after the client had already timed out**. Run 1 did not yet retry with the same key. That observation led to the retry step in Run 2.
* Reconciliation passed: pair total 100 000.00, 0 invariant violations, 0 negative balances, 232/232 receipts ready.

Run 2 restores the nodes in a symmetric way (start yb2 while yb1 and yb3 are up, then start yb2 + yb3 together). This measures single-node recovery and quorum recovery separately.

### Live-demo runs (2026-12-14, `scripts/demo_live.sh`)

The guided demo kills whichever of yb2/yb3 leads more tablets, sends six 1.00 transfers (client timeout 10 s), restarts the node and retries every non-201 request with its original key. In the second run yb2 led 4 of 5 tablets. The first three requests timed out on the client after 10 s, the fourth succeeded after 4 s, and **all three retries returned 200**: those transfers had committed although the client never saw the answer. The balances (969.00 / 131.00) show exactly six transfers. In the earlier run one request timed out and its retry also returned 200. Both runs ended with identical redeploy snapshots and 0 reconciliation violations (`evidence/final/b10_live_demo_rehearsal.log`, `b10_live_demo_run2.log`).

### Interpretation

* **Measured Raft failover matches the configuration.** About 3 s of failure detection plus elections plus leader lease gives most tablets a new leader 2.9–3.5 s after the crash, and all of them within 6.5 s.
* **The client-visible gap (15.5 s) was longer than the election.** Raft had new leaders within 6.5 s, so the rest of the gap is most likely in the client path: the API opens a new database connection for every request and has no connect or statement timeout, so requests already sent to the dead node wait until they fail. This was not measured separately (§6).
* **Losing the majority stops writes instead of accepting unsafe ones.** This is the CP behaviour expected from Raft: a single node cannot commit, which prevents split-brain.
* **A client timeout does not mean the transfer failed.** Without idempotency keys, 3 (Run 2) or up to 40 (Run 1) retries would have been double payments.

## 4.6 Reconciliation and integration suite (B7)

*`evidence/final/b7_pytest_v2.log`*

`pytest -v tests/test_integration.py` was run inside the api container against the 3-node cluster: **6 passed in 6.22 s**. The tests cover:

* `test_health`
* `test_wallet_transfer_and_idempotency`
* `test_two_ledger_entries`
* `test_insufficient_balance`
* `test_receipt_is_backed_up`
* `test_upload_backup_loss_and_restore`

The double-entry reconciliation query (§4.5) returns 0 rows over **all** transfers. In the redeploy snapshot, 1504 ledger entries for 752 transfers have a net sum of **0.00**.

## 4.7 Local deployment and redeploy (A7)

*`evidence/final/b8_redeploy_run2.log`, produced by `scripts/demo_redeploy.sh`*

* `docker compose --profile cluster down` was run **without** `-v`. The named volumes `yb1-data`, `yb2-data`, `yb3-data` and `minio-data` remained. Then `docker compose --profile cluster up -d --build` was run from the git checkout.
* The API was healthy again **about 6 s** after `up` (9 s including the image build from cached layers).
* The snapshots before and after were **identical**: 24 accounts, total balance 206 580.00, 752 transfers, 1504 ledger entries (net 0.00), 767 files with backups, 767 verified jobs.
* The oldest receipt backup was downloaded after the redeploy: its SHA-256 **matches** the catalogue.
* **Secrets and privacy.** An anonymous `GET` on the bucket returns **HTTP 403**. MinIO credentials and the admin token live only in `.env`, which is listed in `.gitignore` and tracked 0 times. `.env.example` documents the variables without values. Reproducible settings: pinned image versions (`yugabytedb/yugabyte:2026.1.3.2-b1`, MinIO `RELEASE.2025-10-15T17-29-55Z`, `python:3.12-slim`) and pinned Python packages in `requirements.txt`.

## 4.8 Performance (B9 / A8)

*`evidence/final/b9_load_run2.log`, produced by `scripts/load_levels.sh`: 200 transfers of 1.00 per level, all between **one** sender and **one** receiver (a deliberately hot pair), client inside the api container, Apple M2*

| Concurrency | Time (s) | Throughput (req/s) | Median (ms) | p95 (ms) | Errors |
|---|---|---|---|---|---|
| 1 | 24.85 | **8.05** | 115.6 | 157.8 | 0 |
| 5 | 8.57 | **23.34** | 209.2 | 251.1 | 0 |
| 10 | 9.86 | **20.29** | 417.7 | 995.6 | 0 |

The receiver's balance afterwards was 600.00 for 600 successful transfers.

**Analysis.**

* Going from 1 to 5 clients almost triples throughput, because more requests overlap their network and Raft round-trips.
* Going from 5 to 10 adds **no** throughput (it even drops) while latency doubles. Every transfer locks the same two account rows (`FOR UPDATE`), so transfers on this pair are serialized: extra clients only wait in the lock queue.
* The numbers are consistent with Little's law (`concurrency ≈ throughput × latency`): 5 / 23.34 ≈ 214 ms vs a median of 209 ms; 10 / 20.29 ≈ 493 ms vs a median of 418 ms.
* A workload spread over many accounts would not share this bottleneck. The earlier 50-request run (2026-12-08) showed the same shape: 10.4 → 27.5 → 28.0 req/s.

# 5. Contribution record

The full commit history is in the repository, and `WORK_LOG.md` lists the work by date. The final-phase commits each add one experiment together with its evidence:

* rerun of idempotency and the integration suite on a rebuilt image;
* Raft Run 1 and its diagnostics;
* Raft Run 2;
* worker lease and redeploy;
* load test;
* this report.

# 6. Limitations

1. **Single host.** All three database nodes and MinIO run on one laptop in one "zone". The experiments simulate process crashes, not disk, host or network-partition failures. Production would place nodes in different zones (`cloud.region.zone`) and run multi-node MinIO with erasure coding.
2. **The API has no connection pool and no database timeouts.** A new connection per request, plus requests that wait on a dead node, made the client-visible outage (15.5 s) longer than the Raft failover (3–6.5 s). Some requests committed after the client had timed out. Fix: a connection pool plus `connect_timeout` and `statement_timeout`, so requests fail fast and are retried with the same key.
3. **No automatic retry of transient database errors.** During failover the API returns 500. The client has to retry, which is safe only because of idempotency keys.
4. **An idempotency key is not bound to the request body.** Reusing a key with a different amount silently returns the original transfer. It should return 422.
5. **Hot accounts serialize.** The fixed lock order prevents deadlocks but limits one account pair to about 23 transfers/s in this setup.
6. **Fencing uses `worker_id` only.** A stale worker can still write its S3 copy (same bytes, same key, so it is harmless here), but the catalogue is protected. A monotonic fencing token (for example `attempts`) would be stronger.
7. **Run 1 anomaly not explained.** When one node was restarted while the cluster had no majority, writes did not resume until the third node returned. The root cause was not determined.
8. **No leader rebalancing observed.** Within the 30 s after recovery in Run 2, yb1 held no tablet leaders.
9. **Security is local-grade.** A static admin token, no TLS, and MinIO root credentials are used by the application. A least-privilege access key and TLS would be needed in a real deployment.
10. **Small, local benchmark.** 200 requests per level on a laptop, with the load generator sharing the CPU with the database. Use the numbers for comparison only, not as capacity figures.

# 7. What I learned

* Raft gives per-tablet leadership. A node failure affects only the tablets it led, and recovery time is set by the heartbeat and lease settings, which I could read and verify against measured election times.
* The latency a client sees during a failure is longer than the database's failover time. Connection handling and timeouts in the application matter as much as the database itself.
* A timeout is an *unknown* outcome, not a failure. Idempotency keys turned 69 uncertain requests into exactly one transfer each.
* A lease is not enough on its own. Completion also has to be fenced, otherwise a paused worker can finish a job that already belongs to someone else.
* An experiment that does not match the theory (Run 1) should be reported and investigated with logs, not adjusted to fit.

# 8. References

1. *Campus Wallet, Receipt Backup and Recovery — Full Lab Tutorial* (CSS4004_Campus_Wallet_Backup_Recovery_Full_Lab.docx), course material.
2. D. Ongaro, J. Ousterhout. *In Search of an Understandable Consensus Algorithm (Raft)*. USENIX ATC 2014. https://raft.github.io/raft.pdf
3. YugabyteDB documentation — Raft consensus and replication in DocDB. https://docs.yugabyte.com/preview/architecture/docdb-replication/raft/
4. YugabyteDB documentation — yugabyted reference. https://docs.yugabyte.com/preview/reference/configuration/yugabyted/
5. YugabyteDB documentation — yb-admin (`list_tablets`, `list_all_masters`, `get_universe_config`). https://docs.yugabyte.com/preview/admin/yb-admin/
6. YugabyteDB documentation — yb-tserver configuration flags (`raft_heartbeat_interval_ms`, `leader_failure_max_missed_heartbeat_periods`, `leader_lease_duration_ms`). https://docs.yugabyte.com/preview/reference/configuration/yb-tserver/
7. PostgreSQL 15 documentation — `SELECT … FOR UPDATE` (the locking clause). https://www.postgresql.org/docs/15/sql-select.html
8. PostgreSQL 15 documentation — libpq connection strings with multiple hosts. https://www.postgresql.org/docs/15/libpq-connect.html
9. MinIO documentation — object storage, bucket access policies. https://min.io/docs/minio/linux/index.html
10. Stripe engineering — *Designing robust and predictable APIs with idempotency*. https://stripe.com/blog/idempotency
11. FastAPI documentation — concurrency, and why `def` endpoints run in a thread pool. https://fastapi.tiangolo.com/async/

# 9. AI assistance disclosure

I used Claude (Anthropic) as an assistant during the final phase. It reviewed the repository against the grading rubric and found inconsistencies in the first report (the `SKIP LOCKED` claim, test logs from a stale Docker image). It drafted the experiment and demo scripts (`scripts/raft_experiment.py`, `demo_idempotency.sh`, `demo_worker_lease.sh`, `demo_redeploy.sh`, `load_levels.sh`) and helped interpret logs and write this report. **I ran every experiment myself on my own machine. All numbers come from the logs committed in `evidence/`. I reviewed the code and scripts and am responsible for their correctness and for every result in this report.** The application code is the course reference implementation (Part C) with my changes, which are visible in the git history.

**Final tag:** `final-defense` (created after this report was committed).

# Appendix — evidence index

| Step | Evidence file(s) |
|---|---|
| Part A | `evidence/endterm/endterm_run.log`, `catalogue_status.json`, `health.json` |
| B1 3-node cluster | `evidence/final/b6_raft_run2.log` (header: universe config, tablet servers) |
| B2 accounts, first transfer | `evidence/final/b2_b4_wallet_receipt.log`, `b2_accounts.json`, `b2_ledger.json` |
| B3 idempotency, race | `evidence/final/b3_idempotency_v2.log` |
| B4 receipt and backup | `evidence/final/b2_b4_wallet_receipt.log`, `b4_receipt_status.json` |
| B5 worker lease | `evidence/final/b5_lease_run2.log` (earlier run: `b5_lease_recovery.log`) |
| B6 Raft | `evidence/final/b6_raft_run2.log`, `b6_raft_v2.log`, `b6_raft_v2_*.txt` |
| B7 reconciliation, tests | `evidence/final/b7_pytest_v2.log`, reconciliation sections of the B6 logs |
| B8 redeploy | `evidence/final/b8_redeploy_run2.log` |
| B9 load | `evidence/final/b9_load_run2.log` (earlier run: `b9_load_test.log`) |
| Live demo | `scripts/demo_live.sh`; runs: `evidence/final/b10_live_demo_rehearsal.log`, `b10_live_demo_run2.log` |
