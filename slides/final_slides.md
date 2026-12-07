# Presentation Deck Outline (12 Slides) — Campus Wallet & Receipt Backup
**Run ID:** `CWFB-KAZIK-RUN01`

1. **Title Slide:** Campus Wallet & Receipt Backup — Distributed ACID Ledger & Asynchronous Object Recovery (`RUN_ID: CWFB-KAZIK-RUN01`).
2. **Problem Statement & Guarantees:** Why financial transfers need ACID double-entry accounting while receipt files require decoupled, checksum-verified S3 backups.
3. **System Architecture:** FastAPI + 3-Node YugabyteDB (Raft RF3) + Dual Python Workers (`SKIP LOCKED` + Leases) + Private MinIO S3 Bucket.
4. **Data Model & Transactional Outbox:** `accounts`, `transfers`, `ledger_entries`, `files`, and `backup_jobs` committed atomically in one YSQL transaction.
5. **Endterm File Recovery Demo:** Upload (`b3767acf...`), SHA-256 (`7d7ff70d...`), simulated original deletion (`404`), and byte-for-byte restore (`cmp` verified).
6. **Double-Entry Wallet & Receipt Generation:** Transfer `79cc0ba4...` (`25.00`), balanced `DEBIT`/`CREDIT` entries, and matching original/backup receipt SHA-256 (`0ef802be...`).
7. **Idempotency & Concurrency Control:** `Idempotency-Key` returning `200 OK` without duplicate ledger rows; parallel race for 100 credits yielding one `201` and one `409 Conflict`.
8. **Worker Crash & Lease Recovery:** `worker-1` stopped while `RUNNING` (`attempts=1`) -> 15s lease expiry -> `worker-2` takeover (`attempts=2`, `VERIFIED`) + YugabyteDB Tablets UI screenshot.
9. **Raft Fault Tolerance (1-Node vs 2-Node Failure):** Surviving `yb2` failure under load vs safe write rejection (`HTTP 500`) when `yb2` + `yb3` lose quorum.
10. **Performance Benchmark (1, 5, 10 Concurrency):** Throughput scaling from `10.40 req/s` to `28.02 req/s` with `0` errors; P95 latency trade-off (`107 ms` -> `537 ms`) from hot-row locking.
11. **Automated Verification & Redeploy Durability:** `6/6` `pytest` integration tests passing, SQL ledger reconciliation (`0` anomalies), and full state survival across `compose down/up`.
12. **Production Readiness & Lessons Learned:** Multi-AZ fault domains, TLS/KMS secret management, S3 Object Lock, and handling distributed Raft recovery timeouts.
