# Final Engineering Report: Campus Wallet & Receipt Backup System
**Course:** CSS4004 — Cloud Computing & Distributed Systems  
**Run Identifier (`RUN_ID`):** `CWFB-KAZIK-RUN01`  
**Target Environment:** macOS (Apple Silicon) + Docker Compose (3-Node YugabyteDB RF3, MinIO S3, FastAPI, Dual Backup Workers)

---

## 1. System Architecture & Fault Model
The system implements an ACID-compliant Campus Wallet backed by a 3-node distributed YugabyteDB cluster (`yb1`, `yb2`, `yb3`, Replication Factor = 3 via Raft consensus) paired with an asynchronous receipt backup pipeline writing to a private MinIO S3 bucket (`campus-wallet-kazik-bucket`).

- **Database Tier:** 3 primary YugabyteDB nodes (`cloud1.datacenter1.rack1`), ensuring survival of 1 node failure without write downtime and strict failure upon 2-node loss (loss of Raft majority).
- **Application Tier:** FastAPI service (`api`) executing atomic double-entry ledger mutations and enqueueing backup jobs within the same database transaction (`transactional outbox` pattern).
- **Worker Tier:** Dual stateless workers (`backup-worker-1`, `backup-worker-2`) claiming jobs via `FOR UPDATE SKIP LOCKED` with a 15-second lease (`lease_until`) and verifying S3 object integrity using SHA-256 digests.

---

## 2. Verification & Experimental Results

### 2.1 Endterm Pipeline: Upload, Checksum, Loss Simulation & Restore
- **Uploaded File ID:** `b3767acf-f262-4e7c-ae21-01b73d401adf` (`sample.txt`, 46 bytes)
- **SHA-256 Digest:** `7d7ff70dd67e912afdb2329f3ef3b47700108d8c4edd0d3feb6a2ea407313df6`
- **Loss & Restore:** Original object (`originals/CWFB-KAZIK-RUN01/b3767acf-f262-4e7c-ae21-01b73d401adf/sample.txt`) was deleted (verified via `404 Not Found`), restored from `backups/` to `restored/`, and verified byte-for-byte (`cmp` exit code 0).

### 2.2 Wallet Double-Entry Ledger, Idempotency & Race Control
- **Accounts Created:** `Alice-CWFB-KAZIK-RUN01` (`1000.00`), `Bob-CWFB-KAZIK-RUN01` (`100.00`).
- **Transfer ID:** `79cc0ba4-5172-44ff-9f5c-bc6f188c5d31` (`25.00` credits, `Idempotency-Key: pay-CWFB-KAZIK-RUN01-001`).
- **Idempotency Fix & Verification:** Patched `app/main.py` to return HTTP `200 OK` on idempotent replay; verified identical `transfer_id` and unchanged balances (`Alice: 975.00`, `Bob: 125.00`).
- **Concurrency Race (Last 100 Credits):** Two simultaneous `80.00` transfers from `Poor-CWFB-KAZIK-RUN01` (`100.00` balance) resulted in one `201 Created` (`Rec2: 80.00`) and one `409 Conflict` (`Insufficient balance`), leaving `Poor` with `20.00` (zero negative balance).
- **Receipt Integrity:** Receipt `3c62a0a2-ba4a-4d05-a2dd-dfd8f5a2dc62` backed up and verified (`SHA-256: 0ef802bec9172841cb80dbc0fcc783cfec8f2783088f655268b05527f62499be`).

### 2.3 Worker Lease Recovery (Crash & Takeover)
- **Test File ID:** `f19b57b6-f7ed-4e01-80db-99cfd3a90920` (`WORKER_DELAY_SECONDS=12`).
- `worker-1` claimed job `03d9e4e2-6441-4da4-b6ea-83ae343821a7` (`status=RUNNING`, `attempts=1`) and was stopped mid-flight.
- After the 15-second lease expired, `worker-2` reclaimed the job (`attempts=2`), uploaded to MinIO, and marked it `VERIFIED`.

### 2.4 YugabyteDB Raft Fault Tolerance & SQL Reconciliation
- **1 Node Down (`yb2` stopped):** Cluster retained 2/3 quorum; concurrent transfers continued without data corruption.
- **2 Nodes Down (`yb2` & `yb3` stopped):** Cluster lost RF3 quorum; write request returned HTTP `500` rather than acknowledging un-replicated writes.
- **Reconciliation:** After full recovery, double-entry invariant check returned `0` violating rows (every transfer has strictly 1 `DEBIT`, 1 `CREDIT`, and `net = 0`).
- **Integration Suite:** `pytest -v tests/test_integration.py` -> **6 passed in 3.93s**.

---

## 3. Performance Benchmark (50 Transfers per Run)

| Concurrency | Requests | Total Time (s) | Throughput (req/s) | Median Latency (ms) | P95 Latency (ms) | Errors |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **1** | 50 | 4.81 | 10.40 | 95.72 | 107.08 | 0 |
| **5** | 50 | 1.82 | 27.53 | 172.72 | 212.26 | 0 |
| **10** | 50 | 1.78 | 28.02 | 310.85 | 537.18 | 0 |

**Observation:** Scaling concurrency from 1 to 5 threads increased throughput by **2.65x** (10.40 -> 27.53 req/s). At concurrency 10, throughput plateaued (~28.02 req/s) while P95 latency rose to 537.18 ms due to row-level lock contention on the single hot sender/receiver account pair under distributed Raft consensus.

---

## 4. Production Deployment & Security Considerations
1. **Single-Host Limitations:** Running 3 YugabyteDB containers and MinIO on a single Docker host protects against process crashes but not host/disk failure. Production requires multi-AZ placement (`cloud/region/zone` per AZ) and erasure-coded distributed S3/MinIO nodes.
2. **Security & Secrets:** Static credentials in `.env` must be replaced with a secret manager (Vault/KMS), TLS enabled for YSQL and S3 endpoints, and MinIO bucket versioning + Object Lock enabled against ransomware/accidental deletion.
