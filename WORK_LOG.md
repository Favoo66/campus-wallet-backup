# Work log — Campus Wallet (Kaziyev Kazybek, RUN_ID CWFB-KAZIK-RUN01)

| Date | Work done | Commits / tags |
|------|-----------|----------------|
| 2026-12-07 | Project scaffold with reference code; fixed YugabyteDB volume permissions on macOS; Part A: upload, loss simulation, restore with checksum verification | ca1256f, 27a41f4, 48c5895 |
| 2026-12-08 | Part B: wallet transfers, idempotency, concurrency race, receipts, worker lease recovery, Raft failure test, redeploy, load tests; report and slides | 4fb22ec … d50a7cb, tags `endterm-pre-defense`, `final-release` |
| 2026-12-13 | Reviewed the project against the grading rubric; planned fixes: align report with worker code (conditional UPDATE lease claim), re-run idempotency/pytest evidence on a rebuilt image, extend Raft experiment with timings and tablet leaders, add References and AI disclosure | (this commit) |
| 2026-12-13 | Re-ran evidence on the rebuilt image: idempotency and race, pytest (6 passed), two Raft experiments with per-tablet leaders and timings, worker lease crash/pause demo, redeploy with snapshot diff, load test at 3 levels; rewrote the final report with measured results, limitations, references and AI disclosure | 3fce32f … 3e0154a, report commit |
| 2026-12-14 | Guided live demo script; full rehearsal: transfer, same-key retry, receipt, backup, worker crash/pause, yb2 crash (a client timeout that had committed was resolved by a same-key retry → 200), redeploy with identical snapshots, reconciliation 0 violations | be7958d, evidence commit, tag `final-defense` |
