# Work log — Campus Wallet (Kaziyev Kazybek, RUN_ID CWFB-KAZIK-RUN01)

| Date | Work done | Commits / tags |
|------|-----------|----------------|
| 2026-12-07 | Project scaffold with reference code; fixed YugabyteDB volume permissions on macOS; Part A: upload, loss simulation, restore with checksum verification | ca1256f, 27a41f4, 48c5895 |
| 2026-12-08 | Part B: wallet transfers, idempotency, concurrency race, receipts, worker lease recovery, Raft failure test, redeploy, load tests; report and slides | 4fb22ec … d50a7cb, tags `endterm-pre-defense`, `final-release` |
| 2026-12-13 | Reviewed the project against the grading rubric; planned fixes: align report with worker code (conditional UPDATE lease claim), re-run idempotency/pytest evidence on a rebuilt image, extend Raft experiment with timings and tablet leaders, add References and AI disclosure | (this commit) |
