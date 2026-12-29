# Final verification report (29 December 2026)

Environment: Linux sandbox, 1 vCPU, about 3 GB RAM, Node 22, PostgreSQL 16, MinIO. No Docker daemon, no Kafka broker.

| Step | Status | Evidence |
|---|---|---|
| Install dependencies, `npm audit` | Passed, 0 vulnerabilities at time of run | |
| TypeScript build | Passed | |
| Unit tests | **8/8 passed** | `tests/results/unit.txt` |
| Integration tests (real PostgreSQL + MinIO, **in-memory broker**) | **10/10 passed** | `tests/results/integration.txt` |
| Cleanup script | Passed manual check: expired row deleted, expired row with unpublished outbox entry kept | |
| SIGKILL durability | Passed: 1,503 acknowledged, 1,503 found, no inbox row without outbox | `tests/results/durability.txt` |
| PostgreSQL stop/start under load | Passed: 1,783 accepted = 1,783 stored; 718 returned 503; ready afterwards | `tests/results/db-outage.txt` |
| Compose, Kubernetes, Prometheus files | Static validation passed | `tests/results/config-validation.txt` |
| Docker image build and Compose startup | **Not executed** | |
| Real Kafka: publish, consume, offsets, lag, rebalance | **Not executed** | |
| Full end-to-end (`scripts/smoke.sh`) | **Not executed** | |
| Kubernetes deployment, GitHub Actions | **Not executed** | |
| Grafana dashboard, OpenTelemetry export | **Not executed** | |

## Load tests (ingestion API only; k6, API and PostgreSQL shared 1 vCPU)

| Run | Achieved RPS | p99 | Errors | Result |
|---|---|---|---|---|
| 100 RPS, 5 KB, 30 s | 100 | 6.9 ms | 0% | Passed |
| 500 RPS, 5 KB, 30 s | 500 | 97.7 ms | 0% | Passed |
| 200 RPS duplicates, 20 s (4,001 requests, 41 unique rows) | 200 | 17.4 ms | 0% | Passed |
| 50 RPS, 100 KB, 20 s | 50 | 28.4 ms | 0% | Passed |
| 2,315 RPS offered, 5 KB, 30 s | **1,058** | **884 ms** | 0% HTTP errors, 37,649 iterations dropped | **Failed target** |

Burst mode was not executed. These runs say nothing about dispatcher or consumer throughput.

## Submission readiness

The design document is ready for review. The code is reviewable, but **run `bash scripts/smoke.sh` on a machine with Docker before claiming it works end to end**, and add the AI history link.
