# Final verification report (29 December 2026)

## Baseline verification

Environment: Linux sandbox, 1 vCPU, about 3 GB RAM, Node 22, PostgreSQL 16, MinIO. This baseline had no Docker daemon or Kafka broker.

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
| Kubernetes deployment, GitHub Actions | **Not executed** | |
| Grafana dashboard, OpenTelemetry export | **Not executed** | |

## Local Compose verification (29 December 2026)

Machine: Windows host with Docker Desktop 4.103.0, Docker Engine 29.10.2 (`linux/amd64`), and Docker Compose v5.8.1.

| Step | Status | Evidence |
|---|---|---|
| Docker image build and Compose startup | **Passed** | `docker compose up -d --build` completed; API, dispatcher, consumer, archiver, PostgreSQL, Kafka, object storage, and observability services were running. PostgreSQL and Kafka reported healthy. |
| CI object-store image pull and startup | **Passed locally** | Pulled `rustfs/rustfs:latest`, started it with the Compose environment, and received HTTP 200 from `/minio/health/live`. The GitHub Actions runner itself was not triggered. |
| Compose environment template | **Passed** | Removed stray pasted shell commands from `.env.example`; `docker compose --env-file .env.example config --quiet` succeeds. Smoke testing used `COMPOSE_ENV_FILES=.env.example`, leaving the local `.env` untouched. |
| API health and readiness | **Passed** | `GET /health` returned `ok`; `GET /ready` returned `ready`. |
| End-to-end webhook publish and consume | **Passed** | A fresh event returned 202; its outbox row was marked published and one `processed_events` row was present. A repeat delivery returned `duplicate`. |
| End-to-end object archival | **Passed** | The fresh event's object was found in the S3-compatible store. |
| Unit tests | **8/8 passed** | TypeScript compiled; all unit tests passed. |
| Integration tests with PostgreSQL and RustFS | **10/10 passed** | Used disposable PostgreSQL and RustFS containers. The broker in these tests is in-memory, not Kafka. |
| `bash scripts/smoke.sh` | **Passed** | Updated smoke test used a unique event ID, confirmed publish/consume and archive, and returned `SMOKE TEST PASSED`. |
| Kafka lag, group rebalancing, failover, and sustained throughput | **Not tested** | The one-event check confirms publishing and consumption only; it does not exercise or measure these behaviors. Consumer offsets were not directly inspected. |

An earlier smoke-script attempt used a fixed event ID and a 15-second archive wait, and exited at the archive assertion. The script now uses a unique event ID and polls for the archive object for up to 60 seconds; the updated script passed.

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

The design document and code are ready for review. Docker image build and Compose startup passed on the Windows/Docker Desktop machine listed above. The updated `scripts/smoke.sh` passed with a unique event, confirming publication, consumer processing, object archival, and duplicate handling. The CI workflow now uses RustFS, matching the Compose service; its image was pulled and tested locally, but the GitHub Actions run itself was not triggered.

This is a local functional check, not a production-capacity claim. Kafka lag, consumer-group rebalancing, failover, and sustained dispatcher/consumer throughput remain unverified. The system has not been shown to handle 1 TB/day.
