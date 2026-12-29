# Webhook Ingestion Platform

A TypeScript reference implementation for accepting signed webhooks, storing them durably, and processing them asynchronously. It uses Fastify, PostgreSQL, Kafka, and S3-compatible object storage (MinIO in the local Compose setup).

> **Scope:** This repository explores an architecture designed for high-volume webhook ingestion. It has **not** been proven to handle 1 TB/day. See the [verification report](FINAL-VERIFICATION-REPORT.md) for measured results and items that have not been verified.

## What it includes

- HMAC-SHA256 webhook signature and timestamp validation
- PostgreSQL inbox/outbox persistence and duplicate detection
- Kafka dispatch, consumer processing, bounded retries, and a dead-letter topic
- S3-compatible archival of raw events
- Health, readiness, and Prometheus metrics endpoints
- Docker Compose services for local development and observability
- Kubernetes, Prometheus, and Grafana configuration examples

## Architecture

```mermaid
flowchart LR
  Provider --> API[Fastify API]
  API -->|durable transaction| DB[(PostgreSQL inbox + outbox)]
  DB --> Dispatcher
  Dispatcher --> Kafka
  Kafka --> Consumer
  Kafka --> Archiver
  Consumer --> DB
  Archiver --> S3[(S3 / MinIO)]
```

The API acknowledges an event only after the inbox and outbox records are committed. The dispatcher publishes outbox records to Kafka; consumers process and archive events independently. Delivery is at-least-once, with idempotency used to handle retries and duplicates. Universal exactly-once delivery is not claimed.

## Quick start

### Requirements

- Docker Desktop with Docker Compose v2
- Node.js 22 or newer only if you want to run the project scripts locally

### Start the stack

From the project directory:

```powershell
Copy-Item .env.example .env
docker compose up -d --build
docker compose ps
```

The values in `.env.example` are for local demos only. Do not use them in a shared or production environment, and do not commit your `.env` file.

Check that the API is healthy and ready:

```powershell
Invoke-RestMethod http://localhost:3000/health
Invoke-RestMethod http://localhost:3000/ready
```

### Send a sample webhook

The helper uses the demo `tenant-1` secret from `.env.example` to sign a sample event:

```powershell
docker compose exec api node dist/scripts/send-webhook.js evt_demo_1
```

Run the same command again to exercise duplicate handling. The helper prints the HTTP status and response body.

### Local service URLs

| Service | URL |
|---|---|
| Webhook API | http://localhost:3000 |
| MinIO console | http://localhost:9001 |
| Grafana | http://localhost:3001 |
| Prometheus | http://localhost:9090 |
| Jaeger | http://localhost:16686 |

The API also exposes `GET /health`, `GET /ready`, and `GET /metrics`.

## Webhook API

Submit an event to:

```text
POST /v1/tenants/{tenantId}/webhooks
Content-Type: application/json
X-Webhook-Timestamp: <Unix timestamp in seconds>
X-Webhook-Signature: v1=<hex HMAC-SHA256>
```

The signature is calculated over `<timestamp>.<raw request body>` using the tenant's configured secret.

Example request body:

```json
{
  "id": "evt_123",
  "type": "payment.succeeded",
  "data": {
    "amount": 100,
    "entityId": "order_9"
  }
}
```

Successful requests return `202 Accepted` with status `accepted` or `duplicate`. A reused event ID with a different payload returns `409 Conflict`. See the [API contract](docs/api-contract.md) for validation rules and other response codes.

The signature format is this project's own example; real provider integrations need provider-specific signature verification.

## Development and testing

Install dependencies:

```powershell
npm ci
```

Run the unit tests:

```powershell
npm test
```

`npm test` builds the TypeScript project before running tests. The build script currently uses the Unix `rm` command, so on Windows run it from WSL or Git Bash.

Integration tests require PostgreSQL and S3-compatible storage. They truncate database tables; use a disposable database:

```bash
docker compose up -d postgres minio
docker compose stop api dispatcher consumer archiver
AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin \
  S3_ENDPOINT=http://localhost:9000 npm run test:integration
```

On 29 December 2026, Docker Compose startup and the end-to-end smoke test passed on a Windows host with Docker Desktop. A fresh event was accepted, published, consumed and recorded in PostgreSQL, then found in object storage; a repeat returned `duplicate`. The smoke script uses a unique event ID and waits up to 60 seconds for archival. The check confirms a sample publish/consume path only: Kafka lag, consumer-group rebalancing, offsets, failover, and sustained throughput were not tested.

The CI workflow now starts the same RustFS image used by Docker Compose. Unit tests passed 8/8 and integration tests passed 10/10 against disposable PostgreSQL and RustFS; the integration broker is in-memory, not Kafka. See the [verification report](FINAL-VERIFICATION-REPORT.md) and [test results](tests/results/). Load-test results are not a guarantee of production capacity.

## Load testing

With [k6](https://k6.io/) installed and the stack running:

```bash
k6 run -e MODE=normal -e RATE=100 -e DURATION=30s k6/webhook.js
```

Supported modes include `normal`, `burst`, `duplicate`, `large`, `sustained`, and `failure`. Additional options include `VUS`, `PAYLOAD_BYTES`, `TENANTS`, `API_URL`, `SECRET`, and `RUN`. Load tests can affect the local services and should not be pointed at systems you do not own.

## Repository map

| Path | Contents |
|---|---|
| `apps/` | API, dispatcher, consumer, and archiver services |
| `packages/` | Shared database, idempotency, Kafka, security, and utility code |
| `db/` | Database schema and migrations |
| `tests/` | Unit and integration tests plus recorded results |
| `docs/`, `diagrams/` | API contract, architecture, and design documentation |
| `infrastructure/` | Docker-related, Kubernetes, Prometheus, and Grafana configuration |
| `k6/` | Load-test script |

Further reading: [system design](1-TB-DAY-WEBHOOK-SYSTEM-DESIGN.md), [security notes](docs/security.md), and [AI history](ai-history/README.md).

