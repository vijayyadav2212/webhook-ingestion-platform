# 1 TB/Day Webhook Ingestion Platform: System Design

## 1. Executive summary

The platform receives signed webhooks, stores each one durably in PostgreSQL before answering `202 Accepted`, and processes it asynchronously through Kafka. Delivery is **at-least-once**. Business effects held in PostgreSQL are applied **effectively once** through unique constraints. Universal exactly-once delivery is not claimed.

The repository is a reference implementation. **It has not been shown to handle 1 TB/day.** On a single shared vCPU the ingestion API reached about 1,058 requests/s when offered 2,315, with p99 latency of 884 ms. A local Docker Compose check on a Windows host (29 December 2026) confirmed one event published through Kafka, consumed and recorded in PostgreSQL, and archived. It did not measure Kafka lag, group rebalancing, failover, or sustained throughput.

## 2. Problem statement

Accept about 1 TB of webhook data per day, detect provider retries, never lose an accepted event, scale horizontally, keep ingestion latency low, survive crashes and spikes, and deliver events reliably to downstream processing.

- **Delivery** means the event reaches us and is stored. **Processing** means we act on it. They are decoupled so a slow consumer does not slow providers.
- **Duplicates** happen because a provider cannot tell a lost response from a failed request. Stripe, for example, [retries undelivered events for up to three days](https://docs.stripe.com/events/manage-webhook-endpoints).
- **Exactly-once is hard** because a crash can fall between an action and the record that it happened, and external systems do not share our transaction.

**Assumptions** (not given by the problem): 1 TB = 10¹² bytes (1 TiB is about 10% more); 5,000-byte average event; 5× peak and 10× burst; multiple tenants; providers send a stable event ID; no global ordering; one region across three availability zones.

## 3. Functional requirements

1. Authenticate and validate each webhook.
2. Persist accepted events and reject or absorb duplicates per `(tenant_id, event_id)`.
3. Publish events to Kafka and process them with bounded retries and a DLQ.
4. Archive raw events to object storage independently of processing.
5. Expose health, readiness and metrics.

## 4. Non-functional requirements

These targets are proposals to be validated, not measured results.

| Attribute | Proposed SLO | Reason |
|---|---|---|
| Availability of ingestion | 99.95% monthly | About 22 minutes of downtime; providers retry short gaps |
| Ingestion latency | p99 < 250 ms | Far inside typical provider timeouts |
| Durability | No loss of acknowledged events after loss of one node or zone | Requires synchronous database replication |
| End-to-end processing | 99% within 60 s at up to 2× average | Bursts may build a backlog |
| Disaster recovery | RPO ≤ 5 min, RTO ≤ 1 h for region loss | Affordable with asynchronous cross-region copies |

## 5. Architecture overview

```mermaid
flowchart LR
  P[Provider] --> LB[Gateway / load balancer]
  LB --> API[Ingestion API]
  API -->|one transaction| PG[(PostgreSQL inbox + outbox)]
  PG --> D[Outbox dispatcher]
  D --> K[[Kafka: webhook.events]]
  K -->|group business-processing| C[Business consumer]
  K -->|group archival| A[Archiver]
  C -->|marker + effect| PG
  C -->|permanent failure| DLQ[[Kafka DLQ]]
  A --> S3[(S3 / MinIO)]
```

| Component | Responsibility | Why |
|---|---|---|
| Gateway | TLS, global rate limit, connection limits | Keeps abuse away from the application |
| API | HMAC, timestamp, validation, durable accept | Stateless, so it scales horizontally |
| Inbox | Deduplication authority | A unique constraint is atomic |
| Outbox | Events still owed to Kafka | Removes the unsafe database-plus-broker dual write |
| Dispatcher | Moves outbox rows to Kafka | Kafka outages do not reject webhooks while capacity lasts |
| Consumers | Independent processing and archival | Separate offsets, separate lag |

Redis is **not** used. Correctness never needs it, and at this stage it would add a failure mode without a measured bottleneck. If added as a cache of recently seen IDs, it may be written only after the database commit; eviction or outage then only sends the lookup to PostgreSQL.

## 6. Architecture diagram: deployment

```mermaid
flowchart TB
  LB[Load balancer] --> A1[API pods, 3 AZs]
  A1 --> P1[(PostgreSQL primary)]
  P1 -->|synchronous| P2[(Standby, other AZ)]
  W[Dispatcher, consumer, archiver pods] --> P1
  W --> B[Kafka: 3+ brokers, RF 3, min ISR 2]
  W --> O[(Object storage)]
```

## 7. Ingestion sequence

```mermaid
sequenceDiagram
  participant P as Provider
  participant A as API
  participant DB as PostgreSQL
  participant D as Dispatcher
  participant K as Kafka
  P->>A: POST signed event
  A->>A: verify timestamp + HMAC, validate
  A->>DB: BEGIN, insert inbox, insert outbox, COMMIT
  DB-->>A: committed
  A-->>P: 202 accepted
  D->>DB: SELECT FOR UPDATE SKIP LOCKED
  D->>K: publish (acks=all)
  K-->>D: acknowledged
  D->>DB: mark published, COMMIT
```

Crash boundaries:

| Crash point | Result |
|---|---|
| Before COMMIT | Nothing stored, no 202, provider retries |
| After COMMIT, before 202 | Stored; the retry is answered `duplicate` and publication still happens |
| Dispatcher before publish | Locks released, rows picked up again |
| **After Kafka ack, before marking published** | Rows are **published again**; consumers skip them |

## 8. Consumer processing

```mermaid
sequenceDiagram
  participant K as Kafka
  participant C as Consumer
  participant DB as PostgreSQL
  K->>C: message
  C->>DB: BEGIN, insert processed_events ON CONFLICT DO NOTHING
  alt new event
    C->>DB: apply business effect
  end
  C->>DB: COMMIT
  C->>K: commit offset
```

A crash between the database COMMIT and the offset commit causes redelivery, and the marker makes it a no-op. External side effects such as emails or payments are **not** covered: they need an idempotency key honoured by the receiver, or a second outbox.

## 9. Failure recovery

```mermaid
flowchart TD
  M[Message] --> V{Valid?}
  V -- no --> Q[Publish to DLQ]
  V -- yes --> X[Apply]
  X -- success --> O[Commit offset]
  X -- permanent --> Q
  X -- other error, attempts left --> B[Backoff] --> X
  X -- infrastructure error, attempts spent --> R[No commit: redeliver]
  X -- unknown error, attempts spent --> Q
  Q -- ack --> O
  Q -- publish fails --> R
```

| Failure | Possible loss | Possible duplicate | Recovery | Signal | Verified |
|---|---|---|---|---|---|
| API crash | None acknowledged | Provider retry | Retry hits the constraint | `up` | Yes, SIGKILL |
| PostgreSQL outage | None acknowledged | Provider retries | 503, then normal | `db_failures_total` | Yes, stop/start |
| Kafka outage | None; outbox grows | On republish | Backoff and drain; 503 at backlog limit | `outbox_backlog` | Publish failure simulated |
| Kafka broker lost | None with RF 3, min ISR 2 | Retries | Leader election | broker metrics, lag | No |
| Dispatcher crash after publish | None | Yes | Consumer marker | publish failures, restarts | Simulated |
| Consumer crash after DB commit | None | Yes | Marker skips | restarts, lag | Simulated |
| Duplicate / concurrent delivery | None | Absorbed | Primary key | `webhook_duplicates_total` | Yes, 50 concurrent |
| Poison message | None; kept in DLQ | No | Manual fix and replay | `dlq_messages_total` | Yes |
| DLQ publish failure | None | Redelivery | Offset not committed | lag | Yes, unit |
| S3 outage / archival lag | None while inside Kafka retention | Overwrite, same key | Catch up | `archive_failures_total`, lag | Yes, unreachable endpoint |
| Traffic spike | None acknowledged | Retries | 429/503, backlog drains | latency, backlog | Partly (saturation test) |
| Database disk full | None acknowledged | Retries | 503; free space | disk, `db_failures_total` | No |
| Network partition | Depends on quorum settings | Retries | Minority side refuses writes | errors, ISR | No |
| Deployment interrupts workers | None | Yes | SIGTERM, rebalance, redeliver | rebalance rate | No |
| Region loss | Up to RPO | Retries after failover | DR runbook | external probe | No |

**Data loss that is still possible:** losing all database replicas; a consumer or archiver down for longer than Kafka retention (the data remains in the inbox only until cleanup); failover to an asynchronous standby.

## 10. API contract

`POST /v1/tenants/{tenantId}/webhooks`

Headers: `content-type: application/json`, `x-webhook-timestamp: <unix seconds>`, `x-webhook-signature: v1=<hex HMAC-SHA256(secret, timestamp + "." + rawBody)>`, optional `x-correlation-id`.

```json
{ "id": "evt_123", "type": "payment.succeeded", "data": { "amount": 100, "entityId": "order_9" } }
```

```json
{ "status": "accepted", "eventId": "evt_123" }
```

| Code | Meaning |
|---|---|
| 202 | `accepted` or `duplicate` |
| 400 | Invalid JSON, identifiers or structure |
| 401 | Unknown tenant, bad signature or stale timestamp |
| 409 | Same ID with a different body |
| 413 / 415 | Too large / wrong content type |
| 429 | Tenant rate limit |
| 503 | Database unavailable or backlog limit |

`GET /health`, `GET /ready`, `GET /metrics`. IDs match `[A-Za-z0-9_.:-]{1,128}`. The signature format is this platform's own; each real provider needs its own verification adapter.

## 11. Database schema

See [`db/migrations/001_init.sql`](db/migrations/001_init.sql).

| Table | Key | Purpose | Retention |
|---|---|---|---|
| `inbox` | PK `(tenant_id, event_id)` | Payload and deduplication | 7 days |
| `outbox` | `id`; partial index on pending rows | Publication queue with retry metadata | 1 day after publication |
| `processed_events` | PK `(consumer, tenant_id, event_id)` | Consumer idempotency | 7 days |
| `tenant_event_totals` | `(tenant_id, event_type)` | Demo business effect | Permanent |

Retention is applied by `npm run cleanup`, which must be scheduled (not covered by the automated tests). Deduplication only holds within this window, so it must exceed the longest provider retry and DLQ replay window.

Time partitioning would make deletion cheap, but [a PostgreSQL unique constraint on a partitioned table must include the partition key](https://www.postgresql.org/message-id/E1oV5rt-001WGL-Rj@gemulon.postgresql.org), which would weaken `(tenant_id, event_id)` uniqueness. Hash partitioning or sharding by tenant keeps it.

## 12. Kafka topic and partition strategy

| Setting | Production proposal | Reason |
|---|---|---|
| Partitions | 96 | See section 16; load test first |
| Replication / min ISR | 3 / 2 | Tolerates one broker while staying durable |
| Producer | `acks=all`, idempotent, 1 in flight | [Waits for in-sync replicas](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.9/html/kafka_configuration_tuning/con-producer-config-properties-str) |
| Unclean leader election | off | Prefers consistency over availability |
| Retention | 7 days | Replay window |
| Key | `tenantId:entityId` (or event ID) | Groups an entity and spreads large tenants |

- **Ordering** is not guaranteed end to end. Multiple dispatchers can publish out of order even for one key. Handlers must tolerate it, for example with entity versions.
- The idempotent producer covers its own retries only. It does not remove duplicates from republishing after a restart ([delivery semantics](https://docs.confluent.io/kafka/design/delivery-semantics.md)).
- **Backpressure:** consumers pull at their own speed; the outbox absorbs broker slowness; the API returns 503 at the backlog limit.
- Adding partitions changes key placement, so size with headroom.
- Higher throughput costs: more batching adds latency, more partitions add broker overhead, more replicas add disk and network.
- `kafkajs` was chosen for being pure JavaScript. Its maintenance has slowed, so evaluate `@confluentinc/kafka-javascript` before production.

## 13. Idempotency model

`INSERT ... ON CONFLICT DO NOTHING` inside the same transaction as the outbox insert. Concurrent duplicates wait for the first transaction; if it rolls back, one of them wins. A SHA-256 of the raw body separates a true retry from ID reuse (409). A provider that changes the body on retry would get 409 and needs a provider-specific hash of stable fields.

| Guarantee | Meaning | Here |
|---|---|---|
| At-most-once | May lose, never repeats | Rejected |
| At-least-once | Never loses accepted data, may repeat | Transport |
| Effectively-once | Repeats have no further effect | PostgreSQL business effects, within retention |
| Exactly-once | One delivery and one effect everywhere | Not claimed |

**Why not Redis check-then-publish:** two requests can both pass the check; an atomic `SET NX` fixes that, but a crash before publication leaves a key that suppresses the retry, losing the event.

## 14. Retry and DLQ strategy

- **Dispatcher:** exponential backoff stored in the outbox, capped at 60 s, never discarded.
- **Consumer:** 4 attempts with jittered exponential backoff. Permanent errors go straight to the DLQ. Infrastructure errors are redelivered, never dead-lettered.
- **DLQ:** original value plus `reason`, `attempts`, `failedAt` headers. The offset is committed only after the DLQ acknowledges. Replay is manual; no replay tool is included.
- **In-process retry** (implemented) is simple but blocks the partition. **Retry topics** (for example 1 min, 10 min) free the partition and survive restarts, at the cost of ordering and more moving parts. Add them when retries measurably cause lag.
- The in-process attempt counter resets after a restart.

## 15. Archival strategy

A separate consumer group writes one object per event to `events/tenant=<t>/dt=<received date>/<eventId>.json`. The key depends only on the message, so redelivery overwrites the same object. Failures leave the offset uncommitted.

**This does not scale economically.** 200 million PUTs per day at an assumed USD 0.005 per 1,000 is about **USD 1,000 per day**. Production should batch into compressed objects of roughly 64–128 MB, about 8,000–16,000 per day, with a manifest, and apply lifecycle rules to colder tiers.

## 16. Capacity estimation

### Rates

`average = 10^12 / 86,400 = 11.57 MB/s`; `RPS = bytes per second / event size`

| Event size | Events/day | Average RPS | 5× | 10× |
|---|---|---|---|---|
| 1 KB | 1,000 M | 11,574 | 57,870 | 115,741 |
| 5 KB | 200 M | 2,315 | 11,574 | 23,148 |
| 100 KB | 10 M | 116 | 579 | 1,157 |

| Network (decimal, uncompressed) | Average | 5× | 10× |
|---|---|---|---|
| Ingress | 11.6 MB/s | 57.9 | 115.7 |
| Kafka replication (2 copies) | 23.1 | 115.7 | 231.5 |
| Two consumer groups egress | 23.1 | 115.7 | 231.5 |
| S3 upload, if keeping pace | 11.6 | 57.9 | 115.7 |

### Partitions and consumers

`partitions >= target events per second / events per second per partition`

Assume 5 ms per event, so 200 events/s per partition (**estimate**). Handling 2× average needs 24 partitions; 10× needs 116. With 96 partitions capacity is about 19,200 events/s, so a 10× burst builds lag and drains later. Consumers in a group beyond the partition count sit idle.

Backlog example: capacity 2× average, one hour at 10× gives `(115.7 - 23.1) x 3600 = 333 GB`, needing about 8 hours to drain at average input.

### Batching and pools

- One dispatcher runs one batch at a time: `rate = batch / cycle time`. At batch 200 and an assumed 50 ms cycle that is 4,000 events/s, so 6 are needed for 10×.
- Little's law: `busy connections = rate x transaction time`. 23,148 × 10 ms ≈ 231 connections for ingestion alone. Use a pooler such as PgBouncer and keep the total below server limits. More pods with large pools can reduce throughput.

### Storage (payload only)

| Days | Logical | Kafka-style 3 copies |
|---|---|---|
| 7 | 7 TB | 21 TB |
| 30 | 30 TB | 90 TB |
| 90 | 90 TB | 270 TB |
| 365 | 365 TB | 1,095 TB |

- **Kafka:** 7 days × 3 copies = 21 TB; at 70% maximum disk use, provision about 30 TB.
- **Object storage:** provider-managed redundancy, so budget the logical column.
- **PostgreSQL:** 7 TB inbox (before TOAST compression) plus about 1 TB outbox, plus indexes (assume 200–300 bytes per event across tables, about 0.3–0.4 TB per week), per copy. JSON envelope overhead is extra.
- **WAL:** assume 2.5–4× the 2 TB/day of inbox and outbox payload once indexes, updates and deletes are included: **5–8 TB/day, 58–93 MB/s** on average. This must be measured.
- **Deduplication records:** 200 M/day × 7 = 1.4 billion rows per table.
- **Retry overhead:** budget an extra 10% of requests and publications (assumption).

### Conclusion

A single PostgreSQL primary is **not** a realistic design for 1 TB/day with this retention. Starting point to load test: 8 database shards by tenant (about 1 TB each plus headroom), 6 Kafka brokers with about 5 TB usable each, 6–20 API pods, 6 dispatchers, 12–24 consumers. These are estimates, not benchmarks. Sharding is not implemented.

## 17. Scalability strategy

| Volume | Changes |
|---|---|
| 1 TB/day | Shard PostgreSQL by tenant; batch the archive; tune partitions |
| 5 TB/day | Payloads go to object storage or Kafka, database keeps metadata only; about 5× brokers and shards |
| 10 TB/day | Cell-based deployment: independent stacks per tenant group, per region |

**Alternative at higher volume (Kafka-first):** acknowledge after a Kafka `acks=all` write and deduplicate in consumers. It removes the database from the hot path, but duplicates enter the log and the provider cannot be told about them synchronously.

If payloads move to object storage: write the object under a deterministic key, then commit inbox and outbox with the reference, then answer 202. A crash in between leaves only an orphan object that lifecycle rules remove.

Compression (lz4 or zstd with a suitable client) reduces disk and network at a CPU cost; it is not enabled. Multi-region active-active needs a home region per tenant, otherwise uniqueness cannot be enforced.

## 18. Security

| Control | Status |
|---|---|
| HMAC-SHA256 over raw body, constant-time compare | Implemented |
| Timestamp window (300 s) plus deduplication against replay | Implemented |
| Secret rotation: list of current and previous secrets | Implemented; reload needs restart |
| Body size limit, structure and ID validation, parameterised SQL | Implemented |
| Per-tenant rate limit | Implemented per process; global limit belongs at the gateway |
| Tenant isolation by URL tenant and its own secret, keys include tenant | Implemented; no row-level security |
| No payload or secret logging by application code | Implemented |
| Kafka TLS and SCRAM | Configurable, untested |
| TLS at the load balancer, database TLS | Deployment requirement |
| Kafka ACLs, least-privilege database roles per service | Documented only |
| Private S3 bucket, public access blocked, write-only archiver role | Documented only |
| Encryption at rest with KMS; PII classification and deletion process; audit log of replays and secret changes | Documented only |

The demo uses one database user and plaintext local traffic. A timestamp is signed, so a provider must re-sign each retry with a fresh time.

## 19. Monitoring and alerting

Metrics cover incoming, accepted, duplicate and rejected rates, latency, database failures, outbox backlog, publish failures, consumer lag, processing failures, retries, DLQ, archival and worker health. Grafana is provisioned; rules are in [`alerts.yml`](infrastructure/prometheus/alerts.yml). Logs are JSON with correlation IDs. OpenTelemetry traces HTTP and PostgreSQL when an endpoint is set; trace context is **not** propagated through Kafka.

Diagnosis order: rejected by reason → API p99 and database latency → outbox backlog (dispatcher or Kafka) → lag by group (consumer or archiver) → DLQ reasons. Also alert on broker under-replicated partitions and database disk, which need infrastructure exporters not included here. The API backlog gauge is capped at the backlog limit and is per replica, hence `max()`.

## 20. Disaster recovery

- Synchronous standby in a second zone with `synchronous_commit=on`. Without it, failover can lose acknowledged events. The Compose setup has a single instance.
- Continuous WAL archiving and daily base backups; test restores quarterly.
- Asynchronous cross-region database replica and bucket replication (RPO ≤ 5 min proposed). Kafka can be rebuilt from the outbox and inbox within retention.
- After a restore, republish events whose processing state is uncertain; markers absorb repeats **only if restored from the same database state**.

## 21. Cost considerations

Main drivers, in likely order: database storage and IOPS (WAL), Kafka disk and cross-zone traffic, object PUT requests, then compute. Levers: shorter inbox retention, payloads out of the database, archive batching, compression, storage tiering. Price with your provider's current rate card; only the PUT figure above is estimated here.

## 22. Trade-offs and alternatives

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Accept path | Inbox + outbox | Kafka-first | Synchronous deduplication and simple correctness; lower ceiling |
| Deduplication | PostgreSQL constraint | Redis; Kafka Streams state | Durable and atomic with the outbox |
| Publishing | Polling outbox with `SKIP LOCKED` | CDC with Debezium | Fewer components; CDC reduces polling and updates |
| Processing | Asynchronous | Synchronous in the request | Isolates provider latency from business failures |
| Payloads | Database now, object storage at scale | MongoDB | One transactional store; MongoDB adds no needed property |
| Region | Single, multi-AZ | Active-active | Global uniqueness is costly |

[`SKIP LOCKED`](https://postgresql.org/docs/9.5/sql-select.html) lets several dispatchers claim different rows without waiting.

## 23. Known limitations

- Docker Compose startup and one end-to-end event through Kafka, PostgreSQL, and object storage were exercised on a Windows host on 29 December 2026. Kafka lag, group rebalancing, offsets, failover, and sustained throughput were not tested.
- Kubernetes pods have not been run.
- No sharding, PgBouncer, DLQ replay tool, archive batching or retry topics.
- The dispatcher holds a database transaction open while publishing.
- Rate limiting is per process.
- Deduplication expires with retention.
- Load tests are short, single-machine and ingestion-only.

## 24. Future improvements

1. Make the smoke test's archive assertion robust; add real-broker tests for offsets, lag, rebalancing, and failure recovery to CI.
2. Load test each tier on production-like hardware, including dispatcher and consumers.
3. Shard by tenant and add a connection pooler.
4. Batch and compress the archive.
5. Add DLQ replay with audit, retry topics, and Kafka trace propagation.

## Appendix: testing strategy

| Type | Scenario | Expected | Status |
|---|---|---|---|
| Unit | HMAC, timestamps, payloads, retries, DLQ | All pass | Run |
| Integration | Atomicity, duplicates, concurrency, redelivery, archival | No duplicate effect | Run (in-memory broker) |
| End-to-end | One webhook published, consumed, persisted, and archived through the Compose stack | Event reaches processing and archive | Passed (29 Dec 2026; targeted local check; see verification report for smoke-script caveat) |
| Kafka operations | Consumer offsets, lag, group rebalancing, broker failover | Observable progress and recovery | Not run |
| Load | 100 and 500 RPS | p99 < 250 ms, no errors | Run |
| Stress | 2,315 RPS offered | Find saturation | Run |
| Spike | 10× ramp (`MODE=burst`) | No acknowledged loss | Script only |
| Soak | 2× average for 24 h | Stable lag and disk | Not run |
| Chaos | Kill broker, standby failover | No acknowledged loss | Not run |
| DR | Restore to new region | Meets RPO/RTO | Not run |
| Durability | SIGKILL API under load | Every 202 found | Run |
