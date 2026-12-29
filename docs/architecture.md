# Architecture

Extract of the main design document.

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

