# Failure analysis

Extract of the main design document.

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

## 14. Retry and DLQ strategy

- **Dispatcher:** exponential backoff stored in the outbox, capped at 60 s, never discarded.
- **Consumer:** 4 attempts with jittered exponential backoff. Permanent errors go straight to the DLQ. Infrastructure errors are redelivered, never dead-lettered.
- **DLQ:** original value plus `reason`, `attempts`, `failedAt` headers. The offset is committed only after the DLQ acknowledges. Replay is manual; no replay tool is included.
- **In-process retry** (implemented) is simple but blocks the partition. **Retry topics** (for example 1 min, 10 min) free the partition and survive restarts, at the cost of ordering and more moving parts. Add them when retries measurably cause lag.
- The in-process attempt counter resets after a restart.

