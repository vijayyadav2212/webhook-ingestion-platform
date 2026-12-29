# Capacity planning

Extract of the main design document.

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

