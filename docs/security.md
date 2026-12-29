# Security

Extract of the main design document.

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

