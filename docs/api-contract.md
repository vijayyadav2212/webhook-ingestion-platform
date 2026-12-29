# API contract

Extract of the main design document.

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

