CREATE TABLE inbox (
  tenant_id      text NOT NULL,
  event_id       text NOT NULL,
  event_type     text NOT NULL,
  payload        jsonb NOT NULL,
  payload_hash   text NOT NULL,
  correlation_id text NOT NULL,
  received_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, event_id)
);
CREATE INDEX inbox_received_idx ON inbox (received_at);

CREATE TABLE outbox (
  id              bigserial PRIMARY KEY,
  tenant_id       text NOT NULL,
  event_id        text NOT NULL,
  topic           text NOT NULL,
  message_key     text NOT NULL,
  payload         text NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  published_at    timestamptz,
  retry_count     int NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  last_error      text,
  FOREIGN KEY (tenant_id, event_id) REFERENCES inbox (tenant_id, event_id) ON DELETE CASCADE
);
CREATE INDEX outbox_pending_idx ON outbox (next_attempt_at, id) WHERE published_at IS NULL;
CREATE INDEX outbox_published_idx ON outbox (published_at) WHERE published_at IS NOT NULL;
CREATE INDEX outbox_event_idx ON outbox (tenant_id, event_id);

CREATE TABLE processed_events (
  consumer     text NOT NULL,
  tenant_id    text NOT NULL,
  event_id     text NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, tenant_id, event_id)
);
CREATE INDEX processed_events_time_idx ON processed_events (processed_at);

-- Demo business effect: a non-idempotent counter, so double processing is visible.
CREATE TABLE tenant_event_totals (
  tenant_id    text NOT NULL,
  event_type   text NOT NULL,
  event_count  bigint NOT NULL,
  amount_total numeric NOT NULL,
  PRIMARY KEY (tenant_id, event_type)
);
