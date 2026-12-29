import http from 'node:http';
import pino from 'pino';
import { collectDefaultMetrics, Counter, Gauge, Histogram, Registry } from 'prom-client';

const int = (name: string, fallback: number): number => {
  const v = Number(process.env[name] ?? fallback);
  if (!Number.isFinite(v)) throw new Error(`${name} must be a number`);
  return v;
};

export const config = {
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://webhook:webhook@localhost:5432/webhooks',
  dbPool: int('DB_POOL_SIZE', 20),
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
  topic: process.env.KAFKA_TOPIC ?? 'webhook.events',
  dlqTopic: process.env.KAFKA_DLQ_TOPIC ?? 'webhook.events.dlq',
  partitions: int('KAFKA_PARTITIONS', 12),
  replication: int('KAFKA_REPLICATION_FACTOR', 1),
  minIsr: int('KAFKA_MIN_ISR', 1),
  retentionMs: int('KAFKA_RETENTION_MS', 7 * 86_400_000),
  port: int('PORT', 3000),
  metricsPort: int('METRICS_PORT', 9100),
  maxBodyBytes: int('MAX_BODY_BYTES', 262_144),
  toleranceSeconds: int('SIGNATURE_TOLERANCE_SECONDS', 300),
  rateLimitPerSecond: int('RATE_LIMIT_PER_TENANT_RPS', 5000),
  maxBacklog: int('MAX_OUTBOX_BACKLOG', 500_000),
  batchSize: int('DISPATCH_BATCH_SIZE', 200),
  maxAttempts: int('MAX_PROCESS_ATTEMPTS', 4),
  backoffMs: int('RETRY_BACKOFF_MS', 200),
  concurrency: int('CONSUMER_CONCURRENCY', 6),
  s3: {
    endpoint: process.env.S3_ENDPOINT || undefined,
    region: process.env.S3_REGION ?? 'us-east-1',
    bucket: process.env.S3_BUCKET ?? 'webhook-archive',
  },
};

export const log = pino({ base: { service: process.env.SERVICE_NAME ?? 'webhook' } });

export const registry = new Registry();
collectDefaultMetrics({ register: registry });
const counter = (name: string, help: string, labelNames: string[] = []) =>
  new Counter({ name, help, labelNames, registers: [registry] });
const gauge = (name: string, help: string, labelNames: string[] = []) =>
  new Gauge({ name, help, labelNames, registers: [registry] });

export const metrics = {
  received: counter('webhook_received_total', 'Webhook requests received'),
  accepted: counter('webhook_accepted_total', 'Events durably accepted'),
  duplicates: counter('webhook_duplicates_total', 'Duplicate deliveries'),
  rejected: counter('webhook_rejected_total', 'Rejected requests', ['reason']),
  latency: new Histogram({
    name: 'webhook_request_duration_seconds', help: 'Ingestion latency', registers: [registry],
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5],
  }),
  dbFailures: counter('db_failures_total', 'Database failures'),
  outboxBacklog: gauge('outbox_backlog', 'Unpublished outbox rows (capped count)'),
  published: counter('outbox_published_total', 'Outbox rows published'),
  publishFailures: counter('outbox_publish_failures_total', 'Failed publish batches'),
  processed: counter('events_processed_total', 'Events processed', ['result']),
  processingFailures: counter('processing_failures_total', 'Failed processing attempts'),
  retries: counter('processing_retries_total', 'Processing retries'),
  dlq: counter('dlq_messages_total', 'Messages sent to the DLQ'),
  archived: counter('archived_events_total', 'Events archived'),
  archiveFailures: counter('archive_failures_total', 'Archive write failures'),
  lag: gauge('kafka_consumer_lag', 'Consumer lag in messages', ['group', 'partition']),
  lastSuccess: gauge('worker_last_success_timestamp_seconds', 'Last successful unit of work'),
};

export interface EventEnvelope {
  tenantId: string;
  eventId: string;
  eventType: string;
  receivedAt: string;
  correlationId: string;
  data: Record<string, unknown>;
}

const ID = /^[A-Za-z0-9_.:-]{1,128}$/;
export const isId = (v: unknown): v is string => typeof v === 'string' && ID.test(v);
const isObject = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v);

/** Body accepted from providers: { id, type, data } */
export function parseWebhook(raw: Buffer): { id: string; type: string; data: Record<string, unknown> } | null {
  try {
    const b: unknown = JSON.parse(raw.toString('utf8'));
    if (!isObject(b) || !isId(b.id) || !isId(b.type) || !isObject(b.data)) return null;
    return { id: b.id, type: b.type, data: b.data };
  } catch {
    return null;
  }
}

export function parseEnvelope(value: string): EventEnvelope | null {
  try {
    const e: unknown = JSON.parse(value);
    if (!isObject(e) || !isId(e.tenantId) || !isId(e.eventId) || !isId(e.eventType)) return null;
    if (typeof e.receivedAt !== 'string' || Number.isNaN(Date.parse(e.receivedAt)) || !isObject(e.data)) return null;
    return e as unknown as EventEnvelope;
  } catch {
    return null;
  }
}

export const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

/** /health, /ready and /metrics for worker processes. */
export function serveMetrics(port: number, ready: () => Promise<boolean>): http.Server {
  return http.createServer(async (req, res) => {
    if (req.url === '/metrics') {
      res.setHeader('content-type', registry.contentType);
      return res.end(await registry.metrics());
    }
    const ok = req.url === '/ready' ? await ready().catch(() => false) : req.url === '/health';
    res.statusCode = ok ? 200 : 503;
    res.end(ok ? 'ok' : 'unavailable');
  }).listen(port);
}

export function onShutdown(stop: () => Promise<void>): void {
  let stopping = false;
  for (const signal of ['SIGTERM', 'SIGINT'] as const) {
    process.on(signal, () => {
      if (stopping) return;
      stopping = true;
      log.info({ signal }, 'shutting down');
      setTimeout(() => process.exit(1), 25_000).unref();
      stop().then(() => process.exit(0), (err) => { log.error({ err }, 'shutdown failed'); process.exit(1); });
    });
  }
}
