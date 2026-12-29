import { Pool } from 'pg';
import { transaction } from '../../packages/database';
import { Handler, Publish } from '../../packages/kafka';
import { EventEnvelope, log, metrics, parseEnvelope, sleep } from '../../packages/shared';

export const CONSUMER = 'business';
export class PermanentError extends Error {}

/** Effect and processed-event marker commit atomically. */
export async function applyEvent(pool: Pool, e: EventEnvelope): Promise<'processed' | 'skipped'> {
  return transaction(pool, async (c) => {
    const marker = await c.query(
      'INSERT INTO processed_events (consumer, tenant_id, event_id) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING',
      [CONSUMER, e.tenantId, e.eventId]);
    if (!marker.rowCount) return 'skipped';
    const amount = e.data.amount ?? 0;
    if (typeof amount !== 'number' || amount < 0) throw new PermanentError('data.amount must be a non-negative number');
    await c.query(
      `INSERT INTO tenant_event_totals AS t VALUES ($1,$2,1,$3)
       ON CONFLICT (tenant_id, event_type) DO UPDATE
       SET event_count = t.event_count + 1, amount_total = t.amount_total + EXCLUDED.amount_total`,
      [e.tenantId, e.eventType, amount]);
    return 'processed';
  });
}

/** Infrastructure errors: dead-lettering these would dump healthy events into the DLQ during an outage. */
export function isTransient(err: any): boolean {
  const code = String(err?.code ?? '');
  return /^(08|40|53|55|57)/.test(code) || /^E[A-Z]+$/.test(code) || /timeout|terminat|connect/i.test(String(err?.message));
}

export interface Deps {
  apply: (e: EventEnvelope) => Promise<'processed' | 'skipped'>;
  publish: Publish;
  dlqTopic: string;
  maxAttempts: number;
  backoffMs: number;
}

/**
 * Resolving means "commit the offset". Throwing means "redeliver".
 * Retries are in-process and block the partition; see the design document for retry topics.
 */
export function createHandler(d: Deps): Handler {
  const deadLetter = async (value: string, key: string, reason: string, attempts: number) => {
    await d.publish([{ topic: d.dlqTopic, key, value, headers: { reason: reason.slice(0, 500), attempts: String(attempts), failedAt: new Date().toISOString() } }]);
    metrics.dlq.inc();
    log.warn({ key, reason, attempts }, 'sent to DLQ');
  };
  return async (value, heartbeat) => {
    const event = parseEnvelope(value);
    if (!event) return deadLetter(value, 'invalid', 'invalid message structure', 0);
    const key = `${event.tenantId}:${event.eventId}`;
    for (let attempt = 1; ; attempt++) {
      try {
        metrics.processed.inc({ result: await d.apply(event) });
        return;
      } catch (err: any) {
        metrics.processingFailures.inc();
        if (err instanceof PermanentError) return deadLetter(value, key, err.message, attempt);
        if (attempt >= d.maxAttempts) {
          if (isTransient(err)) throw err;
          return deadLetter(value, key, String(err.message), attempt);
        }
        metrics.retries.inc();
        await heartbeat();
        await sleep(Math.min(d.backoffMs * 2 ** (attempt - 1), 10_000) * (0.5 + Math.random() / 2));
      }
    }
  };
}
