import { createHash } from 'node:crypto';
import { Pool } from 'pg';
import { transaction } from '../database';
import { EventEnvelope } from '../shared';

export type AcceptResult = 'accepted' | 'duplicate' | 'conflict';

/**
 * Inbox + outbox insert in ONE transaction. The primary key on (tenant_id, event_id) is the
 * authority on duplicates: a concurrent insert of the same key blocks until the first commits
 * or rolls back.
 */
export async function acceptEvent(pool: Pool, event: EventEnvelope, rawBody: Buffer, topic: string): Promise<AcceptResult> {
  const hash = createHash('sha256').update(rawBody).digest('hex');
  return transaction(pool, async (c) => {
    const inserted = await c.query(
      `INSERT INTO inbox (tenant_id, event_id, event_type, payload, payload_hash, correlation_id, received_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (tenant_id, event_id) DO NOTHING`,
      [event.tenantId, event.eventId, event.eventType, JSON.stringify(event.data), hash, event.correlationId, event.receivedAt],
    );
    if (!inserted.rowCount) {
      const existing = await c.query('SELECT payload_hash FROM inbox WHERE tenant_id=$1 AND event_id=$2', [event.tenantId, event.eventId]);
      return existing.rows[0]?.payload_hash === hash ? 'duplicate' : 'conflict';
    }
    const entity = typeof event.data.entityId === 'string' ? event.data.entityId : event.eventId;
    await c.query(
      'INSERT INTO outbox (tenant_id, event_id, topic, message_key, payload) VALUES ($1,$2,$3,$4,$5)',
      [event.tenantId, event.eventId, topic, `${event.tenantId}:${entity}`, JSON.stringify(event)],
    );
    return 'accepted';
  });
}
