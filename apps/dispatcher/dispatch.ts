import { Pool } from 'pg';
import { transaction } from '../../packages/database';
import { Publish } from '../../packages/kafka';
import { log, metrics } from '../../packages/shared';

/**
 * Claims a batch with FOR UPDATE SKIP LOCKED, publishes, then marks it published.
 * CRASH WINDOW: after the broker acknowledges and before COMMIT, a crash releases the locks and
 * the rows are published again. Delivery is at-least-once; consumers must be idempotent.
 */
export async function dispatchBatch(pool: Pool, publish: Publish, batchSize: number): Promise<number> {
  let claimed: string[] = [];
  try {
    return await transaction(pool, async (c) => {
      const { rows } = await c.query(
        `SELECT id, topic, message_key, payload FROM outbox
         WHERE published_at IS NULL AND next_attempt_at <= now()
         ORDER BY next_attempt_at, id LIMIT $1 FOR UPDATE SKIP LOCKED`, [batchSize]);
      if (!rows.length) return 0;
      claimed = rows.map((r) => r.id);
      await publish(rows.map((r) => ({ topic: r.topic, key: r.message_key, value: r.payload })));
      await c.query('UPDATE outbox SET published_at = now(), last_error = NULL WHERE id = ANY($1::bigint[])', [claimed]);
      metrics.published.inc(rows.length);
      return rows.length;
    });
  } catch (err: any) {
    metrics.publishFailures.inc();
    if (claimed.length) {
      // Exponential backoff capped at 60 s. Rows are never discarded.
      await pool.query(
        `UPDATE outbox SET retry_count = retry_count + 1, last_error = $2,
           next_attempt_at = now() + make_interval(secs => LEAST(60, power(2, LEAST(retry_count, 6))))
         WHERE id = ANY($1::bigint[]) AND published_at IS NULL`, [claimed, String(err.message).slice(0, 500)]);
    }
    throw err;
  }
}
