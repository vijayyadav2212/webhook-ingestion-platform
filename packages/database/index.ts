import { Pool, PoolClient } from 'pg';
import { readFileSync, readdirSync } from 'node:fs';
import path from 'node:path';
import { config, log } from '../shared';

export function createPool(url = config.databaseUrl): Pool {
  const pool = new Pool({
    connectionString: url, max: config.dbPool,
    connectionTimeoutMillis: 2000, statement_timeout: 5000, idle_in_transaction_session_timeout: 60_000,
  });
  pool.on('error', (err) => log.error({ err }, 'idle database connection failed'));
  return pool;
}

export async function transaction<T>(pool: Pool, work: (c: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  let broken: Error | undefined;
  try {
    await client.query('BEGIN');
    const result = await work(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch((e: Error) => { broken = e; });
    throw err;
  } finally {
    client.release(broken);
  }
}

export async function migrate(pool: Pool, dir = path.resolve('db/migrations')): Promise<void> {
  await transaction(pool, async (c) => {
    await c.query('SELECT pg_advisory_xact_lock(4242)');
    await c.query('CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY)');
    for (const name of readdirSync(dir).filter((f) => f.endsWith('.sql')).sort()) {
      const done = await c.query('SELECT 1 FROM schema_migrations WHERE name = $1', [name]);
      if (done.rowCount) continue;
      await c.query(readFileSync(path.join(dir, name), 'utf8'));
      await c.query('INSERT INTO schema_migrations VALUES ($1)', [name]);
    }
  });
}
