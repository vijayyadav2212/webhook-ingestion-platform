import test, { after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { GetObjectCommand, ListObjectsV2Command } from '@aws-sdk/client-s3';
import { createPool, migrate } from '../../packages/database';
import { Message } from '../../packages/kafka';
import { sign } from '../../packages/security';
import { config } from '../../packages/shared';
import { buildServer } from '../../apps/api/server';
import { dispatchBatch } from '../../apps/dispatcher/dispatch';
import { applyEvent, createHandler } from '../../apps/consumer/process';
import { createArchiveHandler, createS3, ensureBucket } from '../../apps/archiver/archive';

// Real PostgreSQL and S3-compatible storage. The broker is in-memory: Kafka itself is NOT exercised.
const pool = createPool();
const app = buildServer(pool, { t1: ['s1'] });
const s3 = createS3();
let topic: Message[] = [];
const publish = async (m: Message[]) => { topic.push(...m); };
const beat = async () => {};
const handler = createHandler({ apply: (e) => applyEvent(pool, e), publish, dlqTopic: 'dlq', maxAttempts: 2, backoffMs: 1 });

const post = (id: string, data: object = { amount: 5 }) => {
  const body = JSON.stringify({ id, type: 'paid', data });
  const ts = String(Math.floor(Date.now() / 1000));
  return app.inject({ method: 'POST', url: '/v1/tenants/t1/webhooks', payload: body,
    headers: { 'content-type': 'application/json', 'x-webhook-timestamp': ts, 'x-webhook-signature': sign('s1', ts, body) } });
};
const count = async (sql: string) => Number((await pool.query(sql)).rows[0]?.n ?? 0);
const total = () => count('SELECT event_count AS n FROM tenant_event_totals');

before(async () => { await migrate(pool); await ensureBucket(s3, config.s3.bucket); });
beforeEach(async () => { topic = []; await pool.query('TRUNCATE inbox, outbox, processed_events, tenant_event_totals CASCADE'); });
after(async () => { await app.close(); await pool.end(); s3.destroy(); });

test('accept, duplicate, and id reuse with different payload', async () => {
  assert.equal((await post('e1')).json().status, 'accepted');
  const dup = await post('e1');
  assert.deepEqual([dup.statusCode, dup.json().status], [202, 'duplicate']);
  assert.equal((await post('e1', { amount: 6 })).statusCode, 409);
  assert.equal(await count('SELECT count(*) AS n FROM outbox'), 1);
});
test('50 concurrent duplicates create one inbox and one outbox row', async () => {
  const res = await Promise.all(Array.from({ length: 50 }, () => post('same')));
  assert.equal(res.filter((r) => r.json().status === 'accepted').length, 1);
  assert.equal(res.filter((r) => r.statusCode === 202).length, 50);
  assert.equal(await count('SELECT count(*) AS n FROM inbox'), 1);
  assert.equal(await count('SELECT count(*) AS n FROM outbox'), 1);
});
test('atomicity: outbox failure rolls back inbox and returns 503', async () => {
  await pool.query(`CREATE OR REPLACE FUNCTION fail_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END $$;
    CREATE TRIGGER fail_outbox BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION fail_outbox()`);
  try {
    assert.equal((await post('e2')).statusCode, 503);
    assert.equal(await count('SELECT count(*) AS n FROM inbox'), 0);
  } finally { await pool.query('DROP TRIGGER fail_outbox ON outbox'); }
  assert.equal((await post('e2')).json().status, 'accepted');
});
test('publish failure keeps rows pending with a retry count', async () => {
  await post('e3');
  await assert.rejects(dispatchBatch(pool, async () => { throw new Error('broker down'); }, 10));
  assert.equal(await count('SELECT count(*) AS n FROM outbox WHERE published_at IS NULL AND retry_count = 1'), 1);
});
test('dispatcher crash after publish: redelivered, processed once', async () => {
  await post('e4');
  await assert.rejects(dispatchBatch(pool, async (m) => { await publish(m); throw new Error('crash before mark'); }, 10));
  await pool.query('UPDATE outbox SET next_attempt_at = now()');
  await dispatchBatch(pool, publish, 10);
  assert.equal(topic.length, 2);
  for (const m of topic) await handler(m.value, beat);
  assert.equal(await total(), 1);
});
test('two concurrent dispatchers never claim the same row', async () => {
  for (let i = 0; i < 40; i++) await post(`c${i}`);
  const slow = async (m: Message[]) => { await new Promise((r) => setTimeout(r, 100)); await publish(m); };
  await Promise.all([dispatchBatch(pool, slow, 20), dispatchBatch(pool, slow, 20)]);
  assert.equal(topic.length, 40);
  assert.equal(new Set(topic.map((m) => m.value)).size, 40);
});
test('consumer crash after DB commit, before offset commit', async () => {
  await post('e5');
  await dispatchBatch(pool, publish, 10);
  await handler(topic[0].value, beat);
  await handler(topic[0].value, beat);
  assert.equal(await total(), 1);
});
test('poison message reaches DLQ and leaves no processed marker', async () => {
  await post('e6', { amount: 'oops' });
  await dispatchBatch(pool, publish, 10);
  await handler(topic[0].value, beat);
  assert.equal(topic.at(-1)?.topic, 'dlq');
  assert.equal(await count('SELECT count(*) AS n FROM processed_events'), 0);
});
test('archival is idempotent; object-store outage throws without affecting processing', async () => {
  const id = `arch-${Date.now()}`;
  await post(id);
  await dispatchBatch(pool, publish, 10);
  const archive = createArchiveHandler(s3, config.s3.bucket);
  await archive(topic[0].value, beat);
  await archive(topic[0].value, beat);
  const listed = await s3.send(new ListObjectsV2Command({ Bucket: config.s3.bucket, Prefix: 'events/tenant=t1/' }));
  const keys = (listed.Contents ?? []).filter((o) => o.Key!.endsWith(`/${id}.json`));
  assert.equal(keys.length, 1);
  const obj = await s3.send(new GetObjectCommand({ Bucket: config.s3.bucket, Key: keys[0].Key }));
  assert.equal(await obj.Body!.transformToString(), topic[0].value);
  const down = createS3('http://127.0.0.1:1');
  await assert.rejects(createArchiveHandler(down, config.s3.bucket)(topic[0].value, beat));
  await handler(topic[0].value, beat);
  assert.equal(await total(), 1);
});
test('health and readiness', async () => {
  assert.equal((await app.inject('/health')).statusCode, 200);
  assert.equal((await app.inject('/ready')).statusCode, 200);
  assert.match((await app.inject('/metrics')).body, /webhook_accepted_total/);
  const dead = createPool('postgres://x:y@127.0.0.1:1/none');
  const broken = buildServer(dead, { t1: ['s1'] });
  assert.equal((await broken.inject('/ready')).statusCode, 503);
  await broken.close(); await dead.end();
});
