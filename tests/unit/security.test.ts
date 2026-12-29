import test from 'node:test';
import assert from 'node:assert/strict';
import { sign, verify } from '../../packages/security';
import { parseEnvelope, parseWebhook } from '../../packages/shared';
import { objectKey } from '../../apps/archiver/archive';
import { createHandler, PermanentError } from '../../apps/consumer/process';

const body = Buffer.from('{"id":"e1"}');
const now = 1_800_000_000_000;
const ts = String(now / 1000);

test('HMAC: valid, rotated secret, tampered body, missing', () => {
  assert.equal(verify(['new', 'old'], ts, sign('old', ts, body), body, 300, now), 'ok');
  assert.equal(verify(['s'], ts, sign('s', ts, body), Buffer.from('x'), 300, now), 'bad_signature');
  assert.equal(verify(['s'], ts, undefined, body, 300, now), 'bad_signature');
});
test('timestamps outside tolerance or malformed are rejected', () => {
  for (const t of [String(now / 1000 - 301), String(now / 1000 + 301), 'abc', undefined]) {
    assert.equal(verify(['s'], t, sign('s', t ?? '', body), body, 300, now), 'bad_timestamp');
  }
});
test('invalid payloads are rejected', () => {
  for (const bad of ['{', '[]', '{"id":"a b","type":"t","data":{}}', '{"id":"a","type":"t","data":1}']) {
    assert.equal(parseWebhook(Buffer.from(bad)), null);
  }
  assert.equal(parseEnvelope('{"tenantId":"t"}'), null);
});
test('archive key is deterministic and safe', () => {
  const e = { tenantId: 't', eventId: 'a:b', eventType: 'x', receivedAt: '2026-12-29T23:59:59Z', correlationId: 'c', data: {} };
  assert.equal(objectKey(e), 'events/tenant=t/dt=2026-12-29/a%3Ab.json');
});

const message = JSON.stringify({ tenantId: 't', eventId: 'e', eventType: 'x', receivedAt: new Date().toISOString(), correlationId: 'c', data: {} });
const run = (apply: () => Promise<'processed'>, publish = async (_m: unknown[]) => {}) =>
  createHandler({ apply, publish, dlqTopic: 'dlq', maxAttempts: 3, backoffMs: 1 })(message, async () => {});

test('retry: transient failure then success, no DLQ', async () => {
  let calls = 0, dlq = 0;
  await run(async () => { if (++calls < 3) throw new Error('boom'); return 'processed'; }, async () => { dlq++; });
  assert.deepEqual([calls, dlq], [3, 0]);
});
test('permanent error goes to DLQ after one attempt', async () => {
  let calls = 0, dlq = 0;
  await run(async () => { calls++; throw new PermanentError('bad'); }, async () => { dlq++; });
  assert.deepEqual([calls, dlq], [1, 1]);
});
test('database outage is redelivered, not dead-lettered', async () => {
  let dlq = 0;
  await assert.rejects(run(async () => { throw Object.assign(new Error('refused'), { code: 'ECONNREFUSED' }); }, async () => { dlq++; }));
  assert.equal(dlq, 0);
});
test('DLQ publish failure rejects, so the offset is not committed', async () => {
  await assert.rejects(run(async () => { throw new PermanentError('bad'); }, async () => { throw new Error('broker down'); }), /broker down/);
});
