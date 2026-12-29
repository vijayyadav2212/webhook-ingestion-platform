// SIGKILLs a real API process under load, then checks that every 202-acknowledged event is in PostgreSQL.
import { spawn } from 'node:child_process';
import { createPool } from '../packages/database';
import { sign } from '../packages/security';

async function main() {
  const run = `dur-${Date.now()}`;
  const api = spawn('node', ['dist/apps/api/main.js'], {
    env: { ...process.env, PORT: '3999', LOG_LEVEL: 'silent', WEBHOOK_SECRETS: '{"t":["s"]}' }, stdio: 'ignore',
  });
  const base = 'http://127.0.0.1:3999';
  for (let i = 0; i < 50; i++) {
    if (await fetch(`${base}/ready`).then((r) => r.ok, () => false)) break;
    await new Promise((r) => setTimeout(r, 100));
  }
  const acked: string[] = [];
  let next = 0, failed = 0;
  const worker = async () => {
    while (next < 5000) {
      const id = `${run}-${next++}`;
      const body = JSON.stringify({ id, type: 'd', data: {} });
      const ts = String(Math.floor(Date.now() / 1000));
      try {
        const res = await fetch(`${base}/v1/tenants/t/webhooks`, { method: 'POST', body,
          headers: { 'content-type': 'application/json', 'x-webhook-timestamp': ts, 'x-webhook-signature': sign('s', ts, body) } });
        if (res.status === 202) acked.push(id);
        if (acked.length === 1500) api.kill('SIGKILL');
      } catch { failed++; if (failed > 100) return; }
    }
  };
  await Promise.all(Array.from({ length: 50 }, worker));
  const pool = createPool();
  const found = await pool.query('SELECT count(*)::int AS n FROM inbox WHERE event_id = ANY($1)', [acked]);
  const stored = await pool.query('SELECT count(*)::int AS n FROM inbox WHERE event_id LIKE $1', [`${run}-%`]);
  const orphan = await pool.query(
    'SELECT count(*)::int AS n FROM inbox i WHERE event_id LIKE $1 AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.tenant_id=i.tenant_id AND o.event_id=i.event_id)', [`${run}-%`]);
  console.log({ acknowledged: acked.length, acknowledgedAndStored: found.rows[0].n, storedTotal: stored.rows[0].n, inboxWithoutOutbox: orphan.rows[0].n });
  await pool.end();
  if (found.rows[0].n !== acked.length || orphan.rows[0].n !== 0) process.exit(1);
}
main().catch((e) => { console.error(e); process.exit(1); });
