import { loadSecrets, sign } from '../packages/security';

async function main() {
  const tenant = process.env.TENANT ?? 'tenant-1';
  const id = process.argv[2] ?? `evt_${Date.now()}`;
  const body = JSON.stringify({ id, type: 'payment.succeeded', data: { amount: 100 } });
  const ts = String(Math.floor(Date.now() / 1000));
  const res = await fetch(`${process.env.API_URL ?? 'http://localhost:3000'}/v1/tenants/${tenant}/webhooks`, {
    method: 'POST', body,
    headers: { 'content-type': 'application/json', 'x-webhook-timestamp': ts, 'x-webhook-signature': sign(loadSecrets()[tenant][0], ts, body) },
  });
  console.log(res.status, await res.text());
}
main().catch((e) => { console.error(e); process.exit(1); });
