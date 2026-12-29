import { createHmac, timingSafeEqual } from 'node:crypto';

export type Secrets = Record<string, string[]>;

/** WEBHOOK_SECRETS={"tenant":["current","previous"]} allows zero-downtime rotation. */
export function loadSecrets(json = process.env.WEBHOOK_SECRETS): Secrets {
  if (!json) throw new Error('WEBHOOK_SECRETS is required');
  return JSON.parse(json) as Secrets;
}

export function sign(secret: string, timestamp: string, body: Buffer | string): string {
  return 'v1=' + createHmac('sha256', secret).update(`${timestamp}.`).update(body).digest('hex');
}

export function verify(
  secrets: string[], timestamp: string | undefined, signature: string | undefined,
  body: Buffer, toleranceSeconds: number, nowMs = Date.now(),
): 'ok' | 'bad_timestamp' | 'bad_signature' {
  if (!timestamp || !/^\d{1,12}$/.test(timestamp)) return 'bad_timestamp';
  if (Math.abs(nowMs / 1000 - Number(timestamp)) > toleranceSeconds) return 'bad_timestamp';
  if (!signature) return 'bad_signature';
  const given = Buffer.from(signature);
  const match = secrets.some((s) => {
    const expected = Buffer.from(sign(s, timestamp, body));
    return expected.length === given.length && timingSafeEqual(expected, given);
  });
  return match ? 'ok' : 'bad_signature';
}
