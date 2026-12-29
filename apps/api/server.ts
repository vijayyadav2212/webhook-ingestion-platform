import Fastify, { FastifyInstance } from 'fastify';
import { randomUUID } from 'node:crypto';
import { Pool } from 'pg';
import { acceptEvent } from '../../packages/idempotency';
import { Secrets, verify } from '../../packages/security';
import { config, isId, log, metrics, parseWebhook, registry } from '../../packages/shared';

export function buildServer(pool: Pool, secrets: Secrets, options = config): FastifyInstance {
  const app = Fastify({ bodyLimit: options.maxBodyBytes, requestTimeout: 10_000 });
  app.removeAllContentTypeParsers();
  app.addContentTypeParser('application/json', { parseAs: 'buffer' }, (_req, body, done) => done(null, body));

  let backlog = 0;
  const timer = setInterval(async () => {
    try {
      const r = await pool.query(
        'SELECT count(*)::int AS n FROM (SELECT 1 FROM outbox WHERE published_at IS NULL LIMIT $1) t', [options.maxBacklog]);
      backlog = r.rows[0].n;
      metrics.outboxBacklog.set(backlog);
    } catch { metrics.dbFailures.inc(); }
  }, 5000);
  timer.unref();
  app.addHook('onClose', async () => clearInterval(timer));

  // Fixed one-second window, per process. Use the gateway for a global limit.
  const windows = new Map<string, { second: number; count: number }>();
  const limited = (tenant: string) => {
    const second = Math.floor(Date.now() / 1000);
    const w = windows.get(tenant);
    if (!w || w.second !== second) { windows.set(tenant, { second, count: 1 }); return false; }
    return ++w.count > options.rateLimitPerSecond;
  };

  app.setErrorHandler((err: any, _req, reply) => {
    const status = err.statusCode && err.statusCode < 500 ? err.statusCode : 500;
    metrics.rejected.inc({ reason: status === 413 ? 'too_large' : status === 415 ? 'content_type' : 'error' });
    if (status === 500) log.error({ err: err.message }, 'request failed');
    reply.code(status).send({ error: status === 500 ? 'internal_error' : err.message });
  });

  app.post<{ Params: { tenantId: string } }>('/v1/tenants/:tenantId/webhooks', async (req, reply) => {
    metrics.received.inc();
    const end = metrics.latency.startTimer();
    const reject = (code: number, reason: string) => {
      metrics.rejected.inc({ reason });
      if (code === 429 || code === 503) reply.header('retry-after', '5');
      end();
      return reply.code(code).send({ error: reason });
    };
    const { tenantId } = req.params;
    const tenantSecrets = isId(tenantId) && Object.hasOwn(secrets, tenantId) ? secrets[tenantId] : undefined;
    const raw = req.body as Buffer | undefined;
    if (!tenantSecrets) return reject(401, 'bad_signature');
    if (!Buffer.isBuffer(raw)) return reject(400, 'invalid_payload');
    const header = (n: string) => (typeof req.headers[n] === 'string' ? (req.headers[n] as string) : undefined);
    const auth = verify(tenantSecrets, header('x-webhook-timestamp'), header('x-webhook-signature'), raw, options.toleranceSeconds);
    if (auth !== 'ok') return reject(401, auth);
    if (limited(tenantId)) return reject(429, 'rate_limited');
    const body = parseWebhook(raw);
    if (!body) return reject(400, 'invalid_payload');
    if (backlog >= options.maxBacklog) return reject(503, 'backlog_full');

    const given = header('x-correlation-id');
    const correlationId = given && isId(given) ? given : randomUUID();
    let result;
    try {
      result = await acceptEvent(pool, {
        tenantId, eventId: body.id, eventType: body.type, data: body.data,
        receivedAt: new Date().toISOString(), correlationId,
      }, raw, options.topic);
    } catch (err: any) {
      // 22xxx: data PostgreSQL cannot store (e.g. \u0000 in jsonb). Retrying will not help.
      if (String(err.code).startsWith('22')) return reject(400, 'invalid_payload');
      metrics.dbFailures.inc();
      log.error({ err: err.message, tenantId, correlationId }, 'persist failed');
      return reject(503, 'unavailable');
    }
    end();
    if (result === 'conflict') { metrics.rejected.inc({ reason: 'id_reuse' }); return reply.code(409).send({ error: 'id_reused_with_different_payload' }); }
    (result === 'accepted' ? metrics.accepted : metrics.duplicates).inc();
    return reply.code(202).header('x-correlation-id', correlationId)
      .send({ status: result, eventId: body.id });
  });

  app.get('/health', async () => ({ status: 'ok' }));
  app.get('/ready', async (_req, reply) => {
    try { await pool.query('SELECT 1'); return { status: 'ready' }; }
    catch { return reply.code(503).send({ status: 'unavailable' }); }
  });
  app.get('/metrics', async (_req, reply) => reply.type(registry.contentType).send(await registry.metrics()));
  return app;
}
