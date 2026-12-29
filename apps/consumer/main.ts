import '../../packages/shared/tracing';
import { createPool } from '../../packages/database';
import { createKafka, createProducer, runConsumer } from '../../packages/kafka';
import { config, log, onShutdown, serveMetrics } from '../../packages/shared';
import { applyEvent, createHandler } from './process';

async function main() {
  const pool = createPool();
  const kafka = createKafka('business-consumer');
  const producer = await createProducer(kafka);
  const stop = await runConsumer(kafka, 'business-processing', createHandler({
    apply: (e) => applyEvent(pool, e), publish: producer.publish,
    dlqTopic: config.dlqTopic, maxAttempts: config.maxAttempts, backoffMs: config.backoffMs,
  }));
  const server = serveMetrics(config.metricsPort, async () => !!(await pool.query('SELECT 1')));
  onShutdown(async () => { await stop(); await producer.close(); await pool.end(); server.close(); });
}
main().catch((err) => { log.fatal({ err }, 'consumer failed'); process.exit(1); });
