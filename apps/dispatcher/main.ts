import '../../packages/shared/tracing';
import { createPool } from '../../packages/database';
import { createKafka, createProducer } from '../../packages/kafka';
import { config, log, metrics, onShutdown, serveMetrics, sleep } from '../../packages/shared';
import { dispatchBatch } from './dispatch';

async function main() {
  const pool = createPool();
  const producer = await createProducer(createKafka('dispatcher'));
  const server = serveMetrics(config.metricsPort, async () => !!(await pool.query('SELECT 1')));
  let running = true;
  const loop = (async () => {
    while (running) {
      try {
        const n = await dispatchBatch(pool, producer.publish, config.batchSize);
        metrics.lastSuccess.setToCurrentTime();
        if (n < config.batchSize) await sleep(100);
      } catch (err: any) {
        log.error({ err: err.message }, 'dispatch failed');
        await sleep(1000);
      }
    }
  })();
  onShutdown(async () => { running = false; await loop; await producer.close(); await pool.end(); server.close(); });
}
main().catch((err) => { log.fatal({ err }, 'dispatcher failed'); process.exit(1); });
