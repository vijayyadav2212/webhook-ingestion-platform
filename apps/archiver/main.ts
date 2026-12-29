import '../../packages/shared/tracing';
import { createKafka, runConsumer } from '../../packages/kafka';
import { config, log, onShutdown, serveMetrics } from '../../packages/shared';
import { createArchiveHandler, createS3, ensureBucket } from './archive';

async function main() {
  const s3 = createS3();
  await ensureBucket(s3, config.s3.bucket);
  const stop = await runConsumer(createKafka('archiver'), 'archival', createArchiveHandler(s3, config.s3.bucket));
  const server = serveMetrics(config.metricsPort, async () => { await ensureBucket(s3, config.s3.bucket); return true; });
  onShutdown(async () => { await stop(); s3.destroy(); server.close(); });
}
main().catch((err) => { log.fatal({ err }, 'archiver failed'); process.exit(1); });
