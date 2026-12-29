import '../../packages/shared/tracing';
import { createPool } from '../../packages/database';
import { loadSecrets } from '../../packages/security';
import { config, log, onShutdown } from '../../packages/shared';
import { buildServer } from './server';

async function main() {
  const pool = createPool();
  const app = buildServer(pool, loadSecrets());
  await app.listen({ port: config.port, host: '0.0.0.0' });
  log.info({ port: config.port }, 'api listening');
  onShutdown(async () => { await app.close(); await pool.end(); });
}
main().catch((err) => { log.fatal({ err }, 'api failed'); process.exit(1); });
