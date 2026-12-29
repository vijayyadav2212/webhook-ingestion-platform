import { createPool, migrate } from '../packages/database';
const pool = createPool();
migrate(pool).then(() => pool.end()).catch((e) => { console.error(e); process.exit(1); });
