import { createPool } from '../packages/database';

// Run on a schedule. Retention must exceed the longest provider retry window.
async function main() {
  const pool = createPool();
  const days = Number(process.env.DEDUP_RETENTION_DAYS ?? 7);
  const publishedDays = Number(process.env.OUTBOX_RETENTION_DAYS ?? 1);
  const targets = [
    ['outbox', 'published_at', ''],
    ['inbox', 'received_at', `AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.tenant_id=x.tenant_id AND o.event_id=x.event_id AND o.published_at IS NULL)`],
    ['processed_events', 'processed_at', ''],
  ];
  for (const [table, column, guard] of targets) {
    let n = 0;
    do {
      const r = await pool.query(
        `DELETE FROM ${table} WHERE ctid IN (SELECT ctid FROM ${table} x
         WHERE ${column} < now() - make_interval(days => $1) ${guard} LIMIT 5000)`, [table === 'outbox' ? publishedDays : days]);
      n = r.rowCount ?? 0;
    } while (n === 5000);
  }
  await pool.end();
}
main().catch((e) => { console.error(e); process.exit(1); });
