import { createKafka, ensureTopics } from '../packages/kafka';
ensureTopics(createKafka('topics')).catch((e) => { console.error(e); process.exit(1); });
