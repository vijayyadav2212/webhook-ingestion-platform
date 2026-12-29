import { Kafka, logLevel, SASLOptions } from 'kafkajs';
import { config, log, metrics } from '../shared';

export interface Message { topic: string; key: string; value: string; headers?: Record<string, string> }
export type Publish = (messages: Message[]) => Promise<void>;
export type Handler = (value: string, heartbeat: () => Promise<void>) => Promise<void>;

export function createKafka(clientId: string): Kafka {
  const sasl = process.env.KAFKA_USERNAME
    ? ({ mechanism: 'scram-sha-512', username: process.env.KAFKA_USERNAME, password: process.env.KAFKA_PASSWORD ?? '' } as SASLOptions)
    : undefined;
  return new Kafka({ clientId, brokers: config.brokers, ssl: process.env.KAFKA_SSL === 'true', sasl, logLevel: logLevel.WARN });
}

export async function createProducer(kafka: Kafka): Promise<{ publish: Publish; close: () => Promise<void> }> {
  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1, allowAutoTopicCreation: false });
  await producer.connect();
  return {
    publish: async (messages) => {
      const byTopic = new Map<string, Message[]>();
      for (const m of messages) byTopic.set(m.topic, [...(byTopic.get(m.topic) ?? []), m]);
      await producer.sendBatch({
        acks: -1, timeout: 10_000,
        topicMessages: [...byTopic].map(([topic, list]) => ({
          topic, messages: list.map((m) => ({ key: m.key, value: m.value, headers: m.headers })),
        })),
      });
    },
    close: () => producer.disconnect(),
  };
}

export async function ensureTopics(kafka: Kafka): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  const configEntries = [
    { name: 'min.insync.replicas', value: String(config.minIsr) },
    { name: 'retention.ms', value: String(config.retentionMs) },
    { name: 'unclean.leader.election.enable', value: 'false' },
  ];
  await admin.createTopics({
    waitForLeaders: true,
    topics: [
      { topic: config.topic, numPartitions: config.partitions, replicationFactor: config.replication, configEntries },
      { topic: config.dlqTopic, numPartitions: 3, replicationFactor: config.replication, configEntries },
    ],
  });
  await admin.disconnect();
}

/** Offsets are committed only after the handler resolves (at-least-once). */
export async function runConsumer(kafka: Kafka, groupId: string, handler: Handler): Promise<() => Promise<void>> {
  const consumer = kafka.consumer({ groupId, allowAutoTopicCreation: false, retry: { restartOnFailure: async () => true } });
  const admin = kafka.admin();
  await Promise.all([consumer.connect(), admin.connect()]);
  await consumer.subscribe({ topic: config.topic, fromBeginning: true });
  await consumer.run({
    autoCommit: false,
    partitionsConsumedConcurrently: config.concurrency,
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      await handler(message.value?.toString() ?? '', heartbeat);
      await consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }]);
      metrics.lastSuccess.setToCurrentTime();
    },
  });
  const timer = setInterval(async () => {
    try {
      const [ends, committed] = await Promise.all([
        admin.fetchTopicOffsets(config.topic), admin.fetchOffsets({ groupId, topics: [config.topic] }),
      ]);
      for (const { partition, high, low } of ends) {
        const at = committed[0]?.partitions.find((p) => p.partition === partition)?.offset ?? '-1';
        metrics.lag.set({ group: groupId, partition }, Number(high) - Number(at === '-1' ? low : at));
      }
    } catch (err) {
      log.warn({ err }, 'lag check failed');
    }
  }, 15_000);
  return async () => { clearInterval(timer); await consumer.disconnect(); await admin.disconnect(); };
}
