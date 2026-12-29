import { CreateBucketCommand, HeadBucketCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { Handler } from '../../packages/kafka';
import { config, EventEnvelope, log, metrics, parseEnvelope, sleep } from '../../packages/shared';

export const createS3 = (endpoint = config.s3.endpoint) =>
  new S3Client({ region: config.s3.region, endpoint, forcePathStyle: !!endpoint, maxAttempts: 3 });

/** Deterministic: derived only from the message, so redelivery overwrites the same object. */
export const objectKey = (e: EventEnvelope) =>
  `events/tenant=${e.tenantId}/dt=${new Date(e.receivedAt).toISOString().slice(0, 10)}/${encodeURIComponent(e.eventId)}.json`;

export async function ensureBucket(s3: S3Client, bucket: string): Promise<void> {
  try { await s3.send(new HeadBucketCommand({ Bucket: bucket })); }
  catch (err: any) {
    if (err.$metadata?.httpStatusCode !== 404) throw err;
    await s3.send(new CreateBucketCommand({ Bucket: bucket }));
  }
}

export function createArchiveHandler(s3: S3Client, bucket: string): Handler {
  return async (value, heartbeat) => {
    const e = parseEnvelope(value);
    // The business consumer dead-letters malformed messages; do not block archival on them.
    if (!e) { log.warn('skipping malformed message'); return; }
    try {
      await s3.send(new PutObjectCommand({
        Bucket: bucket, Key: objectKey(e), Body: value, ContentType: 'application/json',
        Metadata: { tenant: e.tenantId, type: e.eventType, correlation: e.correlationId },
      }), { abortSignal: AbortSignal.timeout(10_000) });
      metrics.archived.inc();
    } catch (err) {
      metrics.archiveFailures.inc();
      await heartbeat();
      await sleep(1000);
      throw err; // offset stays uncommitted: lag grows, nothing is skipped
    }
  };
}
