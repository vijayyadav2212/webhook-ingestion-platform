#!/usr/bin/env bash
# Full end-to-end check through real Kafka. Requires Docker Compose v2 and a .env file.
set -euo pipefail
docker compose up -d --build
for _ in $(seq 60); do curl -fs localhost:3000/ready >/dev/null && break; sleep 2; done
send() { docker compose exec -T api node dist/scripts/send-webhook.js evt_smoke; }
send; send
sleep 15
q() { docker compose exec -T postgres psql -U webhook -d webhooks -tAc "$1"; }
test "$(q "select count(*) from outbox where published_at is not null and event_id='evt_smoke'")" = 1
test "$(q "select count(*) from processed_events where event_id='evt_smoke'")" = 1
docker compose logs archiver | tail -5
docker compose run --rm -T --entrypoint node archiver -e "
const {S3Client,ListObjectsV2Command}=require('@aws-sdk/client-s3');
new S3Client({region:'us-east-1',endpoint:'http://minio:9000',forcePathStyle:true}).send(new ListObjectsV2Command({Bucket:'webhook-archive'}))
.then(r=>{if(!(r.Contents||[]).some(o=>o.Key.endsWith('evt_smoke.json')))process.exit(1)})"
echo "SMOKE TEST PASSED"
