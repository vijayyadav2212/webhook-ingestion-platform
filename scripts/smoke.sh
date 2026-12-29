#!/usr/bin/env bash
# Full end-to-end check through real Kafka. Requires Docker Compose v2 and a .env file.
set -euo pipefail
docker compose up -d --build
ready=0
for _ in $(seq 60); do
  if curl -fs localhost:3000/ready >/dev/null; then ready=1; break; fi
  sleep 2
done
test "$ready" = 1
event_id="evt_smoke_$(date +%s)_$$"
send() { docker compose exec -T api node dist/scripts/send-webhook.js "$event_id"; }
send; send
sleep 15
q() { docker compose exec -T postgres psql -U webhook -d webhooks -tAc "$1"; }
test "$(q "select count(*) from outbox where published_at is not null and event_id='$event_id'")" = 1
test "$(q "select count(*) from processed_events where event_id='$event_id'")" = 1
docker compose logs archiver | tail -5
docker compose run --rm -T --no-deps --entrypoint node archiver -e "
const {S3Client,ListObjectsV2Command}=require('@aws-sdk/client-s3');
const s3=new S3Client({region:'us-east-1',endpoint:'http://minio:9000',forcePathStyle:true});
(async()=>{
  const deadline=Date.now()+60000;
  while(Date.now()<deadline){
    const r=await s3.send(new ListObjectsV2Command({Bucket:'webhook-archive',Prefix:'events/tenant=tenant-1/'}));
    if((r.Contents||[]).some(o=>o.Key.endsWith('/${event_id}.json'))){console.log('ARCHIVE CHECK PASSED');s3.destroy();return}
    await new Promise(resolve=>setTimeout(resolve,2000));
  }
  s3.destroy();
  console.error('Timed out waiting for archived event ${event_id}');
  process.exitCode=1;
})().catch(err=>{s3.destroy();console.error(err);process.exitCode=1})"
echo "SMOKE TEST PASSED"
