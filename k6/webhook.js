import http from 'k6/http';
import crypto from 'k6/crypto';
import { check } from 'k6';

const MODE = __ENV.MODE || 'normal';
const RATE = Number(__ENV.RATE || 100);
const DURATION = __ENV.DURATION || '30s';
const VUS = Number(__ENV.VUS || 100);
const SIZE = Number(__ENV.PAYLOAD_BYTES || (MODE === 'large' ? 100000 : 5000));
const TENANTS = Number(__ENV.TENANTS || 1);
const BASE = __ENV.API_URL || 'http://localhost:3000';
const SECRET = __ENV.SECRET || 'demo-secret-not-for-production';
const PAD = 'x'.repeat(Math.max(0, SIZE - 120));

const base = { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: DURATION, preAllocatedVUs: VUS, maxVUs: VUS * 4 };
const burst = { executor: 'ramping-arrival-rate', startRate: RATE, timeUnit: '1s', preAllocatedVUs: VUS, maxVUs: VUS * 10,
  stages: [{ target: RATE, duration: '30s' }, { target: RATE * 10, duration: '10s' }, { target: RATE * 10, duration: '60s' }, { target: RATE, duration: '10s' }] };

export const options = {
  scenarios: { main: MODE === 'burst' ? burst : base },
  thresholds: MODE === 'failure' ? {} : { http_req_failed: ['rate<0.001'], http_req_duration: ['p(99)<250'] },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};
http.setResponseCallback(http.expectedStatuses(202));

export default function () {
  const tenant = `tenant-${1 + (__ITER % TENANTS)}`;
  // duplicate mode draws from 100 ids; sustained and other modes use unique ids
  const id = MODE === 'duplicate' ? `dup-${__ITER % 100}` : `${__ENV.RUN || 'run'}-${__VU}-${__ITER}`;
  const body = JSON.stringify({ id, type: 'load.test', data: { amount: 1, pad: PAD } });
  const ts = String(Math.floor(Date.now() / 1000));
  const res = http.post(`${BASE}/v1/tenants/${tenant}/webhooks`, body, {
    headers: { 'content-type': 'application/json', 'x-webhook-timestamp': ts,
      'x-webhook-signature': 'v1=' + crypto.hmac('sha256', SECRET, `${ts}.${body}`, 'hex') },
  });
  check(res, { accepted: (r) => r.status === 202 || (MODE === 'failure' && r.status === 503) });
}
