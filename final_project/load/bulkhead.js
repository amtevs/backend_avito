import http from 'k6/http';
import exec from 'k6/execution';
import { Rate, Trend } from 'k6/metrics';

const base = __ENV.BASE_URL || 'http://localhost:8000';
const duration = __ENV.DURATION || '15s';
const successTime = new Trend('successful_request_ms', true);
const errors = new Rate('request_errors');

export const options = {
  scenarios: {
    load: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 1600),
      timeUnit: '1s',
      duration,
      preAllocatedVUs: 100,
      maxVUs: 1000,
    },
    recovery: {
      executor: 'constant-arrival-rate',
      rate: 5,
      timeUnit: '1s',
      startTime: duration,
      duration: '15s',
      preAllocatedVUs: 10,
      maxVUs: 50,
    },
  },
  thresholds: {
    'successful_request_ms{phase:load}': ['p(99)>=0'],
    'successful_request_ms{phase:recovery}': ['p(99)>=0'],
    'request_errors{phase:load}': ['rate>=0'],
    'request_errors{phase:recovery}': ['rate>=0'],
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const phase = exec.scenario.name;
  const response = http.post(`${base}/predict`, JSON.stringify({
    seller_id: 1, is_verified_seller: false, item_id: 1,
    name: 'Товар', description: 'Описание', category: 1, images_qty: 0,
  }), { headers: { 'Content-Type': 'application/json' } });
  const ok = response.status === 200;
  errors.add(!ok, { phase });
  if (ok) successTime.add(response.timings.duration, { phase });
  if (phase === 'recovery') {
    console.log(JSON.stringify({
      recovery_ms: Date.now() - exec.scenario.startTime,
      status: response.status,
      duration_ms: Math.round(response.timings.duration),
    }));
  }
}
