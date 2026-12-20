import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Rate } from 'k6/metrics';

const base = __ENV.BASE_URL || 'http://localhost:8000';
const rate = Number(__ENV.RATE || 20);
const duration = __ENV.DURATION || '1m';
const itemIds = new SharedArray('item ids', () => JSON.parse(open('./item_ids.json')));
const available = new Rate('simple_predict_available');
const fast = new Rate('simple_predict_fast');

export const options = {
  scenarios: {
    simple_predict: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration,
      preAllocatedVUs: 50,
      maxVUs: 500,
    },
  },
  thresholds: {
    simple_predict_available: ['rate>=0.995'],
    simple_predict_fast: ['rate>=0.95'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const id = itemIds[Math.floor(Math.random() * itemIds.length)];
  const response = http.get(`${base}/simple_predict?item_id=${id}`, {
    tags: { name: 'GET /simple_predict' },
  });
  available.add(response.status > 0 && response.status < 500);
  fast.add(response.timings.duration < 1000);
}
