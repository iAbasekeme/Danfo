import http from 'k6/http';
import { check } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const enqueueLatency = new Trend('danfo_enqueue_latency_ms', true);
const errorRate = new Rate('danfo_enqueue_errors');

const API_URL = __ENV.API_URL || 'http://localhost:3000';
const QUEUE = __ENV.QUEUE || 'k6-load';
const PRIORITIES = ['critical', 'default', 'default', 'default', 'low'];

export const options = {
  scenarios: {
    sustained_enqueue: {
      executor: 'ramping-vus',
      startVUs: 5,
      stages: [
        { duration: '10s', target: 25 },
        { duration: '20s', target: 50 },
        { duration: '5s', target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<100', 'p(99)<250'],
    danfo_enqueue_errors: ['rate<0.01'],
  },
};

export default function () {
  const priority = PRIORITIES[(__VU + __ITER) % PRIORITIES.length];
  const payload = JSON.stringify({
    queue: QUEUE,
    name: 'publish_post',
    priority,
    tenantId: `tenant-${__VU % 10}`,
    idempotencyKey: `k6-${__VU}-${__ITER}-${Date.now()}`,
    payload: {
      postId: `post_${__VU}_${__ITER}`,
      platform: 'x',
      scheduledBy: 'k6',
    },
  });

  const res = http.post(`${API_URL}/jobs`, payload, {
    headers: { 'Content-Type': 'application/json' },
  });

  enqueueLatency.add(res.timings.duration);
  const ok = check(res, {
    'status is 201': (r) => r.status === 201,
    'has job id': (r) => {
      try {
        const body = r.json();
        return Boolean(body && body.job && body.job.id);
      } catch {
        return false;
      }
    },
  });
  errorRate.add(!ok);
}
