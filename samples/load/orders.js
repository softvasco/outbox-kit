import http from 'k6/http';
import { check } from 'k6';

const rate = Number(__ENV.RATE || 100);

export const options = {
  scenarios: {
    // a fixed arrival rate: if the API slows down, orders keep coming instead of waiting for it
    orders: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: 50,
      maxVUs: 500,
    },
  },
  thresholds: { checks: ['rate==1'], dropped_iterations: ['count==0'] },
  summaryTrendStats: ['med', 'p(95)', 'max'],
};

export default function () {
  // 500 customers, so ordering keys repeat the way they would in a shop
  const customer = `customer-${Math.floor(Math.random() * 500)}`;
  const order = JSON.stringify({ customer, amount: 11.5, currency: 'EUR' });
  const response = http.post(`${__ENV.BASE_URL}/orders`, order, { headers: { 'Content-Type': 'application/json' } });
  check(response, { created: (r) => r.status === 201 });
}
