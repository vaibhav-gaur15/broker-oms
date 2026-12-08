// Order flow under load: places buys and sells (market and limit), retries some requests with the same
// Idempotency-Key the way a mobile client on a bad network does, reads orders back, and cancels some.
//
//   k6 run -e BASE_URL=http://localhost:8080 -e TARGET_RPS=200 loadtest/orders.js
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const RPS = Number(__ENV.TARGET_RPS || 200);
const ACCOUNTS = Number(__ENV.ACCOUNTS || 200);
const SYMBOLS = ['ALPHA', 'BRAVO', 'CHARLIE', 'DELTA', 'ECHO'];
const JSON_HEADERS = { 'Content-Type': 'application/json' };

// 409 is a correct answer for a cancel that lost the race with a fill, so it is not a failure.
http.setResponseCallback(http.expectedStatuses(200, 201, 202, 409));

const replayMismatch = new Counter('replay_mismatch'); // a retry that came back as a different order

export const options = {
  scenarios: {
    orders: {
      executor: 'constant-arrival-rate',
      rate: RPS,
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 50,
      maxVUs: 300,
    },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{op:place}': ['p(95)<250'],
    replay_mismatch: ['count==0'],
  },
};

export function setup() {
  const accounts = [];
  for (let i = 0; i < ACCOUNTS; i++) {
    // Rs 10 lakh each.
    const r = http.post(`${BASE}/v1/accounts`, JSON.stringify({ amountPaise: 100000000 }), { headers: JSON_HEADERS });
    accounts.push(r.json('id'));
  }
  // Market orders need a price: wait until the OMS has seen a tick for every symbol.
  for (let tries = 0; tries < 60; tries++) {
    if (SYMBOLS.every((s) => http.get(`${BASE}/v1/quotes/${s}`, { responseCallback: http.expectedStatuses(200, 404) }).status === 200)) {
      break;
    }
    http.get(`${BASE}/actuator/health`); // wait about a second without sleeping in setup
  }
  return { accounts };
}

// Per-VU memory of what this VU placed, for retries, reads and cancels.
const mine = [];
const prices = {};

function price(symbol) {
  if (!prices[symbol] || Math.random() < 0.05) {
    prices[symbol] = http.get(`${BASE}/v1/quotes/${symbol}`, { tags: { op: 'quote' } }).json('lastPricePaise');
  }
  return prices[symbol];
}

function place(account, key, body) {
  return http.post(`${BASE}/v1/accounts/${account}/orders`, JSON.stringify(body), {
    headers: Object.assign({ 'Idempotency-Key': key }, JSON_HEADERS),
    tags: { op: 'place' },
  });
}

export default function (data) {
  const roll = Math.random();
  if (mine.length > 0 && roll < 0.10) {
    // A retry of an earlier request: same key, same body, must return the same order.
    const prev = mine[Math.floor(Math.random() * mine.length)];
    const r = place(prev.account, prev.key, prev.body);
    check(r, { 'retry is a replay': (x) => x.status === 200 && x.headers['Idempotent-Replayed'] === 'true' });
    if (r.status === 200 && r.json('id') !== prev.id) replayMismatch.add(1);
    return;
  }
  if (mine.length > 0 && roll < 0.25) {
    const prev = mine[Math.floor(Math.random() * mine.length)];
    http.get(`${BASE}/v1/accounts/${prev.account}/orders/${prev.id}`, { tags: { op: 'get' } });
    return;
  }
  if (mine.length > 0 && roll < 0.32) {
    const prev = mine[Math.floor(Math.random() * mine.length)];
    http.post(`${BASE}/v1/accounts/${prev.account}/orders/${prev.id}/cancel`, null, { tags: { op: 'cancel' } });
    return;
  }

  const account = data.accounts[Math.floor(Math.random() * data.accounts.length)];
  const symbol = SYMBOLS[Math.floor(Math.random() * SYMBOLS.length)];
  // Two buys for every sell; sells without shares are stored as REJECTED (INSUFFICIENT_HOLDINGS).
  const side = Math.random() < 0.67 ? 'BUY' : 'SELL';
  const qty = 1 + Math.floor(Math.random() * 10);
  const body = Math.random() < 0.5
    ? { symbol, side, type: 'MARKET', qty }
    : { symbol, side, type: 'LIMIT', qty, limitPricePaise: Math.max(1, Math.round(price(symbol) * (0.995 + Math.random() * 0.01))) };
  const key = `k6-${__VU}-${__ITER}-${Math.random().toString(36).slice(2, 10)}`;
  const r = place(account, key, body);
  check(r, { 'placed': (x) => x.status === 201 });
  if (r.status === 201 && mine.length < 500) {
    mine.push({ account, key, body, id: r.json('id') });
  }
}
