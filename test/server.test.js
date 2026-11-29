import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { createApp } from '../src/app.js';
import { createServer } from '../src/server.js';

let app;
let server;
let base;

before(async () => {
  app = createApp();
  server = createServer(app);
  await new Promise((resolve) => server.listen(0, resolve));
  base = `http://localhost:${server.address().port}`;
});

after(() => {
  server.closeAllConnections();
  server.close();
});

const post = (path, body) =>
  fetch(base + path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

test('POST /api/orders commits an order and an outbox row', async () => {
  const res = await post('/api/orders', { customer: 'Ada', amount: 5 });
  assert.equal(res.status, 201);
  const body = await res.json();
  assert.equal(body.committed, true);

  const state = await (await fetch(base + '/api/state')).json();
  assert.equal(state.orders[0].id, body.orderId);
  assert.equal(state.outbox[0].id, body.outboxId);
});

test('POST /api/orders with failBeforeCommit returns 500 and writes nothing', async () => {
  const before = (await (await fetch(base + '/api/state')).json()).orders.length;
  const res = await post('/api/orders', { customer: 'Ada', amount: 5, failBeforeCommit: true });
  assert.equal(res.status, 500);
  assert.equal((await res.json()).committed, false);
  const afterCount = (await (await fetch(base + '/api/state')).json()).orders.length;
  assert.equal(afterCount, before);
});

test('POST /api/orders validates input', async () => {
  const res = await post('/api/orders', { customer: '', amount: 5 });
  assert.equal(res.status, 400);
});

test('POST /api/broker toggles availability', async () => {
  let res = await post('/api/broker', { available: false });
  assert.deepEqual(await res.json(), { available: false });
  assert.equal(app.broker.available, false);
  res = await post('/api/broker', { available: true });
  assert.deepEqual(await res.json(), { available: true });
});

test('GET / serves the page and path traversal is blocked', async () => {
  const page = await fetch(base + '/');
  assert.equal(page.status, 200);
  assert.match(await page.text(), /<canvas/);

  const res = await fetch(base + '/..%2fpackage.json');
  assert.notEqual(res.status, 200);
});

test('GET /api/events streams step events', async () => {
  const controller = new AbortController();
  const res = await fetch(base + '/api/events', { signal: controller.signal });
  assert.equal(res.headers.get('content-type'), 'text/event-stream');

  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  await post('/api/orders', { customer: 'Grace', amount: 7 });

  let buffer = '';
  while (!buffer.includes('data: ')) {
    const { value, done } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value);
  }
  const firstData = buffer.split('\n').find((line) => line.startsWith('data: '));
  assert.equal(JSON.parse(firstData.slice(6)).type, 'tx.begin');
  controller.abort();
});
