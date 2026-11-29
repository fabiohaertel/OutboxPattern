'use strict';

// ---------------------------------------------------------------------------
// Layout (logical coordinates, scaled to fit the canvas)
// ---------------------------------------------------------------------------
const W = 1000;
const H = 430;

const BOX = {
  service:  { x: 30,  y: 175, w: 130, h: 80 },
  db:       { x: 210, y: 30,  w: 300, h: 375 },
  orders:   { x: 228, y: 84,  w: 264, h: 128 },
  outbox:   { x: 228, y: 256, w: 264, h: 128 },
  relay:    { x: 565, y: 280, w: 130, h: 80 },
  kafka:    { x: 745, y: 30,  w: 225, h: 150 },
  consumer: { x: 770, y: 280, w: 175, h: 80 },
};
const TX_FRAME = { x: 219, y: 60, w: 282, h: 334 };

const P = {
  serviceOut:  { x: 160, y: 215 },
  ordersIn:    { x: 228, y: 148 },
  outboxIn:    { x: 228, y: 320 },
  outboxOut:   { x: 492, y: 320 },
  relayIn:     { x: 565, y: 320 },
  relayOut:    { x: 630, y: 280 },
  kafkaIn:     { x: 745, y: 105 },
  kafkaOut:    { x: 857, y: 180 },
  consumerIn:  { x: 857, y: 280 },
};

const ROWS_SHOWN = 4;
const BASE_STEP_MS = 700;

// ---------------------------------------------------------------------------
// Client-side model: updated as each animation step plays, so what the
// diagram shows always matches where the tokens are.
// ---------------------------------------------------------------------------
const model = {
  orders: [],   // { id, customer, amount, committed }
  outbox: [],   // { id, orderId, status: 'uncommitted' | 'pending' | 'sent', attempts }
  kafka: [],    // { offset, orderId }
  consumed: 0,
  duplicates: 0,
  brokerUp: true,
  tx: null,     // { state: 'open' | 'commit' | 'rollback', customer }
  pickedOutboxId: null,
  relayPulseAt: -Infinity,
};

let colors = readColors();
let speed = 1;

// ---------------------------------------------------------------------------
// Step queue
// ---------------------------------------------------------------------------
const queue = [];
let current = null;

function enqueue(step) {
  queue.push(step);
}

function stepDuration(factor = 1) {
  const backlogBoost = queue.length > 12 ? 3 : 1;
  return (BASE_STEP_MS * factor) / (speed * backlogBoost);
}

function advance(now) {
  if (current && now - current.startedAt >= current.duration) {
    current.onEnd?.();
    current = null;
  }
  while (!current && queue.length) {
    const next = queue.shift();
    next.startedAt = now;
    next.duration = stepDuration(next.factor ?? 1);
    next.onStart?.();
    if (next.duration <= 0) {
      next.onEnd?.();
    } else {
      current = next;
    }
  }
}

// Translates a server step event into an animation step.
function toAnimation(e) {
  switch (e.type) {
    case 'tx.begin':
      return {
        factor: 0.5,
        onStart: () => {
          model.tx = { state: 'open', customer: e.customer };
          log(`BEGIN  order for ${e.customer} ($${e.amount})`);
        },
      };
    case 'tx.order.inserted':
      return {
        token: { from: P.serviceOut, to: P.ordersIn, label: 'row', color: colors.token },
        onEnd: () => {
          model.orders.push({ id: e.orderId, customer: model.tx?.customer ?? '?', amount: null, committed: false });
          log(`  INSERT orders #${e.orderId}`);
        },
      };
    case 'tx.outbox.inserted':
      return {
        token: { from: P.serviceOut, to: P.outboxIn, label: 'evt', color: colors.token },
        onEnd: () => {
          model.outbox.push({ id: e.outboxId, orderId: e.orderId, status: 'uncommitted', attempts: 0 });
          log(`  INSERT outbox #${e.outboxId} (OrderCreated)`);
        },
      };
    case 'tx.commit':
      return {
        factor: 1.2,
        onStart: () => {
          model.tx = { ...model.tx, state: 'commit' };
          model.orders.forEach((o) => { o.committed = true; });
          model.outbox.forEach((r) => { if (r.status === 'uncommitted') r.status = 'pending'; });
          log('COMMIT  order + event are durable together', 'ok');
        },
        onEnd: () => { model.tx = null; },
      };
    case 'tx.rollback':
      return {
        factor: 1.6,
        onStart: () => {
          model.tx = { ...model.tx, state: 'rollback' };
          log(`ROLLBACK  ${e.reason}`, 'bad');
        },
        onEnd: () => {
          model.orders = model.orders.filter((o) => o.committed);
          model.outbox = model.outbox.filter((r) => r.status !== 'uncommitted');
          model.tx = null;
          log('  nothing written, nothing published', 'bad');
        },
      };
    case 'relay.poll':
      if (e.pending === 0) {
        model.relayPulseAt = performance.now();
        return null;
      }
      return {
        factor: 0.4,
        onStart: () => {
          model.relayPulseAt = performance.now();
          log(`RELAY  found ${e.pending} pending event(s)`);
        },
      };
    case 'relay.picked':
      return {
        token: { from: P.outboxOut, to: P.relayIn, label: `#${e.outboxId}`, color: colors.warn },
        onStart: () => { model.pickedOutboxId = e.outboxId; },
      };
    case 'relay.published':
      return {
        token: { from: P.relayOut, to: P.kafkaIn, label: `#${e.outboxId}`, color: colors.ok },
        onEnd: () => {
          const row = model.outbox.find((r) => r.id === e.outboxId);
          if (row) row.status = 'sent';
          model.kafka.push({ offset: e.offset, orderId: e.orderId });
          model.pickedOutboxId = null;
          log(`PUBLISH  outbox #${e.outboxId} -> orders@${e.offset}`, 'ok');
        },
      };
    case 'relay.failed':
      return {
        factor: 1.3,
        token: { from: P.relayOut, to: P.kafkaIn, label: `#${e.outboxId}`, color: colors.bad, bounce: true },
        onEnd: () => {
          const row = model.outbox.find((r) => r.id === e.outboxId);
          if (row) row.attempts++;
          model.pickedOutboxId = null;
          log(`FAILED  outbox #${e.outboxId} stays pending, will retry`, 'warn');
        },
      };
    case 'consumer.received':
      return {
        token: { from: P.kafkaOut, to: P.consumerIn, label: `#${e.orderId}`, color: colors.accent },
        onEnd: () => {
          model.consumed++;
          log(`CONSUME  OrderCreated for order #${e.orderId}`);
        },
      };
    case 'consumer.duplicate':
      return {
        token: { from: P.kafkaOut, to: P.consumerIn, label: 'dup', color: colors.muted },
        onEnd: () => {
          model.duplicates++;
          log(`CONSUME  duplicate for order #${e.orderId} skipped`, 'warn');
        },
      };
    case 'broker.up':
    case 'broker.down':
      return {
        factor: 0,
        onStart: () => {
          model.brokerUp = e.type === 'broker.up';
          log(`KAFKA  broker ${model.brokerUp ? 'back up' : 'went down'}`, model.brokerUp ? 'ok' : 'bad');
        },
      };
    default:
      return null;
  }
}

// ---------------------------------------------------------------------------
// Drawing
// ---------------------------------------------------------------------------
const canvas = document.getElementById('canvas');
const ctx = canvas.getContext('2d');

function readColors() {
  const s = getComputedStyle(document.documentElement);
  const v = (name) => s.getPropertyValue(name).trim();
  return {
    bg: v('--bg'), surface: v('--surface'), ink: v('--ink'), muted: v('--muted'),
    line: v('--line'), accent: v('--accent'), ok: v('--ok'), warn: v('--warn'),
    bad: v('--bad'), token: v('--token'),
  };
}

function resize() {
  const dpr = window.devicePixelRatio || 1;
  const cssW = canvas.clientWidth;
  const cssH = (cssW * H) / W;
  canvas.style.height = `${cssH}px`;
  canvas.width = Math.round(cssW * dpr);
  canvas.height = Math.round(cssH * dpr);
  const k = (cssW / W) * dpr;
  ctx.setTransform(k, 0, 0, k, 0, 0);
}

function font(size, weight = 400, mono = false) {
  const family = mono ? 'ui-monospace, Consolas, monospace' : 'system-ui, "Segoe UI", sans-serif';
  return `${weight} ${size}px ${family}`;
}

function box(b, { stroke = colors.line, fill = colors.surface, dash = null, width = 1.5, radius = 10 } = {}) {
  ctx.save();
  ctx.beginPath();
  ctx.roundRect(b.x, b.y, b.w, b.h, radius);
  ctx.fillStyle = fill;
  ctx.fill();
  if (dash) ctx.setLineDash(dash);
  ctx.lineWidth = width;
  ctx.strokeStyle = stroke;
  ctx.stroke();
  ctx.restore();
}

function text(str, x, y, { size = 13, weight = 400, color = colors.ink, align = 'left', mono = false } = {}) {
  ctx.font = font(size, weight, mono);
  ctx.fillStyle = color;
  ctx.textAlign = align;
  ctx.textBaseline = 'middle';
  ctx.fillText(str, x, y);
}

function pill(label, xRight, y, color) {
  ctx.font = font(10, 700);
  const w = ctx.measureText(label).width + 12;
  ctx.save();
  ctx.globalAlpha = 0.15;
  ctx.fillStyle = color;
  ctx.beginPath();
  ctx.roundRect(xRight - w, y - 8, w, 16, 8);
  ctx.fill();
  ctx.restore();
  text(label, xRight - w / 2, y, { size: 10, weight: 700, color, align: 'center' });
}

function arrow(a, b) {
  ctx.save();
  ctx.strokeStyle = colors.line;
  ctx.fillStyle = colors.line;
  ctx.lineWidth = 1.5;
  ctx.setLineDash([4, 4]);
  ctx.beginPath();
  ctx.moveTo(a.x, a.y);
  ctx.lineTo(b.x, b.y);
  ctx.stroke();
  ctx.setLineDash([]);
  const ang = Math.atan2(b.y - a.y, b.x - a.x);
  ctx.beginPath();
  ctx.moveTo(b.x, b.y);
  ctx.lineTo(b.x - 9 * Math.cos(ang - 0.4), b.y - 9 * Math.sin(ang - 0.4));
  ctx.lineTo(b.x - 9 * Math.cos(ang + 0.4), b.y - 9 * Math.sin(ang + 0.4));
  ctx.closePath();
  ctx.fill();
  ctx.restore();
}

function table(b, title, columns, rows, renderRow) {
  box(b, { radius: 6 });
  ctx.fillStyle = colors.bg;
  ctx.beginPath();
  ctx.roundRect(b.x, b.y, b.w, 24, [6, 6, 0, 0]);
  ctx.fill();
  text(title, b.x + 10, b.y + 12, { size: 12, weight: 700, mono: true });
  text(columns, b.x + b.w - 10, b.y + 12, { size: 10, color: colors.muted, align: 'right', mono: true });

  const visible = rows.slice(-ROWS_SHOWN);
  if (visible.length === 0) {
    text('(empty)', b.x + b.w / 2, b.y + 70, { size: 12, color: colors.muted, align: 'center' });
  }
  visible.forEach((row, i) => renderRow(row, b.y + 40 + i * 24));
  const hidden = rows.length - visible.length;
  if (hidden > 0) {
    text(`+${hidden} older`, b.x + b.w - 10, b.y + b.h - 6, { size: 9, color: colors.muted, align: 'right' });
  }
}

function drawService() {
  box(BOX.service);
  text('Order Service', BOX.service.x + 65, BOX.service.y + 30, { size: 14, weight: 700, align: 'center' });
  text('createOrder()', BOX.service.x + 65, BOX.service.y + 52, { size: 11, color: colors.muted, align: 'center', mono: true });
}

function drawDatabase() {
  box(BOX.db, { fill: colors.bg });
  text('Database (SQLite)', BOX.db.x + 12, BOX.db.y + 16, { size: 13, weight: 700 });

  if (model.tx) {
    const color = { open: colors.accent, commit: colors.ok, rollback: colors.bad }[model.tx.state];
    const label = { open: 'BEGIN TRANSACTION', commit: 'COMMIT ✓', rollback: 'ROLLBACK ✗' }[model.tx.state];
    box(TX_FRAME, { stroke: color, fill: 'transparent', dash: [7, 5], width: 2, radius: 8 });
    ctx.fillStyle = colors.bg;
    ctx.font = font(11, 700);
    const w = ctx.measureText(label).width + 12;
    ctx.fillRect(TX_FRAME.x + 10, TX_FRAME.y - 8, w, 16);
    text(label, TX_FRAME.x + 16, TX_FRAME.y, { size: 11, weight: 700, color });
  }

  const rollingBack = model.tx?.state === 'rollback';

  table(BOX.orders, 'orders', 'id · customer', model.orders, (o, y) => {
    const faded = !o.committed;
    ctx.save();
    if (faded) ctx.globalAlpha = rollingBack ? 0.35 : 0.6;
    text(`#${o.id}`, BOX.orders.x + 12, y, { size: 12, mono: true, weight: 700 });
    text(o.customer, BOX.orders.x + 52, y, { size: 12 });
    ctx.restore();
    if (faded) pill(rollingBack ? 'DISCARDED' : 'UNCOMMITTED', BOX.orders.x + BOX.orders.w - 10, y, rollingBack ? colors.bad : colors.muted);
  });

  table(BOX.outbox, 'outbox', 'id · event · status', model.outbox, (r, y) => {
    const b = BOX.outbox;
    if (r.id === model.pickedOutboxId) {
      ctx.save();
      ctx.strokeStyle = colors.warn;
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.roundRect(b.x + 4, y - 11, b.w - 8, 22, 4);
      ctx.stroke();
      ctx.restore();
    }
    ctx.save();
    if (r.status === 'uncommitted') ctx.globalAlpha = rollingBack ? 0.35 : 0.6;
    text(`#${r.id}`, b.x + 12, y, { size: 12, mono: true, weight: 700 });
    text(`OrderCreated #${r.orderId}`, b.x + 52, y, { size: 12 });
    ctx.restore();
    const status = {
      uncommitted: [rollingBack ? 'DISCARDED' : 'UNCOMMITTED', rollingBack ? colors.bad : colors.muted],
      pending: [r.attempts ? `PENDING ↻${r.attempts}` : 'PENDING', colors.warn],
      sent: ['SENT', colors.ok],
    }[r.status];
    pill(status[0], b.x + b.w - 10, y, status[1]);
  });
}

function drawRelay(now) {
  const b = BOX.relay;
  const pulse = Math.max(0, 1 - (now - model.relayPulseAt) / 600);
  if (pulse > 0) {
    ctx.save();
    ctx.globalAlpha = pulse * 0.5;
    box({ x: b.x - 6 * (1 - pulse), y: b.y - 6 * (1 - pulse), w: b.w + 12 * (1 - pulse), h: b.h + 12 * (1 - pulse) },
      { stroke: colors.warn, fill: 'transparent', width: 2, radius: 12 });
    ctx.restore();
  }
  box(b);
  text('Outbox Relay', b.x + b.w / 2, b.y + 30, { size: 14, weight: 700, align: 'center' });
  text('polls pending rows', b.x + b.w / 2, b.y + 52, { size: 11, color: colors.muted, align: 'center' });
}

function drawKafka() {
  const b = BOX.kafka;
  box(b, { stroke: model.brokerUp ? colors.line : colors.bad, width: model.brokerUp ? 1.5 : 2 });
  text('Kafka', b.x + 12, b.y + 18, { size: 14, weight: 700 });
  text('topic: orders · partition 0', b.x + 12, b.y + 38, { size: 11, color: colors.muted, mono: true });

  const cellW = 38;
  const gap = 4;
  const maxCells = Math.floor((b.w - 24 + gap) / (cellW + gap));
  const shown = model.kafka.slice(-maxCells);
  const y = b.y + 62;
  for (let i = 0; i < maxCells; i++) {
    const x = b.x + 12 + i * (cellW + gap);
    const msg = shown[i];
    box({ x, y, w: cellW, h: 48 }, { radius: 4, stroke: msg ? colors.accent : colors.line, fill: msg ? colors.bg : 'transparent', dash: msg ? null : [3, 3], width: 1 });
    if (msg) {
      text(`@${msg.offset}`, x + cellW / 2, y + 15, { size: 10, color: colors.muted, align: 'center', mono: true });
      text(`#${msg.orderId}`, x + cellW / 2, y + 33, { size: 12, weight: 700, align: 'center', mono: true });
    }
  }
  text(`${model.kafka.length} message(s)`, b.x + 12, b.y + b.h - 16, { size: 11, color: colors.muted });

  if (!model.brokerUp) {
    ctx.save();
    ctx.globalAlpha = 0.12;
    ctx.fillStyle = colors.bad;
    ctx.beginPath();
    ctx.roundRect(b.x, b.y, b.w, b.h, 10);
    ctx.fill();
    ctx.restore();
    text('BROKER DOWN', b.x + b.w - 12, b.y + 18, { size: 12, weight: 800, color: colors.bad, align: 'right' });
  }
}

function drawConsumer() {
  const b = BOX.consumer;
  box(b);
  text('Consumer', b.x + b.w / 2, b.y + 22, { size: 14, weight: 700, align: 'center' });
  text(`processed: ${model.consumed}`, b.x + b.w / 2, b.y + 44, { size: 12, align: 'center', mono: true });
  text(model.duplicates ? `duplicates skipped: ${model.duplicates}` : 'idempotent by order id',
    b.x + b.w / 2, b.y + 62, { size: 10, color: colors.muted, align: 'center' });
}

const ease = (t) => (t < 0.5 ? 2 * t * t : 1 - (-2 * t + 2) ** 2 / 2);

function drawToken(step, now) {
  const { from, to, label, color, bounce } = step.token;
  const t = Math.min(1, (now - step.startedAt) / step.duration);
  let k;
  if (bounce) {
    k = t < 0.55 ? ease(t / 0.55) * 0.85 : 0.85 * (1 - ease((t - 0.55) / 0.45));
  } else {
    k = ease(t);
  }
  const x = from.x + (to.x - from.x) * k;
  const y = from.y + (to.y - from.y) * k;

  ctx.save();
  ctx.shadowColor = color;
  ctx.shadowBlur = 10;
  ctx.fillStyle = color;
  ctx.beginPath();
  ctx.arc(x, y, 13, 0, Math.PI * 2);
  ctx.fill();
  ctx.restore();
  text(label, x, y, { size: 9, weight: 700, color: '#fff', align: 'center', mono: true });

  if (bounce && t > 0.45 && t < 0.75) {
    const ix = from.x + (to.x - from.x) * 0.85;
    const iy = from.y + (to.y - from.y) * 0.85;
    text('✗', ix + 14, iy - 14, { size: 18, weight: 800, color: colors.bad, align: 'center' });
  }
}

function frame(now) {
  advance(now);
  ctx.clearRect(0, 0, W, H);

  arrow(P.serviceOut, P.ordersIn);
  arrow(P.serviceOut, P.outboxIn);
  arrow(P.outboxOut, P.relayIn);
  arrow(P.relayOut, P.kafkaIn);
  arrow(P.kafkaOut, P.consumerIn);

  drawService();
  drawDatabase();
  drawRelay(now);
  drawKafka();
  drawConsumer();

  if (current?.token) drawToken(current, now);
  requestAnimationFrame(frame);
}

// ---------------------------------------------------------------------------
// Event log
// ---------------------------------------------------------------------------
const logEl = document.getElementById('log');
function log(message, tone = '') {
  const li = document.createElement('li');
  li.textContent = message;
  if (tone) li.className = tone;
  logEl.prepend(li);
  while (logEl.children.length > 80) logEl.lastChild.remove();
}

// ---------------------------------------------------------------------------
// Server wiring
// ---------------------------------------------------------------------------
async function loadInitialState() {
  const s = await (await fetch('/api/state')).json();
  model.orders = s.orders.reverse().map((o) => ({ id: o.id, customer: o.customer, amount: o.amount, committed: true }));
  model.outbox = s.outbox.reverse().map((r) => ({
    id: r.id, orderId: r.aggregate_id, status: r.published_at ? 'sent' : 'pending', attempts: r.attempts,
  }));
  model.kafka = s.kafka.reverse().map((m) => ({ offset: m.offset, orderId: Number(m.key) }));
  model.consumed = s.consumed;
  model.brokerUp = s.brokerAvailable;
  setBrokerButton(s.brokerAvailable);
}

function connectEvents() {
  const source = new EventSource('/api/events');
  source.onmessage = (msg) => {
    const step = toAnimation(JSON.parse(msg.data));
    if (step) enqueue(step);
  };
}

const NAMES = ['Ada', 'Grace', 'Linus', 'Edsger', 'Barbara', 'Ken', 'Margaret', 'Alan', 'Radia', 'Dennis'];
const customerEl = document.getElementById('customer');
const amountEl = document.getElementById('amount');
const brokerBtn = document.getElementById('broker');

function randomCustomer() {
  customerEl.value = NAMES[Math.floor(Math.random() * NAMES.length)];
}

async function placeOrder(failBeforeCommit) {
  const res = await fetch('/api/orders', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ customer: customerEl.value, amount: Number(amountEl.value), failBeforeCommit }),
  });
  if (res.status === 400) {
    const { error } = await res.json();
    log(`rejected: ${error}`, 'bad');
  }
  randomCustomer();
}

function setBrokerButton(up) {
  brokerBtn.setAttribute('aria-pressed', String(up));
  brokerBtn.textContent = `Kafka: ${up ? 'UP' : 'DOWN'}`;
}

brokerBtn.addEventListener('click', async () => {
  const wantUp = brokerBtn.getAttribute('aria-pressed') !== 'true';
  const res = await fetch('/api/broker', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ available: wantUp }),
  });
  setBrokerButton((await res.json()).available);
});

document.getElementById('place').addEventListener('click', () => placeOrder(false));
document.getElementById('crash').addEventListener('click', () => placeOrder(true));
document.getElementById('speed').addEventListener('input', (e) => { speed = Number(e.target.value); });

window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', () => { colors = readColors(); });
window.addEventListener('resize', resize);

randomCustomer();
resize();
loadInitialState()
  .catch(() => log('could not load initial state', 'bad'))
  .finally(() => {
    connectEvents();
    requestAnimationFrame(frame);
  });
