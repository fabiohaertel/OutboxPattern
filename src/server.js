import http from 'node:http';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createApp } from './app.js';

const PUBLIC_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'public');
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
};

function sendJson(res, status, body) {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(body));
}

async function readJsonBody(req, limit = 10_000) {
  let raw = '';
  for await (const chunk of req) {
    raw += chunk;
    if (raw.length > limit) throw new Error('Request body too large');
  }
  return raw ? JSON.parse(raw) : {};
}

async function serveStatic(req, res) {
  const urlPath = new URL(req.url, 'http://localhost').pathname;
  const file = path.resolve(PUBLIC_DIR, '.' + (urlPath === '/' ? '/index.html' : urlPath));
  if (!file.startsWith(PUBLIC_DIR + path.sep)) return sendJson(res, 403, { error: 'Forbidden' });
  try {
    const content = await readFile(file);
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] ?? 'application/octet-stream' });
    res.end(content);
  } catch {
    sendJson(res, 404, { error: 'Not found' });
  }
}

/**
 * @param {ReturnType<typeof createApp>} app
 */
export function createServer(app) {
  return http.createServer(async (req, res) => {
    const { pathname } = new URL(req.url, 'http://localhost');
    try {
      if (req.method === 'GET' && pathname === '/api/state') {
        return sendJson(res, 200, app.state());
      }

      if (req.method === 'GET' && pathname === '/api/events') {
        res.writeHead(200, {
          'Content-Type': 'text/event-stream',
          'Cache-Control': 'no-cache',
          Connection: 'keep-alive',
        });
        res.write(': connected\n\n');
        const onStep = (step) => res.write(`data: ${JSON.stringify({ ...step, at: Date.now() })}\n\n`);
        app.bus.on('step', onStep);
        req.on('close', () => app.bus.off('step', onStep));
        return;
      }

      if (req.method === 'POST' && pathname === '/api/orders') {
        const body = await readJsonBody(req);
        try {
          const result = app.orders.createOrder(
            { customer: body.customer, amount: Number(body.amount) },
            { failBeforeCommit: Boolean(body.failBeforeCommit) }
          );
          return sendJson(res, 201, { committed: true, ...result });
        } catch (err) {
          const status = err instanceof TypeError ? 400 : 500;
          return sendJson(res, status, { committed: false, error: err.message });
        }
      }

      if (req.method === 'POST' && pathname === '/api/broker') {
        const body = await readJsonBody(req);
        app.broker.setAvailable(body.available);
        app.bus.emit('step', { type: app.broker.available ? 'broker.up' : 'broker.down' });
        return sendJson(res, 200, { available: app.broker.available });
      }

      if (req.method === 'GET') return serveStatic(req, res);
      sendJson(res, 404, { error: 'Not found' });
    } catch (err) {
      sendJson(res, 400, { error: err.message });
    }
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const port = Number(process.env.PORT ?? 3000);
  const app = createApp();
  app.relay.start();
  createServer(app).listen(port, () => {
    console.log(`Outbox Pattern demo running at http://localhost:${port}`);
  });
}
