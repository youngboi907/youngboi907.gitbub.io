/*
 * server.js — serves madx-copilot.html and the small API the page expects.
 *
 *   GET  /                          the dashboard (index.html)
 *   GET  /healthz                   health check
 *   GET/POST /api/settings          page settings, saved to data/settings.json
 *   GET/POST /api/store/get|put     key-value store, data/store.json
 *   GET/POST /api/hist              history mirror, data/history.json
 *   POST /api/obd/append            order-book rows, one file per symbol+market
 *   GET  /api/obd/load              order-book rows, decimated for the chart
 *   POST /api/liq/add               liquidation events, data/liq.json
 *   ANY  /api/px/binance/*          proxy to https://api.binance.com/*
 *   ANY  /api/px/binancef/*         proxy to https://fapi.binance.com/*
 *   WS   /wsrelay?url=<wss-url>     relay to Binance / Bybit streams (allow-listed hosts)
 *
 * Run:   npm install   then   npm start   (or: node server.js)
 * Env:   PORT (default 8787), HOST (default 0.0.0.0), DATA_DIR (default ./data)
 */
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 8787;
const HOST = process.env.HOST || '0.0.0.0';
const DATA = process.env.DATA_DIR || path.join(__dirname, 'data');
const PAGE = path.join(__dirname, 'index.html');
const RETAIN_MS = 3 * 24 * 3600 * 1000;      // store / liquidation retention
const OBD_MAX_ROWS = 300000;                  // cap per order-book file
const MAX_BODY = 8 * 1024 * 1024;
const UPSTREAM = { binance: 'https://api.binance.com', binancef: 'https://fapi.binance.com' };
const RELAY_OK = /^wss:\/\/(fstream|stream|dstream)\.binance\.com\/|^wss:\/\/stream\.(bybit|bytick)\.com\//;

fs.mkdirSync(path.join(DATA, 'obd'), { recursive: true });

/* ---------- tiny JSON persistence (atomic write, debounced) ---------- */
function readJSON(file, fallback) {
  try { return JSON.parse(fs.readFileSync(file, 'utf8')); } catch (e) { return fallback; }
}
const timers = new Map();
function writeJSON(file, obj) {
  clearTimeout(timers.get(file));
  timers.set(file, setTimeout(() => {
    timers.delete(file);
    const tmp = file + '.tmp';
    fs.writeFile(tmp, JSON.stringify(obj), err => {
      if (!err) fs.rename(tmp, file, () => {});
    });
  }, 300));
}
const F = {
  settings: path.join(DATA, 'settings.json'),
  store: path.join(DATA, 'store.json'),
  hist: path.join(DATA, 'history.json'),
  liq: path.join(DATA, 'liq.json'),
};
let settings = readJSON(F.settings, {});
let store = readJSON(F.store, {});           // key -> { value, ts }
let hist = readJSON(F.hist, {});             // key -> value
let liq = readJSON(F.liq, {});               // symbol -> exchange -> [events]

const obdFile = key => path.join(DATA, 'obd', encodeURIComponent(String(key)) + '.json');
const obdCache = new Map();
function obdRows(key) {
  if (!obdCache.has(key)) obdCache.set(key, readJSON(obdFile(key), []));
  return obdCache.get(key);
}
function obdSave(key) {
  const rows = obdRows(key);
  clearTimeout(timers.get('obd:' + key));
  timers.set('obd:' + key, setTimeout(() => {
    timers.delete('obd:' + key);
    const f = obdFile(key), tmp = f + '.tmp';
    fs.writeFile(tmp, JSON.stringify(rows), err => { if (!err) fs.rename(tmp, f, () => {}); });
  }, 1000));
}

/* ---------- helpers ---------- */
function send(res, code, body, type) {
  const isRaw = typeof body === 'string' || Buffer.isBuffer(body);
  res.writeHead(code, {
    'Content-Type': type || (isRaw ? 'text/plain; charset=utf-8' : 'application/json; charset=utf-8'),
    'Cache-Control': 'no-store',
  });
  res.end(isRaw ? body : JSON.stringify(body));
}
function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', c => { size += c.length; if (size > MAX_BODY) { reject(new Error('body too large')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => {
      if (!chunks.length) return resolve({});
      try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8'))); } catch (e) { reject(new Error('invalid JSON')); }
    });
    req.on('error', reject);
  });
}
const now = () => Date.now();

/* OBD read: last `span` rows; if more than `budget`, keep the newest `fresh` rows
   at full resolution and thin the older rows to fit the budget. */
function obdSelect(rows, span, budget, fresh) {
  let r = span > 0 && rows.length > span ? rows.slice(rows.length - span) : rows.slice();
  if (!budget || r.length <= budget) return r;
  const keepFresh = Math.min(fresh || 0, Math.floor(budget / 2));
  const head = r.slice(0, r.length - keepFresh), tail = r.slice(r.length - keepFresh);
  const slots = Math.max(1, budget - keepFresh), step = head.length / slots, out = [];
  for (let i = 0; i < slots; i++) {
    const idx = Math.min(head.length - 1, Math.floor((i + 1) * step) - 1);
    if (idx >= 0) out.push(head[idx]);
  }
  return out.concat(tail);
}

/* ---------- API handlers ---------- */
async function api(req, res, u) {
  const p = u.pathname, q = u.searchParams;

  if (p === '/api/hist') {
    if (req.method === 'GET') {
      const key = q.get('key');
      if (key === null) return send(res, 200, { ok: true });
      return send(res, 200, hist[key] === undefined ? null : hist[key]);
    }
    if (req.method === 'POST') {
      const body = await readBody(req);
      Object.assign(hist, body); writeJSON(F.hist, hist);
      return send(res, 200, { ok: true });
    }
  }

  if (p === '/api/settings') {
    if (req.method === 'GET') return send(res, 200, { settings });
    if (req.method === 'POST') {
      const body = await readBody(req);
      for (const it of body.items || []) if (it && typeof it.key === 'string') settings[it.key] = it.value;
      writeJSON(F.settings, settings);
      return send(res, 200, { ok: true });
    }
  }

  if (p === '/api/store/get' && req.method === 'GET') {
    const e = store[q.get('key') || ''];
    return e ? send(res, 200, { ok: true, value: e.value }) : send(res, 200, { ok: false });
  }
  if (p === '/api/store/put' && req.method === 'POST') {
    const body = await readBody(req);
    const t = now();
    for (const it of body.items || []) if (it && typeof it.key === 'string') store[it.key] = { value: it.value, ts: t };
    const cut = t - RETAIN_MS;
    for (const k of Object.keys(store)) if (store[k].ts < cut) delete store[k];
    writeJSON(F.store, store);
    return send(res, 200, { ok: true });
  }

  if (p === '/api/obd/append' && req.method === 'POST') {
    const body = await readBody(req);
    const key = String(body.key || ''); if (!key) return send(res, 400, { ok: false, error: 'key' });
    const rows = obdRows(key);
    const last = rows.length ? rows[rows.length - 1].t : -Infinity;
    let added = 0;
    for (const r of Array.isArray(body.rows) ? body.rows : []) {
      if (r && typeof r.t === 'number' && r.t > last) { rows.push(r); added++; }
    }
    if (rows.length > OBD_MAX_ROWS) rows.splice(0, rows.length - OBD_MAX_ROWS);
    if (added) obdSave(key);
    return send(res, 200, { ok: true, added });
  }
  if (p === '/api/obd/load' && req.method === 'GET') {
    const key = q.get('key') || '';
    const rows = obdRows(key);
    const limit = Number(q.get('limit'));
    if (limit > 0) return send(res, 200, { rows: rows.slice(-limit) });
    const out = obdSelect(rows, Number(q.get('span')) || 0, Number(q.get('budget')) || 0, Number(q.get('fresh')) || 0);
    return send(res, 200, { rows: out });
  }

  if (p === '/api/liq/add' && req.method === 'POST') {
    const body = await readBody(req);
    const sym = String(body.symbol || ''), ex = String(body.exchange || '');
    if (!sym || !ex) return send(res, 400, { ok: false, error: 'symbol/exchange' });
    liq[sym] = liq[sym] || {};
    const list = liq[sym][ex] = liq[sym][ex] || [];
    for (const e of Array.isArray(body.events) ? body.events : []) if (e && typeof e.t === 'number') list.push(e);
    const cut = now() - RETAIN_MS;
    liq[sym][ex] = list.filter(e => e.t >= cut);
    writeJSON(F.liq, liq);
    return send(res, 200, { ok: true });
  }

  return null; // not an API route
}

/* ---------- exchange proxy: /api/px/<binance|binancef>/<path> ---------- */
async function proxy(req, res, u) {
  const m = /^\/api\/px\/(binancef|binance)(\/.*)?$/.exec(u.pathname);
  if (!m) return false;
  const target = UPSTREAM[m[1]] + (m[2] || '/') + u.search;
  if (req.method !== 'GET' && req.method !== 'HEAD') { send(res, 405, { error: 'method' }); return true; }
  try {
    const up = await fetch(target, { method: req.method, signal: AbortSignal.timeout(15000), headers: { Accept: 'application/json' } });
    const body = Buffer.from(await up.arrayBuffer());
    res.writeHead(up.status, {
      'Content-Type': up.headers.get('content-type') || 'application/json',
      'Cache-Control': 'no-store',
    });
    res.end(body);
  } catch (e) {
    send(res, 502, { error: 'upstream unreachable', detail: String(e && e.message || e) });
  }
  return true;
}

/* ---------- static page ---------- */
function page(req, res) {
  fs.readFile(PAGE, (err, buf) => {
    if (err) return send(res, 500, 'index.html not found next to server.js');
    send(res, 200, buf, 'text/html; charset=utf-8');
  });
}

/* ---------- HTTP server ---------- */
const server = http.createServer(async (req, res) => {
  let u;
  try { u = new URL(req.url, 'http://localhost'); } catch (e) { return send(res, 400, 'bad url'); }
  try {
    if (u.pathname === '/' || u.pathname === '/madx-copilot.html') return page(req, res);
    if (u.pathname === '/healthz') return send(res, 200, { ok: true, uptime: process.uptime() });
    if (u.pathname.startsWith('/api/px/')) { if (await proxy(req, res, u)) return; }
    if (u.pathname.startsWith('/api/')) {
      const handled = await api(req, res, u);
      if (handled !== null) return;
      return send(res, 404, { ok: false, error: 'no such endpoint' });
    }
    send(res, 404, 'not found');
  } catch (e) {
    if (!res.headersSent) send(res, 400, { ok: false, error: String(e && e.message || e) });
  }
});

/* ---------- WebSocket relay: /wsrelay?url=wss://... ---------- */
const wss = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 * 1024 });
server.on('upgrade', (req, socket, head) => {
  let u;
  try { u = new URL(req.url, 'http://localhost'); } catch (e) { return socket.destroy(); }
  if (u.pathname !== '/wsrelay') return socket.destroy();
  const target = u.searchParams.get('url') || '';
  if (!RELAY_OK.test(target)) { socket.write('HTTP/1.1 403 Forbidden\r\n\r\n'); return socket.destroy(); }
  wss.handleUpgrade(req, socket, head, client => {
    const upstream = new WebSocket(target, { handshakeTimeout: 10000 });
    const queue = [];
    upstream.on('open', () => { while (queue.length) upstream.send(queue.shift()); });
    upstream.on('message', (data, isBinary) => { if (client.readyState === WebSocket.OPEN) client.send(data, { binary: isBinary }); });
    client.on('message', (data, isBinary) => {
      if (upstream.readyState === WebSocket.OPEN) upstream.send(data, { binary: isBinary });
      else if (upstream.readyState === WebSocket.CONNECTING) queue.push(data);
    });
    const close = () => {
      try { upstream.close(); } catch (e) {}
      try { client.close(); } catch (e) {}
    };
    upstream.on('close', close); upstream.on('error', close);
    client.on('close', close); client.on('error', close);
  });
});

server.listen(PORT, HOST, () => {
  console.log('MADX Copilot server on http://' + (HOST === '0.0.0.0' ? 'localhost' : HOST) + ':' + PORT);
  console.log('data folder: ' + DATA);
});
