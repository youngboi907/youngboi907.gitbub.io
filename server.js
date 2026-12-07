/* ═══════════════════════════════════════════════════════════════════════
   server.js — local server for the madx dashboard
   ═══════════════════════════════════════════════════════════════════════

   Provides the three things the page looks for on port 8787:

     1. Static hosting        — serves madx-copilot.html
     2. /api/px/*             — REST proxy to Binance (beats CORS + ISP DNS blocks)
     3. /wsrelay              — WebSocket relay (same, for live streams)

   ── QUICK START ────────────────────────────────────────────────────────
     npm install express ws
     node server.js
     → open http://localhost:8787

   That is the whole setup.
   ═══════════════════════════════════════════════════════════════════════ */

'use strict';

const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');

const PORT = Number(process.env.PORT || 8787);
const app = express();

app.use(express.json({ limit: '1mb' }));

/* The page is opened from this same origin, but allow any local origin so you
   can also open the .html directly from disk if you prefer. */
app.use((req, res, next) => {
  res.set('Access-Control-Allow-Origin', '*');
  res.set('Access-Control-Allow-Headers', 'Content-Type, X-Trade-Token');
  res.set('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS');
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

/* ── 1. health check ──────────────────────────────────────────────────
   The page probes /api/hist to decide whether the proxy is alive. */
/* Deliberately trivial and registered BEFORE the heavier routes: the browser
   uses this to decide whether the proxy is alive, so it must never queue behind
   a data write. */
app.get('/api/hist', (_req, res) => {
  res.set('Cache-Control', 'no-store');
  res.json({ ok: true, ts: Date.now() });
});

/* ── 2. REST proxy ────────────────────────────────────────────────────
   Node's fetch is not subject to browser CORS, and resolves DNS itself, so
   this works even where the browser is blocked from reaching Binance. */
const UPSTREAM = {
  '/api/px/binance': 'https://api.binance.com',
  '/api/px/binancef': 'https://fapi.binance.com',
};
for (const [prefix, base] of Object.entries(UPSTREAM)) {
  // Express 5 dropped bare '/*' wildcards, so match with a RegExp instead —
  // this works on both Express 4 and 5.
  app.get(new RegExp('^' + prefix.replace(/\//g, '\/') + '\/'), async (req, res) => {
    const tail = req.originalUrl.slice(prefix.length);
    try {
      const r = await fetch(base + tail, { headers: { 'User-Agent': 'Mozilla/5.0' } });
      const body = await r.text();
      res.status(r.status).type(r.headers.get('content-type') || 'application/json').send(body);
    } catch (e) {
      res.status(502).json({ error: e.message });
    }
  });
}

/* ── SINGLE STORE: history.json ───────────────────────────────────────
   Everything the dashboard persists — order-book history, module state, and
   UI settings — lives in ONE file. The browser stores nothing itself.

   Written as a single JSON document with an in-memory copy held here, so reads
   are instant and writes are debounced: a burst of updates collapses into one
   disk write instead of one per change. Writes are async and never block the
   event loop, which is what keeps /api/hist responsive. */
const HISTORY_FILE = path.join(__dirname, 'history.json');
let HIST = { obd: {}, store: {}, settings: {}, liq: {}, flow: {} };
let _histDirty = false, _histWriting = false;

try {
  if (fs.existsSync(HISTORY_FILE)) {
    HIST = JSON.parse(fs.readFileSync(HISTORY_FILE, 'utf8')) || HIST;
    HIST.obd = HIST.obd || {}; HIST.store = HIST.store || {}; HIST.settings = HIST.settings || {}; HIST.liq = HIST.liq || {}; HIST.flow = HIST.flow || {};
    const n = Object.keys(HIST.obd).length + Object.keys(HIST.store).length + Object.keys(HIST.settings).length;
    console.log(`[hist] loaded history.json (${n} keys, ${(fs.statSync(HISTORY_FILE).size/1e6).toFixed(2)} MB)`);
  } else console.log('[hist] history.json will be created on first write');
} catch (e) { console.warn('[hist] could not read history.json:', e.message); }

function histFlush() {
  if (_histWriting || !_histDirty) return;
  _histDirty = false; _histWriting = true;
  const tmp = HISTORY_FILE + '.tmp';
  // write to a temp file then rename: a crash mid-write cannot corrupt the store
  fs.writeFile(tmp, JSON.stringify(HIST), err => {
    if (err) { console.warn('[hist] write failed:', err.message); _histWriting = false; _histDirty = true; return; }
    fs.rename(tmp, HISTORY_FILE, err2 => {
      if (err2) console.warn('[hist] rename failed:', err2.message);
      _histWriting = false;
    });
  });
}
setInterval(histFlush, 3000);
process.on('SIGINT', () => { try { fs.writeFileSync(HISTORY_FILE, JSON.stringify(HIST)); console.log('\n[hist] saved on exit'); } catch (e) {} process.exit(0); });

const safeKey = k => String(k || '').replace(/[^A-Za-z0-9_.:-]/g, '_').slice(0, 120);
const OBD_CAP = Number(process.env.OBD_CAP || 260000);  // ~15 days at 5s sampling

/* ---- order-book history (append-only rows) ---- */
app.post('/api/obd/append', (req, res) => {
  try {
    const key = safeKey(req.body && req.body.key);
    const rows = (req.body && req.body.rows) || [];
    if (!key || !Array.isArray(rows)) return res.status(400).json({ error: 'key and rows required' });
    if (!rows.length) return res.json({ ok: true, appended: 0 });
    const cur = HIST.obd[key] || (HIST.obd[key] = []);
    /* Reject rows at or before the newest stored timestamp. A client that
       reconnects, reloads or resets its cursor would otherwise re-send history
       it already sent, silently duplicating it in the store — and duplicates
       corrupt every downstream reading, since the overlay would then plot the
       same moment several times. Ordering is also enforced here. */
    let newest = cur.length ? (cur[cur.length - 1].t || 0) : 0;
    let dropped = 0;
    for (const r of rows) {
      if (!r || typeof r.t !== 'number') { dropped++; continue; }
      if (r.t <= newest) { dropped++; continue; }
      cur.push(r); newest = r.t;
    }
    if (dropped) console.log(`[obd] ${key}: ignored ${dropped} duplicate/out-of-order row(s)`);
    if (cur.length > OBD_CAP) cur.splice(0, cur.length - OBD_CAP);
    _histDirty = true;
    res.json({ ok: true, appended: rows.length - dropped, dropped, total: cur.length });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/api/obd/load', (req, res) => {
  try {
    const key = safeKey(req.query.key);
    const rows = HIST.obd[key] || [];
    /* `span` is how far BACK to reach (in rows); `budget` is how many rows the
       browser is willing to render. Asking for days of history at 5s resolution
       would mean ~50k points in the draw loop, so anything beyond the budget is
       decimated here — the client gets the full time span at a coarser
       resolution instead of a short span at full resolution.

       Older data is thinned and the most recent `fresh` rows are always kept at
       full resolution, because that is the part actually being read closely. */
    const span   = Math.max(1, Math.min(OBD_CAP, Number(req.query.span)   || 20000));
    const budget = Math.max(200, Math.min(span,  Number(req.query.budget) || span));
    const fresh  = Math.min(budget >> 1, Math.max(0, Number(req.query.fresh) || 0));

    let out = rows.slice(-span);
    if (out.length > budget) {
      const tail = fresh ? out.slice(-fresh) : [];
      const head = fresh ? out.slice(0, out.length - fresh) : out;
      const room = budget - tail.length;
      const step = Math.ceil(head.length / Math.max(1, room));
      const thin = [];
      for (let i = 0; i < head.length; i += step) thin.push(head[i]);
      out = thin.concat(tail);
    }
    res.json({ ok: true, rows: out, total: rows.length,
      spanRows: Math.min(span, rows.length), decimated: out.length < Math.min(span, rows.length) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

/* ---- module state (replaces IndexedDB) ---- */
app.post('/api/store/put', (req, res) => {
  const items = (req.body && req.body.items) || [];
  if (!Array.isArray(items)) return res.status(400).json({ error: 'items array required' });
  for (const it of items) { if (it && it.key) HIST.store[safeKey(it.key)] = it.value; }
  _histDirty = true;
  res.json({ ok: true, saved: items.length });
});
app.get('/api/store/get', (req, res) => {
  const v = HIST.store[safeKey(req.query.key)];
  res.json({ ok: true, value: v === undefined ? null : v });
});

/* ---- liquidation ledger ----------------------------------------------
   No exchange offers a public REST endpoint for HISTORICAL liquidations —
   Binance retired theirs, and the forceOrder / allLiquidation streams are
   real-time only. Six months of history therefore cannot be fetched; it can
   only be ACCUMULATED. This ledger is what makes that practical.

   Storing every event would be enormous over six months, so events are folded
   into per-day, per-exchange buckets on arrival: 180 days x 3 exchanges is a
   few hundred small records regardless of how many liquidations occurred.
   `since` records when collection began, so the UI can state honestly which
   windows are fully covered rather than implying a complete 6-month figure. */
HIST.liq = HIST.liq || {}; HIST.flow = HIST.flow || {};
const dayKey = ms => new Date(ms).toISOString().slice(0, 10);

app.post('/api/liq/add', (req, res) => {
  try {
    const sym = safeKey((req.body && req.body.symbol) || 'BTCUSDT');
    const ex  = safeKey((req.body && req.body.exchange) || 'unknown');
    const evs = (req.body && req.body.events) || [];
    if (!Array.isArray(evs)) return res.status(400).json({ error: 'events array required' });
    const book = HIST.liq[sym] || (HIST.liq[sym] = { since: Date.now(), days: {} });
    if (!book.since) book.since = Date.now();
    let added = 0;
    for (const e of evs) {
      if (!e || typeof e.t !== 'number' || typeof e.usd !== 'number' || !isFinite(e.usd)) continue;
      const d = book.days[dayKey(e.t)] || (book.days[dayKey(e.t)] = {});
      const slot = d[ex] || (d[ex] = { longUsd: 0, shortUsd: 0, longN: 0, shortN: 0 });
      if (e.isLong) { slot.longUsd += e.usd; slot.longN++; } else { slot.shortUsd += e.usd; slot.shortN++; }
      added++;
    }
    if (added) _histDirty = true;
    res.json({ ok: true, added });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/api/liq/totals', (req, res) => {
  try {
    const sym = safeKey(req.query.symbol || 'BTCUSDT');
    const book = HIST.liq[sym];
    const windows = String(req.query.windows || '1,3,7,30,180').split(',')
      .map(Number).filter(n => n > 0);
    if (!book) return res.json({ ok: true, since: null, coverDays: 0, windows: {}, exchanges: [] });
    const now = Date.now();
    /* Coverage is the span of data actually HELD, taken from the earliest day
       bucket — not from when the process happened to start recording. Using
       `since` marked every window partial the moment the server restarted, even
       with weeks of data already on disk. */
    const dayKeys = Object.keys(book.days).sort();
    const earliest = dayKeys.length ? Date.parse(dayKeys[0] + 'T00:00:00Z') : now;
    const coverDays = Math.max(0, (now - Math.min(earliest, book.since || now)) / 86400000);
    const exSet = new Set();
    const out = {};
    for (const w of windows) {
      const cut = now - w * 86400000;
      let L = 0, S = 0, Ln = 0, Sn = 0;
      for (const dk in book.days) {
        // day buckets are UTC dates; include a day if any part of it is in range
        if (Date.parse(dk + 'T23:59:59Z') < cut) continue;
        for (const ex in book.days[dk]) {
          exSet.add(ex);
          const s = book.days[dk][ex];
          L += s.longUsd; S += s.shortUsd; Ln += s.longN; Sn += s.shortN;
        }
      }
      out[w] = { longUsd: L, shortUsd: S, longN: Ln, shortN: Sn,
                 covered: coverDays >= w };   // false = window longer than we have data for
    }
    res.json({ ok: true, since: book.since, coverDays: +coverDays.toFixed(2),
               windows: out, exchanges: [...exSet] });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

/* ---- order-flow ledger (taker buy vs sell fills) ---------------------
   Unlike liquidations, this one does NOT have to wait to accumulate: every
   kline carries takerBuyQuoteVolume, so buy-side fills are
   `takerBuy` and sell-side is `quoteVolume - takerBuy`. Daily klines therefore
   backfill months of history immediately, and the live streams keep today's
   figure current.

   Stored per day, per market (spot / futures), so a year is ~700 small records. */
HIST.flow = HIST.flow || {};
app.post('/api/flow/put', (req, res) => {
  try {
    const sym = safeKey((req.body && req.body.symbol) || 'BTCUSDT');
    const rows = (req.body && req.body.rows) || [];
    if (!Array.isArray(rows)) return res.status(400).json({ error: 'rows array required' });
    const book = HIST.flow[sym] || (HIST.flow[sym] = {});
    let n = 0;
    for (const r of rows) {
      if (!r || !r.day || !r.market) continue;
      const d = book[r.day] || (book[r.day] = {});
      /* backfilled kline data is authoritative for a completed day, so it
         replaces rather than accumulates — re-running a backfill must not
         double the totals */
      d[safeKey(r.market)] = { buy: +r.buy || 0, sell: +r.sell || 0 };
      n++;
    }
    if (n) _histDirty = true;
    res.json({ ok: true, saved: n });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/api/flow/totals', (req, res) => {
  try {
    const sym = safeKey(req.query.symbol || 'BTCUSDT');
    const book = HIST.flow[sym] || {};
    const days = Object.keys(book).sort();
    const windows = String(req.query.windows || '1,7,30,90').split(',').map(Number).filter(n => n > 0);
    const now = Date.now(), out = {};
    for (const w of windows) {
      const cut = now - w * 86400000;
      let b = 0, s = 0, bf = 0, sf = 0;
      for (const dk of days) {
        if (Date.parse(dk + 'T23:59:59Z') < cut) continue;
        for (const mk in book[dk]) {
          const v = book[dk][mk];
          if (mk === 'futures') { bf += v.buy; sf += v.sell; } else { b += v.buy; s += v.sell; }
        }
      }
      out[w] = { spotBuy: b, spotSell: s, futBuy: bf, futSell: sf };
    }
    res.json({ ok: true, days: days.length,
      first: days[0] || null, last: days[days.length - 1] || null, windows: out });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

/* ---- UI settings (replaces localStorage) ---- */
app.get('/api/settings', (_req, res) => res.json({ ok: true, settings: HIST.settings || {} }));
app.post('/api/settings', (req, res) => {
  const items = (req.body && req.body.items) || [];
  for (const it of items) {
    if (!it || !it.key) continue;
    if (it.value === null) delete HIST.settings[safeKey(it.key)];
    else HIST.settings[safeKey(it.key)] = it.value;
  }
  _histDirty = true;
  res.json({ ok: true, saved: items.length });
});

app.get('/api/hist/stats', (_req, res) => {
  let size = 0; try { size = fs.statSync(HISTORY_FILE).size; } catch (e) {}
  res.json({ ok: true, file: HISTORY_FILE, mb: +(size / 1e6).toFixed(2),
    obdKeys: Object.keys(HIST.obd).length,
    obdRows: Object.values(HIST.obd).reduce((a, b) => a + b.length, 0),
    storeKeys: Object.keys(HIST.store).length,
    settingsKeys: Object.keys(HIST.settings).length });
});

/* ── static files ─/* ── static files ─────────────────────────────────────────────────────
   Serve everything in this folder, and send the dashboard at "/". */
app.use(express.static(__dirname, { index: false }));
app.get('/', (_req, res) => {
  const candidates = ['madx-copilot.html', 'madx.html', 'index.html'];
  for (const f of candidates) {
    const p = path.join(__dirname, f);
    if (fs.existsSync(p)) return res.sendFile(p);
  }
  res.status(404).send(
    'Put madx-copilot.html next to server.js. Found: ' +
    fs.readdirSync(__dirname).filter(f => f.endsWith('.html')).join(', ')
  );
});

const server = http.createServer(app);

/* ── 3. WebSocket relay ───────────────────────────────────────────────
   Browsers dial WebSockets directly and cannot use an HTTP proxy, so a
   blocked network kills every live stream. This relays them through Node.
   The page falls back to it automatically when a direct connection fails. */
let WebSocketServer, WebSocket;
try {
  ({ WebSocketServer, WebSocket } = require('ws'));
} catch (e) {
  console.warn('[server] `ws` not installed — live streams will not relay. Run: npm install ws');
}

if (WebSocketServer) {
  const ALLOWED = new Set([
    'fstream.binance.com', 'stream.binance.com', 'dstream.binance.com',
    'stream.bybit.com', 'stream.bytick.com',
  ]);
  const wss = new WebSocketServer({ noServer: true });
  let live = 0;

  server.on('upgrade', (req, socket, head) => {
    let u;
    try { u = new URL(req.url, 'http://localhost'); } catch { return socket.destroy(); }
    if (u.pathname !== '/wsrelay') return;

    const target = u.searchParams.get('url');
    let t;
    try { t = new URL(target); } catch { socket.write('HTTP/1.1 400 Bad Request\r\n\r\n'); return socket.destroy(); }

    // Allow-list: without it this would be an open proxy to any host.
    if (!ALLOWED.has(t.hostname)) {
      console.warn('[wsrelay] refused:', t.hostname);
      socket.write('HTTP/1.1 403 Forbidden\r\n\r\n');
      return socket.destroy();
    }

    wss.handleUpgrade(req, socket, head, client => {
      let up;
      try {
        up = new WebSocket(t.toString(), {
          handshakeTimeout: 15000,
          headers: { 'User-Agent': 'Mozilla/5.0' },
        });
      } catch (e) {
        try { client.close(1011); } catch {}
        return;
      }
      // Buffer client sends until upstream opens, or subscribe frames get lost.
      const pending = [];
      let open = false;

      up.on('open', () => {
        open = true; live++;
        console.log(`[wsrelay] ↔ ${t.hostname} (${live} live)`);
        for (const m of pending.splice(0)) { try { up.send(m); } catch {} }
      });
      up.on('message', (d, bin) => { if (client.readyState === 1) { try { client.send(d, { binary: bin }); } catch {} } });
      up.on('close', c => { if (open) live--; try { client.close(c >= 1000 && c <= 4999 ? c : 1011); } catch {} });
      up.on('error', e => { console.warn('[wsrelay] upstream:', e.message); try { client.close(1011); } catch {} });

      client.on('message', (d, bin) => {
        if (open && up.readyState === 1) { try { up.send(d, { binary: bin }); } catch {} }
        else pending.push(d);
      });
      client.on('close', () => { try { up.close(); } catch {} });
      client.on('error', () => { try { up.close(); } catch {} });
    });
  });
}

/* ── DEPTH SCREEN: shell ratio + delta for top coins (imbalance card) ─────
   Polls Binance REST depth (spot + USDT-M futures) for each coin in turn and
   computes the same shell maths as the browser's obdSigBand():
     bid/ask = notional inside each shell from mid, ratio = (bid−ask)/(bid+ask),
     delta = bid−ask (USD). A shell is null when the book does not reach its
     outer edge, so a thin book shows "—" instead of a wrong number.
   Browser reads it from GET /api/depthscreen. */
const DEPTH_COINS = ['BTCUSDT','ETHUSDT','BNBUSDT','SOLUSDT','XRPUSDT','DOGEUSDT','ADAUSDT','TRXUSDT','AVAXUSDT','LINKUSDT'];
const DEPTH_SHELLS = [[0,1],[1,2.5],[2.5,5],[5,10],[10,25]];
const DEPTH_POLL_MS = Number(process.env.DEPTH_POLL_MS || 60000);
/* spot depth: 5000 levels so BTC/ETH reach the outer shells (1000 levels only covers ~1% of their book);
   weight 250 per call, 10 coins a minute stays inside Binance's 6000/min spot limit. */
let DEPTH_SCREEN = { ts: 0, coins: {} };

function depthShells(bids, asks) {
  const B = bids.map(([p, q]) => [+p, +q]).filter(x => x[1] > 0);
  const A = asks.map(([p, q]) => [+p, +q]).filter(x => x[1] > 0);
  if (!B.length || !A.length) return null;
  const bestBid = Math.max(...B.map(x => x[0]));
  const bestAsk = Math.min(...A.map(x => x[0]));
  const mid = (bestBid + bestAsk) / 2;
  const minBid = Math.min(...B.map(x => x[0]));
  const maxAsk = Math.max(...A.map(x => x[0]));
  const out = DEPTH_SHELLS.map(([lo, hi]) => {
    const cov = Math.min((mid - minBid) / mid, (maxAsk - mid) / mid);
    if (!(cov >= (hi / 100) * 0.95)) return null;
    const loB = mid * (1 - hi / 100), hiB = mid * (1 - lo / 100);
    const loA = mid * (1 + lo / 100), hiA = mid * (1 + hi / 100);
    let bid = 0, ask = 0;
    for (const [p, q] of B) if (p >= loB && p <= hiB) bid += p * q;
    for (const [p, q] of A) if (p >= loA && p <= hiA) ask += p * q;
    const tot = bid + ask;
    if (tot <= 0) return null;
    return { bid: Math.round(bid), ask: Math.round(ask), ratio: +((bid - ask) / tot).toFixed(4), delta: Math.round(bid - ask) };
  });
  return out;
}

async function depthScreenPoll() {
  const coins = { ...DEPTH_SCREEN.coins };
  for (const sym of DEPTH_COINS) {
    try {
      const [sp, fu] = await Promise.all([
        fetch(`https://api.binance.com/api/v3/depth?symbol=${sym}&limit=5000`, { headers: { 'User-Agent': 'Mozilla/5.0' } }).then(r => r.ok ? r.json() : null),
        fetch(`https://fapi.binance.com/fapi/v1/depth?symbol=${sym}&limit=1000`, { headers: { 'User-Agent': 'Mozilla/5.0' } }).then(r => r.ok ? r.json() : null),
      ]);
      coins[sym] = {
        spot: sp && sp.bids ? depthShells(sp.bids, sp.asks) : null,
        fut:  fu && fu.bids ? depthShells(fu.bids, fu.asks) : null,
      };
    } catch (e) { /* keep the previous value for this coin */ }
    await new Promise(r => setTimeout(r, 400));
  }
  DEPTH_SCREEN = { ts: Date.now(), coins };
}
let _depthTimer = null;
function depthScreenStart() {
  if (_depthTimer) return;
  const loop = async () => { try { await depthScreenPoll(); } catch (e) {} _depthTimer = setTimeout(loop, DEPTH_POLL_MS); };
  loop();
}
app.get('/api/depthscreen', (_req, res) => { res.json(DEPTH_SCREEN); });
/* ── BTC TAKER DELTA · last 72 h, per price bucket, stored per hour ─────────
   Every aggregate trade is bucketed by price ($10) and hour. buy = taker buy
   (buyer is not the maker), sell = taker sell (buyer is the maker, m = true).
   History: REST aggTrades backfill for the last 72 h (one hour per request chain),
   then live aggTrade stream for everything after the backfill's end point.
   GET /api/delta?from=<ms>&to=<ms> returns the summed profile for whole hours
   overlapping the range. */
const DELTA_SYM = 'BTCUSDT';
const DELTA_STEP = 10;
const DELTA_HOURS = 72;
const DELTA_HOUR_MS = 3600000;
const deltaHours = new Map();              // hourStartMs -> Map(priceBucket -> [buy, sell])
const deltaState = { backfill: 'idle', liveSince: 0, backfillDone: 0, trades: 0, error: null, liveConnected: false };
const deltaSleep = ms => new Promise(r => setTimeout(r, ms));

function deltaAdd(t, price, qty, isBuyerMaker) {
  const hr = Math.floor(t / DELTA_HOUR_MS) * DELTA_HOUR_MS;
  let h = deltaHours.get(hr);
  if (!h) { h = new Map(); deltaHours.set(hr, h); }
  const b = Math.floor(price / DELTA_STEP) * DELTA_STEP;
  let v = h.get(b);
  if (!v) { v = [0, 0]; h.set(b, v); }
  if (isBuyerMaker) v[1] += qty; else v[0] += qty;
  deltaState.trades++;
}
function deltaPrune() {
  const cut = Date.now() - DELTA_HOURS * DELTA_HOUR_MS;
  for (const k of deltaHours.keys()) if (k < cut) deltaHours.delete(k);
}
async function deltaBackfill(startMs, endMs) {
  deltaState.backfill = 'running';
  try {
    for (let hs = Math.floor(startMs / DELTA_HOUR_MS) * DELTA_HOUR_MS; hs < endMs; hs += DELTA_HOUR_MS) {
      const hEnd = Math.min(endMs, hs + DELTA_HOUR_MS) - 1;
      let st = Math.max(startMs, hs);
      while (st <= hEnd) {
        const r = await fetch(`https://api.binance.com/api/v3/aggTrades?symbol=${DELTA_SYM}&startTime=${st}&endTime=${hEnd}&limit=1000`, { headers: { 'User-Agent': 'Mozilla/5.0' } });
        if (r.status === 429 || r.status === 418) { await deltaSleep(60000); continue; }
        if (!r.ok) throw new Error('aggTrades HTTP ' + r.status);
        const arr = await r.json();
        for (const x of arr) deltaAdd(x.T, +x.p, +x.q, x.m);
        if (arr.length < 1000) break;
        st = arr[arr.length - 1].T + 1;
      }
      deltaState.backfillDone = hs + DELTA_HOUR_MS;
      await deltaSleep(60);
    }
    deltaState.backfill = 'done';
  } catch (e) {
    deltaState.backfill = 'error';
    deltaState.error = e.message;
  }
}
function deltaLive() {
  const WS = WebSocket || globalThis.WebSocket;
  if (!WS) return;
  const connect = () => {
    let ws;
    try { ws = new WS(`wss://stream.binance.com:9443/ws/${DELTA_SYM.toLowerCase()}@aggTrade`); } catch (e) { return setTimeout(connect, 5000); }
    ws.onopen = () => { deltaState.liveConnected = true; };
    ws.onmessage = ev => {
      const x = JSON.parse(typeof ev.data === 'string' ? ev.data : ev.data.toString());
      if (x.T >= deltaState.liveSince) deltaAdd(x.T, +x.p, +x.q, x.m);
    };
    const again = () => { deltaState.liveConnected = false; setTimeout(connect, 3000); };
    ws.onclose = again; ws.onerror = () => { try { ws.close(); } catch (e) {} };
  };
  connect();
}
function deltaStart() {
  if (deltaState.liveSince) return;
  const now = Date.now();
  deltaState.liveSince = now;
  deltaLive();
  deltaBackfill(now - DELTA_HOURS * DELTA_HOUR_MS, now);
  setInterval(deltaPrune, 10 * 60000);
}
app.get('/api/delta', (req, res) => {
  const from = +req.query.from, to = +req.query.to;
  if (!(from > 0 && to > from)) return res.status(400).json({ error: 'need from < to (ms)' });
  const bins = new Map();
  let first = null, last = null;
  for (const [hr, h] of deltaHours) {
    if (hr + DELTA_HOUR_MS <= from || hr >= to) continue;
    first = first === null ? hr : Math.min(first, hr);
    last = last === null ? hr : Math.max(last, hr);
    for (const [b, v] of h) {
      let a = bins.get(b);
      if (!a) { a = [0, 0]; bins.set(b, a); }
      a[0] += v[0]; a[1] += v[1];
    }
  }
  const out = [...bins.entries()].sort((a, b) => a[0] - b[0]).map(([p, [buy, sell]]) => ({ p, buy: +buy.toFixed(4), sell: +sell.toFixed(4), d: +(buy - sell).toFixed(4) }));
  res.json({
    symbol: DELTA_SYM, step: DELTA_STEP,
    from, to,
    covered: first === null ? null : { from: first, to: last + DELTA_HOUR_MS },
    backfill: deltaState.backfill, liveConnected: deltaState.liveConnected, error: deltaState.error,
    bins: out,
  });
});

/* ── 6. Per-minute store (kept 31 days) ─────────────────────────────────────
   For each symbol the page asks to track, every closed 1-minute candle is saved
   (OHLCV, taker-buy and quote volume) together with a per-minute open-interest
   snapshot. One JSON-lines file per symbol per UTC day under ./minute-store/.
   Days older than MIN_KEEP_DAYS are deleted. Recording starts when a symbol is
   first tracked; that first poll also backfills the latest 1000 minutes of klines.
   Open interest can only be recorded going forward, since Binance does not serve
   per-minute OI history. */
const MIN_DIR = path.join(__dirname, 'minute-store');
const MIN_KEEP_DAYS = 31;
const MIN_MAX_TRACK = 30;
const MIN_POLL_MS = 60000;
const MIN_BACKFILL = 1000;
const DAY_MS = 86400000;
const SPOT_BASE = process.env.BINANCE_SPOT_BASE || 'https://api.binance.com';
const FUT_BASE = process.env.BINANCE_FUT_BASE || 'https://fapi.binance.com';
const minTracked = new Set();
const minLast = new Map();                 // sym -> newest stored minute start (ms)
const minState = { lastPoll: 0, lastError: null, polls: 0 };
const minDayKey = t => new Date(t).toISOString().slice(0, 10);
const minFile = (sym, day) => path.join(MIN_DIR, `${sym}-${day}.jsonl`);
const minSymOk = s => /^[A-Z0-9]{5,20}$/.test(s);
try { fs.mkdirSync(MIN_DIR, { recursive: true }); } catch (e) { /* reported on first write */ }

function minLoadTracked() {
  try {
    const list = JSON.parse(fs.readFileSync(path.join(MIN_DIR, 'tracked.json'), 'utf8'));
    if (Array.isArray(list)) list.filter(minSymOk).slice(0, MIN_MAX_TRACK).forEach(x => minTracked.add(x));
  } catch (e) { /* none yet */ }
}
function minSaveTracked() {
  try { fs.writeFileSync(path.join(MIN_DIR, 'tracked.json'), JSON.stringify([...minTracked])); } catch (e) { minState.lastError = 'save: ' + e.message; }
}
function minNewestStored(sym) {
  // newest stored minute start for this symbol, read from the newest day file
  let best = 0;
  try {
    const files = fs.readdirSync(MIN_DIR).filter(f => f.startsWith(sym + '-') && f.endsWith('.jsonl')).sort();
    if (!files.length) return 0;
    const lines = fs.readFileSync(path.join(MIN_DIR, files[files.length - 1]), 'utf8').trimEnd().split('\n');
    best = JSON.parse(lines[lines.length - 1])[0];
  } catch (e) { best = 0; }
  return best;
}
function minAppend(sym, rows) {
  const byDay = new Map();
  for (const r of rows) {
    const d = minDayKey(r[0]);
    if (!byDay.has(d)) byDay.set(d, []);
    byDay.get(d).push(JSON.stringify(r));
  }
  for (const [d, lines] of byDay) fs.appendFileSync(minFile(sym, d), lines.join('\n') + '\n');
}
function minReadRange(sym, from, to) {
  const out = [];
  for (let d = Math.floor(from / DAY_MS) * DAY_MS; d < to; d += DAY_MS) {
    const f = minFile(sym, minDayKey(d));
    if (!fs.existsSync(f)) continue;
    for (const line of fs.readFileSync(f, 'utf8').split('\n')) {
      if (!line) continue;
      const r = JSON.parse(line);
      if (r[0] >= from && r[0] < to) out.push(r);
    }
  }
  return out;
}
function minPrune() {
  const cut = Date.now() - MIN_KEEP_DAYS * DAY_MS;
  try {
    for (const f of fs.readdirSync(MIN_DIR)) {
      const m = f.match(/-(\d{4}-\d{2}-\d{2})\.jsonl$/);
      if (m && Date.parse(m[1] + 'T23:59:59Z') < cut) fs.unlinkSync(path.join(MIN_DIR, f));
    }
  } catch (e) { minState.lastError = 'prune: ' + e.message; }
}
async function minFetchJSON(url) {
  const ac = new AbortController();
  const tm = setTimeout(() => ac.abort(), 15000);
  try {
    const r = await fetch(url, { signal: ac.signal });
    if (!r.ok) throw new Error('HTTP ' + r.status);
    return await r.json();
  } finally { clearTimeout(tm); }
}
async function minPollSym(sym, backfill) {
  if (!minLast.has(sym)) minLast.set(sym, minNewestStored(sym));
  const limit = backfill ? MIN_BACKFILL : 3;
  const kl = await minFetchJSON(`${SPOT_BASE}/api/v3/klines?symbol=${sym}&interval=1m&limit=${limit}`);
  const now = Date.now();
  let oiVal = null;
  try {
    const o = await minFetchJSON(`${FUT_BASE}/fapi/v1/openInterest?symbol=${sym}`);
    oiVal = +o.openInterest;                 // base units; converted with the candle close below
  } catch (e) { oiVal = null; }
  const last = minLast.get(sym);
  const rows = [];
  for (const k of kl) {
    const t = +k[0], closeT = +k[6];
    if (closeT >= now || t <= last) continue;      // only closed minutes not yet stored
    rows.push([t, +k[1], +k[2], +k[3], +k[4], +k[5], +k[7], +k[10], null, null]);
  }
  if (rows.length && oiVal != null && isFinite(oiVal)) {
    // the newest closed minute gets the OI snapshot taken right after it closed
    const newest = rows[rows.length - 1];
    newest[8] = +(oiVal * newest[4]).toFixed(2);
    newest[9] = 'snap';
  }
  if (rows.length) {
    minAppend(sym, rows);
    minLast.set(sym, rows[rows.length - 1][0]);
  }
  return rows.length;
}
async function minPollAll() {
  minState.polls++; minState.lastPoll = Date.now();
  for (const sym of [...minTracked]) {
    try {
      await minPollSym(sym, !minLast.has(sym) || !minLast.get(sym));
      minState.lastError = null;
    } catch (e) { minState.lastError = sym + ': ' + e.message; }
    await deltaSleep(300);
  }
}
function minStart() {
  minLoadTracked();
  minPrune();
  setInterval(minPrune, 6 * 3600000);
  const wait = 60000 - (Date.now() % 60000) + 3000;   // 3 s after each minute closes
  setTimeout(() => { minPollAll(); setInterval(minPollAll, MIN_POLL_MS); }, wait);
}
app.post('/api/minutes/track', (req, res) => {
  const sym = String((req.body && req.body.symbol) || '').toUpperCase();
  if (!minSymOk(sym)) return res.status(400).json({ error: 'bad symbol' });
  if (!minTracked.has(sym)) {
    if (minTracked.size >= MIN_MAX_TRACK) return res.status(429).json({ error: 'track limit reached' });
    minTracked.add(sym);
    minSaveTracked();
    minPollSym(sym, true).catch(e => { minState.lastError = sym + ': ' + e.message; });
  }
  res.json({ tracked: [...minTracked] });
});
app.get('/api/minutes', (req, res) => {
  const sym = String(req.query.symbol || '').toUpperCase();
  const from = +req.query.from, to = +req.query.to;
  if (!minSymOk(sym)) return res.status(400).json({ error: 'bad symbol' });
  if (!(from > 0 && to > from)) return res.status(400).json({ error: 'need from < to (ms)' });
  if (to - from > MIN_KEEP_DAYS * DAY_MS) return res.status(400).json({ error: 'range longer than retention' });
  const rows = minReadRange(sym, from, to);
  res.set('Cache-Control', 'no-store');
  res.json({
    symbol: sym, tracked: minTracked.has(sym), keepDays: MIN_KEEP_DAYS,
    covered: rows.length ? { from: rows[0][0], to: rows[rows.length - 1][0] + 60000 } : null,
    rows,                                        // [t,o,h,l,c,v,q,tb,oi,oiSrc]
    error: minState.lastError,
  });
});

server.listen(PORT, () => {
  depthScreenStart();
  deltaStart();
  minStart();
  console.log('');
  console.log('  ╔════════════════════════════════════════════════╗');
  console.log('  ║  madx dashboard                                ║');
  console.log('  ╚════════════════════════════════════════════════╝');
  console.log(`   →  http://localhost:${PORT}`);
  console.log('');
  console.log(`   Store        ./history.json  (single file: obd + state + settings)
   REST proxy   /api/px/binance  ·  /api/px/binancef`);
  console.log(`   WS relay     ${WebSocketServer ? 'ready' : 'DISABLED (npm install ws)'}`);
  console.log('');
});
