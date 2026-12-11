'use strict';
/**
 * سرور بازی «جنگ جهانی» — واسطه‌ی بین بازی و دیتابیس Postgres
 *
 * چرا لازم است؟ مرورگر/وب‌ویو نمی‌تواند مستقیم به Postgres وصل شود، و اگر آدرس دیتابیس
 * داخل فایل بازی باشد هر بازیکنی می‌تواند پسورد را ببیند. این سرور آدرس دیتابیس را
 * فقط از متغیر محیطی DATABASE_URL می‌خواند و بازی فقط با این API حرف می‌زند.
 *
 * مسیرها:
 *   GET  /api/servers          خلاصه‌ی ۱۰ سرور (تعداد بازیکن و آنلاین) — یک درخواست برای لابی
 *   GET  /api/time             ساعت سرور (برای همگام‌سازی ساعت بازیکن‌ها)
 *   GET  /api/health           سلامت سرور و دیتابیس
 *   GET  /api/db?p=s/3/m       خواندن (فقط مسیرهای s/<k>/... و wd/<k>)
 *   POST /api/db?m=PUT|PATCH|DELETE&p=...   نوشتن (بدنه: JSON)
 *
 * نوشتن‌ها با POST و text/plain می‌آیند تا مرورگر درخواست «preflight» اضافه نفرستد.
 */
const http = require('http');

const CFG = {
  port: Number(process.env.PORT) || 3000,
  servers: 10,                         // تعداد سرورهای بازی
  liveMs: 90 * 1000,                   // بدون ضربان بیشتر از این = غایب (مثل کلاینت)
  abandonMs: 6 * 3600 * 1000,          // بعد از این مدت غیبت، بازیکن حساب نمی‌شود (مثل کلاینت)
  maxSmallBody: 256 * 1024,            // سقف بدنه‌ی درخواست‌های معمولی
  maxWorldBody: 12 * 1024 * 1024,      // سقف بدنه‌ی ذخیره‌ی دنیا (wd)
  maxDocBytes: 1024 * 1024,            // سقف اندازه‌ی سند s/<k>
  rateLimitPerMin: Number(process.env.RATE_LIMIT_PER_MIN) || 6000, // برای هر IP (نگهبان سیل، نه محدودیت کاربر)
  trustProxy: process.env.TRUST_PROXY === '1'
};

/* ------------------------------------------------------------------ */
/* خطاها                                                               */
/* ------------------------------------------------------------------ */
class ApiError extends Error {
  constructor(status, code, message) { super(message || code); this.status = status; this.code = code; }
}
const bad = (code, msg) => new ApiError(400, code, msg);

/* ------------------------------------------------------------------ */
/* ذخیره‌سازی: Postgres (اصلی) و حافظه (فقط برای آزمایش محلی)           */
/* ------------------------------------------------------------------ */
function createMemoryStore() {
  const m = new Map();
  const claims = new Map();
  return {
    kind: 'memory',
    async init() {},
    async get(id) { return m.has(id) ? structuredClone(m.get(id)) : null; },
    async getMany(ids) { const o = {}; for (const id of ids) if (m.has(id)) o[id] = structuredClone(m.get(id)); return o; },
    // fn همگام است و جاوااسکریپت تک‌نخی است، پس این عملیات اتمیک است
    async mutate(id, fn) {
      const out = fn(m.has(id) ? structuredClone(m.get(id)) : null);
      if (out.next == null) m.delete(id); else m.set(id, structuredClone(out.next));
      return out.result;
    },
    async claim(path, uid, ttl) {
      const now = Date.now(), old = claims.get(path);
      if (old && old.expires > now && old.uid !== uid) return false;
      claims.set(path, { uid, expires: now + ttl });
      return true;
    },
    async ping() { return true; },
    async close() {}
  };
}

function createPgStore(connectionString) {
  const { Pool } = require('pg');
  let cs = connectionString, ssl;
  // اگر گواهی SSL دیتابیس مشکل داشت: DB_SSL_NO_VERIFY=1
  if (process.env.DB_SSL_NO_VERIFY === '1') {
    cs = cs.replace(/([?&])sslmode=[^&]*&?/i, '$1').replace(/[?&]$/, '');
    ssl = { rejectUnauthorized: false };
  }
  const pool = new Pool({
    connectionString: cs,
    ssl,
    max: Number(process.env.PG_POOL_MAX) || 5,
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 15000
  });
  pool.on('error', (e) => console.error('[pg] خطای اتصال بیکار:', e.message));

  return {
    kind: 'postgres',
    async init() {
      await pool.query(
        'CREATE TABLE IF NOT EXISTS w4_docs (' +
        ' id text PRIMARY KEY,' +
        ' data jsonb NOT NULL,' +
        ' updated_at timestamptz NOT NULL DEFAULT now())'
      );
      await pool.query(
        'CREATE TABLE IF NOT EXISTS w4_claims (' +
        ' path text PRIMARY KEY,' +
        ' uid text NOT NULL,' +
        ' expires_at timestamptz NOT NULL)'
      );
    },
    async get(id) {
      const r = await pool.query('SELECT data FROM w4_docs WHERE id = $1', [id]);
      return r.rows.length ? r.rows[0].data : null;
    },
    async getMany(ids) {
      const r = await pool.query('SELECT id, data FROM w4_docs WHERE id = ANY($1::text[])', [ids]);
      const o = {}; r.rows.forEach((x) => { o[x.id] = x.data; }); return o;
    },
    // خواندن‌-تغییر-نوشتن اتمیک: قفل مشورتی روی id (حتی وقتی ردیف هنوز وجود ندارد)
    async mutate(id, fn) {
      const c = await pool.connect();
      let broken = false;
      try {
        await c.query('BEGIN');
        await c.query('SELECT pg_advisory_xact_lock(hashtext($1))', [id]);
        const r = await c.query('SELECT data FROM w4_docs WHERE id = $1', [id]);
        const out = fn(r.rows.length ? r.rows[0].data : null);
        if (out.next == null) {
          await c.query('DELETE FROM w4_docs WHERE id = $1', [id]);
        } else {
          await c.query(
            'INSERT INTO w4_docs (id, data) VALUES ($1, $2::jsonb) ' +
            'ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = now()',
            [id, JSON.stringify(out.next)]
          );
        }
        await c.query('COMMIT');
        return out.result;
      } catch (e) {
        try { await c.query('ROLLBACK'); } catch (_) { broken = true; }
        throw e;
      } finally {
        c.release(broken);
      }
    },
    async claim(path, uid, ttl) {
      const r = await pool.query(
        'INSERT INTO w4_claims(path, uid, expires_at) ' +
        'VALUES($1, $2, now() + ($3::double precision * interval \'1 millisecond\')) ' +
        'ON CONFLICT(path) DO UPDATE SET uid = EXCLUDED.uid, expires_at = EXCLUDED.expires_at ' +
        'WHERE w4_claims.expires_at <= now() OR w4_claims.uid = EXCLUDED.uid ' +
        'RETURNING uid',
        [path, uid, ttl]
      );
      return r.rowCount > 0;
    },
    async ping() { await pool.query('SELECT 1'); return true; },
    async close() { await pool.end(); }
  };
}

/* ------------------------------------------------------------------ */
/* درخت داده (مثل Realtime Database): خواندن/نوشتن در یک مسیر           */
/* ------------------------------------------------------------------ */
const hasOwn = (o, k) => Object.prototype.hasOwnProperty.call(o, k);
const isObj = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);
const KEY_RE = /^[A-Za-z0-9_-]{1,64}$/;
const B64_RE = /^[A-Za-z0-9+/=,]+$/;
const LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g;
const goodKey = (k) => KEY_RE.test(k) && k !== '__proto__';

function getAt(root, segs) {
  let cur = root;
  for (const s of segs) { if (!isObj(cur) || !hasOwn(cur, s)) return null; cur = cur[s]; }
  return cur === undefined ? null : cur;
}

// value === null یعنی حذف؛ گره‌های خالی خودکار پاک می‌شوند
function setAt(node, segs, i, value) {
  if (i === segs.length) return value;
  if (value === null && (!isObj(node) || !hasOwn(node, segs[i]))) return node === undefined ? null : node;
  const obj = isObj(node) ? node : {};
  const k = segs[i];
  const child = setAt(hasOwn(obj, k) ? obj[k] : null, segs, i + 1, value);
  if (child === null) delete obj[k]; else obj[k] = child;
  return Object.keys(obj).length ? obj : null;
}

// اعتبارسنجی و پاک‌سازی مقدار ورودی؛ {".sv":"timestamp"} با ساعت سرور جایگزین می‌شود
function normalize(v, depth, ctx) {
  if (v === null || v === undefined) return null;
  if (++ctx.nodes > ctx.maxNodes) throw new ApiError(413, 'TOOBIG', 'داده خیلی بزرگ است');
  const t = typeof v;
  if (t === 'string') {
    if (v.length > 2000) {                      // رشته‌ی بلند فقط می‌تواند base64 دنیای فشرده باشد
      if (!B64_RE.test(v)) throw bad('BADVALUE', 'رشته‌ی بلند نامعتبر');
      return v;
    }
    return v.replace(/\u0000/g, '').replace(LONE_SURROGATE, '\uFFFD');   // Postgres این‌ها را در jsonb نمی‌پذیرد
  }
  if (t === 'number') { if (!Number.isFinite(v)) throw bad('BADVALUE', 'عدد نامعتبر'); return v; }
  if (t === 'boolean') return v;
  if (Array.isArray(v)) throw bad('BADVALUE', 'آرایه پشتیبانی نمی‌شود');
  if (t === 'object') {
    if (depth > 8) throw bad('BADVALUE', 'عمق بیش از حد');
    const keys = Object.keys(v);
    if (keys.length === 1 && keys[0] === '.sv') {
      if (v['.sv'] === 'timestamp') return ctx.now;
      throw bad('BADVALUE', 'مقدار .sv نامعتبر');
    }
    const out = {};
    for (const k of keys) {
      if (!goodKey(k)) throw bad('BADKEY', 'نام کلید نامعتبر');
      const n = normalize(v[k], depth + 1, ctx);
      if (n !== null) out[k] = n;
    }
    return Object.keys(out).length ? out : null;
  }
  throw bad('BADVALUE', 'نوع مقدار نامعتبر');
}

function splitPath(p) {
  if (typeof p !== 'string' || p.length > 300) throw bad('BADPATH', 'مسیر نامعتبر');
  const segs = p.split('/').filter(Boolean);
  for (const s of segs) if (!goodKey(s)) throw bad('BADPATH', 'مسیر نامعتبر');
  return segs;
}

// فقط s/<k>/... و wd/<k> مجاز است؛ k از ۱ تا تعداد سرورها
function parseDbPath(p) {
  const segs = splitPath(p);
  if (segs.length < 1 || segs.length > 8) throw bad('BADPATH', 'مسیر نامعتبر');
  const root = segs[0];
  if (root === 's' || root === 'wd') {
    if (segs.length < 2 || !/^[1-9]\d{0,2}$/.test(segs[1]) || Number(segs[1]) > CFG.servers)
      throw bad('BADPATH', 'شماره‌ی سرور نامعتبر');
    if (root === 'wd' && segs.length !== 2) throw bad('BADPATH', 'مسیر مجاز نیست');
    return { root, id: root + '/' + segs[1], rel: segs.slice(2) };
  }
  if (root === 'ping' || root === 'scores') return { root, id: root, rel: segs.slice(1) };
  if (root === 'clk' && segs.length >= 2) return { root, id: 'clk/' + segs[1], rel: segs.slice(2) };
  throw bad('BADPATH', 'مسیر مجاز نیست');
}

/* ------------------------------------------------------------------ */
/* خلاصه‌ی سرورها برای لابی                                            */
/* ------------------------------------------------------------------ */
function summarize(k, doc, now) {
  const m = doc && isObj(doc.m) ? doc.m : null;
  const h = doc && isObj(doc.h) ? doc.h : {};
  const p = m && isObj(m.p) ? m.p : {};
  let players = 0, online = 0;
  for (const cid of Object.keys(p)) {
    const x = p[cid];
    if (!isObj(x)) continue;
    const hb = typeof h[x.u] === 'number' ? h[x.u] : null;
    const ref = hb !== null ? hb : (Number(x.j) || 0);
    if (now - ref >= CFG.abandonMs) continue;       // مثل recent() در کلاینت
    players++;
    if (hb !== null && now - hb < CFG.liveMs) online++;   // مثل isLive() در کلاینت
  }
  return { k, players, online, turn: players && m ? (Number(m.turn) || 1) : 0 };
}

/* ------------------------------------------------------------------ */
/* برنامه‌ی HTTP                                                       */
/* ------------------------------------------------------------------ */
function createApp(store) {
  const hits = new Map();
  const sweep = setInterval(() => {
    const w = Math.floor(Date.now() / 60000);
    for (const [ip, e] of hits) if (e.w !== w) hits.delete(ip);
  }, 60000);
  sweep.unref();

  function limited(ip) {
    const w = Math.floor(Date.now() / 60000);
    let e = hits.get(ip);
    if (!e || e.w !== w) { e = { w, n: 0 }; hits.set(ip, e); }
    return ++e.n > CFG.rateLimitPerMin;
  }
  function clientIp(req) {
    if (CFG.trustProxy) {
      const x = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim();
      if (x) return x;
    }
    return req.socket.remoteAddress || '?';
  }

  function send(res, status, obj) {
    const body = JSON.stringify(obj === undefined ? null : obj);
    res.writeHead(status, {
      'Content-Type': 'application/json; charset=utf-8',
      'Content-Length': Buffer.byteLength(body),
      'Cache-Control': 'no-store',
      'Access-Control-Allow-Origin': '*'
    });
    res.end(body);
  }

  function readBody(req, limit) {
    return new Promise((resolve, reject) => {
      const declared = Number(req.headers['content-length']);
      let over = declared > limit, n = 0;
      const chunks = [];
      req.on('data', (c) => {
        n += c.length;
        if (n > limit) over = true;
        if (n > limit + 4 * 1024 * 1024) {                            // آپلود غیرعادی: قطع اتصال
          reject(new ApiError(413, 'TOOBIG', 'حجم درخواست زیاد است'));
          req.destroy();
          return;
        }
        if (!over) chunks.push(c);
      });
      req.on('end', () => over
        ? reject(new ApiError(413, 'TOOBIG', 'حجم درخواست زیاد است'))
        : resolve(Buffer.concat(chunks, n).toString('utf8')));
      req.on('error', reject);
      req.on('aborted', () => reject(new ApiError(400, 'ABORTED', 'درخواست ناقص ماند')));
    });
  }

  async function dbRoute(req, res, q) {
    const method = (q.get('m') || req.method).toUpperCase();
    if (q.get('m') && req.method !== 'POST') throw new ApiError(405, 'METHOD', 'روش نامعتبر');
    const { root, id, rel } = parseDbPath(q.get('p'));

    if (method === 'GET') {
      const doc = await store.get(id);
      return send(res, 200, getAt(doc, rel));
    }
    if (method !== 'PUT' && method !== 'PATCH' && method !== 'DELETE') throw new ApiError(405, 'METHOD', 'روش نامعتبر');
    if (root === 'wd' && method === 'PATCH') throw bad('BADPATH', 'مسیر مجاز نیست');

    const raw = await readBody(req, root === 'wd' ? CFG.maxWorldBody : CFG.maxSmallBody);
    let body = null;
    if (method !== 'DELETE' && raw.trim()) {
      try { body = JSON.parse(raw); } catch (_) { throw bad('BADJSON', 'JSON نامعتبر'); }
    }
    const ctx = { now: Date.now(), nodes: 0, maxNodes: 20000 };
    let ops;                                   // فهرست {segs, value}
    if (method === 'DELETE') {
      ops = [{ segs: rel, value: null }];
    } else if (method === 'PUT') {
      ops = [{ segs: rel, value: normalize(body, 0, ctx) }];
    } else {                                   // PATCH: کلیدها مسیر نسبی‌اند، مثل 'p/IRN'
      if (!isObj(body)) throw bad('BADVALUE', 'بدنه‌ی PATCH باید شیء باشد');
      ops = Object.keys(body).map((k) => {
        const sub = splitPath(k);
        if (!sub.length) throw bad('BADPATH', 'مسیر نامعتبر');
        return { segs: rel.concat(sub), value: normalize(body[k], 0, ctx) };
      });
    }
    await store.mutate(id, (cur) => {
      let doc = cur;
      for (const op of ops) doc = setAt(doc, op.segs, 0, op.value);
      if (doc !== null && root === 's' && Buffer.byteLength(JSON.stringify(doc)) > CFG.maxDocBytes) {
        throw new ApiError(413, 'TOOBIG', 'اندازه‌ی سند از حد مجاز بیشتر شد');
      }
      return { next: doc, result: true };
    });
    return send(res, 200, { ok: true });
  }

  async function serversRoute(res) {
    const ids = []; for (let k = 1; k <= CFG.servers; k++) ids.push('s/' + k);
    const docs = await store.getMany(ids);
    const now = Date.now();
    const servers = ids.map((id, i) => summarize(i + 1, docs[id], now));
    send(res, 200, {
      t: now,
      servers,
      total: {
        players: servers.reduce((a, s) => a + s.players, 0),
        online: servers.reduce((a, s) => a + s.online, 0)
      }
    });
  }

  return async function handler(req, res) {
    try {
      const url = new URL(req.url, 'http://localhost');
      if (req.method === 'OPTIONS') {
        res.writeHead(204, {
          'Access-Control-Allow-Origin': '*',
          'Access-Control-Allow-Methods': 'GET, POST, PUT, PATCH, DELETE, OPTIONS',
          'Access-Control-Allow-Headers': 'Content-Type',
          'Access-Control-Max-Age': '86400'
        });
        return res.end();
      }
      if (limited(clientIp(req))) throw new ApiError(429, 'LIMIT', 'درخواست‌ها بیش از حد است');
      const path = url.pathname.replace(/\/+$/, '') || '/';

      if (path === '/api/db') return await dbRoute(req, res, url.searchParams);
      if (path.startsWith('/w4/') && path.endsWith('.json')) {
        const dbPath = decodeURIComponent(path.slice(4, -5));
        return await dbRoute(req, res, new URLSearchParams({ p: dbPath }));
      }
      if (path === '/__claim' && req.method === 'POST') {
        const raw = await readBody(req, 16 * 1024);
        let b;
        try { b = JSON.parse(raw); } catch (_) { throw bad('BADJSON', 'JSON نامعتبر'); }
        if (!isObj(b) || typeof b.path !== 'string' || typeof b.uid !== 'string')
          throw bad('BADVALUE', 'اطلاعات قفل نامعتبر است');
        const cp = b.path.split('/').filter(Boolean);
        if (cp.length < 5 || cp[0] !== 'w4' || cp[1] !== 's' ||
            !/^[1-9]\d{0,2}$/.test(cp[2]) || Number(cp[2]) > CFG.servers ||
            cp[3] !== 'c' || cp.length > 7 || cp.some(x => !goodKey(x)))
          throw bad('BADPATH', 'مسیر قفل نامعتبر است');
        if (b.uid.length < 1 || b.uid.length > 100)
          throw bad('BADVALUE', 'شناسه‌ی بازیکن نامعتبر است');
        const ttl = Math.max(5000, Math.min(180000, Number(b.ttl) || 60000));
        const ok = await store.claim(cp.join('/'), b.uid, ttl);
        return send(res, 200, { ok });
      }
      if (req.method !== 'GET' && req.method !== 'HEAD') throw new ApiError(405, 'METHOD', 'روش نامعتبر');
      if (path === '/api/servers') return await serversRoute(res);
      if (path === '/api/time') return send(res, 200, { t: Date.now() });
      if (path === '/api/health') { await store.ping(); return send(res, 200, { ok: true, store: store.kind, t: Date.now() }); }
      if (path === '/') return send(res, 200, { name: 'w4-game-api', ok: true });
      throw new ApiError(404, 'NOTFOUND', 'پیدا نشد');
    } catch (e) {
      if (e instanceof ApiError) return send(res, e.status, { error: e.message, code: e.code });
      console.error('[api] خطا:', e && e.message);
      if (!res.headersSent) return send(res, 500, { error: 'خطای داخلی سرور', code: 'INTERNAL' });
      try { res.end(); } catch (_) { /* ignore */ }
    }
  };
}

function createServer(store) {
  const server = http.createServer(createApp(store));
  server.keepAliveTimeout = 65000;
  return server;
}

/* ------------------------------------------------------------------ */
/* اجرا                                                                */
/* ------------------------------------------------------------------ */
async function main() {
  let store;
  if (process.env.STORE === 'memory') {
    store = createMemoryStore();
    console.warn('⚠️  حالت حافظه (فقط آزمایش): با خاموش شدن سرور همه‌چیز پاک می‌شود.');
  } else {
    if (!process.env.DATABASE_URL) {
      console.error('❌ متغیر محیطی DATABASE_URL تنظیم نشده است (آدرس Postgres).');
      process.exit(1);
    }
    store = createPgStore(process.env.DATABASE_URL);
  }
  try { await store.init(); } catch (e) {
    console.error('❌ اتصال به دیتابیس یا ساخت جدول ناموفق بود:', e.message);
    process.exit(1);
  }
  const server = createServer(store);
  server.listen(CFG.port, () => console.log('✅ سرور بازی روی پورت ' + CFG.port + ' آماده است (' + store.kind + ')'));
  const stop = () => { server.close(() => store.close().finally(() => process.exit(0))); setTimeout(() => process.exit(0), 5000).unref(); };
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
}
process.on('unhandledRejection', (e) => console.error('[unhandledRejection]', e && e.message));

if (require.main === module) main();
module.exports = { createServer, createApp, createMemoryStore, createPgStore, CFG, summarize, setAt, getAt, normalize };
