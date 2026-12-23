'use strict';
/*
 * SettleChain backend node — INVENTRA PS-02.
 * One codebase, run as 3 independent processes (NODE_ID=A|B|C).
 * Node core modules only (http/fs/crypto/path). Zero npm dependencies.
 *
 * Honest model: majority-sealed, persisted, hash-chained blocks.
 * There is NO mining / proof-of-work. A block is sealed when the leader
 * plus a majority of live peers ack it (2 of 3). The chain file
 * (chain.json in DATA_DIR) is the persisted ledger: every mutation is
 * written atomically (tmp + rename) and balances are rebuilt by
 * replaying the chain on startup.
 *
 * Config:
 *   NODE_ID   A | B | C                       (default A, or --node=X)
 *   PORT                                  (default 4101/4102/4103, or --port=N)
 *   DATA_DIR  default: <server>/data/<NODE_ID> (or --data=DIR)
 *   PEERS     comma list id=url             (default loopback 4101-4103)
 */
const http = require('http');
const fs = require('fs');
const crypto = require('crypto');
const path = require('path');

const SERVER_DIR = __dirname;
const ROOT_DIR = path.join(SERVER_DIR, '..'); // prototype repo root (dashboard)
const ZERO_HASH = '0'.repeat(64);
const GENESIS_TS = 1700000000000; // fixed so every node computes the same genesis hash
const ACCOUNTS = ['ALICE', 'BOB', 'CAROL', 'DAN', 'OPS'];
const REPLICATION_TIMEOUT_MS = 800;
const RETRY_INTERVAL_MS = 1500;

function argValue(name) {
  const prefix = '--' + name + '=';
  for (const a of process.argv.slice(2)) if (a.startsWith(prefix)) return a.slice(prefix.length);
  return null;
}
const NODE_ID = String(process.env.NODE_ID || argValue('node') || 'A').trim().toUpperCase();
const DEFAULT_PORTS = { A: 4101, B: 4102, C: 4103 };
const PORT = parseInt(process.env.PORT || argValue('port') || String(DEFAULT_PORTS[NODE_ID] || 4101), 10);
const DATA_DIR = process.env.DATA_DIR
  ? path.resolve(process.env.DATA_DIR)
  : (argValue('data') ? path.resolve(argValue('data')) : path.join(SERVER_DIR, 'data', NODE_ID));
const CHAIN_FILE = path.join(DATA_DIR, 'chain.json');

const GENESIS_BALANCES = {
  ALICE: 1000, BOB: 800, CAROL: 600, DAN: 400, OPS: 200,
  USD_ALICE: 120, USD_BOB: 96, USD_CAROL: 72, USD_DAN: 48, USD_OPS: 24,
};

function parsePeers() {
  const map = new Map();
  const raw = process.env.PEERS || argValue('peers') || '';
  if (raw.trim()) {
    for (const part of raw.split(',')) {
      const eq = part.indexOf('=');
      if (eq > 0) map.set(part.slice(0, eq).trim().toUpperCase(), part.slice(eq + 1).trim());
    }
  }
  if (!map.size) {
    map.set('A', 'http://127.0.0.1:4101');
    map.set('B', 'http://127.0.0.1:4102');
    map.set('C', 'http://127.0.0.1:4103');
  }
  if (!map.has(NODE_ID)) map.set(NODE_ID, 'http://127.0.0.1:' + PORT);
  return map;
}
const PEERS = parsePeers();
const MAJORITY = Math.floor(PEERS.size / 2) + 1;

// ---------- canonical hashing ----------
function canonical(v) {
  if (v === null || typeof v !== 'object') return JSON.stringify(v);
  if (Array.isArray(v)) return '[' + v.map(canonical).join(',') + ']';
  return '{' + Object.keys(v).sort().map((k) => JSON.stringify(k) + ':' + canonical(v[k])).join(',') + '}';
}
function hashOf(blockNoHash) {
  return crypto.createHash('sha256').update(canonical(blockNoHash), 'utf8').digest('hex');
}
function blockHash(block) {
  const copy = Object.assign({}, block);
  delete copy.hash;
  return hashOf(copy);
}
function makeBlock(index, prevHash, term, txs, ts, meta) {
  const b = { index, prevHash, term, txs, ts };
  if (meta) b.meta = meta;
  b.hash = hashOf(b);
  return b;
}
function clone(x) { return JSON.parse(JSON.stringify(x)); }
function round2(n) { return Math.round(n * 100) / 100; }
function balanceKey(account, asset) { return asset === 'USD' ? 'USD_' + account : account; }

// ---------- state ----------
function freshState() {
  const genesis = makeBlock(0, ZERO_HASH, 1, [], GENESIS_TS, { startingBalances: Object.assign({}, GENESIS_BALANCES) });
  return {
    chain: [genesis],
    balances: Object.assign({}, GENESIS_BALANCES),
    appliedKeys: {},
    pending: [],
    counters: { processed: 0, duplicatesDetected: 0 },
    term: 1,
    leaderId: 'A',
    allowedPeers: Array.from(PEERS.keys()),
    genesisHash: genesis.hash,
  };
}
function applyTx(balances, tx) {
  const fk = balanceKey(tx.from, tx.asset);
  const tk = balanceKey(tx.to, tx.asset);
  balances[fk] = round2((balances[fk] || 0) - Number(tx.amount));
  balances[tk] = round2((balances[tk] || 0) + Number(tx.amount));
}
function rebuildDerived(st) {
  const genesis = st.chain && st.chain[0];
  const base = (genesis && genesis.meta && genesis.meta.startingBalances)
    ? Object.assign({}, genesis.meta.startingBalances) : Object.assign({}, GENESIS_BALANCES);
  for (const k of Object.keys(GENESIS_BALANCES)) if (!(k in base)) base[k] = GENESIS_BALANCES[k];
  const balances = Object.assign({}, base);
  const applied = {};
  (st.chain || []).forEach((block, i) => {
    if (i === 0) return;
    (block.txs || []).forEach((tx) => {
      applyTx(balances, tx);
      if (tx.idempotencyKey) applied[tx.idempotencyKey] = { index: block.index, hash: block.hash };
    });
  });
  st.balances = balances;
  st.appliedKeys = applied;
  st.pending = (st.pending || []).filter((tx) => tx && tx.idempotencyKey && !applied[tx.idempotencyKey]);
  if (!st.counters || typeof st.counters !== 'object') st.counters = { processed: 0, duplicatesDetected: 0 };
  if (typeof st.counters.processed !== 'number') st.counters.processed = 0;
  if (typeof st.counters.duplicatesDetected !== 'number') st.counters.duplicatesDetected = 0;
  if (!Array.isArray(st.allowedPeers) || !st.allowedPeers.length) st.allowedPeers = Array.from(PEERS.keys());
  if (!st.term) st.term = 1;
  if (!st.leaderId) st.leaderId = 'A';
  if (genesis) st.genesisHash = genesis.hash;
  return st;
}
function save() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  const tmp = CHAIN_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(state, null, 2), 'utf8');
  fs.renameSync(tmp, CHAIN_FILE); // atomic replace
}
function loadFromDisk() {
  try {
    if (fs.existsSync(CHAIN_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(CHAIN_FILE, 'utf8'));
      if (parsed && Array.isArray(parsed.chain) && parsed.chain.length) return rebuildDerived(parsed);
    }
  } catch (e) {
    console.error('load chain.json failed, reinitialising:', e.message);
  }
  const st = freshState();
  const prev = state; // keep a reference swap safe below
  state = st;
  save();
  if (prev) { /* fresh already assigned */ }
  return st;
}
function verifyChain(chain) {
  for (let i = 0; i < chain.length; i++) {
    const b = chain[i];
    const expectedPrev = i === 0 ? ZERO_HASH : chain[i - 1].hash;
    if (!b || b.prevHash !== expectedPrev) return { ok: false, brokenIndex: i };
    if (b.hash !== blockHash(b)) return { ok: false, brokenIndex: i };
  }
  return { ok: true, brokenIndex: null };
}

let state = null;
let crashed = false;
const tentative = new Map(); // hash -> candidate block (replicated, not yet committed)
let mutex = Promise.resolve();
function withLock(fn) {
  const result = mutex.then(fn, fn);
  mutex = result.then(() => {}, () => {});
  return result;
}

function tip() { return state.chain[state.chain.length - 1]; }
function height() { return state.chain.length - 1; }
function isLeader() { return NODE_ID === state.leaderId; }
function peersToContact() {
  return state.allowedPeers.filter((id) => id !== NODE_ID && PEERS.has(id));
}
function applyCommittedBlock(block) {
  const b = clone(block);
  state.chain.push(b);
  (b.txs || []).forEach((tx) => {
    applyTx(state.balances, tx);
    if (tx.idempotencyKey) state.appliedKeys[tx.idempotencyKey] = { index: b.index, hash: b.hash };
  });
  state.pending = state.pending.filter((tx) => !(b.txs || []).some((t) => t.idempotencyKey === tx.idempotencyKey));
  tentative.delete(b.hash);
  save();
}
function blockShapeOk(b) {
  return b && typeof b === 'object'
    && Number.isInteger(b.index) && typeof b.prevHash === 'string' && b.prevHash.length === 64
    && typeof b.hash === 'string' && b.hash.length === 64
    && typeof b.term === 'number' && Array.isArray(b.txs) && typeof b.ts === 'number';
}
// Returns {ok:true} | {needSync:true,height} | {error:'bad_hash'|'fork'}
function validateAgainstTip(b) {
  if (!blockShapeOk(b)) return { error: 'bad_block' };
  if (blockHash(b) !== b.hash) return { error: 'bad_hash' };
  const existing = state.chain[b.index];
  if (existing) {
    if (existing.hash === b.hash) return { ok: true, duplicate: true };
    return { error: 'fork', needSync: true, height: height() };
  }
  if (b.prevHash !== tip().hash || b.index !== tip().index + 1) {
    return { needSync: true, height: height() };
  }
  return { ok: true };
}

// ---------- peer HTTP (core http only) ----------
function peerRequest(peerId, method, pathname, bodyObj, timeoutMs) {
  return new Promise((resolve, reject) => {
    const base = PEERS.get(peerId);
    if (!base) return reject(new Error('unknown peer ' + peerId));
    let url;
    try { url = new URL(pathname, base); } catch (e) { return reject(e); }
    const payload = bodyObj === undefined ? null : JSON.stringify(bodyObj);
    const req = http.request({
      hostname: url.hostname, port: url.port, path: url.pathname + url.search, method,
      timeout: timeoutMs || REPLICATION_TIMEOUT_MS,
      headers: payload ? { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(payload) } : {},
    }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => {
        const text = Buffer.concat(chunks).toString('utf8');
        let parsed = text;
        try { parsed = JSON.parse(text); } catch (e) { /* keep text */ }
        resolve({ status: res.statusCode, body: parsed });
      });
    });
    req.on('timeout', () => req.destroy(new Error('timeout')));
    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
}

// ---------- replication / catch-up (internal; callers hold the lock) ----------
async function pushMissingToPeer(peerId) {
  if (!state.allowedPeers.includes(peerId)) return;
  let st;
  try { st = await peerRequest(peerId, 'GET', '/state', undefined, REPLICATION_TIMEOUT_MS); }
  catch (e) { return; }
  if (!st.body || st.body.crashed || typeof st.body.height !== 'number') return;
  if (st.body.height >= height()) return;
  for (let idx = st.body.height + 1; idx <= height(); idx++) {
    try {
      const r = await peerRequest(peerId, 'POST', '/commit', { block: clone(state.chain[idx]), fromNode: NODE_ID }, REPLICATION_TIMEOUT_MS);
      if (!r.body || !r.body.ok) break;
    } catch (e) { break; }
  }
}
async function pullFromLeader() {
  if (isLeader()) return;
  const leaderId = state.leaderId;
  if (!leaderId || !state.allowedPeers.includes(leaderId) || !PEERS.has(leaderId)) return;
  let st;
  try { st = await peerRequest(leaderId, 'GET', '/state', undefined, REPLICATION_TIMEOUT_MS); }
  catch (e) { return; }
  if (!st.body || st.body.crashed || typeof st.body.height !== 'number') return;
  if (st.body.height <= height()) return;
  let blocksRes;
  try { blocksRes = await peerRequest(leaderId, 'GET', '/blocks', undefined, REPLICATION_TIMEOUT_MS); }
  catch (e) { return; }
  const incoming = blocksRes.body && Array.isArray(blocksRes.body.chain) ? blocksRes.body.chain : [];
  for (const b of incoming) {
    if (b.index <= height()) {
      if (state.chain[b.index] && state.chain[b.index].hash === b.hash) continue;
      break; // divergent at/below our tip — refuse
    }
    const v = validateAgainstTip(b);
    if (!v.ok) break;
    applyCommittedBlock(b);
  }
}
async function catchUpAllInternal() {
  for (const id of peersToContact()) { try { await pushMissingToPeer(id); } catch (e) { /* ignore */ } }
  try { await pullFromLeader(); } catch (e) { /* ignore */ }
}
function triggerCatchUp() {
  const p = withLock(async () => { if (!crashed) await catchUpAllInternal(); });
  p.catch(() => {});
}
// Attempt to seal one pending tx. Caller must hold the lock.
async function attemptSeal(tx) {
  if (state.appliedKeys[tx.idempotencyKey]) return { duplicate: true };
  if (!state.pending.some((t) => t.idempotencyKey === tx.idempotencyKey)) {
    state.pending.push(clone(tx)); save();
  }
  // Bring lagging allowed peers to current tip first, so a healed peer can ack.
  for (const id of peersToContact()) { try { await pushMissingToPeer(id); } catch (e) { /* ignore */ } }
  const candidate = makeBlock(state.chain.length, tip().hash, state.term, [clone(tx)], tx.ts || Date.now());
  const targets = peersToContact();
  let acks = 1; // leader itself
  const results = await Promise.allSettled(targets.map(async (id) => {
    const r = await peerRequest(id, 'POST', '/replicate', { block: clone(candidate), fromNode: NODE_ID }, REPLICATION_TIMEOUT_MS);
    if (r.status === 200 && r.body && r.body.ok) return id;
    throw new Error('no-ack');
  }));
  acks += results.filter((r) => r.status === 'fulfilled').length;
  if (acks >= MAJORITY) {
    applyCommittedBlock(candidate);
    await Promise.allSettled(targets.map((id) =>
      peerRequest(id, 'POST', '/commit', { block: clone(candidate), fromNode: NODE_ID }, REPLICATION_TIMEOUT_MS)));
    return { committed: true, block: candidate };
  }
  return { pending: true };
}

setInterval(() => {
  if (crashed) return;
  const p = withLock(async () => {
    if (crashed) return;
    await catchUpAllInternal();
    if (isLeader() && state.pending.length) {
      for (const tx of clone(state.pending)) {
        try { await attemptSeal(tx); } catch (e) { /* keep pending */ }
      }
    }
  });
  p.catch(() => {});
}, RETRY_INTERVAL_MS);

// ---------- HTTP helpers ----------
function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) });
  res.end(body);
}
function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size > 1024 * 1024) { reject(Object.assign(new Error('body_too_large'), { status: 413 })); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}
const MIME = { '.html': 'text/html; charset=utf-8', '.css': 'text/css; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.json': 'application/json', '.png': 'image/png' };
function serveStatic(pathname, res) {
  let rel = null;
  if (pathname === '/' || pathname === '/index.html') rel = 'index.html';
  else if (pathname === '/app.js') rel = 'app.js';
  else if (pathname === '/styles.css') rel = 'styles.css';
  else if (pathname === '/simulator' || pathname === '/simulator/') rel = 'simulator/index.html';
  else if (pathname.startsWith('/simulator/')) rel = pathname.slice(1);
  else return sendJson(res, 404, { error: 'not_found' });
  const parts = rel.split('/');
  if (parts.some((p) => p.startsWith('.') || p === 'data' || p === 'server')) return sendJson(res, 404, { error: 'not_found' });
  const full = path.resolve(ROOT_DIR, rel);
  if (full !== ROOT_DIR && !full.startsWith(ROOT_DIR + path.sep)) return sendJson(res, 404, { error: 'not_found' });
  fs.readFile(full, (err, data) => {
    if (err) return sendJson(res, 404, { error: 'not_found' });
    const type = MIME[path.extname(full)] || 'application/octet-stream';
    res.writeHead(200, { 'Content-Type': type, 'Content-Length': data.length });
    res.end(data);
  });
}
function stateView() {
  const txs = [];
  state.chain.forEach((block) => {
    if (block.index === 0) return;
    (block.txs || []).forEach((tx) => txs.push(Object.assign({}, tx, { blockIndex: block.index, blockHash: block.hash })));
  });
  return {
    nodeId: NODE_ID, leaderId: state.leaderId, term: state.term, crashed: false,
    allowedPeers: clone(state.allowedPeers), height: height(), tipHash: tip().hash,
    balances: clone(state.balances), txs, pending: clone(state.pending),
    counters: clone(state.counters), appliedKeyCount: Object.keys(state.appliedKeys).length,
    genesisHash: state.genesisHash, port: PORT,
  };
}
function effectiveBalances() {
  const b = Object.assign({}, state.balances);
  state.pending.forEach((tx) => applyTx(b, tx));
  return b;
}

async function handle(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }

  let pathname = '/';
  try { pathname = decodeURIComponent(new URL(req.url, 'http://localhost').pathname); }
  catch (e) { return sendJson(res, 400, { error: 'bad_url' }); }

  let body = {};
  if (req.method === 'POST') {
    let raw;
    try { raw = await readBody(req); }
    catch (e) { return sendJson(res, e.status || 400, { error: e.message || 'bad_body' }); }
    if (raw && raw.trim()) {
      try { body = JSON.parse(raw); } catch (e) { return sendJson(res, 400, { error: 'invalid_json' }); }
      if (!body || typeof body !== 'object' || Array.isArray(body)) return sendJson(res, 400, { error: 'invalid_body' });
    }
  }

  const isState = req.method === 'GET' && pathname === '/state';
  const isRestart = req.method === 'POST' && pathname === '/admin/restart';
  if (crashed && !isState && !isRestart) return sendJson(res, 503, { error: 'crashed', crashed: true, nodeId: NODE_ID });

  try {
    // ---- read endpoints ----
    if (req.method === 'GET' && pathname === '/state') {
      if (crashed) return sendJson(res, 200, { nodeId: NODE_ID, leaderId: state.leaderId, term: state.term, crashed: true, allowedPeers: clone(state.allowedPeers), height: height(), tipHash: tip().hash });
      return sendJson(res, 200, stateView());
    }
    if (req.method === 'GET' && pathname === '/verify') {
      const v = verifyChain(state.chain);
      return sendJson(res, 200, { ok: v.ok, brokenIndex: v.brokenIndex, nodeId: NODE_ID, height: height() });
    }
    if (req.method === 'GET' && pathname === '/blocks') {
      return sendJson(res, 200, { nodeId: NODE_ID, chain: clone(state.chain), height: height(), tipHash: tip().hash });
    }

    // ---- POST /tx (leader only) ----
    if (req.method === 'POST' && pathname === '/tx') {
      if (!isLeader()) return sendJson(res, 409, { error: 'not_leader', leaderId: state.leaderId, nodeId: NODE_ID });
      const key = typeof body.idempotencyKey === 'string' ? body.idempotencyKey.trim() : '';
      const from = body.from; const to = body.to;
      const asset = body.asset === undefined ? 'INR' : body.asset;
      let amount = body.amount;
      if (!key || key.length > 128) return sendJson(res, 400, { error: 'invalid_idempotencyKey' });
      if (!ACCOUNTS.includes(from) || !ACCOUNTS.includes(to)) return sendJson(res, 400, { error: 'invalid_account' });
      if (from === to) return sendJson(res, 400, { error: 'same_account' });
      if (asset !== 'INR' && asset !== 'USD') return sendJson(res, 400, { error: 'invalid_asset' });
      if (typeof amount !== 'number' || !Number.isFinite(amount) || amount <= 0) return sendJson(res, 400, { error: 'invalid_amount' });
      amount = round2(amount);
      if (amount <= 0) return sendJson(res, 400, { error: 'invalid_amount' });
      // Duplicate check first: NO new block, no balance effect.
      if (state.appliedKeys[key] || state.pending.some((t) => t.idempotencyKey === key)) {
        state.counters.duplicatesDetected += 1;
        save();
        return sendJson(res, 200, { duplicate: true, idempotencyKey: key, counters: clone(state.counters) });
      }
      const eff = effectiveBalances();
      if ((eff[balanceKey(from, asset)] || 0) < amount) return sendJson(res, 400, { error: 'insufficient_funds' });
      const tx = { idempotencyKey: key, from, to, amount, asset, ts: Date.now() };
      state.pending.push(tx);
      state.counters.processed += 1;
      save();
      const outcome = await withLock(() => attemptSeal(tx));
      if (outcome.duplicate) {
        return sendJson(res, 200, { duplicate: true, idempotencyKey: key, counters: clone(state.counters) });
      }
      if (outcome.committed) {
        return sendJson(res, 200, { ok: true, committed: true, duplicate: false, block: outcome.block, height: height(), balances: clone(state.balances) });
      }
      return sendJson(res, 202, { pending: true, committed: false, tx, height: height() });
    }

    // ---- replication ----
    if (req.method === 'POST' && pathname === '/replicate') {
      const fromNode = body.fromNode;
      if (fromNode && !state.allowedPeers.includes(fromNode)) return sendJson(res, 403, { error: 'partitioned', fromNode });
      const v = validateAgainstTip(body.block);
      if (v.error === 'bad_hash' || v.error === 'bad_block') return sendJson(res, 400, { error: v.error });
      if (v.needSync) return sendJson(res, 200, { needSync: true, height: height() });
      if (v.duplicate) return sendJson(res, 200, { ok: true, duplicate: true });
      tentative.set(body.block.hash, clone(body.block)); // stored, NOT applied
      return sendJson(res, 200, { ok: true });
    }
    if (req.method === 'POST' && pathname === '/commit') {
      const fromNode = body.fromNode;
      if (fromNode && !state.allowedPeers.includes(fromNode)) return sendJson(res, 403, { error: 'partitioned', fromNode });
      const v = validateAgainstTip(body.block);
      if (v.error === 'bad_hash' || v.error === 'bad_block') return sendJson(res, 400, { error: v.error });
      if (v.duplicate) return sendJson(res, 200, { ok: true, duplicate: true, height: height() }); // idempotent no-op
      if (v.needSync) return sendJson(res, 409, { needSync: true, height: height(), error: v.error || 'need_sync' });
      applyCommittedBlock(body.block);
      return sendJson(res, 200, { ok: true, committed: true, height: height() });
    }

    // ---- admin (demo control plane) ----
    if (req.method === 'POST' && pathname === '/admin/partition') {
      const groups = body.groups;
      if (!Array.isArray(groups) || !groups.every((g) => Array.isArray(g) && g.every((x) => typeof x === 'string'))) {
        return sendJson(res, 400, { error: 'invalid_groups' });
      }
      const own = groups.find((g) => g.includes(NODE_ID));
      if (!own) return sendJson(res, 400, { error: 'node_not_in_groups' });
      state.allowedPeers = own.slice();
      save();
      triggerCatchUp();
      return sendJson(res, 200, { ok: true, nodeId: NODE_ID, allowedPeers: clone(state.allowedPeers) });
    }
    if (req.method === 'POST' && pathname === '/admin/crash') {
      crashed = true;
      tentative.clear();
      return sendJson(res, 200, { ok: true, crashed: true, nodeId: NODE_ID });
    }
    if (req.method === 'POST' && pathname === '/admin/restart') {
      crashed = false;
      tentative.clear();
      state = loadFromDisk();
      const v = verifyChain(state.chain);
      triggerCatchUp();
      return sendJson(res, 200, { ok: true, crashed: false, nodeId: NODE_ID, height: height(), verifyOk: v.ok, brokenIndex: v.brokenIndex, balances: clone(state.balances) });
    }
    if (req.method === 'POST' && pathname === '/admin/set-leader') {
      if (typeof body.leaderId !== 'string' || !body.leaderId.trim()) return sendJson(res, 400, { error: 'invalid_leaderId' });
      const requested = typeof body.term === 'number' && Number.isFinite(body.term) ? body.term : 0;
      state.leaderId = body.leaderId.trim();
      state.term = Math.max(state.term + 1, requested);
      save();
      triggerCatchUp();
      return sendJson(res, 200, { ok: true, leaderId: state.leaderId, term: state.term, nodeId: NODE_ID });
    }
    if (req.method === 'POST' && pathname === '/admin/tamper') {
      const idx = body.blockIndex;
      const amt = body.amount;
      if (!Number.isInteger(idx) || idx < 0 || idx >= state.chain.length) return sendJson(res, 400, { error: 'invalid_blockIndex' });
      if (typeof amt !== 'number' || !Number.isFinite(amt) || amt <= 0) return sendJson(res, 400, { error: 'invalid_amount' });
      const block = state.chain[idx];
      if (!block.txs || !block.txs.length) return sendJson(res, 400, { error: 'block_has_no_tx' });
      block.txs[0].amount = amt; // DEMO ONLY: intentionally no rehash
      save();
      return sendJson(res, 200, { ok: true, blockIndex: idx, amount: amt, nodeId: NODE_ID });
    }
    if (req.method === 'POST' && pathname === '/admin/reset') {
      state = freshState();
      tentative.clear();
      save();
      return sendJson(res, 200, { ok: true, nodeId: NODE_ID, height: height(), balances: clone(state.balances) });
    }

    if (req.method === 'GET') return serveStatic(pathname, res);
    return sendJson(res, 404, { error: 'not_found' });
  } catch (e) {
    console.error('handler error:', e && e.stack || e);
    if (!res.headersSent) return sendJson(res, 500, { error: 'internal_error' });
    try { res.end(); } catch (err) { /* ignore */ }
  }
}

// ---------- boot ----------
fs.mkdirSync(DATA_DIR, { recursive: true });
state = loadFromDisk();
const bootVerify = verifyChain(state.chain);
console.log('SettleChain node ' + NODE_ID + ' listening on port ' + PORT + ' data=' + DATA_DIR
  + ' leader=' + state.leaderId + ' term=' + state.term + ' height=' + height()
  + ' chainVerify=' + (bootVerify.ok ? 'ok' : 'BROKEN@' + bootVerify.brokenIndex));
const server = http.createServer((req, res) => { handle(req, res).catch((e) => { try { sendJson(res, 500, { error: 'internal_error' }); } catch (err) { /* ignore */ } }); });
server.on('error', (e) => console.error('server error:', e.message));
server.listen(PORT, () => console.log('  dashboard: http://127.0.0.1:' + PORT + '/'));
setTimeout(() => { const p = withLock(async () => { if (!crashed) await catchUpAllInternal(); }); p.catch(() => {}); }, 500);
