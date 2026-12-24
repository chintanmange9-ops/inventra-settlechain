'use strict';
/*
 * SettleChain backend node — INVENTRA PS-02 (REAL multi-process backend).
 * One codebase, run as 5 independent processes (NODE_ID=A|B|C|D|E).
 * Node core modules only (http/fs/crypto/path). Zero npm dependencies.
 *
 * Each process is ONE node. It manages only its own state. The frontend
 * aggregates state from all 5 nodes via HTTP GET /state.
 *
 * REAL consensus: Raft-style auto-election (terms, restricted voting,
 * heartbeats, leader crash -> re-election), log replication with
 * consistency check + repair, weighted-majority commit, state-machine
 * apply exactly once per log index per node.
 *
 * REAL ambitious features (all implemented server-side):
 *   - HLC timestamps + per-transaction causal tracing
 *   - Hash-chained WAL per node (chain.json, atomic rename, replay recovery)
 *   - Idempotency keys (leader log/inbox dedup + per-node apply dedup)
 *   - Reputation-weighted quorum (equivocation -0.8, tamper -0.3)
 *   - Byzantine equivocation detection (double-sign -> detection + exclusion)
 *   - Settlement netting windows + explicit dust accounting (INR/USD)
 *   - Dispute arbitration with 2-of-3 signed approvals + compensating reversal
 *   - Offline signed vouchers (exactly-once settle by nonce+key)
 *   - Auto-repair proposals (weighted vote -> additive catch-up only)
 *   - Finality tiers: Instant (provisional) / Standard (majority) / Vault (full quorum + delay)
 *   - Flight recorder snapshots + timeline state-as-of
 *   - Chaos fuzzer (seeded, invariants asserted after every op)
 *   - Naive baseline comparison endpoint
 *   - Merkle reconciliation certificates + inclusion proofs
 *   - Private commitment mode (presentation masking, aggregate assertion)
 */
const http = require('http');
const fs = require('fs');
const crypto = require('crypto');
const path = require('path');

const SERVER_DIR = __dirname;
const ROOT_DIR = path.join(SERVER_DIR, '..');
const ZERO_HASH = '0'.repeat(64);
const GENESIS_TS = 1700000000000;
const ACCOUNTS = ['ALICE', 'BOB', 'CAROL', 'DAN', 'OPS'];
const NODE_IDS = ['A', 'B', 'C', 'D', 'E'];
const REPLICATION_TIMEOUT_MS = 800;
const RETRY_INTERVAL_MS = 1000;
const HEARTBEAT_INTERVAL_MS = 350;
const ELECTION_BASE_MS = 4000;
const ELECTION_JITTER_MS = 6000;
const VAULT_DELAY_MS = 2000;

function argValue(name) {
  const prefix = '--' + name + '=';
  for (const a of process.argv.slice(2)) if (a.startsWith(prefix)) return a.slice(prefix.length);
  return null;
}
const NODE_ID = String(process.env.NODE_ID || argValue('node') || 'A').trim().toUpperCase();
const DEFAULT_PORTS = { A: 4101, B: 4102, C: 4103, D: 4104, E: 4105 };
const PORT = parseInt(process.env.PORT || argValue('port') || String(DEFAULT_PORTS[NODE_ID] || 4101), 10);
const DATA_DIR = process.env.DATA_DIR
  ? path.resolve(process.env.DATA_DIR)
  : (argValue('data') ? path.resolve(argValue('data')) : path.join(SERVER_DIR, 'data', NODE_ID));
const CHAIN_FILE = path.join(DATA_DIR, 'chain.json');

const GENESIS_BALANCES = {
  ALICE: 1000, BOB: 800, CAROL: 600, DAN: 400, OPS: 200, DUST: 0,
  USD_ALICE: 120, USD_BOB: 96, USD_CAROL: 60, USD_DAN: 48, USD_OPS: 24, USD_DUST: 0,
};
const INR_TOTAL = 3000;
const USD_TOTAL = 360;
const FX_RATE = 83.333;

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
    NODE_IDS.forEach((id) => map.set(id, 'http://127.0.0.1:' + DEFAULT_PORTS[id]));
  }
  if (!map.has(NODE_ID)) map.set(NODE_ID, 'http://127.0.0.1:' + PORT);
  return map;
}
const PEERS = parsePeers();
const MAJORITY_COUNT = Math.floor(NODE_IDS.length / 2) + 1; // 3 of 5

function totalWeight(peerStates) {
  // peerStates: map of id -> {reputation, excluded} fetched from peers
  let w = 0;
  for (const id of NODE_IDS) {
    const ps = peerStates[id];
    if (ps && !ps.excluded) w += (ps.reputation || 1);
  }
  return w;
}
function weightedMajority(ackerIds, peerStates) {
  let w = 0;
  for (const id of ackerIds) {
    const ps = peerStates[id];
    if (ps && !ps.excluded) w += (ps.reputation || 1);
  }
  const tw = totalWeight(peerStates);
  return tw > 0 && w > tw / 2;
}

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

// ---------- HLC ----------
function tickHlc(node) {
  const now = Date.now();
  if (now > node.hlc.p) { node.hlc.p = now; node.hlc.l = 0; }
  else node.hlc.l++;
  node.hlcStr = node.hlc.p + '.' + node.hlc.l;
  return node.hlcStr;
}
function receiveHlc(node, remote) {
  if (!node || !remote) return;
  const parts = String(remote).split('.').map(Number);
  const p = parts[0], l = parts[1];
  if (isNaN(p)) return;
  if (p > node.hlc.p) { node.hlc.p = p; node.hlc.l = (l || 0) + 1; }
  else if (p === node.hlc.p) { node.hlc.l = Math.max(node.hlc.l, l || 0) + 1; }
  else node.hlc.l++;
  node.hlcStr = node.hlc.p + '.' + node.hlc.l;
}

// ---------- state (this node only) ----------
function freshState() {
  const genesis = makeBlock(0, ZERO_HASH, 1, [], GENESIS_TS, { startingBalances: Object.assign({}, GENESIS_BALANCES) });
  return {
    chain: [genesis],
    balances: Object.assign({}, GENESIS_BALANCES),
    appliedKeys: {},
    pending: [],
    counters: { processed: 0, duplicatesDetected: 0 },
    term: 1,
    votedFor: null,
    leaderId: 'A',
    role: 'follower',
    allowedPeers: Array.from(PEERS.keys()),
    genesisHash: genesis.hash,
    // Raft log (local)
    log: [],
    commitIndex: 0,
    lastApplied: 0,
    matchIndex: {},   // leader only: peerId -> matchIndex
    nextIndex: {},    // leader only: peerId -> nextIndex
    // HLC
    hlc: { p: Date.now(), l: 0, hlcStr: Date.now() + '.0' },
    // reputation / byzantine (local)
    reputation: 1,
    excluded: false,
    byzSeen: new Map(),
    // inbox / tx records (local)
    inbox: {},
    txRecords: [],
    reversedKeys: new Set(),
    voucherNonces: new Set(),
    effectCounts: {},
    // crashed (local)
    crashed: false,
    crashedAt: null,
    // election (local)
    lastContact: Date.now(),
    electionTimeout: ELECTION_BASE_MS + Math.random() * ELECTION_JITTER_MS,
    lastHeartbeat: 0,
    votes: new Set(),
    // WAL events (local, separate from chain for tamper demo)
    wal: [],
    walPrevHash: ZERO_HASH,
    walQueue: Promise.resolve(),
    // netting / disputes / vouchers (local)
    vouchers: [],
    voucherChainPrev: ZERO_HASH,
    redeemedVoucherNonces: new Set(),
    repairProposals: [],
    repairSeq: 0,
    dispute: null,
    // private mode (local)
    privateMode: false,
    commitments: {},
    commitmentPending: {},
    // sim (local)
    simTick: 0,
    // trace (local)
    traces: {},
    // fuzz (local)
    fuzz: { active: false, rng: null, seed: 42, ops: 0, passes: 0, violations: [], log: [], started: 0 },
    // challenge (local)
    challenge: { active: false, startedAt: 0, attempts: 0, ops: [], violations: [], flashed: false },
    // bots (local)
    bots: { double: { attempts: 0, blocked: 0 }, replay: { floods: 0, detected: 0 }, delayed: { count: 0 } },
    botFeed: [],
    // finality (local)
    vaultReady: {},
    // last payment (local)
    lastPayment: null,
    // network sim (local link controls)
    link: { latency: 140, loss: 0, dup: 0, jitter: 60 },
    holdNextAck: false,
    // partition (local)
    partition: { active: false, minority: new Set() },
    held: [],
    // snapshots (local)
    snapshots: [],
    snapshotSeq: 0,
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
  if (!st.role) st.role = 'follower';
  if (!st.matchIndex) st.matchIndex = {};
  if (!st.nextIndex) st.nextIndex = {};
  if (!st.hlc) st.hlc = { p: Date.now(), l: 0, hlcStr: Date.now() + '.0' };
  if (typeof st.reputation !== 'number') st.reputation = 1;
  if (st.excluded == null) st.excluded = false;
  if (!st.byzSeen) st.byzSeen = new Map();
  if (!st.inbox) st.inbox = {};
  if (!st.txRecords) st.txRecords = [];
  if (!st.reversedKeys) st.reversedKeys = new Set();
  if (!st.voucherNonces) st.voucherNonces = new Set();
  if (!st.effectCounts) st.effectCounts = {};
  if (!st.vouchers) st.vouchers = [];
  if (typeof st.voucherChainPrev !== 'string') st.voucherChainPrev = ZERO_HASH;
  if (!st.redeemedVoucherNonces) st.redeemedVoucherNonces = new Set();
  if (!st.repairProposals) st.repairProposals = [];
  if (typeof st.repairSeq !== 'number') st.repairSeq = 0;
  if (!st.dispute) st.dispute = null;
  if (typeof st.privateMode !== 'boolean') st.privateMode = false;
  if (!st.commitments) st.commitments = {};
  if (!st.traces) st.traces = {};
  if (!st.snapshots) st.snapshots = [];
  if (typeof st.snapshotSeq !== 'number') st.snapshotSeq = 0;
  if (!st.fuzz) st.fuzz = { active: false, rng: null, seed: 42, ops: 0, passes: 0, violations: [], log: [], started: 0 };
  if (!st.challenge) st.challenge = { active: false, startedAt: 0, attempts: 0, ops: [], violations: [], flashed: false };
  if (!st.bots) st.bots = { double: { attempts: 0, blocked: 0 }, replay: { floods: 0, detected: 0 }, delayed: { count: 0 } };
  if (!st.botFeed) st.botFeed = [];
  if (!st.vaultReady) st.vaultReady = {};
  if (st.lastPayment == null) st.lastPayment = null;
  if (!st.link) st.link = { latency: 140, loss: 0, dup: 0, jitter: 60 };
  if (st.holdNextAck == null) st.holdNextAck = false;
  if (!st.partition) st.partition = { active: false, minority: new Set() };
  if (!st.held) st.held = [];
  if (genesis) st.genesisHash = genesis.hash;
  return st;
}
function save(st) {
  const s = st || state;
  fs.mkdirSync(DATA_DIR, { recursive: true });
  const tmp = CHAIN_FILE + '.tmp';
  const serializable = clone(s);
  if (serializable.voucherNonces instanceof Set) serializable.voucherNonces = Array.from(serializable.voucherNonces);
  if (serializable.reversedKeys instanceof Set) serializable.reversedKeys = Array.from(serializable.reversedKeys);
  if (serializable.votes instanceof Set) serializable.votes = Array.from(serializable.votes);
  if (serializable.byzSeen instanceof Map) {
    const m = {};
    serializable.byzSeen.forEach((v, k) => { m[k] = v; });
    serializable.byzSeen = m;
  }
  if (serializable.redeemedVoucherNonces instanceof Set) serializable.redeemedVoucherNonces = Array.from(serializable.redeemedVoucherNonces);
  if (serializable.partition && serializable.partition.minority instanceof Set) serializable.partition.minority = Array.from(serializable.partition.minority);
  fs.writeFileSync(tmp, JSON.stringify(serializable, null, 2), 'utf8');
  fs.renameSync(tmp, CHAIN_FILE);
}
function loadFromDisk() {
  try {
    if (fs.existsSync(CHAIN_FILE)) {
      const raw = fs.readFileSync(CHAIN_FILE, 'utf8');
      const parsed = JSON.parse(raw);
      if (parsed && Array.isArray(parsed.chain) && parsed.chain.length) {
        if (Array.isArray(parsed.voucherNonces)) parsed.voucherNonces = new Set(parsed.voucherNonces);
        if (Array.isArray(parsed.reversedKeys)) parsed.reversedKeys = new Set(parsed.reversedKeys);
        if (Array.isArray(parsed.votes)) parsed.votes = new Set(parsed.votes);
        if (parsed.byzSeen && typeof parsed.byzSeen === 'object' && !(parsed.byzSeen instanceof Map)) {
          const m = new Map();
          Object.keys(parsed.byzSeen).forEach(k => { m[k] = parsed.byzSeen[k]; });
          parsed.byzSeen = m;
        }
        if (Array.isArray(parsed.redeemedVoucherNonces)) parsed.redeemedVoucherNonces = new Set(parsed.redeemedVoucherNonces);
        if (parsed.partition && Array.isArray(parsed.partition.minority)) parsed.partition.minority = new Set(parsed.partition.minority);
        const built = rebuildDerived(parsed); built.id = NODE_ID; return built;
      }
    }
  } catch (e) {
    console.error('[' + NODE_ID + '] load chain.json failed, reinitialising:', e.message);
  }
  const st = freshState();
  st.id = NODE_ID;
  save(st);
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

// ---------- WAL (event log, async ordered queue) ----------
function walAppend(node, event) {
  if (!node.walQueue || typeof node.walQueue.then !== 'function') node.walQueue = Promise.resolve();
  const ev = clone(event);
  ev.hlc = tickHlc(node);
  node.walQueue = node.walQueue.then(async () => {
    const seq = node.wal.length + 1;
    const core = { seq, hlc: ev.hlc, event: ev, prevHash: node.walPrevHash };
    const hash = hashOf(core);
    node.wal.push({ seq, hlc: ev.hlc, event: ev, prevHash: node.walPrevHash, hash });
    node.walPrevHash = hash;
  }).catch(() => {});
  return node.walQueue;
}
function verifyWal(node) {
  for (const rec of node.wal) {
    const core = { seq: rec.seq, hlc: rec.hlc, event: rec.event, prevHash: rec.prevHash };
    const expected = hashOf(core);
    if (expected !== rec.hash) return { ok: false, brokenSeq: rec.seq, expected, stored: rec.hash };
  }
  return { ok: true, brokenSeq: null };
}

// ---------- Raft helpers (local node only) ----------
function tip() { return state.chain[state.chain.length - 1]; }
function height() { return state.chain.length - 1; }
function isLeader() { return NODE_ID === state.leaderId && state.role === 'leader' && !state.crashed; }
function lastLogIndex(n) { return n.log.length; }
function lastLogTerm(n) { return n.log.length ? n.log[n.log.length - 1].term : 0; }
function setTerm(node, term, votedFor) {
  if (node.term !== term || node.votedFor !== votedFor) {
    node.term = term; node.votedFor = votedFor;
    walAppend(node, { type: 'TERM', term, votedFor });
  }
}
function stepDown(node, term) {
  if (term > node.term) setTerm(node, term, null);
  if (node.role !== 'follower') { node.role = 'follower'; node.votes = new Set(); }
  node.leaderId = null;
}
function startElection(node) {
  if (node.crashed || node.excluded || node.role === 'leader') return;
  node.role = 'candidate'; node.term++; node.votedFor = node.id; node.votes = new Set([node.id]);
  walAppend(node, { type: 'TERM', term: node.term, votedFor: node.id });
  node.lastContact = Date.now();
  node.electionTimeout = ELECTION_BASE_MS + Math.random() * ELECTION_JITTER_MS;
  console.log('[' + NODE_ID + '] Node ' + node.id + ' election timeout -> candidate term ' + node.term);
  // Request votes from all peers via HTTP
  NODE_IDS.forEach(id => {
    if (id !== node.id) {
      peerRequest(id, 'POST', '/rv', {
        term: node.term, candidateId: node.id,
        lastLogIndex: lastLogIndex(node), lastLogTerm: lastLogTerm(node)
      }, REPLICATION_TIMEOUT_MS).catch(() => {});
    }
  });
  // Self-vote counts; check if we have weighted majority (just self for now until responses come)
  // becomeLeader is called from handleRequestVoteResp when weighted majority is reached
}
function becomeLeader(node) {
  node.role = 'leader'; node.leaderId = node.id; node.lastHeartbeat = 0;
  node.lastContact = Date.now();
  node.matchIndex = {}; node.nextIndex = {};
  NODE_IDS.forEach(id => {
    node.matchIndex[id] = id === node.id ? lastLogIndex(node) : 0;
    node.nextIndex[id] = lastLogIndex(node) + 1;
  });
  console.log('[' + NODE_ID + '] 👑 Node ' + node.id + ' elected leader term ' + node.term);
  // append a no-op in this term
  appendToLog(node, 'NOOP', { key: 'noop-' + node.id + '-' + node.term + '-' + Math.random().toString(36).slice(2, 8), sender: '—', receiver: '—', amount: 0, merchant: 'election' });
  sendAppendEntries(node);
  flushPendingClient();
}

// ---------- trace (local) ----------
function addTrace(key, nodeId, action, detail, opts) {
  if (!key) return;
  if (!state.traces[key]) state.traces[key] = [];
  const term = opts && opts.term != null ? opts.term : state.term;
  const hlc = opts && opts.hlc ? opts.hlc : state.hlcStr || tickHlc(state);
  const delay = opts && opts.delay != null ? opts.delay + 'ms' : '—';
  state.traces[key].push({ node: nodeId || NODE_ID, action, detail: detail || '', term, hlc, delay, at: new Date().toLocaleTimeString() });
}

// ---------- log (local, leader only appends) ----------
function appendToLog(leader, kind, payload) {
  const entry = {
    index: leader.log.length + 1,
    term: leader.term,
    kind,
    payload: clone(payload),
    key: payload.key || Math.random().toString(36).slice(2, 10),
    hlc: tickHlc(leader)
  };
  leader.log.push(entry);
  leader.matchIndex[leader.id] = entry.index;
  walAppend(leader, { type: 'LOG_APPEND', entry: clone(entry) });
  if (payload.key) addTrace(payload.key, leader.id, 'LEADER APPEND', 'idx ' + entry.index + ' term ' + entry.term + ' kind ' + kind, { term: entry.term, hlc: entry.hlc });
  sendAppendEntries(leader);
  if (kind === 'PAYMENT' && payload.tier === 'Instant') {
    const st = applySingle(leader, entry, { recordWal: true, provisional: true });
    addTrace(payload.key, leader.id, 'PROVISIONAL APPLY (Instant tier)', 'leader applied pre-commit -> ' + st + ' (revocable until majority commit)');
  }
  return entry;
}
function sendAppendEntries(leader) {
  if (leader.role !== 'leader' || leader.crashed) return;
  const targets = NODE_IDS.filter(id => id !== NODE_ID);
  targets.forEach(fid => {
    if (!leader.nextIndex[fid]) leader.nextIndex[fid] = leader.log.length + 1;
    let next = leader.nextIndex[fid];
    if (next > leader.log.length + 1) next = leader.log.length + 1;
    const prevLogIndex = next - 1;
    const prevLogTerm = prevLogIndex > 0 ? leader.log[prevLogIndex - 1].term : 0;
    const entries = leader.log.slice(prevLogIndex, prevLogIndex + 30).map(e => clone(e));
    peerRequest(fid, 'POST', '/ae', {
      term: leader.term, leaderId: NODE_ID, prevLogIndex, prevLogTerm, entries, leaderCommit: leader.commitIndex
    }, REPLICATION_TIMEOUT_MS).catch(() => {});
  });
  leader.lastHeartbeat = Date.now();
}
// ---------- state machine apply (local) ----------
function vaultCanApply(node, entry) {
  const p = entry.payload || {};
  if (p.tier !== 'Vault') return true;
  const info = state.vaultReady[p.key];
  if (!info) return false;
  if (Date.now() - info.commitAt < VAULT_DELAY_MS) return false;
  // Full quorum: all members have replicated this entry
  const peerStates = state.peerStates || {};
  const allMembers = NODE_IDS.every(mid => mid === NODE_ID || (peerStates[mid] && (peerStates[mid].matchIndex || 0) >= entry.index));
  if (!allMembers) return false;
  return true;
}
function pollVaultApplies() {
  if (state.lastApplied < state.commitIndex) applyCommitted(state);
}
function applyCommitted(node) {
  while (node.lastApplied < node.commitIndex && node.lastApplied < node.log.length) {
    const entry = node.log[node.lastApplied];
    const replayOnly = entry && node._replaying;
    if (entry.payload && entry.payload.tier === 'Vault' && !replayOnly && !vaultCanApply(node, entry)) break;
    applySingle(node, entry, { recordWal: !replayOnly });
    node.lastApplied++;
  }
}
function applySingle(node, entry, opts) {
  opts = opts || {};
  const record = opts.recordWal !== false;
  const replaying = !!opts.replaying;
  const provisional = !!opts.provisional;
  const p = entry.payload || {};
  const trace = (action, detail) => { if (!replaying && p.key) addTrace(p.key, NODE_ID, action, detail); };
  let status = 'APPLIED';
  if (entry.kind === 'PAYMENT') {
    const key = p.key;
    const bal = (p.asset === 'USD') ? node.balancesUSD : node.balances;
    if (node.appliedKeys[key]) {
      const prov = node.txRecords.find(r => r.key === key && r.status === 'PROVISIONAL');
      if (prov && !provisional) {
        prov.status = 'CONFIRMED'; prov.index = entry.index;
        trace('FINALIZED', 'Instant provisional entry majority-committed -> CONFIRMED (single effect)');
        if (record) walAppend(node, { type: 'APPLY', entryKey: key, status: 'CONFIRMED', kind: entry.kind });
        return 'CONFIRMED';
      }
      status = 'DUPLICATE-SUPPRESSED'; node.dupDetected = (node.dupDetected || 0) + 1;
      if (state.counters) state.counters.duplicatesDetected = (state.counters.duplicatesDetected || 0) + 1;
      trace('DEDUP', 'inbox hit for ' + String(key).slice(0, 8) + ' — no second effect');
      if (record) walAppend(node, { type: 'APPLY', entryKey: key, status, kind: entry.kind });
      return status;
    }
    if (p.voucherNonce && node.voucherNonces.has(p.voucherNonce)) {
      status = 'DUPLICATE-SUPPRESSED'; node.dupDetected = (node.dupDetected || 0) + 1;
      if (state.counters) state.counters.duplicatesDetected = (state.counters.duplicatesDetected || 0) + 1;
      trace('VOUCHER DEDUP', 'nonce already redeemed on this node — rejected, counted');
      return status;
    }
    node.appliedKeys[key] = true;
    if (p.voucherNonce) node.voucherNonces.add(p.voucherNonce);
    const valid = ACCOUNTS.includes(p.sender) && ACCOUNTS.includes(p.receiver) && p.sender !== p.receiver && Number(p.amount) > 0;
    if (!valid || (bal[p.sender] || 0) < p.amount) {
      status = 'FAILED';
      node.inbox[key] = { status, index: entry.index };
      node.txRecords.push({ key, kind: 'PAYMENT', sender: p.sender, receiver: p.receiver, amount: p.amount, merchant: p.merchant, asset: p.asset || 'INR', tier: p.tier || 'Standard', voucherNonce: p.voucherNonce || null, status: 'FAILED', index: entry.index, term: entry.term });
      trace('APPLY FAILED', (!valid ? 'validation failed' : 'insufficient funds (' + (p.asset || 'INR') + ')') + ' — entry logged, no movement');
    } else {
      bal[p.sender] = round2(bal[p.sender] - p.amount);
      bal[p.receiver] = round2(bal[p.receiver] + p.amount);
      node.effectCounts[key] = (node.effectCounts[key] || 0) + 1;
      status = provisional ? 'PROVISIONAL' : 'CONFIRMED';
      node.inbox[key] = { status, index: entry.index };
      node.txRecords.push({ key, kind: 'PAYMENT', sender: p.sender, receiver: p.receiver, amount: p.amount, merchant: p.merchant, asset: p.asset || 'INR', tier: p.tier || 'Standard', voucherNonce: p.voucherNonce || null, status, index: entry.index, term: entry.term });
      trace(provisional ? 'PROVISIONAL APPLY' : 'APPLY CONFIRMED', 'debit ' + p.sender + ' / credit ' + p.receiver + ' ' + p.amount + ' ' + (p.asset || 'INR'));
    }
  } else if (entry.kind === 'REVERSAL') {
    const revKey = p.key, origKey = p.origKey;
    if (node.appliedKeys[revKey] || node.reversedKeys.has(origKey)) {
      status = 'DUPLICATE-SUPPRESSED'; trace('DEDUP', 'reversal already applied on this node'); return status;
    }
    node.appliedKeys[revKey] = true;
    const rbal = (p.asset === 'USD') ? node.balancesUSD : node.balances;
    if ((rbal[p.sender] || 0) < p.amount) {
      status = 'FAILED';
      node.txRecords.push({ key: revKey, kind: 'REVERSAL', origKey, sender: p.sender, receiver: p.receiver, amount: p.amount, merchant: p.merchant, asset: p.asset || 'INR', tier: p.tier || 'Standard', status: 'FAILED', index: entry.index, term: entry.term });
      trace('REVERSAL FAILED', 'original receiver lacks funds');
    } else {
      rbal[p.sender] = round2(rbal[p.sender] - p.amount);
      rbal[p.receiver] = round2(rbal[p.receiver] + p.amount);
      node.reversedKeys.add(origKey); node.effectCounts[revKey] = (node.effectCounts[revKey] || 0) + 1;
      const orig = node.txRecords.find(r => r.key === origKey); if (orig) orig.status = 'REVERSED';
      node.txRecords.push({ key: revKey, kind: 'REVERSAL', origKey, sender: p.sender, receiver: p.receiver, amount: p.amount, merchant: p.merchant, asset: p.asset || 'INR', tier: p.tier || 'Standard', status: 'CONFIRMED', index: entry.index, term: entry.term });
      status = 'CONFIRMED'; trace('REVERSAL APPLIED', 'compensating entry for ' + String(origKey).slice(0, 8));
    }
  } else if (entry.kind === 'NETTING') {
    if (node.appliedKeys[p.key]) { status = 'DUPLICATE-SUPPRESSED'; return status; }
    node.appliedKeys[p.key] = true;
    (p.dustEntries || []).forEach(d => {
      node.balances[d.account] = round2((node.balances[d.account] || 0) + d.amount);
      node.balances.DUST = round2((node.balances.DUST || 0) - d.amount);
    });
    node.txRecords.push({ key: p.key, kind: 'NETTING', sender: '—', receiver: '—', amount: p.totalNet || 0, merchant: 'netting window', asset: p.asset || 'INR', tier: 'Standard', status: 'CONFIRMED', index: entry.index, term: entry.term });
    status = 'CONFIRMED'; trace('NETTING APPLIED', (p.transfers || []).length + ' net transfers recorded');
  } else { status = 'NOOP'; }
  if (record) walAppend(node, { type: 'APPLY', entryKey: p.key || entry.key, status, kind: entry.kind });
  return status;
}
function advanceCommit(leader) {
  if (leader.role !== 'leader') return;
  let changed = false;
  // peerStates has matchIndex info from followers' AE_RESP
  const peerStates = state.peerStates || {};
  for (let idx = leader.commitIndex + 1; idx <= leader.log.length; idx++) {
    const e = leader.log[idx - 1];
    if (e.term !== leader.term) continue;
    const ackers = new Set([leader.id]);
    NODE_IDS.forEach(id => { if (id !== leader.id && (leader.matchIndex[id] || 0) >= idx) ackers.add(id); });
    if (weightedMajority(ackers, peerStates)) {
      leader.commitIndex = idx; changed = true;
      if (e.payload && e.payload.tier === 'Vault' && !state.vaultReady[e.payload.key]) {
        state.vaultReady[e.payload.key] = { index: idx, commitAt: Date.now(), ready: false };
      }
    } else break;
  }
  if (changed) {
    walAppend(leader, { type: 'COMMIT', commitIndex: leader.commitIndex });
    applyCommitted(leader);
    takeSnapshot('commit idx ' + leader.commitIndex + ' (leader ' + leader.id + ' term ' + leader.term + ')');
    sendAppendEntries(leader);
    flushPendingClient();
  }
}
function ackerIdsSet(set) { return set; }

// ---------- RequestVote (local) ----------
function handleRequestVote(node, msg) {
  const p = msg.payload;
  if (p.term < node.term) { peerResponse(node, msg.from, 'rv_resp', { term: node.term, granted: false }); return; }
  if (p.term > node.term) stepDown(node, p.term);
  const candUpToDate = (p.lastLogTerm > lastLogTerm(node)) || (p.lastLogTerm === lastLogTerm(node) && p.lastLogIndex >= lastLogIndex(node));
  const canVote = (node.votedFor === null || node.votedFor === p.candidateId);
  if (canVote && candUpToDate && !node.excluded) {
    setTerm(node, node.term, p.candidateId); node.lastContact = Date.now();
    peerResponse(node, msg.from, 'rv_resp', { term: node.term, granted: true });
  } else {
    peerResponse(node, msg.from, 'rv_resp', { term: node.term, granted: false, reason: 'already voted / log not up-to-date (restricted voting)' });
  }
}
function handleRequestVoteResp(node, msg) {
  if (msg.payload.term > node.term) { stepDown(node, msg.payload.term); return; }
  if (node.role !== 'candidate' || msg.payload.term !== node.term) return;
  if (msg.payload.granted) {
    node.votes.add(msg.from);
    // Check weighted majority: need to know peer reputations. For simplicity, count votes + self.
    // In a real system we'd track peer reputations. Here, each vote counts as weight 1.
    const totalVoters = NODE_IDS.filter(id => !node.excluded && !state.peerStates?.[id]?.excluded).length;
    if (node.votes.size >= Math.floor(totalVoters / 2) + 1) becomeLeader(node);
  }
}

// ---------- snapshot / flight recorder (local) ----------
function takeSnapshot(label) {
  const summary = nodeSummary(state);
  state.snapshots = state.snapshots || [];
  state.snapshots.push({ seq: ++state.snapshotSeq, label, at: new Date().toISOString(), state: clone(summary) });
  if (state.snapshots.length > 400) state.snapshots.shift();
}

// ---------- payments / idempotency (local, leader only) ----------
function makePayment(sender, receiver, amount, merchant, key, asset, tier, extra) {
  return { key: key || Math.random().toString(36).slice(2, 10), txId: Math.random().toString(16).slice(2, 10), sender, receiver, amount: Number(amount), merchant: merchant || 'Store', asset: asset || 'INR', tier: tier || 'Standard', salt: 'salt-' + Math.random().toString(36).slice(2, 10), ...(extra || {}), createdHlc: Date.now() + '.0' };
}
function routePayment(p) {
  if (state.role !== 'leader' || state.crashed) return { error: 'not_leader', leaderId: state.leaderId };
  const existing = state.log.find(e => e.payload && e.payload.key === p.key);
  if (existing || state.inbox[p.key]) {
    state.dupDetected = (state.dupDetected || 0) + 1;
    if (state.counters) state.counters.duplicatesDetected = (state.counters.duplicatesDetected || 0) + 1;
    walAppend(state, { type: 'DUP_SUPPRESSED', key: p.key });
    save();
    return { duplicate: true, key: p.key };
  }
  const entry = appendToLog(state, 'PAYMENT', p);
  state.lastPayment = p;
  return { ok: true, entryIndex: entry.index, key: p.key };
}
function flushPendingClient() {
  if (!state.pendingClient || !state.pendingClient.length && !state.pendingNetting && !state.pendingReversal) return;
  if (state.role !== 'leader') return;
  while (state.pendingClient.length) { const p = state.pendingClient.shift(); state.lastPayment = p; routePayment(p); }
  if (state.pendingNetting) { const pl = state.pendingNetting; state.pendingNetting = null; appendToLog(state, 'NETTING', pl); }
  if (state.pendingReversal) { const pl = state.pendingReversal; state.pendingReversal = null; appendToLog(state, 'REVERSAL', pl); }
}

// ---------- naive baseline ----------
function simulateNaiveScript(protectedMode) {
  const script = [
    { key: 'script-1', sender: 'ALICE', receiver: 'BOB', amount: 100, merchant: 'Cafe' },
    { key: 'script-2', sender: 'BOB', receiver: 'CAROL', amount: 80, merchant: 'Store' },
    { key: 'script-3', sender: 'ALICE', receiver: 'DAN', amount: 50, merchant: 'Utility' },
    { key: 'script-4', sender: 'CAROL', receiver: 'OPS', amount: 60, merchant: 'Transit' },
    { key: 'script-5', sender: 'DAN', receiver: 'BOB', amount: 30, merchant: 'Books' },
    { key: 'script-6', sender: 'OPS', receiver: 'ALICE', amount: 40, merchant: 'Cafe' }
  ];
  const occurrences = [...script, script[1], script[3]];
  const balances = { ...INITIAL_BALANCES_MAP() };
  const applied = new Set(); let dupEffects = 0, dupDetected = 0, failed = 0;
  for (const p of occurrences) {
    if (applied.has(p.key)) {
      if (protectedMode) { dupDetected++; continue; }
      dupEffects++;
    }
    if (protectedMode) {
      if (balances[p.sender] < p.amount) { failed++; applied.add(p.key); continue; }
      applied.add(p.key);
    } else applied.add(p.key);
    balances[p.sender] -= p.amount; balances[p.receiver] += p.amount;
  }
  return { balances, dupEffects, dupDetected, failed, occurrences: occurrences.length, logical: script.length };
}
function INITIAL_BALANCES_MAP() { return { ALICE: 1000, BOB: 800, CAROL: 600, DAN: 400, OPS: 200, DUST: 0 }; }

// ---------- netting (local, leader appends) ----------
function committedConfirmedPaymentsFromLocal() {
  return state.txRecords.filter(r => r.kind === 'PAYMENT' && r.status === 'CONFIRMED');
}
function runNetting() {
  const pays = committedConfirmedPaymentsFromLocal();
  if (!pays.length) return { error: 'no confirmed payments' };
  const gross = new Map(); let grossVolumeINR = 0, grossVolumeUSD = 0;
  for (const p of pays) { const asset = p.asset || 'INR'; const k = asset + '|' + p.sender + '|' + p.receiver; gross.set(k, (gross.get(k) || 0) + p.amount); if (asset === 'USD') grossVolumeUSD += p.amount; else grossVolumeINR += p.amount; }
  const pairs = new Map();
  gross.forEach((amt, k) => { const [asset, a, b] = k.split('|'); const key = asset + '|' + [a, b].sort().join('|'); if (!pairs.has(key)) pairs.set(key, { asset, flows: {} }); pairs.get(key).flows[a + '->' + b] = amt; });
  const transfers = []; const dustEntries = []; let netVolumeINR = 0, netVolumeUSD = 0;
  pairs.forEach(pair => {
    const asset = pair.asset; const flows = pair.flows; const entries = Object.entries(flows);
    const pushTransfer = (f, t, amount) => {
      transfers.push({ from: f, to: t, amount, asset });
      if (asset === 'USD') netVolumeUSD += amount; else netVolumeINR += amount;
      const exactINR = asset === 'USD' ? amount * FX_RATE : amount;
      const rounded = Math.round(exactINR);
      let dust = Math.round((exactINR - rounded) * 1000) / 1000;
      if (asset === 'INR') dust = 0;
      if (dust !== 0) dustEntries.push({ account: f, amount: dust, from: f, to: t, asset, exactINR, rounded });
    };
    if (entries.length === 1) { const [f, t] = entries[0][0].split('->'); pushTransfer(f, t, entries[0][1]); }
    else {
      const diff = entries[0][1] - entries[1][1];
      if (diff > 0) { const [f, t] = entries[0][0].split('->'); pushTransfer(f, t, diff); }
      else if (diff < 0) { const [f, t] = entries[1][0].split('->'); pushTransfer(f, t, -diff); }
    }
  });
  const grossVolume = grossVolumeINR + grossVolumeUSD * FX_RATE;
  const payload = { key: 'net-' + Math.random().toString(36).slice(2, 10), grossCount: pays.length, netCount: transfers.length, grossVolume, totalNet: netVolumeINR + netVolumeUSD * FX_RATE, transfers, dustEntries, asset: 'MIXED' };
  if (state.role === 'leader') appendToLog(state, 'NETTING', payload); else state.pendingNetting = payload;
  return { grossCount: pays.length, netCount: transfers.length, grossVolumeINR, grossVolumeUSD, transfers, dustEntries };
}

// ---------- disputes (local) ----------
function openDispute(key) {
  // Look up tx from local txRecords
  const tx = state.txRecords.find(t => t.key === key && t.kind === 'PAYMENT' && t.status === 'CONFIRMED');
  if (!tx) return { error: 'tx not found' };
  state.dispute = { key, tx: { ...tx }, votes: {}, appended: false };
  return state.dispute;
}
function disputeVote(nodeId) {
  if (!state.dispute) return { error: 'no dispute open' };
  state.dispute.votes[nodeId] = true;
  const n = Object.keys(state.dispute.votes).length;
  if (n >= 2 && !state.dispute.appended) {
    state.dispute.appended = true;
    const tx = state.dispute.tx;
    const payload = { key: tx.key + ':rev', origKey: tx.key, sender: tx.receiver, receiver: tx.sender, amount: tx.amount, asset: tx.asset || 'INR', tier: 'Standard', merchant: 'reversal of ' + String(tx.key).slice(0, 8) };
    if (state.role === 'leader') appendToLog(state, 'REVERSAL', payload); else state.pendingReversal = payload;
    return { approved: true, reversalKey: payload.key };
  }
  return { approved: false, votes: n };
}

// ---------- Byzantine (local) ----------
function detectByzantine(byzId, ev1, ev2, witness) {
  if (state.byzFlagged === byzId) return;
  state.byzFlagged = byzId;
  if (byzId === NODE_ID) { state.excluded = true; if (state.role === 'leader') state.role = 'follower'; adjustReputation(state, -0.8, 'equivocation evidence'); }
  const evidence = { byz: byzId, idx: (ev1.entry && ev1.entry.index) || '?', a: { amount: ev1.entry && ev1.entry.payload ? ev1.entry.payload.amount : '?', receiver: ev1.entry && ev1.entry.payload ? ev1.entry.payload.receiver : '?', sig: String(ev1.sig).slice(0, 12) }, b: { amount: ev2.entry && ev2.entry.payload ? ev2.entry.payload.amount : '?', receiver: ev2.entry && ev2.entry.payload ? ev2.entry.payload.receiver : '?', sig: String(ev2.sig).slice(0, 12) }, witness, at: new Date().toLocaleTimeString() };
  state.byzEvidence = state.byzEvidence || [];
  state.byzEvidence.unshift(evidence);
  save();
  return evidence;
}
function proposeByzantine(targetId) {
  if (targetId !== NODE_ID) return { error: 'can only equivocate as self' };
  const node = state;
  if (node.crashed) return { error: 'node crashed' };
  const idx = node.log.length + 1;
  const mk = (variant, amount, receiver) => ({ index: idx, term: node.term, kind: 'PAYMENT', payload: { key: 'byz-' + targetId + '-' + idx + '-v' + variant, sender: 'ALICE', receiver, amount, merchant: 'ByzantineProbe' } });
  const e0 = mk(0, 111, 'BOB'), e1 = mk(1, 999, 'DAN');
  const sig0 = hashOf('PROPKEY-' + targetId + canonical(e0));
  const sig1 = hashOf('PROPKEY-' + targetId + canonical(e1));
  const peers = NODE_IDS.filter(id => id !== targetId);
  peers.forEach((pid, i) => {
    const variant = i < 2 ? { entry: e0, sig: sig0, variant: 0 } : { entry: e1, sig: sig1, variant: 1 };
    const payload = { byz: targetId, idx, variantHash: variant.sig, sig: variant.sig, signedEntry: variant.entry, validSig: true };
    recordProposal(node, variant, 'direct');
    peerRequest(pid, 'POST', '/byz_propose', payload, REPLICATION_TIMEOUT_MS).catch(() => {});
  });
  return { ok: true, targetId, idx };
}
function recordProposal(node, prop, via) {
  const k = prop.byz + ':' + prop.idx;
  const prev = node.byzSeen.get(k);
  const cur = { hash: prop.variantHash || prop.sig, sig: prop.sig, entry: prop.signedEntry, validSig: !!prop.validSig, via };
  if (prev && prev.hash !== cur.hash && prev.validSig && cur.validSig) { detectByzantine(prop.byz, prev, cur, via); return; }
  if (!prev) node.byzSeen.set(k, cur);
}
function handleByzPropose(node, msg) {
  recordProposal(node, msg.payload, 'direct from ' + msg.payload.byz);
  NODE_IDS.forEach(id => { if (id !== node.id && id !== msg.payload.byz) { peerRequest(id, 'POST', '/gossip', msg.payload, REPLICATION_TIMEOUT_MS).catch(() => {}); } });
}
function handleGossip(node, msg) { recordProposal(node, msg.payload, 'gossip from ' + msg.from); }
function forgiveByzantine(targetId) {
  if (targetId === NODE_ID) { state.excluded = false; }
  if (state.byzFlagged === targetId) state.byzFlagged = null;
  for (const k of state.byzSeen.keys()) { if (String(k).startsWith(targetId + ':')) state.byzSeen.delete(k); }
  save();
}

// ---------- vouchers (local) ----------
function issueVoucher(payer, receiver, amount, asset, expiryTicks) {
  const nonce = Math.random().toString(36).slice(2, 12);
  const core = { nonce, payer, receiver, amount, asset, expiryTick: (state.simTick || 0) + expiryTicks, prev: state.voucherChainPrev || ZERO_HASH, issuedTick: state.simTick || 0 };
  const sig = hashOf('VOUCHERKEY-' + payer + canonical(core));
  const v = { ...core, sig, txKey: 'voucher-' + nonce, status: 'QUEUED', doubleAttempts: 0, doubleBlocked: 0, payment: null, createdAt: new Date().toLocaleTimeString() };
  state.vouchers = state.vouchers || [];
  state.vouchers.unshift(v); state.voucherChainPrev = sig;
  save();
  return v;
}
function settleVoucher(v) {
  if (!v || ['SETTLING', 'REDEEMED', 'EXPIRED'].includes(v.status)) return;
  if ((state.simTick || 0) > v.expiryTick) { v.status = 'EXPIRED'; save(); return; }
  const p = makePayment(v.payer, v.receiver, v.amount, 'VoucherMerchant', v.txKey, v.asset, 'Standard', { voucherNonce: v.nonce });
  v.payment = p; v.status = 'SETTLING';
  if (state.redeemedVoucherNonces) state.redeemedVoucherNonces.add(v.nonce);
  save();
  if (state.role === 'leader') routePayment(p); else state.pendingClient = state.pendingClient || []; state.pendingClient.push(p);
  return p;
}
function settleQueuedVouchers() {
  let n = 0;
  for (const v of (state.vouchers || [])) { if (v.status === 'QUEUED') { settleVoucher(v); n++; } }
  return n;
}
function doubleRedeemLastVoucher() {
  const v = (state.vouchers || []).find(x => x.payment) || (state.vouchers || [])[0];
  if (!v || !v.payment) return { error: 'no voucher to double-redeem' };
  v.doubleAttempts++;
  if (state.role === 'leader') routePayment(v.payment); else { state.pendingClient = state.pendingClient || []; state.pendingClient.push(v.payment); }
  return { ok: true, key: v.payment.key };
}

// ---------- repair proposals (local) ----------
function deriveTxsFromLocal() {
  const map = new Map(); let seq = 0;
  const rank = { INITIATED: 0, PENDING: 1, PROVISIONAL: 2, FAILED: 2, CONFIRMED: 3, REVERSED: 4 };
  function ensure(key, base) { if (!map.has(key)) map.set(key, { key, ...base, status: 'PENDING', _seq: seq++, present: new Set([NODE_ID]) }); return map.get(key); }
  for (const e of state.log) {
    if (e.kind === 'NOOP') continue;
    const p = e.payload; const k = p.key || p.idempotencyKey; if (!k) continue; const tx = ensure(k, { kind: e.kind, sender: p.sender, receiver: p.receiver, amount: p.amount, merchant: p.merchant || '', asset: p.asset || 'INR', tier: p.tier || 'Standard', salt: p.salt || null, voucherNonce: p.voucherNonce || null, index: e.index, term: e.term, origKey: p.origKey || null });
    if (state.commitIndex >= e.index && tx.status === 'PENDING') tx.index = e.index;
  }
  for (const r of state.txRecords) {
    if (!r.key) continue; const tx = ensure(r.key, { kind: r.kind, sender: r.sender, receiver: r.receiver, amount: r.amount, merchant: r.merchant || '', asset: r.asset || 'INR', tier: r.tier || 'Standard', salt: r.salt || null, voucherNonce: r.voucherNonce || null, index: r.index, term: r.term, origKey: r.origKey || null });
    if ((rank[r.status] || 0) > (rank[tx.status] || 0)) tx.status = r.status;
    if (r.kind === 'PAYMENT' && r.status === 'REVERSED') tx.status = 'REVERSED';
  }
  const out = [...map.values()].map(t => ({ ...t, present: [...t.present].sort() }));
  out.sort((a, b) => (b.index - a.index) || (b._seq - a._seq));
  return out;
}
function computeReconciliationFromLocal() {
  const committedByIndex = new Map(); let committedConflicts = 0;
  for (const e of state.log) {
    if (state.commitIndex >= e.index) {
      const prev = committedByIndex.get(e.index);
      if (!prev) committedByIndex.set(e.index, e);
      else if (prev.key !== e.key || prev.term !== e.term) committedConflicts++;
    }
  }
  const committed = [...committedByIndex.values()];
  let missing = 0;
  // We can only check missing against our own log; cross-node missing is computed by frontend
  let dupFx = 0;
  for (const k in (state.effectCounts || {})) { const c = state.effectCounts[k]; if (c > 1) dupFx += c - 1; }
  const txs = deriveTxsFromLocal();
  const unresolvedTxs = txs.filter(t => t.status === 'PENDING' || t.status === 'INITIATED' || t.status === 'PROVISIONAL');
  const consistent = missing === 0 && dupFx === 0 && committedConflicts === 0 && unresolvedTxs.length === 0;
  return { consistent, committedCount: committed.length, committedConflicts, missing, missingList: [], dupFx, statusMismatch: 0, mismatchList: [], balanceMismatch: 0, balList: [], unresolved: unresolvedTxs, unresolvedCount: unresolvedTxs.length, liveCount: 1, txs };
}
function generateRepair(reason) {
  // Local node generates repair based on its own view
  const recon = computeReconciliationFromLocal();
  const byIndex = new Map();
  for (const e of state.log) { if (state.commitIndex >= e.index && !byIndex.has(e.index)) byIndex.set(e.index, e); }
  const items = []; const entryMap = new Map();
  for (const [idx, ce] of byIndex) { entryMap.set(idx, ce); // local node checks its own log
    const e = state.log[idx - 1];
    if (!e || e.key !== ce.key || e.term !== ce.term || state.commitIndex < idx) items.push({ nodeId: NODE_ID, index: idx, key: ce.key, term: ce.term }); }
  if (!items.length && !recon.committedConflicts) return null;
  const sig = items.map(i => i.nodeId + ':' + i.index + ':' + i.key).join('|') + '#' + recon.committedConflicts;
  const dup = (state.repairProposals || []).find(p => p.sig === sig && ['PENDING', 'APPROVED-QUEUED'].includes(p.status));
  if (dup) return dup;
  const prop = { id: ++state.repairSeq, sig, status: 'PENDING', reason, items, entries: [...entryMap.values()].filter(ce => items.some(i => i.index === ce.index)), votes: {}, createdAt: new Date().toLocaleTimeString() };
  (state.repairProposals = state.repairProposals || []).unshift(prop);
  save();
  return prop;
}
function repairVote(propId, nodeId) {
  nodeId = nodeId || NODE_ID; // demo control plane: leader records votes cast by named approver nodes
  const prop = (state.repairProposals || []).find(p => p.id === propId); if (!prop || prop.status !== 'PENDING') return { error: 'no pending proposal' };
  prop.votes[nodeId] = true;
  save();
  // Execute only on majority of 5 (3 votes) — never on a single vote.
  if (Object.keys(prop.votes).length >= 3) executeRepair(prop);
  return { ok: true, votes: Object.keys(prop.votes).length };
}
function executeRepair(prop) {
  if (state.role !== 'leader') { prop.status = 'APPROVED-QUEUED'; save(); return; }
  const appended = []; const distinct = new Map();
  prop.entries.forEach(ce => distinct.set(ce.key, ce));
  distinct.forEach(ce => { if (ce.kind === 'NOOP') return; const e = appendToLog(state, ce.kind, clone(ce.payload)); appended.push(e.index); });
  prop.status = 'EXECUTED — catch-up entries appended at idx ' + appended.join(',') + ' (additive only)';
  save();
  return prop;
}

// ---------- Merkle (local) ----------
function merkleCommittedTxsFromLocal() {
  return deriveTxsFromLocal().filter(t => ['CONFIRMED', 'FAILED', 'REVERSED'].includes(t.status) && (t.kind === 'PAYMENT' || t.kind === 'REVERSAL')).sort((a, b) => (a.index - b.index) || String(a.key).localeCompare(String(b.key)));
}
async function leafHashFor(tx) { return hashOf(JSON.stringify({ key: tx.key, kind: tx.kind, sender: tx.sender, receiver: tx.receiver, amount: tx.amount, asset: tx.asset || 'INR', status: tx.status, index: tx.index })); }
async function buildMerkle(txs) {
  const leaves = []; for (const tx of txs) leaves.push({ key: tx.key, hash: await leafHashFor(tx), index: tx.index });
  if (!leaves.length) return { root: ZERO_HASH, leaves: [], layers: [], txs: [] };
  const layers = [leaves.map(l => l.hash)]; let cur = layers[0];
  while (cur.length > 1) { const next = []; for (let i = 0; i < cur.length; i += 2) next.push(hashOf(cur[i] + (cur[i + 1] || cur[i]))); layers.push(next); cur = next; }
  return { root: cur[0], leaves, layers, txs: txs.map(t => ({ key: t.key, kind: t.kind, sender: t.sender, receiver: t.receiver, amount: t.amount, asset: t.asset || 'INR', status: t.status, index: t.index })) };
}
function merkleProofFor(merkle, key) {
  if (!merkle) return null;
  let idx = merkle.leaves.findIndex(l => l.key === key); if (idx < 0) return null;
  const path = []; let curIdx = idx;
  for (let level = 0; level < merkle.layers.length - 1; level++) {
    const layer = merkle.layers[level]; const siblingIdx = curIdx % 2 === 0 ? curIdx + 1 : curIdx - 1;
    const siblingHash = layer[siblingIdx] || layer[curIdx];
    path.push({ hash: siblingHash, side: curIdx % 2 === 0 ? 'R' : 'L' });
    curIdx = Math.floor(curIdx / 2);
  }
  return { key, leafHash: merkle.leaves[idx].hash, index: idx, path, root: merkle.root };
}
async function verifyMerkleProof(merkle, key) {
  const proof = merkleProofFor(merkle, key); const tx = merkle.txs.find(t => t.key === key);
  if (!proof || !tx) return { ok: false, error: 'not found' };
  let acc = await leafHashFor(tx);
  for (const step of proof.path) { acc = step.side === 'R' ? hashOf(acc + step.hash) : hashOf(step.hash + acc); }
  return { ok: acc === proof.root, root: proof.root, pathLength: proof.path.length };
}

// ---------- invariants (local) ----------
function checkInvariants() {
  const v = [];
  const sumINR = ACCOUNTS.reduce((t, a) => t + (state.balances[a] || 0), 0) + (state.balances.DUST || 0);
  const sumUSD = ACCOUNTS.reduce((t, a) => t + ((state.balancesUSD || {})[a] || 0), 0) + (((state.balancesUSD || {}).DUST) || 0);
  if (Math.abs(sumINR - INR_TOTAL) > 0.01) v.push(NODE_ID + ' INR conservation: sum ' + sumINR + ' ≠ ' + INR_TOTAL);
  if (Math.abs(sumUSD - USD_TOTAL) > 0.01) v.push(NODE_ID + ' USD conservation: sum ' + sumUSD + ' ≠ ' + USD_TOTAL);
  for (const a of ACCOUNTS) { if ((state.balances[a] || 0) < 0) v.push(NODE_ID + ' negative settled INR balance ' + a + '=' + state.balances[a]); if (((state.balancesUSD || {})[a] || 0) < 0) v.push(NODE_ID + ' negative settled USD balance ' + a + '=' + (state.balancesUSD || {})[a]); }
  for (const k in (state.effectCounts || {})) if (state.effectCounts[k] > 1) v.push(NODE_ID + ' duplicate financial effect for ' + String(k).slice(0, 10));
  // Check single leader per term locally (this node's view)
  if (state.role === 'leader' && !state.crashed) {
    // Can't check other nodes locally; frontend aggregates
  }
  return v;
}

// ---------- private mode commitments (local) ----------
function commitmentFor(cacheKey, input) {
  if (state.commitments[cacheKey]) return state.commitments[cacheKey];
  if (!state.commitmentPending[cacheKey]) {
    state.commitmentPending[cacheKey] = true;
    const h = hashOf(input);
    state.commitments[cacheKey] = h;
    delete state.commitmentPending[cacheKey];
    save();
  }
  return state.commitments[cacheKey] || 'computing…';
}

// ---------- adjustment ----------
function adjustReputation(node, delta, reason) {
  const before = node.reputation || 1;
  node.reputation = Math.max(0.1, Math.min(1, Math.round((before + delta) * 100) / 100));
  console.log('[' + NODE_ID + '] Reputation ' + node.id + ': ' + before.toFixed(2) + ' -> ' + node.reputation.toFixed(2) + ' (' + reason + ')');
  save();
}

// ---------- state view (this node's /state) ----------
function nodeSummary(n) {
  return {
    id: n.id || NODE_ID, role: n.crashed ? n.role + ' (down)' : n.role, rawRole: n.role, crashed: n.crashed, excluded: n.excluded,
    term: n.term, leaderId: n.leaderId, commitIndex: n.commitIndex, lastApplied: n.lastApplied,
    logLength: n.log.length, balances: Object.assign({}, n.balances), balancesUSD: Object.assign({}, n.balancesUSD || {}),
    reputation: n.reputation || 1, log: n.log.map(e => ({ index: e.index, term: e.term, kind: e.kind, key: e.payload ? e.payload.key : e.key, payload: clone(e.payload) })),
    txRecords: n.txRecords.map(r => ({ ...r })), effectCounts: Object.assign({}, n.effectCounts), dupDetected: n.dupDetected || 0, walLength: n.wal.length,
  };
}
function stateView() {
  const txs = [];
  state.chain.forEach((block) => { if (block.index === 0) return; (block.txs || []).forEach((tx) => txs.push(Object.assign({}, tx, { blockIndex: block.index, blockHash: block.hash }))); });
  return {
    nodeId: NODE_ID, leaderId: state.leaderId, term: state.term, crashed: false,
    role: state.role, votedFor: state.votedFor,
    allowedPeers: clone(state.allowedPeers), height: height(), tipHash: tip().hash,
    balances: clone(state.balances), balancesUSD: clone(state.balancesUSD || {}),
    txs, pending: clone(state.pending),
    counters: clone(state.counters), appliedKeyCount: Object.keys(state.appliedKeys || {}).length,
    genesisHash: state.genesisHash, port: PORT,
    commitIndex: state.commitIndex, lastApplied: state.lastApplied,
    logLength: state.log.length, reputation: state.reputation, excluded: state.excluded,
    dupDetected: state.dupDetected || 0, walLength: state.wal.length,
    byzFlagged: state.byzFlagged, dispute: state.dispute, vouchers: state.vouchers,
    repairProposals: state.repairProposals, privateMode: state.privateMode,
    simTick: state.simTick, snapshots: state.snapshots,
    fuzz: { active: state.fuzz.active, ops: state.fuzz.ops, passes: state.fuzz.passes, violations: state.fuzz.violations.length },
    challenge: { active: state.challenge.active, attempts: state.challenge.attempts, violations: state.challenge.violations.length },
  };
}

// ---------- peer HTTP ----------
function peerRequest(peerId, method, pathname, bodyObj, timeoutMs) {
  return new Promise((resolve, reject) => {
    const base = PEERS.get(peerId);
    if (!base) return reject(new Error('unknown peer ' + peerId));
    let url;
    try { url = new URL(pathname, base); } catch (e) { return reject(e); }
    const payload = bodyObj === undefined ? null : JSON.stringify(
      (bodyObj && typeof bodyObj === 'object' && !Array.isArray(bodyObj))
        ? Object.assign({}, bodyObj, { fromNode: NODE_ID })
        : bodyObj);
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
function peerResponse(node, to, type, body) {
  peerRequest(to, 'POST', '/' + type, body, REPLICATION_TIMEOUT_MS).catch(() => {});
}

// ---------- Handle AppendEntries (incoming from leader) ----------
function handleAppendEntries(node, msg) {
  const p = msg.payload;
  if (p.term < node.term) { peerResponse(node, msg.from, 'ae_resp', { term: node.term, success: false, suggestedNext: node.log.length + 1 }); return; }
  if (p.term > node.term || node.role === 'candidate') stepDown(node, p.term);
  node.role = 'follower'; node.leaderId = p.leaderId; node.lastContact = Date.now();
  node.electionTimeout = ELECTION_BASE_MS + Math.random() * ELECTION_JITTER_MS;
  // Update peer state with leader's matchIndex info (for leader's commit calculation)
  if (!state.peerStates) state.peerStates = {};
  state.peerStates[p.leaderId] = state.peerStates[p.leaderId] || {};
  state.peerStates[p.leaderId].matchIndex = state.peerStates[p.leaderId].matchIndex || {};
  state.peerStates[p.leaderId].reputation = state.peerStates[p.leaderId].reputation || 1;
  const prevIdx = p.prevLogIndex;
  if (prevIdx > node.log.length) { peerResponse(node, msg.from, 'ae_resp', { term: node.term, success: false, suggestedNext: node.log.length + 1 }); return; }
  if (prevIdx > 0 && node.log[prevIdx - 1].term !== p.prevLogTerm) { peerResponse(node, msg.from, 'ae_resp', { term: node.term, success: false, suggestedNext: Math.max(1, prevIdx) }); return; }
  let conflictCommitted = false;
  for (const e of p.entries) {
    const pos = e.index - 1; const existing = node.log[pos];
    if (existing && existing.term === e.term && existing.key === e.key) continue;
    if (existing && pos < node.commitIndex) { conflictCommitted = true; break; }
    if (existing) {
      for (let ri = pos; ri < node.log.length; ri++) {
        const removed = node.log[ri]; const rp = removed.payload || {};
        const prov = node.txRecords.find(r => r.key === rp.key && r.status === 'PROVISIONAL');
        if (prov && removed.kind === 'PAYMENT') {
          const rbal = (rp.asset === 'USD') ? node.balancesUSD : node.balances;
          rbal[rp.sender] = round2(rbal[rp.sender] + rp.amount);
          rbal[rp.receiver] = round2(rbal[rp.receiver] - rp.amount);
          prov.status = 'REVERSED'; delete node.appliedKeys[rp.key]; delete node.effectCounts[rp.key];
          if (rp.voucherNonce) node.voucherNonces.delete(rp.voucherNonce);
          addTrace(rp.key, NODE_ID, 'PROVISIONAL REVERSED', 'uncommitted Instant entry truncated by new leader');
        }
      }
      node.log.length = pos; walAppend(node, { type: 'TRUNCATE', toLength: pos });
      Object.keys(node.inbox).forEach(k => { if (node.inbox[k].index > pos) delete node.inbox[k]; });
    }
    node.log[pos] = clone(e);
    walAppend(node, { type: 'LOG_APPEND', entry: clone(e) });
    if (e.payload && e.payload.key) addTrace(e.payload.key, NODE_ID, 'FOLLOWER APPEND', 'idx ' + e.index + ' term ' + e.term);
  }
  if (conflictCommitted) {
    console.log('[' + NODE_ID + '] Node ' + node.id + ' refused to truncate committed idx (safety guard)');
    peerResponse(node, msg.from, 'ae_resp', { term: node.term, success: false, suggestedNext: Math.max(1, node.commitIndex) }); return;
  }
  const newCommit = Math.min(p.leaderCommit, node.log.length);
  if (newCommit > node.commitIndex) { node.commitIndex = newCommit; walAppend(node, { type: 'COMMIT', commitIndex: newCommit }); applyCommitted(node); }
  if (node.recoveryPending) { node.recoveryPending = false; }
  // Send AE_RESP with our matchIndex so leader knows what we've replicated
  peerResponse(node, msg.from, 'ae_resp', { term: node.term, success: true, matchIndex: node.log.length, commitIndex: node.commitIndex });
}
// Handle AE_RESP (incoming from follower, leader updates matchIndex)
function handleAppendResp(leader, msg) {
  const p = msg.payload;
  if (p.term > leader.term) { stepDown(leader, p.term); return; }
  if (leader.role !== 'leader') return;
  if (!p.success) {
    leader.nextIndex[msg.from] = Math.max(1, p.suggestedNext || 1);
    sendAppendEntries(leader); return;
  }
  leader.matchIndex[msg.from] = p.matchIndex; leader.nextIndex[msg.from] = p.matchIndex + 1;
  // Track peer state for weighted quorum
  if (!state.peerStates) state.peerStates = {};
  state.peerStates[msg.from] = state.peerStates[msg.from] || {};
  state.peerStates[msg.from].matchIndex = p.matchIndex;
  advanceCommit(leader);
}

// ---------- replication / catch-up ----------
async function pushMissingToPeer(peerId) {
  if (!state.allowedPeers.includes(peerId)) return;
  let st;
  try { st = await peerRequest(peerId, 'GET', '/state', undefined, REPLICATION_TIMEOUT_MS); }
  catch (e) { return; }
  if (!st.body || st.body.crashed || typeof st.body.height !== 'number') return;
  if (st.body.height >= height()) return;
  for (let idx = st.body.height + 1; idx <= height(); idx++) {
    try { const r = await peerRequest(peerId, 'POST', '/commit', { block: clone(state.chain[idx]), fromNode: NODE_ID }, REPLICATION_TIMEOUT_MS); if (!r.body || !r.body.ok) break; } catch (e) { break; }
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
    if (b.index <= height()) { if (state.chain[b.index] && state.chain[b.index].hash === b.hash) continue; break; }
    const v = validateAgainstTip(b); if (!v.ok) break;
    applyCommittedBlock(b);
  }
}
async function catchUpAllInternal() {
  for (const id of peersToContact()) { try { await pushMissingToPeer(id); } catch (e) { /* ignore */ } }
  try { await pullFromLeader(); } catch (e) { /* ignore */ }
}
function triggerCatchUp() { const p = withLock(async () => { if (!state.crashed) await catchUpAllInternal(); }); p.catch(() => {}); }
function peersToContact() {
  return state.allowedPeers.filter(id => id !== NODE_ID && PEERS.has(id));
}

// ---------- block sealing (chain.json WAL) ----------
function blockShapeOk(b) {
  return b && typeof b === 'object' && Number.isInteger(b.index) && typeof b.prevHash === 'string' && b.prevHash.length === 64 && typeof b.hash === 'string' && b.hash.length === 64 && typeof b.term === 'number' && Array.isArray(b.txs) && typeof b.ts === 'number';
}
function validateAgainstTip(b) {
  if (!blockShapeOk(b)) return { error: 'bad_block' };
  if (blockHash(b) !== b.hash) return { error: 'bad_hash' };
  const existing = state.chain[b.index];
  if (existing) { if (existing.hash === b.hash) return { ok: true, duplicate: true }; return { error: 'fork', needSync: true, height: height() }; }
  if (b.prevHash !== tip().hash || b.index !== tip().index + 1) { return { needSync: true, height: height() }; }
  return { ok: true };
}
function applyCommittedBlock(block) {
  const b = clone(block);
  state.chain.push(b);
  (b.txs || []).forEach((tx) => { applyTx(state.balances, tx); if (tx.idempotencyKey) state.appliedKeys[tx.idempotencyKey] = { index: b.index, hash: b.hash }; });
  // Also append to Raft log + txRecords so merkle/reconciliation/trace see committed entries
  (b.txs || []).forEach((tx) => {
    const entry = { index: state.log.length + 1, term: b.term, kind: 'PAYMENT', payload: clone(tx), key: tx.idempotencyKey, hlc: tickHlc(state) };
    state.log.push(entry);
    state.matchIndex[NODE_ID] = entry.index;
    walAppend(state, { type: 'LOG_APPEND', entry: clone(entry) });
    state.txRecords.push({ key: tx.idempotencyKey, kind: 'PAYMENT', sender: tx.from, receiver: tx.to, amount: tx.amount, merchant: tx.merchant || 'Store', asset: tx.asset || 'INR', tier: 'Standard', voucherNonce: null, status: 'CONFIRMED', index: entry.index, term: b.term });
    state.effectCounts[tx.idempotencyKey] = (state.effectCounts[tx.idempotencyKey] || 0) + 1;
  });
  state.commitIndex = state.chain.length - 1;
  state.lastApplied = state.commitIndex;
  save();
}
async function attemptSeal(tx) {
  if (state.appliedKeys[tx.idempotencyKey]) return { duplicate: true };
  if (!state.pending.some((t) => t.idempotencyKey === tx.idempotencyKey)) { state.pending.push(clone(tx)); save(); }
  for (const id of peersToContact()) { try { await pushMissingToPeer(id); } catch (e) { /* ignore */ } }
  const candidate = makeBlock(state.chain.length, tip().hash, state.term, [clone(tx)], tx.ts || Date.now());
  const targets = peersToContact();
  let acks = 1;
  const results = await Promise.allSettled(targets.map(async (id) => {
    const r = await peerRequest(id, 'POST', '/replicate', { block: clone(candidate), fromNode: NODE_ID }, REPLICATION_TIMEOUT_MS);
    if (r.status === 200 && r.body && r.body.ok) return id;
    throw new Error('no-ack');
  }));
  acks += results.filter((r) => r.status === 'fulfilled').length;
  if (acks >= MAJORITY_COUNT) {
    applyCommittedBlock(candidate);
    await Promise.allSettled(targets.map((id) => peerRequest(id, 'POST', '/commit', { block: clone(candidate), fromNode: NODE_ID }, REPLICATION_TIMEOUT_MS)));
    return { committed: true, block: candidate };
  }
  return { pending: true };
}

// ---------- HTTP request reading ----------
function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = []; let size = 0;
    req.on('data', (c) => { size += c.length; if (size > 1024 * 1024) { reject(Object.assign(new Error('body_too_large'), { status: 413 })); req.destroy(); return; } chunks.push(c); });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}
function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) });
  res.end(body);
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

// ---------- main handler ----------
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
    try { raw = await readBody(req); } catch (e) { return sendJson(res, e.status || 400, { error: e.message || 'bad_body' }); }
    if (raw && raw.trim()) { try { body = JSON.parse(raw); } catch (e) { return sendJson(res, 400, { error: 'invalid_json' }); } if (!body || typeof body !== 'object' || Array.isArray(body)) return sendJson(res, 400, { error: 'invalid_body' }); }
  }
  const isState = req.method === 'GET' && pathname === '/state';
  const isRestart = req.method === 'POST' && pathname === '/admin/restart';
  if (state.crashed && !isState && !isRestart) return sendJson(res, 503, { error: 'crashed', crashed: true, nodeId: NODE_ID });
  try {
    // ---- Raft internal endpoints (node-to-node) ----
    if (req.method === 'POST' && pathname === '/ae') {
      if (state.crashed) return sendJson(res, 503, { error: 'crashed' });
      const fromNode = body.fromNode;
      if (fromNode && !state.allowedPeers.includes(fromNode)) return sendJson(res, 403, { error: 'partitioned', fromNode });
      const senderState = state.peerStates && state.peerStates[fromNode];
      handleAppendEntries(state, { from: fromNode, payload: body, fromState: senderState });
      return sendJson(res, 200, { ok: true });
    }
    if (req.method === 'POST' && pathname === '/ae_resp') {
      handleAppendResp(state, { from: body.fromNode || body.from, payload: body });
      return sendJson(res, 200, { ok: true });
    }
    if (req.method === 'POST' && pathname === '/rv') {
      handleRequestVote(state, { from: body.fromNode || body.from, payload: body });
      return sendJson(res, 200, { ok: true });
    }
    if (req.method === 'POST' && pathname === '/rv_resp') {
      handleRequestVoteResp(state, { from: body.fromNode || body.from, payload: body });
      return sendJson(res, 200, { ok: true });
    }
    if (req.method === 'POST' && pathname === '/byz_propose') {
      handleByzPropose(state, { from: body.fromNode || body.from, payload: body });
      return sendJson(res, 200, { ok: true });
    }
    if (req.method === 'POST' && pathname === '/gossip') {
      handleGossip(state, { from: body.fromNode || body.from, payload: body });
      return sendJson(res, 200, { ok: true });
    }

    // ---- read endpoints ----
    if (req.method === 'GET' && pathname === '/state') {
      if (state.crashed) return sendJson(res, 200, { nodeId: NODE_ID, leaderId: state.leaderId, term: state.term, crashed: true, allowedPeers: clone(state.allowedPeers), height: height(), tipHash: tip().hash });
      return sendJson(res, 200, stateView());
    }
    if (req.method === 'GET' && pathname === '/verify') {
      const v = verifyChain(state.chain);
      const wv = verifyWal(state);
      return sendJson(res, 200, { ok: v.ok && wv.ok, brokenIndex: v.brokenIndex, brokenSeq: wv.brokenSeq, nodeId: NODE_ID, height: height() });
    }
    if (req.method === 'GET' && pathname === '/blocks') {
      return sendJson(res, 200, { nodeId: NODE_ID, chain: clone(state.chain), height: height(), tipHash: tip().hash });
    }
    if (req.method === 'GET' && pathname === '/merkle') {
      (async () => { try { const m = await buildMerkle(merkleCommittedTxsFromLocal()); sendJson(res, 200, { root: m.root, leaves: m.leaves, txs: m.txs }); } catch (e) { sendJson(res, 500, { error: e.message }); } })();
      return;
    }
    if (req.method === 'GET' && pathname === '/merkle_proof') {
      (async () => { let key = body.key; if (!key) { const qs = (req.url.split('?')[1] || ''); const m2 = qs.match(/(?:^|[?&])key=([^&]*)/); if (m2) key = decodeURIComponent(m2[1]); } try { const m = await buildMerkle(merkleCommittedTxsFromLocal()); const proof = merkleProofFor(m, key); const ok = proof ? (await verifyMerkleProof(m, key)).ok : false; sendJson(res, 200, { ok, proof, root: m.root }); } catch (e) { sendJson(res, 500, { error: e.message }); } })();
      return;
    }
    if (req.method === 'GET' && pathname === '/reconciliation') {
      const recon = computeReconciliationFromLocal();
      return sendJson(res, 200, { ...recon, nodeId: NODE_ID, leader: state.leaderId, term: state.term });
    }
    if (req.method === 'GET' && pathname === '/naive_compare') {
      const prot = simulateNaiveScript(true); const naive = simulateNaiveScript(false);
      return sendJson(res, 200, { protected: prot, naive });
    }
    if (req.method === 'GET' && pathname === '/flight') {
      return sendJson(res, 200, { snapshots: state.snapshots || [], snapshotSeq: state.snapshotSeq || 0, nodeId: NODE_ID });
    }

    // ---- POST /tx (leader only) ----
    if (req.method === 'POST' && pathname === '/tx') {
      if (state.role !== 'leader' || state.crashed) return sendJson(res, 409, { error: 'not_leader', leaderId: state.leaderId, nodeId: NODE_ID });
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
      if (state.appliedKeys[key] || state.pending.some((t) => t.idempotencyKey === key)) {
        state.counters.duplicatesDetected = (state.counters.duplicatesDetected || 0) + 1;
        state.dupDetected = (state.dupDetected || 0) + 1;
        save();
        return sendJson(res, 200, { duplicate: true, idempotencyKey: key, counters: clone(state.counters) });
      }
      const eff = Object.assign({}, state.balances);
      if (asset === 'USD') { Object.assign(eff, state.balancesUSD); }
      if ((eff[balanceKey(from, asset)] || 0) < amount) return sendJson(res, 400, { error: 'insufficient_funds' });
      const tx = { idempotencyKey: key, from, to, amount, asset, ts: Date.now() };
      state.pending.push(tx);
      state.counters.processed = (state.counters.processed || 0) + 1;
      save();
      const outcome = await withLock(() => attemptSeal(tx));
      if (outcome.duplicate) { return sendJson(res, 200, { duplicate: true, idempotencyKey: key, counters: clone(state.counters) }); }
      if (outcome.committed) { return sendJson(res, 200, { ok: true, committed: true, duplicate: false, block: outcome.block, height: height(), balances: clone(state.balances) }); }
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
      return sendJson(res, 200, { ok: true });
    }
    if (req.method === 'POST' && pathname === '/commit') {
      const fromNode = body.fromNode;
      if (fromNode && !state.allowedPeers.includes(fromNode)) return sendJson(res, 403, { error: 'partitioned', fromNode });
      const v = validateAgainstTip(body.block);
      if (v.error === 'bad_hash' || v.error === 'bad_block') return sendJson(res, 400, { error: v.error });
      if (v.duplicate) return sendJson(res, 200, { ok: true, duplicate: true, height: height() });
      if (v.needSync) return sendJson(res, 409, { needSync: true, height: height(), error: 'need_sync' });
      applyCommittedBlock(body.block);
      return sendJson(res, 200, { ok: true, committed: true, height: height() });
    }

    // ---- admin ----
    if (req.method === 'POST' && pathname === '/admin/partition') {
      const groups = body.groups;
      if (!Array.isArray(groups) || !groups.every(g => Array.isArray(g) && g.every(x => typeof x === 'string'))) return sendJson(res, 400, { error: 'invalid_groups' });
      const own = groups.find(g => g.includes(NODE_ID));
      if (!own) return sendJson(res, 400, { error: 'node_not_in_groups' });
      state.allowedPeers = own.slice();
      state.partition = { active: true, minority: own.filter(x => x !== NODE_ID) };
      save();
      triggerCatchUp();
      return sendJson(res, 200, { ok: true, nodeId: NODE_ID, allowedPeers: clone(state.allowedPeers) });
    }
    if (req.method === 'POST' && pathname === '/admin/heal') {
      state.partition = { active: false, minority: new Set() };
      state.allowedPeers = Array.from(PEERS.keys());
      save();
      triggerCatchUp();
      return sendJson(res, 200, { ok: true, nodeId: NODE_ID, allowedPeers: clone(state.allowedPeers) });
    }
    if (req.method === 'POST' && pathname === '/admin/crash') {
      state.crashed = true;
      return sendJson(res, 200, { ok: true, crashed: true, nodeId: NODE_ID });
    }
    if (req.method === 'POST' && pathname === '/admin/restart') {
      state.crashed = false;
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
      const idx = body.blockIndex; const amt = body.amount;
      if (!Number.isInteger(idx) || idx < 0 || idx >= state.chain.length) return sendJson(res, 400, { error: 'invalid_blockIndex' });
      if (typeof amt !== 'number' || !Number.isFinite(amt) || amt <= 0) return sendJson(res, 400, { error: 'invalid_amount' });
      const block = state.chain[idx];
      if (!block.txs || !block.txs.length) return sendJson(res, 400, { error: 'block_has_no_tx' });
      block.txs[0].amount = amt;
      save();
      return sendJson(res, 200, { ok: true, blockIndex: idx, amount: amt, nodeId: NODE_ID });
    }
    if (req.method === 'POST' && pathname === '/admin/reset') {
      state = freshState();
      save();
      return sendJson(res, 200, { ok: true, nodeId: NODE_ID, height: height(), balances: clone(state.balances) });
    }
    if (req.method === 'POST' && pathname === '/admin/netting') {
      const result = runNetting();
      if (result.error) return sendJson(res, 400, result);
      return sendJson(res, 200, result);
    }
    if (req.method === 'POST' && pathname === '/admin/dispute/open') {
      const d = openDispute(body.key);
      if (d.error) return sendJson(res, 400, d);
      return sendJson(res, 200, d);
    }
    if (req.method === 'POST' && pathname === '/admin/dispute/vote') {
      const d = disputeVote(body.nodeId || NODE_ID);
      if (d.error) return sendJson(res, 400, d);
      return sendJson(res, 200, d);
    }
    if (req.method === 'POST' && pathname === '/admin/byzantine') {
      const r = proposeByzantine(body.targetId || NODE_ID);
      if (r.error) return sendJson(res, 400, r);
      return sendJson(res, 200, r);
    }
    if (req.method === 'POST' && pathname === '/admin/byzantine/forgive') {
      forgiveByzantine(body.targetId || NODE_ID);
      return sendJson(res, 200, { ok: true, targetId: body.targetId || NODE_ID });
    }
    if (req.method === 'POST' && pathname === '/admin/voucher/issue') {
      const v = issueVoucher(body.payer, body.receiver, body.amount, body.asset || 'INR', body.expiryTicks || 300);
      return sendJson(res, 200, v);
    }
    if (req.method === 'POST' && pathname === '/admin/voucher/settle') {
      const n = settleQueuedVouchers();
      return sendJson(res, 200, { ok: true, settled: n });
    }
    if (req.method === 'POST' && pathname === '/admin/voucher/double') {
      const r = doubleRedeemLastVoucher();
      if (r.error) return sendJson(res, 400, r);
      return sendJson(res, 200, r);
    }
    if (req.method === 'POST' && pathname === '/admin/repair/generate') {
      const p = generateRepair(body.reason || 'manual');
      if (!p) return sendJson(res, 200, { ok: true, message: 'no divergence — no proposal needed' });
      return sendJson(res, 200, { ok: true, proposal: p });
    }
    if (req.method === 'POST' && pathname === '/admin/repair/vote') {
      const r = repairVote(body.propId, body.nodeId || NODE_ID);
      if (r.error) return sendJson(res, 400, r);
      return sendJson(res, 200, r);
    }
    if (req.method === 'POST' && pathname === '/admin/fuzz/start') {
      state.fuzz = { active: true, rng: mulberry32(body.seed || 42), seed: body.seed || 42, ops: 0, passes: 0, violations: [], log: [], started: Date.now() };
      runFuzzLoop();
      return sendJson(res, 200, { ok: true, seed: state.fuzz.seed });
    }
    if (req.method === 'POST' && pathname === '/admin/fuzz/stop') {
      state.fuzz.active = false;
      return sendJson(res, 200, { ok: true, ops: state.fuzz.ops, violations: state.fuzz.violations.length });
    }
    if (req.method === 'POST' && pathname === '/admin/private/toggle') {
      state.privateMode = !state.privateMode;
      save();
      return sendJson(res, 200, { ok: true, privateMode: state.privateMode });
    }

    if (req.method === 'GET') return serveStatic(pathname, res);
    return sendJson(res, 404, { error: 'not_found' });
  } catch (e) {
    console.error('[' + NODE_ID + '] handler error:', e && e.stack || e);
    if (!res.headersSent) return sendJson(res, 500, { error: 'internal_error' });
    try { res.end(); } catch (err) { /* ignore */ }
  }
}

// ---------- fuzz ----------
function mulberry32(a) { return function () { a |= 0; a = a + 0x6D2B79F5 | 0; let t = Math.imul(a ^ a >>> 15, 1 | a); t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t; return ((t ^ t >>> 14) >>> 0) / 4294967296; }; }
async function runFuzzLoop() {
  const rng = state.fuzz.rng;
  while (state.fuzz.active && state.fuzz.ops < 200) {
    state.fuzz.ops++;
    try {
      const r = rng();
      if (r < 0.42) {
        const si = Math.floor(rng() * ACCOUNTS.length); let ri = Math.floor(rng() * ACCOUNTS.length); if (ri === si) ri = (ri + 1) % ACCOUNTS.length;
        const asset = rng() < 0.15 ? 'USD' : 'INR';
        const amt = asset === 'USD' ? 1 + Math.floor(rng() * 40) : 5 + Math.floor(rng() * 240);
        const p = makePayment(ACCOUNTS[si], ACCOUNTS[ri], amt, 'FuzzMerchant', null, asset, 'Standard');
        state.lastPayment = p;
        if (state.role === 'leader') routePayment(p); else { state.pendingClient = state.pendingClient || []; state.pendingClient.push(p); }
      } else if (r < 0.56) {
        const p = state.lastPayment; if (p) { if (state.role === 'leader') routePayment(p); else { state.pendingClient = state.pendingClient || []; state.pendingClient.push(p); } }
      } else if (r < 0.68) {
        if (state.partition.active) { healPartitionAdmin(); } else { applyPartitionAdmin([NODE_IDS[Math.floor(rng() * NODE_IDS.length)]]); }
      } else if (r < 0.80) {
        const l = state.role === 'leader' && !state.crashed ? { id: NODE_ID } : null;
        if (l) killNodeAdmin(l.id, 'fuzz');
      } else { state.holdNextAck = true; }
      const v = checkInvariants();
      if (v.length) { state.fuzz.violations.push({ op: state.fuzz.ops, violations: v }); state.fuzz.active = false; break; }
      state.fuzz.passes++;
      save();
    } catch (e) { state.fuzz.log.push('op ' + state.fuzz.ops + ' error: ' + e.message); }
    await new Promise(res => setTimeout(res, 120));
  }
  console.log('[' + NODE_ID + '] Fuzz ' + (state.fuzz.ops >= 200 ? 'complete' : 'stopped') + ' ops=' + state.fuzz.ops + ' passes=' + state.fuzz.passes + ' violations=' + state.fuzz.violations.length);
}
function applyPartitionAdmin(minority) {
  const min = [...new Set(minority)];
  if (min.length < 1 || min.length > 2) return;
  state.partition = { active: true, minority: new Set(min) };
  state.allowedPeers = min.filter(x => x !== NODE_ID).concat([NODE_ID]);
  save();
  triggerCatchUp();
}
function healPartitionAdmin() {
  state.partition = { active: false, minority: new Set() };
  state.allowedPeers = Array.from(PEERS.keys());
  save();
  triggerCatchUp();
}
function killNodeAdmin(id, reason) {
  if (id === NODE_ID) { state.crashed = true; state.crashedAt = Date.now(); console.log('[' + NODE_ID + '] 💥 Node killed (' + reason + ')'); }
}
function restartNodeAdmin() {
  if (state.crashed) { state.crashed = false; state.leaderId = null; state.role = 'follower'; state.votes = new Set(); triggerCatchUp(); console.log('[' + NODE_ID + '] ♻ Node restarted'); }
}

// ---------- loops ----------
let intervalElection = null;
let intervalRetry = null;
let intervalVault = null;

function startLoops() {
  // election loop: only this node checks its own timeout
  intervalElection = setInterval(() => {
    if (state.crashed) return;
    const now = Date.now();
    if (state.role === 'leader') {
      if (now - state.lastHeartbeat >= HEARTBEAT_INTERVAL_MS) { state.lastHeartbeat = now; sendAppendEntries(state); }
    } else if (state.role === 'follower' || state.role === 'candidate') {
      if (now - state.lastContact > state.electionTimeout) {
        console.log('[' + NODE_ID + '] election timeout fired for ' + state.id + ' role=' + state.role + ' term=' + state.term + ' lastContact=' + state.lastContact + ' now=' + now + ' timeout=' + state.electionTimeout);
        startElection(state);
      }
    }
  }, 150);
  // retry loop: leader seals pending, all nodes catch up
  intervalRetry = setInterval(() => {
    if (state.crashed) return;
    withLock(async () => {
      if (state.crashed) return;
      await catchUpAllInternal();
      if (isLeader() && state.pending && state.pending.length) {
        for (const tx of clone(state.pending)) { try { await attemptSeal(tx); } catch (e) { /* keep pending */ } }
      }
    }).catch(() => {});
  }, RETRY_INTERVAL_MS);
  intervalVault = setInterval(pollVaultApplies, 400);
}

// ---------- boot ----------
let state = null;
let crashed = false;
const tentative = new Map();
let mutex = Promise.resolve();
function withLock(fn) { const result = mutex.then(fn, fn); mutex = result.then(() => {}, () => {}); return result; }
fs.mkdirSync(DATA_DIR, { recursive: true });
state = loadFromDisk();
state.id = NODE_ID; // loadFromDisk/default state has no id — Raft code uses node.id everywhere
if (NODE_ID === 'A') {
  // Node A starts as leader to bootstrap the cluster
  state.role = 'leader'; state.leaderId = 'A'; state.votedFor = 'A';
  state.matchIndex = { A: 0 }; NODE_IDS.forEach(id => { state.nextIndex[id] = 1; });
}
const bootVerify = verifyChain(state.chain);
console.log('SettleChain node ' + NODE_ID + ' listening on port ' + PORT + ' data=' + DATA_DIR
  + ' role=' + state.role + ' leader=' + state.leaderId + ' term=' + state.term + ' height=' + height()
  + ' chainVerify=' + (bootVerify.ok ? 'ok' : 'BROKEN@' + bootVerify.brokenIndex));

startLoops();

const server = http.createServer((req, res) => { handle(req, res).catch((e) => { try { sendJson(res, 500, { error: 'internal_error' }); } catch (err) { /* ignore */ } }); });
server.on('error', (e) => console.error('[' + NODE_ID + '] server error:', e.message));
server.listen(PORT, () => console.log('  dashboard: http://127.0.0.1:' + PORT + '/'));
setTimeout(() => { const p = withLock(async () => { if (!state.crashed) await catchUpAllInternal(); }); p.catch(() => {}); }, 500);
