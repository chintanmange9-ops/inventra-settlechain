'use strict';
/*
 * End-to-end test: spawns 3 real backend node processes on ports 4191-4193
 * with TEMP data dirs, then asserts commit / duplicate-replay / partition /
 * heal catch-up / crash-restart persistence / tamper detection.
 * Run:  node scripts/e2e-test.js     (or: npm test)
 * Exit code 0 only if every check passes.
 */
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');

const ROOT = path.join(__dirname, '..');
const SERVER = path.join(ROOT, 'server', 'server.js');
const NODES = [
  { id: 'A', port: 4191 },
  { id: 'B', port: 4192 },
  { id: 'C', port: 4193 },
];
const urlOf = (n) => 'http://127.0.0.1:' + n.port;
const PEERS = NODES.map((n) => n.id + '=' + urlOf(n)).join(',');

const results = [];
function check(name, cond, detail) {
  results.push({ name, pass: !!cond });
  console.log((cond ? 'PASS' : 'FAIL') + '  ' + name + (detail ? '  — ' + detail : ''));
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function req(base, method, pathname, body) {
  const res = await fetch(base + pathname, {
    method,
    headers: body ? { 'Content-Type': 'application/json' } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  });
  let data = null;
  try { data = await res.json(); } catch (e) { data = null; }
  return { status: res.status, body: data };
}
const getState = async (n) => (await req(urlOf(n), 'GET', '/state')).body;
const post = async (n, pathname, body) => req(urlOf(n), 'POST', pathname, body);

async function waitHealthy(children) {
  const deadline = Date.now() + 15000;
  while (Date.now() < deadline) {
    let allUp = true;
    for (const n of NODES) {
      try {
        const s = await getState(n);
        if (!s || s.crashed || typeof s.height !== 'number') allUp = false;
      } catch (e) { allUp = false; }
    }
    if (allUp) return true;
    if (children.some((c) => c.exitCode !== null)) return false;
    await sleep(250);
  }
  return false;
}
async function waitFor(name, fn, timeoutMs) {
  const deadline = Date.now() + (timeoutMs || 10000);
  let last = null;
  while (Date.now() < deadline) {
    try { last = await fn(); if (last) return last; } catch (e) { /* keep polling */ }
    await sleep(300);
  }
  return null;
}

async function main() {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'settlechain-e2e-'));
  console.log('temp data root: ' + tmpRoot);
  const children = NODES.map((n) => {
    const dataDir = path.join(tmpRoot, 'node-' + n.id);
    const child = spawn(process.execPath, [SERVER], {
      cwd: ROOT,
      env: Object.assign({}, process.env, { NODE_ID: n.id, PORT: String(n.port), DATA_DIR: dataDir, PEERS }),
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    child.stdout.on('data', (d) => process.stdout.write('[' + n.id + '] ' + d));
    child.stderr.on('data', (d) => process.stderr.write('[' + n.id + '] ' + d));
    return child;
  });
  const [A, B, C] = NODES;
  let failures = 0;
  try {
    const up = await waitHealthy(children);
    check('0. all 3 nodes healthy on /state', up);
    if (!up) throw new Error('nodes did not become healthy');

    // (1) create tx via leader commits everywhere
    const tx1 = { idempotencyKey: 'e2e-key-1', from: 'ALICE', to: 'BOB', amount: 50, asset: 'INR' };
    const r1 = await post(A, '/tx', tx1);
    check('1a. create tx via leader A commits', r1.body && r1.body.committed === true, JSON.stringify(r1.body).slice(0, 160));
    const all1 = await waitFor('heights==1', async () => {
      const [sa, sb, sc] = await Promise.all([getState(A), getState(B), getState(C)]);
      return (sa.height === 1 && sb.height === 1 && sc.height === 1) ? [sa, sb, sc] : null;
    });
    check('1b. all nodes height==1 after commit', !!all1);
    check('1c. balances updated on all nodes (ALICE 950 / BOB 850)',
      !!all1 && all1.every((s) => s.balances.ALICE === 950 && s.balances.BOB === 850),
      all1 ? 'A.ALICE=' + all1[0].balances.ALICE + ' B.ALICE=' + all1[1].balances.ALICE + ' C.ALICE=' + all1[2].balances.ALICE : 'timeout');

    // (2) replay same key -> duplicate, no new block, balances unchanged
    const r2 = await post(A, '/tx', tx1);
    const saAfterDup = await getState(A);
    check('2a. replay same idempotency key -> {duplicate:true}', r2.body && r2.body.duplicate === true);
    check('2b. duplicate created NO new block (height still 1)', saAfterDup.height === 1, 'height=' + saAfterDup.height);
    check('2c. balances unchanged after replay', saAfterDup.balances.ALICE === 950 && saAfterDup.balances.BOB === 850,
      'ALICE=' + saAfterDup.balances.ALICE + ' duplicatesDetected=' + saAfterDup.counters.duplicatesDetected);
    check('2d. duplicatesDetected counter incremented', saAfterDup.counters.duplicatesDetected >= 1);

    // (3) partition C alone; tx2 commits on A/B majority, C lags
    for (const n of NODES) await post(n, '/admin/partition', { groups: [['A', 'B'], ['C']] });
    const tx2 = { idempotencyKey: 'e2e-key-2', from: 'ALICE', to: 'CAROL', amount: 30, asset: 'INR' };
    const r3 = await post(A, '/tx', tx2);
    check('3a. tx2 commits on majority A+B while C partitioned', r3.body && r3.body.committed === true, JSON.stringify(r3.body).slice(0, 140));
    const [sa3, sb3, sc3] = await Promise.all([getState(A), getState(B), getState(C)]);
    check('3b. A/B height==2, C height lags at 1', sa3.height === 2 && sb3.height === 2 && sc3.height === 1,
      'A=' + sa3.height + ' B=' + sb3.height + ' C=' + sc3.height + ' C.ALICE=' + sc3.balances.ALICE);

    // (4) heal; C catches up via leader push / retry loop
    for (const n of NODES) await post(n, '/admin/partition', { groups: [['A', 'B', 'C']] });
    const caught = await waitFor('C catches up', async () => {
      const [sa, sc] = await Promise.all([getState(A), getState(C)]);
      return (sc.height === sa.height && sa.height === 2) ? [sa, sc] : null;
    }, 12000);
    check('4a. after heal, C catches up to height 2', !!caught, caught ? 'C.height=' + caught[1].height : 'timeout');
    check('4b. C balances match leader after catch-up (ALICE 920 / CAROL 630)',
      !!caught && caught[1].balances.ALICE === 920 && caught[1].balances.CAROL === 630 && caught[1].balances.ALICE === caught[0].balances.ALICE,
      caught ? 'C.ALICE=' + caught[1].balances.ALICE : 'timeout');

    // (5) crash B, restart B, balances equal persisted state
    const preCrashB = await getState(B);
    const crashRes = await post(B, '/admin/crash', {});
    const crashedState = await getState(B);
    check('5a. crash B -> /state reports crashed:true', crashRes.body && crashRes.body.ok && crashedState.crashed === true);
    const restartRes = await post(B, '/admin/restart', {});
    const postRestartB = await getState(B);
    check('5b. restart B replays persisted chain (balances equal pre-crash)',
      restartRes.body && restartRes.body.ok && postRestartB.crashed === false
      && postRestartB.balances.ALICE === preCrashB.balances.ALICE
      && postRestartB.balances.BOB === preCrashB.balances.BOB
      && postRestartB.balances.CAROL === preCrashB.balances.CAROL
      && postRestartB.height === preCrashB.height,
      'B.ALICE=' + postRestartB.balances.ALICE + ' height=' + postRestartB.height);

    // (6) tamper block 1 on A only -> /verify flags it on A only
    const tamperRes = await post(A, '/admin/tamper', { blockIndex: 1, amount: 999 });
    const va = (await req(urlOf(A), 'GET', '/verify')).body;
    const vb = (await req(urlOf(B), 'GET', '/verify')).body;
    check('6a. tamper block 1 on A accepted (demo endpoint)', tamperRes.body && tamperRes.body.ok === true);
    check('6b. /verify on A reports brokenIndex=1', va && va.ok === false && va.brokenIndex === 1, JSON.stringify(va));
    check('6c. /verify on B still ok (tamper is local to A)', vb && vb.ok === true && vb.brokenIndex === null, JSON.stringify(vb));
  } catch (e) {
    check('harness completed without exception', false, e && e.message);
  } finally {
    for (const c of children) { try { c.kill('SIGTERM'); } catch (e) { /* already gone */ } }
    await sleep(400);
    for (const c of children) { try { if (c.exitCode === null) c.kill('SIGKILL'); } catch (e) { /* ignore */ } }
    try { fs.rmSync(tmpRoot, { recursive: true, force: true }); } catch (e) { /* ignore */ }
  }
  failures = results.filter((r) => !r.pass).length;
  console.log('---');
  console.log(results.filter((r) => r.pass).length + '/' + results.length + ' checks passed' + (failures ? (' — ' + failures + ' FAILED') : ' — ALL PASS'));
  process.exit(failures ? 1 : 0);
}
main();
