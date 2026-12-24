# SettleChain Reconciler — INVENTRA PS-02

**Fault-tolerant distributed payment reconciliation across a real 5-node backend.**
The simulator dashboard talks to five independent Node.js processes (ports 4101–4105).
Payments hit the leader, are replicated to followers, and are **sealed into persisted,
hash-chained blocks only when a majority (3 of 5) acknowledges them**.
Duplicate submissions (same idempotency key) are detected *before* sealing —
they never create a second block and never move money twice.

> **Fictional money.** All balances are demo numbers. There is **no mining /
> proof-of-work**: blocks are majority-sealed, not mined. See
> [Honest scope](#honest-scope--what-this-is-and-isnt) below.

The [`simulator/`](simulator/) directory is the standalone frontend (single-page
vanilla HTML/CSS/JS). It now talks to the real backend over HTTP — open
`http://127.0.0.1:4101/simulator/` once the cluster is running.

---

## Architecture

```
                        ┌──────────── real HTTP (127.0.0.1) ────────────┐
                        │                                               │
  Simulator (browser)   │   Node A :4101  Node B :4102  Node C :4103
  simulator/app.js ───┼─► POST /tx ──► leader replicates candidate block
  polls /state 1.5s     │   Node D :4104  Node E :4105  POST /replicate ──► tentative
                        │        │            acks ≥ majority (3 of 5)?
                        │        ├─ yes ─► SEAL block locally (append + apply + persist)
                        │        │         broadcast POST /commit ──► followers append + apply
                        │        └─ no  ─► tx stays PENDING; leader retries
                        │                  replication + catch-up sync every 1s
                        └───────────────────────────────────────────────────────┘

  Each node persists its own ledger file:  server/data/<NODE_ID>/chain.json
  (atomic tmp+rename on every mutation; balances rebuilt by replaying the chain)
```

- **One codebase, five processes.** `server/server.js` is the same file for
  every node; `NODE_ID=A|B|C|D|E` decides who it is. Node **core modules only**
  (`http`/`fs`/`crypto`/`path`) — zero npm dependencies, nothing to install.
- **Real Raft-style auto-election.** Terms, restricted voting, randomized
  election timeouts, heartbeats, leader crash → follower re-election. No
  admin-driven promotion needed (the `/admin/set-leader` endpoint still exists
  for manual override).
- **Block** = `{index, prevHash, term, txs:[one tx], ts, hash}` where
  `hash = SHA256(canonical JSON without hash)`. Genesis (index 0) points at
  64 zero-hashes and carries starting balances in `meta`
  (INR: ALICE 1000, BOB 800, CAROL 600, DAN 400, OPS 200 — total ₹3000;
  USD seeded: 120/96/60/48/24 — total $360).
- **WAL = the chain file.** Sealing appends the block and saves `chain.json`
  atomically. On restart a node reloads the file, **replays the chain to
  rebuild balances**, and re-verifies every hash. Crash it, restart it — the
  ledger comes back exactly as persisted.
- **Idempotency at the leader.** A key already in `appliedKeys` or `pending`
  increments `counters.duplicatesDetected`, persists, and returns
  `{duplicate:true}` — no new block, no balance effect. Pending txs are
  persisted too, so a leader restart does not lose or double-apply them.
- **Catch-up sync.** The leader (and any node after a heal) compares peer
  heights via `GET /state` and pushes missing blocks sequentially with
  `POST /commit`; followers validate hash + `prevHash` + index before
  applying. This runs on heal, on leader promotion/restart, at boot, and in
  the 1500 ms retry loop — a healed or restarted node converges on its own.

### Why blockchain-*structured*, but honestly not mined

Blocks + `prevHash` chaining buys **tamper-evidence**: edit any historic
amount and `/verify` pinpoints the broken index (try the dashboard's
*Tamper block 1* button). What it does **not** buy here is permissionless
consensus — there is no PoW, no mining race, and no Sybil resistance. Safety
comes from the majority-seal rule over three known, admin-configured peers:
a block exists on a node only after a majority acked the identical block.
That is the honest claim, and the UI badges say so.

## Quickstart — run the real backend

**Prerequisite:** Node.js 18+ (`node --version`). No `npm install` — there
are no dependencies.

### Option 1 — launcher script (recommended)

Windows PowerShell:

```powershell
cd D:\chintan_test_systems\tp2\hackathons\inventra-2026\prototype
.\scripts\start-cluster.ps1   # or: node scripts/start-all.js
```

bash (macOS/Linux/WSL/Git Bash):

```bash
cd hackathons/inventra-2026/prototype
node scripts/start-all.js
```

Then open **http://127.0.0.1:4101/simulator/** for the simulator dashboard.

### Option 2 — five terminals by hand

Windows PowerShell (repeat per terminal, changing the id/port):

```powershell
# terminal 1 — node A
$env:NODE_ID='A'; $env:PORT='4101'
$env:PEERS='A=http://127.0.0.1:4101,B=http://127.0.0.1:4102,C=http://127.0.0.1:4103,D=http://127.0.0.1:4104,E=http://127.0.0.1:4105'
node server/server.js

# terminals 2-5 — node B/C/D/E (same PEERS line, different NODE_ID/PORT)
```

bash:

```bash
export PEERS='A=http://127.0.0.1:4101,B=http://127.0.0.1:4102,C=http://127.0.0.1:4103,D=http://127.0.0.1:4104,E=http://127.0.0.1:4105'
NODE_ID=A PORT=4101 node server/server.js   # terminal 1
NODE_ID=B PORT=4102 node server/server.js   # terminal 2
NODE_ID=C PORT=4103 node server/server.js   # terminal 3
NODE_ID=D PORT=4104 node server/server.js   # terminal 4
NODE_ID=E PORT=4105 node server/server.js   # terminal 5
```

npm shortcuts also work (same thing, from the prototype root):
`npm run start:a` · `npm run start:b` · `npm run start:c` · `npm run start:d` · `npm run start:e`.
`npm run start:all` launches all five via `scripts/start-all.js`.

**Config reference** (env vars; `--node/--port/--data/--peers` flags also accepted):

| Variable   | Default                              | Meaning                                  |
|------------|--------------------------------------|------------------------------------------|
| `NODE_ID`  | `A`                                  | This node's id (`A`\|`B`\|`C`\|`D`\|`E`) |
| `PORT`     | 4101–4105 by id                      | Listen port                              |
| `DATA_DIR` | `server/data/<NODE_ID>`              | Folder holding `chain.json`              |
| `PEERS`    | loopback 4101–4105                   | Comma list `id=url` for all five nodes   |

Delete `server/data/` to start completely fresh, or use the dashboard's
**Reset cluster** button (`POST /admin/reset` on every node).

### No backend handy? Use the simulator

Open [`simulator/index.html`](simulator/) directly in a browser — same
dashboard ideas, single-file, zero install. The simulator frontend now talks
to the real backend at `http://127.0.0.1:4101/simulator/`. If the cluster is
not running, the page shows unreachable nodes.

## Endpoints

All responses are JSON (`{error}` on failure). CORS is `*`.

| Endpoint            | Method | Behaviour                                                                 |
|---------------------|--------|---------------------------------------------------------------------------|
| `/tx`               | POST   | Leader only (else `409 {error:not_leader,leaderId}`). Body `{idempotencyKey,from,to,amount,asset,tier}`. Duplicate key → `{duplicate:true}`, no block. Majority ack → seal + broadcast commit. No majority → `{pending:true}` (202), retried automatically. |
| `/replicate`        | POST   | Follower validates hash/`prevHash`/index, stores block as *tentative* (not applied) → `{ok:true}`; mismatch → `{needSync:true,height}`. |
| `/commit`           | POST   | Follower appends + applies a validated block. Idempotent: same index+hash → `{ok:true,duplicate:true}` no-op. |
| `/ae` / `/ae_resp`  | POST   | Raft AppendEntries (leader → followers) and responses. Internal protocol. |
| `/rv` / `/rv_resp`  | POST   | Raft RequestVote (candidate → peers) and responses. Internal protocol. |
| `/state`            | GET    | `{nodeId,leaderId,term,role,crashed,allowedPeers,height,tipHash,balances,balancesUSD,txs,pending,counters,appliedKeyCount,commitIndex,logLength,reputation,excluded,dupDetected,walLength}`. When crashed: minimal `{crashed:true,…}`. |
| `/verify`           | GET    | Recomputes hash chain + WAL → `{ok,brokenIndex,brokenSeq,nodeId,height}`. |
| `/blocks`           | GET    | Full chain (used internally for follower catch-up pulls). |
| `/merkle`           | GET    | Merkle root over committed txs → `{root,leaves,txs}`. |
| `/merkle_proof`     | GET    | `?key=<idempotencyKey>` → `{ok,proof,root}` inclusion proof. |
| `/reconciliation`   | GET    | Cross-node reconciliation → `{consistent,committedCount,missing,dupFx,statusMismatch,balanceMismatch,unresolved,txs,...}`. |
| `/naive_compare`    | GET    | Naive vs protected script comparison → `{protected,naive}`. |
| `/flight`           | GET    | Flight recorder snapshots → `{snapshots,snapshotSeq,nodeId}`. |
| `/admin/partition`  | POST   | `{groups:[[ids],[ids]]}` — sets this node's `allowedPeers` to its own group. |
| `/admin/heal`       | POST   | `{groups:[[ids]]}` — clears partition, restores all peers. |
| `/admin/crash`      | POST   | Simulated crash: everything except `/state` + `/admin/restart` returns 503. |
| `/admin/restart`    | POST   | Reloads `chain.json`, replays balances, re-verifies → `{verifyOk,brokenIndex}`. |
| `/admin/set-leader` | POST   | `{leaderId,term}` — sets leader; `term = max(current+1, provided)`. |
| `/admin/tamper`     | POST   | `{blockIndex,amount}` — edits a block's amount **without rehashing** (demo). |
| `/admin/reset`      | POST   | Reinitialize genesis state (for demos/tests). |
| `/admin/netting`    | POST   | Runs settlement netting window over confirmed payments → `{grossCount,netCount,transfers,dustEntries,...}`. |
| `/admin/dispute/open`| POST  | `{key}` — opens a dispute needing 2-of-3 approvals. |
| `/admin/dispute/vote`| POST  | `{nodeId}` — votes on open dispute (A/B/C). |
| `/admin/byzantine`  | POST   | `{targetId}` — designated node double-signs conflicting entries (demo). |
| `/admin/byzantine/forgive`| POST| `{targetId}` — forgives/excludes-reverts a Byzantine node. |
| `/admin/voucher/issue`| POST | `{payer,receiver,amount,asset,expiryTicks}` — issues offline signed voucher. |
| `/admin/voucher/settle`| POST | Settles all queued vouchers through consensus. |
| `/admin/voucher/double`| POST | Attempts double-redeem of last voucher (should be blocked). |
| `/admin/repair/generate`| POST| `{reason}` — generates auto-repair proposal for divergence. |
| `/admin/repair/vote` | POST  | `{propId,nodeId}` — votes on repair proposal. |
| `/admin/fuzz/start` | POST   | `{seed}` — starts seeded chaos fuzzer (200 ops, invariants after each). |
| `/admin/fuzz/stop`  | POST   | Stops the fuzzer. |
| `/admin/private/toggle`| POST | Toggles private commitment mode on this node. |
| `/`, `/app.js`, `/styles.css`, `/simulator/*` | GET | Static dashboard/simulator files. `data/` and dotfiles → 404. |

## Chaos demo walkthrough (for judges)

1. **Happy path.** Create a payment ₹50 ALICE → BOB. All five cards show
   height 1 and identical balances; one committed block appears in the table.
2. **Replay protection.** Press *Replay last (same key)* a few times.
   `duplicatesDetected` climbs; height and balances never move. Duplicate
   financial effects stay at 0 in reconciliation.
3. **Burst.** *Burst 10* sends ten distinct payments — heights climb in
   lockstep on all nodes.
4. **Partition.** *Partition C off* → create a payment. A+B+D+E seal it
   (majority 3-of-5); C's badge shows `PARTITION [C]` and its height lags.
   *Run reconciliation* now honestly lists C as unresolved/divergent.
   *Heal all* → the leader pushes the missing block; heights converge
   without touching C.
5. **Leader crash + auto-election.** *Crash leader* → payments get
   `not_leader` until followers re-elect a new leader (automatic, typically
   within a few seconds). *Restart node* → A replays its `chain.json`,
   catches up, balances match.
6. **Tamper-evidence.** *Tamper block 1 (on A)* then *Verify chains*:
   A reports `brokenIndex=1`, B/C/D/E still verify clean — the edit is local
   and detectable, exactly what hash-chaining is for. (*Reset cluster* to
   clean up afterwards.)
7. **Pending under minority.** Partition so the leader is isolated
   (crash the other followers): submissions return `PENDING`, persist on
   the leader, and seal automatically once a majority is reachable again.

## Ambitious features (all real, server-side)

- **Auto-election:** Raft-style terms, restricted voting, heartbeats, leader
  crash → re-election. Verified by killing the leader and watching a new one
  emerge.
- **HLC timestamps + causal tracing:** Every message/event stamped with a
  hybrid logical clock; click any transaction row for its hop-by-hop trace.
- **Settlement netting + dust:** `/admin/netting` nets confirmed payments per
  currency pair, with explicit dust rounding entries against the DUST account.
- **Dispute arbitration:** `/admin/dispute/open` + `/admin/dispute/vote`
  (2-of-3 approvals from A/B/C) appends a compensating REVERSAL entry.
- **Byzantine equivocation:** `/admin/byzantine` makes a node double-sign
  conflicting entries → detection via gossip cross-check → exclusion flag +
  reputation penalty (−0.8).
- **Offline vouchers:** `/admin/voucher/issue` creates a hash-chained signed
  voucher that settles through consensus exactly once by nonce+key;
  double-redeem is rejected.
- **Auto-repair:** `/admin/repair/generate` detects divergence and generates
  a proposal; nodes vote; approved repairs append catch-up entries additively
  (no silent overwrites).
- **Finality tiers:** Instant (leader-provisional, revocable), Standard
  (majority commit), Vault (full quorum + 2s delay before apply).
- **Merkle certificates:** `/merkle` computes a SHA-256 Merkle root over
  committed txs; `/merkle_proof` verifies inclusion.
- **Private mode:** `/admin/private/toggle` masks amounts as commitments in
  panels while aggregates still verify (commitment demo, not ZK proofs).
- **Chaos fuzzer:** `/admin/fuzz/start` runs a seeded 200-op fuzzer asserting
  conservation, exactly-once effects, ≤1 leader/term, committed-prefix
  matching, and no negative balances after every op.
- **Naive baseline:** `/naive_compare` runs the same scripted scenario with
  and without protection, reporting duplicate financial effects (protected: 0;
  naive: >0).

## Evaluation evidence

Automated end-to-end test — spawns five real node processes on ports
4191–4195 with temp data dirs and asserts each property above:

```bash
npm test            # or: node scripts/e2e-real.js
```

It checks: (1) leader election converges, (2) commit updates balances on all
nodes, (3) replaying the same key is a detected duplicate with no new block,
(4) a partitioned node lags while the majority commits, (5) after heal the
lagging node catches up with matching balances, (6) a crashed-and-restarted
node replays persisted balances exactly, (7) tampered block 1 is flagged by
`/verify` on that node only, (8) reconciliation reports CONSISTENT, (9)
Merkle inclusion proof verifies, (10) naive vs protected shows duplicate
effects = 0 for protected.
Exit code is non-zero on any failure.

## Honest scope & limitations

- **Control-plane admin endpoints are a demo harness.** `/admin/*`
  (partition, crash, set-leader, tamper, reset) exist so judges can break
  things from the dashboard. They are unauthenticated — fine for a hackathon
  demo on localhost, **not** for production.
- **Leader election is real Raft-style.** The backend runs auto-election
  (terms, restricted voting, heartbeats, leader crash → re-election) in
  `server/server.js`. The `/admin/set-leader` endpoint still exists for
  manual override but is not required.
- **Majority-sealed ≠ mined.** No PoW; safety = majority acknowledgement
  (3 of 5) over five known peers, persisted per node. Crash faults are
  modelled; Byzantine equivocation is detectable via gossip cross-check and
  the offending node is excluded from quorum, but arbitrary Byzantine
  behaviour is not fully prevented by the seal rule alone.
- **Fixed demo FX** ₹83.333/$1 is display-only; INR and USD settle in
  separate per-asset balances, and reconciliation checks conservation
  per asset (dust/rounding entries are booked explicitly via netting).
- **Single-machine demo:** five processes on one host, loopback HTTP, no TLS,
  no auth. Persistence is one `chain.json` per node (atomic rename), which
  is a ledger file, not a database — appropriate at this scale.
- **Simulator frontend** (`simulator/`) talks to the real backend over HTTP.
  It is not a standalone in-browser simulation anymore — open
  `http://127.0.0.1:4101/simulator/` with the cluster running.

## Files

| Path                  | What it is                                                        |
|-----------------------|-------------------------------------------------------------------|
| `index.html` / `app.js` / `styles.css` | Real-backend dashboard (root, unchanged).                 |
| `server/server.js`    | The 5-node backend with real Raft auto-election + all features (Node core modules only, zero deps). |
| `simulator/index.html` / `styles.css` | Simulator frontend UI (unchanged).                          |
| `simulator/app.js`    | Simulator API client — talks to real backend over HTTP.           |
| `scripts/e2e-real.js` | End-to-end test harness (5 child processes, temp data dirs).      |
| `scripts/start-all.js`| Launcher for all 5 nodes.                                         |
| `scripts/run-cluster.js`| Alternative cluster launcher.                                   |
| `package.json`        | `start:a/b/c/d/e` + `start:all` + `test` scripts; no deps.        |

## AI-assistance disclosure

This codebase was built with AI coding assistance (an AI agent in the
OpenCode harness) under human direction: the human specified the
architecture, inclusion rules, and honesty constraints (no fake mining
claims, plain statement of limitations), and verified behaviour with
the automated e2e test (21/21 checks pass). All money is fictional;
no real payment rails are involved.
