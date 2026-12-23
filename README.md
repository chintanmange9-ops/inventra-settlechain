# SettleChain Reconciler — INVENTRA PS-02

**Fault-tolerant distributed payment reconciliation across a real 3-node backend.**
The dashboard talks to three independent Node.js processes. Payments hit the
leader, are replicated to followers, and are **sealed into persisted,
hash-chained blocks only when a majority (2 of 3) acknowledges them**.
Duplicate submissions (same idempotency key) are detected *before* sealing —
they never create a second block and never move money twice.

> **Fictional money.** All balances are demo numbers. There is **no mining /
> proof-of-work**: blocks are majority-sealed, not mined. See
> [Honest scope](#honest-scope--what-this-is-and-isnt) below.

A zero-install single-file simulator of the same ideas lives in
[`simulator/`](simulator/) — open `simulator/index.html` in a browser with no
server at all, including on static hosting where the backend is unreachable.

---

## Architecture

```
                        ┌──────────── real HTTP (127.0.0.1) ────────────┐
                        │                                               │
  Dashboard (browser)   │   Node A :4101        Node B :4102    Node C :4103
  index.html / app.js ──┼──► POST /tx ──► leader replicates candidate block
  polls /state 1.5s     │        │            POST /replicate ──► tentative (not applied)
                        │        │            acks ≥ majority (2 of 3)?
                        │        ├─ yes ─► SEAL block locally (append + apply + persist)
                        │        │         broadcast POST /commit ──► followers append + apply
                        │        └─ no  ─► tx stays PENDING (persisted); leader retries
                        │                  replication + catch-up sync every 1500 ms
                        └───────────────────────────────────────────────────────┘

  Each node persists its own ledger file:  server/data/<NODE_ID>/chain.json
  (atomic tmp+rename on every mutation; balances rebuilt by replaying the chain)
```

- **One codebase, three processes.** `server/server.js` is the same file for
  every node; `NODE_ID` decides who it is. Node **core modules only**
  (`http`/`fs`/`crypto`/`path`) — zero npm dependencies, nothing to install.
- **Block** = `{index, prevHash, term, txs:[one tx], ts, hash}` where
  `hash = SHA256(canonical JSON without hash)`. Genesis (index 0) points at
  64 zero-hashes and carries the starting balances in its `meta`
  (INR: ALICE 1000, BOB 800, CAROL 600, DAN 400, OPS 200 — total ₹3000;
  USD seeded smaller: 120/96/72/48/24 — total $360).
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

### Option 1 — launcher scripts (recommended)

Windows PowerShell:

```powershell
cd D:\chintan_test_systems\tp2\hackathons\inventra-2026\prototype
.\scripts\run-cluster.ps1
```

bash (macOS/Linux/WSL/Git Bash):

```bash
cd hackathons/inventra-2026/prototype
bash scripts/run-cluster.sh
```

Then open **http://127.0.0.1:4101/** (any of 4101–4103 serves the dashboard).

### Option 2 — three terminals by hand

Windows PowerShell (repeat per terminal, changing the id/port):

```powershell
# terminal 1 — node A
$env:NODE_ID='A'; $env:PORT='4101'
$env:PEERS='A=http://127.0.0.1:4101,B=http://127.0.0.1:4102,C=http://127.0.0.1:4103'
node server/server.js

# terminal 2 — node B   ($env:NODE_ID='B'; $env:PORT='4102'; same PEERS line)
# terminal 3 — node C   ($env:NODE_ID='C'; $env:PORT='4103'; same PEERS line)
```

bash:

```bash
export PEERS='A=http://127.0.0.1:4101,B=http://127.0.0.1:4102,C=http://127.0.0.1:4103'
NODE_ID=A PORT=4101 node server/server.js   # terminal 1
NODE_ID=B PORT=4102 node server/server.js   # terminal 2
NODE_ID=C PORT=4103 node server/server.js   # terminal 3
```

npm shortcuts also work (same thing, from the prototype root):
`npm run start:a` · `npm run start:b` · `npm run start:c`.

**Config reference** (env vars; `--node/--port/--data` flags also accepted):

| Variable   | Default                              | Meaning                                  |
|------------|--------------------------------------|------------------------------------------|
| `NODE_ID`  | `A`                                  | This node's id (`A`\|`B`\|`C`)           |
| `PORT`     | 4101 / 4102 / 4103 by id             | Listen port                              |
| `DATA_DIR` | `server/data/<NODE_ID>`              | Folder holding `chain.json`              |
| `PEERS`    | loopback 4101–4103                   | Comma list `id=url` for all three nodes  |

Delete `server/data/` to start completely fresh, or use the dashboard's
**Reset cluster** button (`POST /admin/reset` on every node).

### No backend handy? Use the simulator

Open [`simulator/index.html`](simulator/) directly in a browser — same
dashboard ideas, single-file, zero install. On static hosting (where ports
4101–4103 are unreachable) the real-backend dashboard shows an offline
banner pointing here.

## Endpoints

All responses are JSON (`{error}` on failure). CORS is `*`.

| Endpoint            | Method | Behaviour                                                                 |
|---------------------|--------|---------------------------------------------------------------------------|
| `/tx`               | POST   | Leader only (else `409 {error:not_leader,leaderId}`). Body `{idempotencyKey,from,to,amount,asset}`. Duplicate key → `{duplicate:true}`, no block. Majority ack → seal + broadcast commit. No majority → `{pending:true}` (202), retried automatically. |
| `/replicate`        | POST   | Follower validates hash/`prevHash`/index, stores block as *tentative* (not applied) → `{ok:true}`; mismatch → `{needSync:true,height}`. |
| `/commit`           | POST   | Follower appends + applies a validated block. Idempotent: same index+hash → `{ok:true,duplicate:true}` no-op. |
| `/state`            | GET    | `{nodeId,leaderId,term,crashed,allowedPeers,height,tipHash,balances,txs,pending,counters,appliedKeyCount}`. When crashed: minimal `{crashed:true,…}`. |
| `/verify`           | GET    | Recomputes the hash chain → `{ok,brokenIndex}`. |
| `/blocks`           | GET    | Full chain (used internally for follower catch-up pulls). |
| `/admin/partition`  | POST   | `{groups:[[ids],[ids]]}` — sets this node's `allowedPeers` to its own group. |
| `/admin/crash`      | POST   | Simulated crash: everything except `/state` + `/admin/restart` returns 503. |
| `/admin/restart`    | POST   | Reloads `chain.json`, replays balances, re-verifies → `{verifyOk,brokenIndex}`. |
| `/admin/set-leader` | POST   | `{leaderId,term}` — sets leader; `term = max(current+1, provided)`. |
| `/admin/tamper`     | POST   | `{blockIndex,amount}` — edits a block's amount **without rehashing** (demo). |
| `/admin/reset`      | POST   | Reinitialize genesis state (for demos/tests). |
| `/`, `/app.js`, `/styles.css`, `/simulator/*` | GET | Static dashboard/simulator files. `data/` and dotfiles → 404. |

## Chaos demo walkthrough (for judges)

1. **Happy path.** Create a payment ₹50 ALICE → BOB. All three cards show
   height 1 and identical balances; one committed block appears in the table.
2. **Replay protection.** Press *Replay last (same key)* a few times.
   `duplicatesDetected` climbs; height and balances never move. Duplicate
   financial effects stay at 0 in reconciliation.
3. **Burst.** *Burst 10 (sequential)* sends ten distinct payments one at a
   time — heights climb in lockstep on all nodes.
4. **Partition.** *Partition C off* → create a payment. A+B seal it
   (majority 2-of-3); C's badge shows `PARTITION [C]` and its height lags.
   *Run reconciliation* now honestly lists C as unresolved/divergent.
   *Heal all* → the leader pushes the missing block; heights converge
   without touching C.
5. **Leader crash + promotion.** *Crash leader* → payments now get
   `not_leader`. *Promote B* (admin-driven — see limitations) → the new
   leader seals payments. *Restart node A* → A replays its `chain.json`,
   catches up, balances match.
6. **Tamper-evidence.** *Tamper block 1 (on A)* then *Verify chains*:
   A reports `brokenIndex=1`, B/C still verify clean — the edit is local
   and detectable, exactly what hash-chaining is for. (*Reset cluster* to
   clean up afterwards.)
7. **Pending under minority.** Partition so the leader is isolated
   (e.g. heal/promote tricks are unnecessary — crash both followers
   instead): submissions return `PENDING`, persist on the leader, and
   seal automatically once a majority is reachable again.

## Evaluation evidence

Automated end-to-end test — spawns three real node processes on ports
4191–4193 with temp data dirs and asserts each property above:

```bash
npm test            # or: node scripts/e2e-test.js
```

It checks: (1) commit updates balances on all nodes, (2) replaying the same
key is a detected duplicate with no new block/effect, (3) a partitioned C
lags while A+B reach majority, (4) after heal C catches up with matching
balances, (5) a crashed-and-restarted node replays persisted balances
exactly, (6) tampering block 1 on A is flagged by `/verify` on A only.
Exit code is non-zero on any failure. Latest run in this workspace:
**17/17 checks passed**.

## Honest scope & limitations

- **Control-plane admin endpoints are a demo harness.** `/admin/*`
  (partition, crash, set-leader, tamper, reset) exist so judges can break
  things from the dashboard. They are unauthenticated — fine for a hackathon
  demo on localhost, **not** for production.
- **Leader promotion is admin-driven, not auto-election.** The backend
  trusts `leaderId` set via `/admin/set-leader`; there is no Raft election
  in `server/server.js`. The **Raft-style auto-election logic lives in the
  single-file simulator** (`simulator/`) — stated plainly so the backend is
  never oversold as running consensus elections it doesn't run.
- **Majority-sealed ≠ mined.** No PoW; safety = majority acknowledgement
  over three known peers, persisted per node. Crash faults are modelled;
  arbitrary Byzantine equivocation (a node sealing two different blocks at
  one height) is detectable via `/verify`/reconciliation but not prevented
  by the seal rule alone.
- **Fixed demo FX** ₹83.333/$1 is display-only; INR and USD settle in
  separate per-asset balances, and reconciliation checks conservation
  per asset (no dust/rounding entries are booked).
- Single-machine demo: three processes on one host, loopback HTTP, no TLS,
  no auth. Persistence is one `chain.json` per node (atomic rename), which
  is a ledger file, not a database — appropriate at this scale.

## Files

| Path                  | What it is                                                        |
|-----------------------|-------------------------------------------------------------------|
| `index.html` / `app.js` / `styles.css` | Real-backend dashboard (root).                 |
| `server/server.js`    | The 3-node backend (Node core modules only, zero deps).           |
| `scripts/e2e-test.js` | End-to-end test harness (3 child processes, temp data dirs).      |
| `scripts/run-cluster.ps1` / `.sh` | Launchers for the 3-node cluster.                  |
| `package.json`        | `start:a/b/c` + `test` scripts; no dependencies.                  |
| `simulator/`          | Pre-existing zero-install single-file simulator (kept intact).    |

## AI-assistance disclosure

This codebase was built with AI coding assistance (an AI agent in the
OpenCode harness) under human direction: the human specified the
architecture, inclusion rules, and honesty constraints (no fake mining
claims, plain statement of the admin-driven leadership limitation), and
verified behaviour with the automated e2e test. All money is fictional;
no real payment rails are involved.
