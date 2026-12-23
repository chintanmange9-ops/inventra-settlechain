# SettleChain Reconciler — INVENTRA 2026 / PS-02 Prototype

A single-page **vanilla HTML/CSS/JS simulator** (no external libraries, no CDN, no backend, no build step) of a fault-tolerant distributed payment reconciliation system. Five simulated nodes (A–E) each keep an **independent ledger** and communicate only through an explicit message queue with controllable latency, loss, duplication, reorder jitter and partitions. Payments apply exactly once on majority commit (weighted quorum — see Novel §4).

> **Honest framing:** this is a **“Raft-style simulator subset, not production Raft”** and **fictional money only**. It demonstrates consensus, idempotency, WAL recovery and reconciliation mechanics in one browser process. It is not production consensus, not real money movement, and has no networking, persistence server, or cryptographic identity infrastructure. Built during INVENTRA window with AI coding assistance; disclosed per brief attribution guideline.

## Run

```bash
# option 1: just open index.html in a browser
# option 2 (recommended — gives crypto.subtle a secure context):
python -m http.server 8000
# then visit http://localhost:8000
```

SHA-256 uses `crypto.subtle` when available; in non-secure contexts the code falls back to a labelled FNV-based hash (demo only) rather than failing silently.

## Architecture (text diagram)

```
Client (form / bots / scenarios / vouchers)
  └─ sends logical payment {idempotencyKey, sender, receiver, amount, asset, tier}
        │
        ▼  message queue (per-link latency ±, loss %, duplication %, jitter, partition hold)
┌─────────┬─────────┬─────────┬─────────┬─────────┐
│ Node A  │ Node B  │ Node C  │ Node D  │ Node E  │   each: own balances (INR+USD),
│ leader/ │ follower│ ...     │         │         │   own log, own hash-chained WAL,
│ candid. │         │         │         │         │   own applied-keys inbox, own HLC
└─────────┴─────────┴─────────┴─────────┴─────────┘
  Raft-style loop: randomized election timeouts → RequestVote (restricted voting:
  candidate log ≥ voter's) → leader AppendEntries with prevLogIndex/prevLogTerm
  consistency check + repair → weighted-majority commit → state-machine apply
  exactly once per log index. Flight recorder snapshots every leader commit.
```

Key mechanisms, all inspectable in the UI:

- **Independent ledgers** — five separate balance/log/WAL objects; never one shared array rendered three ways.
- **Message queue** — every inter-node message carries an HLC stamp; cross-partition messages are *held* (counted) and delivered on heal. Packet dots animate on the topology graph.
- **Consensus subset** — terms, restricted voting, heartbeats, leader crash + re-election, log replication with consistency check and divergent-uncommitted repair (committed entries are never truncated). Described honestly in-app as a simulator subset.
- **Payments** — lifecycle INITIATED → PENDING → CONFIRMED, plus FAILED (validation / insufficient funds at apply; entry still logged) and REVERSED (dispute compensating entry; original untouched). Retries reuse the **same idempotency key**; the leader log/inbox dedups, and each node's state machine dedups again at apply (outbox/inbox pattern). Duplicate *financial effects* must stay 0 in protected mode.
- **Hash-chained WAL** — per-node append-only events, each SHA-256 over `prevHash + canonical JSON`, appended through an async ordered queue. Restart = WAL replay (log + commit horizon + terms) rebuilding balances, shown identical to pre-crash. “Tamper selected entry” + “Verify chain” pinpoints the broken WAL seq.
- **HLC timestamps** — physical ms + logical counter, monotonic per node, stamped on every message/event; click any transaction row for its hop-by-hop causal trace (node, term, HLC, delay).
- **Flight recorder** — deep-clone snapshot after every leader commit (last 400 kept), timeline slider scrubbing renders read-only historical ledgers/balances/leader; “Return to Live” exits.
- **Reconciliation engine** — compares all nodes by key/index: missing committed entries, duplicate effects, status mismatches, per-currency balance mismatches, unresolved pending. **CONSISTENT** is shown only if every committed entry is on all live nodes, balances are equal, and nothing is unresolved — otherwise honest UNRESOLVED/PENDING counts. JSON + CSV export included.
- **Chaos controls** — partition (1–2 node minority selector), heal, kill leader, restart node (WAL replay), delay next confirmation, replay last payment ×3, duplicate flood ×10, burst 20, network sliders.
- **Naive baseline** — toggle to a deliberately simple shared ledger (no consensus, no idempotency; retries re-apply) plus a scripted side-by-side comparison (fixed 6-payment script + 2 replays) reporting duplicate effects and final balance error vs expected.
- **Chaos fuzzer** — seeded PRNG (`mulberry32`), 200 ops (~120 ms apart): pay (INR/USD), replay, partition/heal, kill/restart leader, delay. Invariants asserted after **every** op: per-currency conservation, exactly-once effects (protected), ≤1 leader per term, identical committed prefixes, no negative settled balances. Stops on first violation with a final report (seed, ops, violations); deterministic op sequence per seed.
- **Topology** — SVG pentagon graph, edges coloured by partition/down state, animated in-flight packets, leader crown, per-node status.
- **Scenarios** — Happy path, Split-brain heal, Duplicate flood, Leader assassination (one-click deterministic scripts).

## Novel features

All ten live in the **“Novel features”** panel (top of the main column) plus tier/asset selectors in the payment form.

1. **Merkle reconciliation certificates** — every report computes a Merkle root over committed/applied txs (SHA-256 leaves of canonical tx JSON, odd-node duplication, sorted by log index). The panel shows the root, a “Verify a transaction” picker displays the inclusion-proof sibling path, and verification folds the proof live against the root. Exported JSON includes `merkleRoot`, `merkleLeaves` and per-tx `merkleProofs`.
2. **Private reconciliation mode** — masks per-tx and per-balance amounts with commitments `SHA-256(amount|salt|txid)` (short hex shown). Reconciliation still asserts *aggregate* per-currency totals equal across live nodes without revealing individual amounts in the panels. **Honest label: commitment demo, not ZK proofs** — the underlying simulator state remains in browser memory; this is a presentation/verification demo, not confidentiality against the host.
3. **Offline signed vouchers** — a merchant issues a voucher (payer, receiver, amount, asset, expiry tick, nonce) signed with an issuer key and chained to the previous voucher hash, queueing it locally. On heal (or manual settle) it settles through consensus exactly once via its stable key `voucher-<nonce>` plus a per-node redeemed-nonce set. Double-redeeming the same nonce is rejected by leader dedup and counted (`voucherDoubleBlocked`, per-voucher counters). Expiry is by simulation tick. Demo keys are in-code strings — not real PKI.
4. **Reputation-weighted quorum** — nodes start at weight 1.00. Equivocation evidence −0.8, WAL-tamper evidence −0.3 (clamped ≥0.10); clean caught-up participation restores +0.01 slowly. Commits and elections require acking weight **> 50% of total member weight** (excluded nodes leave the membership denominator). Weights are shown in node panels, the metrics header and the Novel panel; the ≤1-leader-per-term safety invariant is still asserted by the fuzzer.
5. **Auto-repair proposals** — post-heal divergence/missing entries auto-generate a proposal (per-node missing index/key list) instead of silently overwriting. Nodes vote with buttons (weighted majority required); only then are *additive* catch-up entries appended through consensus (already-applied nodes dedup by key — no second effect). Rejected proposals stay listed with the reason; approvals without a leader queue as APPROVED-QUEUED.
6. **What-if timeline branching** — from any flight-recorder scrub position, “Branch from here” deep-clones that snapshot into a sandbox. Branch test payments / node-kill toggles mutate only the clone; a side-by-side mini-table compares branch vs live balances and unresolved counts. Discarding the branch never touches live. (Sandbox operates on cloned ledger summaries — it does not fork the live timers/message queue.)
7. **Adversarial actors** — Double-spend bot (races the leader-ledger sender's *entire* balance to two merchants with fresh keys; the second must FAIL insufficient-funds at apply, never negative), Replay bot (×20 same-key flood with detected/suppressed count), and Delayed-confirmation bot (holds the next AE ack). Activity feed + detection counters in the Novel panel.
8. **Finality tiers** — per payment: **Instant** (leader applies pre-commit as PROVISIONAL and revocable; majority commit finalizes the single effect, truncation by a new leader locally compensates/reverses it), **Standard** (majority commit — default), **Vault** (apply waits for full-quorum replication *and* a 2 s delay window after commit). Tier + asset appear per transaction row; the Novel panel counts outcomes per tier; PROVISIONAL counts as unresolved in reconciliation.
9. **Multi-asset + dust accounting** — payments in INR or USD on separate per-account ledgers (initial totals ₹3,000 and $320 asserted separately, including in the fuzzer). Fixed demo FX **₹83.333 = $1**. Netting windows net per currency; USD→INR conversion rounding residuals become explicit dust entries (paired sender↔DUST-account adjustments inside the NETTING entry) so per-currency conservation holds exactly. The DUST account is visible on node panels when non-zero.
10. **Judge Challenge mode** — “Break it if you can” raises latency/loss/duplication/jitter to high chaos, runs a survival clock and attempts counter, and asserts invariants continuously: any violation flashes the dashboard red, logs the exact op sequence (seed + labelled ops, exportable as JSON for reproduction). Random-break attempts perform real chaos ops (burst, partition, kill, restart, replay, delay).

### Novel-feature limitations (honest)

- Merkle/proof and commitment hashing reuse the same `crypto.subtle` path as the WAL (with the non-secure-context fallback noted above); roots are recomputed from live summaries when the committed set changes.
- “Private” masks presentation only — exports and the underlying page state still contain amounts. It asserts aggregate equality; it does not prove equality in zero knowledge.
- Voucher signatures and Byzantine proposal signatures use in-code demo keys (`VOUCHERKEY-<payer>`, `PROPKEY-<node>`); detection logic (conflicting signed variants for one index, cross-checked by gossip) is real, the key management is not.
- Reputation is a heuristic score, not a production trust system; weighted quorum still relies on the simulator's single-process membership list.
- Vault full-quorum gating reads the current leader's matchIndex from shared simulator state (single-process shortcut, labelled as such in code).
- Branching clones ledger summaries, not running node processes — branch chaos is a ledger-level sandbox by design.
- Judge Challenge random ops are labelled for reproduction, but wall-clock message timing is not bit-exact reproducible; the seeded fuzzer is the deterministic path.

## Evaluation metrics (definitions)

| Metric | Meaning |
|---|---|
| Total processed | Logical payments created (retries of the same key do not increment). |
| Duplicates detected | Same-key submissions suppressed at leader log/inbox or per-node apply dedup (plus network duplicate deliveries counted separately in net stats). |
| Duplicate financial effects | Keys with `effectCounts > 1` on any node — must remain **0** in protected mode. |
| Unresolved | Transactions in INITIATED/PENDING (incl. PROVISIONAL Instant) not yet final. |
| Committed | Distinct log indices present as committed on ≥1 node. |
| Leader/term, quorum | Current leader and term; weighted quorum threshold (ack weight > 50% of total). |
| Last recovery | Last node-restart replay+resync time, or post-heal convergence-to-CONSISTENT time. |
| Reconciliation verdict | CONSISTENT only under the strict conditions above; otherwise counts are reported honestly. |
| Fuzzer report | Seed, ops executed, passes, violations (stops on first violation). |

## Project layout

```
prototype/
  index.html   — dashboard UI (all controls, topology, panels, novel features, flight recorder)
  styles.css   — dark engineering dashboard styling (vanilla CSS)
  app.js       — simulator: message queue, Raft-style consensus, WAL, reconciliation,
                 Merkle, vouchers, repair, branching, bots, finality, multi-asset, fuzzer
  README.md    — this file
```

No installs, no build, no external assets. Fictional data throughout: accounts ALICE/BOB/CAROL/DAN/OPS (plus DUST), fictional ₹/$ amounts, fixed demo FX.
