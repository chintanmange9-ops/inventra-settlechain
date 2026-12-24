'use strict';
/* SettleChain dashboard client — polls the 3 real backend nodes every 1.5s.
   If every node is unreachable (e.g. static Pages hosting), shows the
   offline banner pointing at the cluster README + zero-install simulator. */
(function () {
  var host = (window.location && window.location.hostname) ? window.location.hostname : '127.0.0.1';
  var NODES = [
    { id: 'A', url: 'http://' + host + ':4101' },
    { id: 'B', url: 'http://' + host + ':4102' },
    { id: 'C', url: 'http://' + host + ':4103' },
    { id: 'D', url: 'http://' + host + ':4104' },
    { id: 'E', url: 'http://' + host + ':4105' },
  ];
  var ACCOUNTS = ['ALICE', 'BOB', 'CAROL', 'DAN', 'OPS'];
  var FX = 83.333;
  var GENESIS_TOTALS = { INR: 3000, USD: 360 };
  var states = { A: null, B: null, C: null, D: null, E: null }; // null = unreachable this poll
  var lastTx = null; // last submitted payload, incl. its idempotency key
  var polling = false;
  var snapshots = []; // flight-recorder snapshots (dashboard-recorded on state change)
  var flightIdx = null; // null = live; otherwise index into snapshots (read-only view)

  function $(id) { return document.getElementById(id); }
  function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) {
      return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
    });
  }
  function shortHash(h) { return h ? String(h).slice(0, 10) + '…' : '—'; }
  function newKey() {
    if (window.crypto && crypto.randomUUID) return crypto.randomUUID();
    return 'key-' + Date.now() + '-' + Math.random().toString(16).slice(2, 10);
  }
  function setStatus(msg) { $('statusBar').textContent = msg; }

  function fetchJson(url, opts, timeoutMs) {
    opts = opts || {};
    var ctrl = ('AbortController' in window) ? new AbortController() : null;
    var timer = ctrl ? setTimeout(function () { ctrl.abort(); }, timeoutMs || 3000) : null;
    var init = { method: opts.method || 'GET', headers: { 'Content-Type': 'application/json' } };
    if (opts.body) init.body = JSON.stringify(opts.body);
    if (ctrl) init.signal = ctrl.signal;
    return fetch(url, init).then(function (res) {
      return res.json().catch(function () { return null; }).then(function (data) {
        if (timer) clearTimeout(timer);
        return { status: res.status, body: data };
      });
    }).catch(function (e) {
      if (timer) clearTimeout(timer);
      throw e;
    });
  }
  function node(id) { return NODES.filter(function (n) { return n.id === id; })[0]; }
  function leaderId() {
    var ids = NODES.map(function (n) { return n.id; });
    for (var i = 0; i < ids.length; i++) {
      var s = states[ids[i]];
      if (s && !s.crashed && s.leaderId) return s.leaderId;
    }
    for (var j = 0; j < ids.length; j++) if (states[ids[j]] && states[ids[j]].leaderId) return states[ids[j]].leaderId;
    return 'A';
  }
  function referenceState() {
    var lid = leaderId();
    if (states[lid] && !states[lid].crashed) return states[lid];
    var ids = NODES.map(function (n) { return n.id; });
    for (var i = 0; i < ids.length; i++) if (states[ids[i]] && !states[ids[i]].crashed) return states[ids[i]];
    return null;
  }
  function duplicateEffectsIn(s) {
    if (!s || !s.txs) return 0;
    var seen = {}, fx = 0;
    s.txs.forEach(function (tx) {
      if (seen[tx.idempotencyKey]) fx++; else seen[tx.idempotencyKey] = true;
    });
    return fx;
  }

  /* ---- flight recorder: snapshot cluster state on every change ---- */
  function snapshotOf(s, id) {
    if (!s) return null;
    return {
      id: id, height: s.height, tipHash: s.tipHash, leaderId: s.leaderId, term: s.term,
      crashed: !!s.crashed, allowedPeers: s.allowedPeers || [], balances: s.balances || {},
      pending: (s.pending || []).length,
      processed: (s.counters && s.counters.processed) || 0,
      dups: (s.counters && s.counters.duplicatesDetected) || 0
    };
  }
  function recordSnapshot() {
    var snap = { t: Date.now(), nodes: {} }, any = false;
    NODES.map(function (n) { return n.id; }).forEach(function (id) {
      snap.nodes[id] = snapshotOf(states[id], id);
      if (states[id]) any = true;
    });
    if (!any) return;
    var sig = JSON.stringify(snap.nodes);
    var last = snapshots[snapshots.length - 1];
    if (last && last._sig === sig) return;
    snap._sig = sig;
    snapshots.push(snap);
    if (snapshots.length > 400) snapshots.shift();
  }

  /* ---- topology graph (3 backend nodes, live from /state) ---- */
  var TOPO_POS = { A: [320, 58], B: [552, 140], C: [432, 258], D: [208, 258], E: [88, 140] };
  function renderTopology(src) {
    var svg = $('topoSvg');
    if (!svg) return;
    var lid2 = null;
    NODES.map(function (n) { return n.id; }).forEach(function (id) { if (src[id] && src[id].leaderId) lid2 = src[id].leaderId; });
    if (flightIdx == null) lid2 = leaderId();
    function cut(a, b) {
      var sa = src[a], sb = src[b];
      if (!sa || !sb || sa.crashed || sb.crashed) return true;
      if (sa.allowedPeers && sa.allowedPeers.indexOf(b) < 0) return true;
      if (sb.allowedPeers && sb.allowedPeers.indexOf(a) < 0) return true;
      return false;
    }
    var pairs = [];
    ['A', 'B', 'C', 'D', 'E'].forEach(function (a, i) {
      ['A', 'B', 'C', 'D', 'E'].forEach(function (b, j) { if (j > i) pairs.push([a, b]); });
    });
    var out = pairs.map(function (p) {
      var c = cut(p[0], p[1]);
      var d = 'M' + TOPO_POS[p[0]][0] + ',' + TOPO_POS[p[0]][1] + ' L' + TOPO_POS[p[1]][0] + ',' + TOPO_POS[p[1]][1];
      var s = '<path id="edge-' + p[0] + p[1] + '" d="' + d + '" fill="none" stroke="' + (c ? '#FF4B18' : '#22c55e') + '" stroke-width="2" opacity="0.75"/>';
      if (!c) {
        [-1.7, -0.85, 0].forEach(function (off) {
          s += '<circle r="4" fill="#FF4B18"><animateMotion dur="2.6s" begin="' + off + 's" repeatCount="indefinite"><mpath href="#edge-' + p[0] + p[1] + '"/></animateMotion></circle>';
        });
      }
      return s;
    }).join('');
    out += NODES.map(function (n) { return n.id; }).map(function (id) {
      var s = src[id], p = TOPO_POS[id];
      var fill = !s ? '#ffffff' : s.crashed ? '#FFE4DC' : id === lid2 ? '#FFE9A8' : '#FFFDF6';
      var stroke = id === lid2 && s && !s.crashed ? '#FF4B18' : '#050505';
      var op = !s ? ' opacity="0.55"' : '';
      var crown = (s && !s.crashed && id === lid2) ? '<text x="' + p[0] + '" y="' + (p[1] - 42) + '" text-anchor="middle" font-size="20" fill="#FF4B18">♛</text>' : '';
      var sub = !s ? 'unreachable' : s.crashed ? 'crashed' : ('height ' + s.height + ' · term ' + s.term);
      return crown + '<circle cx="' + p[0] + '" cy="' + p[1] + '" r="34" fill="' + fill + '" stroke="' + stroke + '" stroke-width="2.5"' + op + '/>'
        + '<text x="' + p[0] + '" y="' + (p[1] + 1) + '" text-anchor="middle" font-weight="700" font-size="15" fill="#050505">Node ' + id + '</text>'
        + '<text x="' + p[0] + '" y="' + (p[1] + 18) + '" text-anchor="middle" font-size="10.5" fill="rgba(5,5,5,.66)">' + esc(sub) + '</text>';
    }).join('');
    svg.innerHTML = out;
  }

  /* ---- flight recorder display ---- */
  function renderFlight() {
    var range = $('flightRange');
    if (!range) return;
    var max = Math.max(0, snapshots.length - 1);
    range.max = String(max);
    var historical = flightIdx != null;
    if (!historical) range.value = String(max);
    var fm = $('flightMode');
    if (fm) { fm.textContent = historical ? 'HISTORICAL (read-only)' : 'LIVE'; fm.className = 'badge' + (historical ? ' hist' : ''); }
    if (!snapshots.length) {
      $('flightOut').textContent = 'No snapshots yet — snapshots record on every cluster state change.';
      $('flightInfo').textContent = 'Recording snapshots…';
      return;
    }
    var snap = snapshots[historical ? Math.min(flightIdx, max) : max];
    var lines = ['<li><b>' + (historical ? 'Snapshot ' + (Math.min(flightIdx, max) + 1) + ' of ' + snapshots.length : 'Latest (live)') + '</b> · ' + esc(new Date(snap.t).toLocaleTimeString()) + '</li>'];
    NODES.map(function (n) { return n.id; }).forEach(function (id) {
      var n = snap.nodes[id];
      if (!n) { lines.push('<li>Node <b>' + id + '</b>: unreachable at this moment.</li>'); return; }
      var bals = ACCOUNTS.map(function (a) { return a + ' ₹' + n.balances[a]; }).join(' · ');
      lines.push('<li>Node <b>' + id + '</b> — height <b>' + esc(n.height) + '</b>, leader <b>' + esc(n.leaderId) + '</b> term ' + esc(n.term)
        + (n.crashed ? ', <span class="bad">crashed</span>' : '') + ', pending ' + esc(n.pending) + '<br><span class="mono">' + esc(bals) + '</span></li>');
    });
    $('flightOut').innerHTML = '<ul>' + lines.join('') + '</ul>';
    $('flightInfo').textContent = historical
      ? 'Viewing history — controls still act on live nodes; return to live before mutating.'
      : 'Recording — ' + snapshots.length + ' snapshot(s), latest ' + new Date(snap.t).toLocaleTimeString();
  }

  /* ---- WAL / block inspector (reference node chain) ---- */
  function renderWal(ref) {
    var body = $('walBody');
    if (!body) return;
    var rows = '';
    var txs = (ref && ref.txs) || [];
    txs.slice().reverse().forEach(function (tx) {
      var sym = tx.asset === 'USD' ? '$' : '₹';
      rows += '<tr><td>' + esc(tx.blockIndex) + '</td><td class="mono">' + esc(shortHash(tx.blockHash)) + '</td>'
        + '<td>' + esc(tx.from) + ' → ' + esc(tx.to) + '</td><td>' + sym + esc(tx.amount) + ' ' + esc(tx.asset) + '</td>'
        + '<td class="mono">' + esc(String(tx.idempotencyKey).slice(0, 18)) + '</td></tr>';
    });
    body.innerHTML = rows || '<tr><td colspan="5" class="hint">No blocks yet — create a payment.</td></tr>';
    var parts = NODES.map(function (n) { return n.id; }).map(function (id) {
      var s = states[id];
      return 'Node ' + id + ': ' + (s ? 'height ' + s.height + ' · tip ' + shortHash(s.tipHash) : 'unreachable');
    });
    $('walSummary').textContent = 'WAL heights — ' + parts.join(' · ');
  }

  function render() {
    var ref = referenceState();
    var reachable = 0, live = 0;
    NODES.map(function (n) { return n.id; }).forEach(function (id) {
      if (states[id]) reachable++;
      if (states[id] && !states[id].crashed) live++;
    });
    $('offlineBanner').classList.toggle('hidden', reachable > 0);

    if (ref) {
      $('m-processed').textContent = (ref.counters && ref.counters.processed) || 0;
      $('m-dups').textContent = (ref.counters && ref.counters.duplicatesDetected) || 0;
      $('m-dupfx').textContent = duplicateEffectsIn(ref);
      var lagging = 0;
      NODES.map(function (n) { return n.id; }).forEach(function (id) {
        var s = states[id];
        if (s && !s.crashed && typeof s.height === 'number' && s.height < ref.height) lagging++;
      });
      $('m-unresolved').textContent = ((ref.pending || []).length) + lagging;
      $('m-committed').textContent = (ref.txs || []).length;
      $('m-leader').textContent = ref.leaderId + ' / term ' + ref.term;
    } else {
      ['m-processed', 'm-dups', 'm-dupfx', 'm-unresolved', 'm-committed', 'm-leader'].forEach(function (id) {
        $(id).textContent = '—';
      });
    }
    $('m-reachable').textContent = reachable + ' / ' + NODES.length + (live < reachable ? ' (' + live + ' live)' : '');

    var lid = leaderId();
    var cards = NODES.map(function (n) {
      var s = states[n.id];
      var head = '<div class="nodecard' + (!s ? ' down' : s.crashed ? ' down' : n.id === lid ? ' leader' : '') + '">';
      head += '<h3>Node ' + n.id + ' <span class="mono" style="font-size:11px;font-weight:400">:' + n.url.split(':').pop() + '</span>';
      if (s && !s.crashed && n.id === lid) head += '<span class="tag leader">&#9813; Leader</span>';
      if (s && s.crashed) head += '<span class="tag crashed">Crashed</span>';
      if (!s) head += '<span class="tag crashed">Unreachable</span>';
      head += '</h3>';
      if (!s) return head + '<p class="kv">No response from this process. Is the cluster running?</p></div>';
      head += '<p class="kv">Role <strong>' + esc(n.id === lid ? 'leader' : 'follower') + '</strong> · term <b>' + esc(s.term) + '</b> · height <b>' + esc(s.height) + '</b></p>';
      head += '<p class="kv">Tip <span class="mono">' + esc(shortHash(s.tipHash)) + '</span> · pending <b>' + esc(s.crashed ? '—' : (s.pending || []).length) + '</b></p>';
      if (!s.crashed && s.allowedPeers && s.allowedPeers.length < 3) {
        head += '<p class="kv"><span class="tag partition">Partition [' + esc(s.allowedPeers.join(',')) + ']</span></p>';
      }
      if (s.crashed) return head + '<p class="kv">Crashed — press <b>Restart node</b> to replay its persisted chain.</p></div>';
      var chips = ACCOUNTS.map(function (a) { return '<span>' + a + ' ₹' + esc(s.balances[a]) + '</span>'; }).join('')
        + ACCOUNTS.map(function (a) { return '<span class="usd">' + a + ' $' + esc(s.balances['USD_' + a]) + '</span>'; }).join('');
      head += '<div class="bal">' + chips + '</div>';
      head += '<p class="kv">processed <b>' + esc(s.counters && s.counters.processed) + '</b> · duplicates <b>' + esc(s.counters && s.counters.duplicatesDetected) + '</b></p>';
      return head + '</div>';
    }).join('');
    $('nodeGrid').innerHTML = cards;

    var rows = '';
    if (ref) {
      (ref.txs || []).forEach(function (tx) {
        var sym = tx.asset === 'USD' ? '$' : '₹';
        rows += '<tr><td>' + esc(tx.blockIndex) + '</td><td class="mono">' + esc(shortHash(tx.blockHash)) + '</td>'
          + '<td>' + esc(tx.from) + ' → ' + esc(tx.to) + '</td><td>' + sym + esc(tx.amount) + ' ' + esc(tx.asset) + '</td>'
          + '<td class="mono">' + esc(String(tx.idempotencyKey).slice(0, 18)) + '</td>'
          + '<td><span class="pill CONFIRMED">COMMITTED</span></td></tr>';
      });
      (ref.pending || []).forEach(function (tx) {
        var sym = tx.asset === 'USD' ? '$' : '₹';
        rows += '<tr><td>—</td><td class="mono">—</td>'
          + '<td>' + esc(tx.from) + ' → ' + esc(tx.to) + '</td><td>' + sym + esc(tx.amount) + ' ' + esc(tx.asset) + '</td>'
          + '<td class="mono">' + esc(String(tx.idempotencyKey).slice(0, 18)) + '</td>'
          + '<td><span class="pill PENDING">PENDING</span></td></tr>';
      });
    }
    $('txBody').innerHTML = rows || '<tr><td colspan="6" class="hint">No committed transactions yet on the reference node.</td></tr>';
    renderTopology(flightIdx != null && snapshots[flightIdx] ? snapshots[flightIdx].nodes : states);
    renderFlight();
    renderWal(ref);
  }

  function poll() {
    if (polling) return Promise.resolve();
    polling = true;
    return Promise.all(NODES.map(function (n) {
      return fetchJson(n.url + '/state', {}, 2500).then(function (r) {
        states[n.id] = (r && r.body && typeof r.body === 'object') ? r.body : null;
      }).catch(function () { states[n.id] = null; });
    })).then(function () { polling = false; recordSnapshot(); render(); });
  }
  function pollSoon(times) {
    (times || [500, 2000, 4500]).forEach(function (t) { setTimeout(poll, t); });
  }

  function formPayload(key) {
    var amount = parseFloat($('p-amount').value);
    return {
      idempotencyKey: key || newKey(),
      from: $('p-sender').value,
      to: $('p-receiver').value,
      amount: amount,
      asset: $('p-asset').value,
    };
  }
  function submitTx(payload) {
    var lid = leaderId();
    return fetchJson(node(lid).url + '/tx', { method: 'POST', body: payload }, 6000).then(function (r) {
      if (r.status === 409 && r.body && r.body.error === 'not_leader' && r.body.leaderId && r.body.leaderId !== lid) {
        return fetchJson(node(r.body.leaderId).url + '/tx', { method: 'POST', body: payload }, 6000);
      }
      return r;
    });
  }
  function describeTxResult(r, label) {
    if (!r || !r.body) return label + ' failed — no response (is the leader reachable?)';
    if (r.body.duplicate) return label + ': DUPLICATE detected by leader — same idempotency key, NO new block, no balance effect.';
    if (r.body.committed) return label + ': COMMITTED in block ' + r.body.block.index + ' (' + shortHash(r.body.block.hash) + ') by majority seal.';
    if (r.body.pending) return label + ': PENDING — no majority right now; leader keeps it persisted and retries automatically every 1.5s.';
    if (r.body.error) return label + ' rejected: ' + r.body.error;
    return label + ': ' + JSON.stringify(r.body).slice(0, 140);
  }

  function postAll(pathname, body) {
    return Promise.allSettled(NODES.map(function (n) {
      return fetchJson(n.url + pathname, { method: 'POST', body: body || {} }, 4000);
    }));
  }

  function updateFx() {
    var amount = parseFloat($('p-amount').value) || 0;
    if ($('p-asset').value === 'USD') {
      $('fxHint').textContent = 'USD ' + amount.toFixed(2) + ' ≈ ₹' + (amount * FX).toFixed(2) + ' at fixed demo FX ₹83.333/$1 (display only — USD balances settle in USD).';
    } else {
      $('fxHint').textContent = '₹' + amount.toFixed(2) + ' ≈ USD ' + (amount / FX).toFixed(2) + ' at fixed demo FX ₹83.333/$1 (display only — INR balances settle in INR).';
    }
  }

  function runReconciliation() {
    return Promise.all(NODES.map(function (n) {
      return fetchJson(n.url + '/state', {}, 3000).then(function (r) {
        states[n.id] = r.body || null;
        return fetchJson(n.url + '/verify', {}, 3000).then(function (v) {
          return { id: n.id, state: states[n.id], verify: v.body };
        }).catch(function () { return { id: n.id, state: states[n.id], verify: null }; });
      }).catch(function () { states[n.id] = null; return { id: n.id, state: null, verify: null }; });
    })).then(function (results) {
      render();
      var ref = referenceState();
      var lines = [], unresolved = [];
      if (!ref) {
        $('reconOut').innerHTML = '<b>UNRESOLVED — no live reference node.</b><ul><li>All nodes unreachable/crashed; reconciliation cannot run. Start the cluster (see README) or use the simulator.</li></ul>';
        return;
      }
      lines.push('<li>Reference node: <b>' + esc(ref.nodeId) + '</b> (leader ' + esc(ref.leaderId) + ', term ' + esc(ref.term) + ', height ' + esc(ref.height) + ', committed txs ' + esc((ref.txs || []).length) + ').</li>');
      var totalDupFx = 0;
      results.forEach(function (res) {
        var s = res.state;
        if (!s) { unresolved.push('Node ' + res.id + ' unreachable — excluded from comparison'); return; }
        if (s.crashed) { unresolved.push('Node ' + res.id + ' crashed (height ' + s.height + ' at crash) — excluded until restarted'); return; }
        var refKeys = {}, nodeKeys = {};
        (ref.txs || []).forEach(function (t) { refKeys[t.idempotencyKey] = (refKeys[t.idempotencyKey] || 0) + 1; });
        (s.txs || []).forEach(function (t) { nodeKeys[t.idempotencyKey] = (nodeKeys[t.idempotencyKey] || 0) + 1; });
        var missing = Object.keys(refKeys).filter(function (k) { return !nodeKeys[k]; });
        var extra = Object.keys(nodeKeys).filter(function (k) { return !refKeys[k]; });
        var dupWithin = Object.keys(nodeKeys).filter(function (k) { return nodeKeys[k] > 1; });
        totalDupFx += dupWithin.reduce(function (acc, k) { return acc + (nodeKeys[k] - 1); }, 0);
        var diffs = [];
        Object.keys(Object.assign({}, ref.balances, s.balances)).forEach(function (acct) {
          if (ref.balances[acct] !== s.balances[acct]) diffs.push(acct + ': ref ₹/$' + ref.balances[acct] + ' vs node ' + s.balances[acct]);
        });
        var parts = ['Node <b>' + esc(res.id) + '</b>: height ' + esc(s.height)
          + (s.height !== ref.height ? ' (≠ ref ' + ref.height + ')' : '')
          + ', missing keys [' + esc(missing.join(', ') || 'none') + ']'
          + ', extra keys [' + esc(extra.join(', ') || 'none') + ']'
          + ', balance diffs [' + esc(diffs.join('; ') || 'none') + ']'];
        if (res.verify) parts.push('verify ' + (res.verify.ok ? '<b>ok</b>' : '<span class="bad">BROKEN @ block ' + esc(res.verify.brokenIndex) + '</span>'));
        if (missing.length || extra.length || diffs.length || s.height !== ref.height) {
          unresolved.push('Node ' + res.id + ' diverges: ' + parts.join(''));
        }
        if (res.verify && !res.verify.ok) unresolved.push('Node ' + res.id + ' chain verification BROKEN at block ' + res.verify.brokenIndex);
        lines.push('<li>' + parts.join(' — ') + '.</li>');
      });
      ['INR', 'USD'].forEach(function (asset) {
        var sum = 0;
        ACCOUNTS.forEach(function (a) { sum += Number(ref.balances[asset === 'USD' ? 'USD_' + a : a]) || 0; });
        var expected = GENESIS_TOTALS[asset];
        var ok = Math.abs(sum - expected) < 0.005;
        lines.push('<li>Conservation ' + asset + ' on reference: total <b>' + sum.toFixed(2) + '</b> vs genesis ' + expected + ' — ' + (ok ? '<b>conserved</b>' : '<span class="bad">MISMATCH</span>') + '.</li>');
        if (!ok) unresolved.push(asset + ' conservation mismatch on reference node');
      });
      lines.push('<li>Duplicate financial effects (same key applied more than once in any one chain): <b>' + totalDupFx + '</b>.</li>');
      (ref.pending || []).forEach(function (tx) {
        unresolved.push('Pending tx not yet majority-sealed: key ' + tx.idempotencyKey + ' (' + tx.from + ' → ' + tx.to + ' ' + tx.amount + ' ' + tx.asset + ')');
      });
      var html = '<ul>' + lines.join('') + '</ul>';
      if (unresolved.length) {
        html += '<b>UNRESOLVED (' + unresolved.length + '):</b><ul>' + unresolved.map(function (u) { return '<li class="bad">' + esc(u) + '</li>'; }).join('') + '</ul>';
      } else {
        html += '<b>Verdict: fully reconciled</b> — all live nodes agree, per-asset totals conserved, no pending or divergent items.';
      }
      $('reconOut').innerHTML = html;
      setStatus('Reconciliation complete — ' + (unresolved.length ? unresolved.length + ' unresolved item(s), see report.' : 'all live nodes agree.'));
    });
  }

  function verifyAll() {
    return Promise.all(NODES.map(function (n) {
      return fetchJson(n.url + '/verify', {}, 3000).then(function (r) {
        return 'Node ' + n.id + ': ' + (r.body && r.body.ok ? 'chain OK (height ' + r.body.height + ')' : 'BROKEN at block ' + (r.body && r.body.brokenIndex));
      }).catch(function () { return 'Node ' + n.id + ': unreachable'; });
    })).then(function (lines) {
      $('verifyOut').innerHTML = lines.map(esc).join('<br>');
      setStatus('Verify chains — ' + lines.join(' · '));
    });
  }

  function wireFlight() {
    var range = $('flightRange');
    if (range) range.addEventListener('input', function () {
      var v = parseInt(this.value, 10);
      flightIdx = (v >= snapshots.length - 1) ? null : v;
      render();
    });
    var btn = $('btn-flight-live');
    if (btn) btn.addEventListener('click', function () { flightIdx = null; render(); setStatus('Returned to live cluster state.'); });
  }

  function wire() {
    wireFlight();
    ACCOUNTS.forEach(function (a) {
      var o1 = document.createElement('option'); o1.value = a; o1.textContent = a; $('p-sender').appendChild(o1);
      var o2 = document.createElement('option'); o2.value = a; o2.textContent = a; $('p-receiver').appendChild(o2);
    });
    $('p-sender').value = 'ALICE';
    $('p-receiver').value = 'BOB';
    $('p-amount').addEventListener('input', updateFx);
    $('p-asset').addEventListener('change', updateFx);
    updateFx();

    $('btn-create').addEventListener('click', function () {
      var payload = formPayload();
      if (payload.from === payload.to) { setStatus('Sender and receiver must differ.'); return; }
      if (!(payload.amount > 0)) { setStatus('Enter an amount > 0.'); return; }
      lastTx = payload;
      setStatus('Submitting to leader…');
      submitTx(payload).then(function (r) {
        setStatus(describeTxResult(r, 'Create payment'));
        pollSoon([400, 1600]);
      }).catch(function () { setStatus('Create payment failed — leader unreachable (start the cluster, see README).'); });
    });

    $('btn-replay').addEventListener('click', function () {
      if (!lastTx) { setStatus('Nothing to replay yet — create a payment first.'); return; }
      setStatus('Replaying last payment with the SAME idempotency key…');
      submitTx(Object.assign({}, lastTx)).then(function (r) {
        setStatus(describeTxResult(r, 'Replay'));
        pollSoon([400, 1600]);
      }).catch(function () { setStatus('Replay failed — leader unreachable.'); });
    });

    $('btn-burst').addEventListener('click', function () {
      var btn = this;
      btn.disabled = true;
      var base = formPayload();
      var i = 0, committed = 0, pending = 0, other = 0;
      function step() {
        if (i >= 10) {
          btn.disabled = false;
          setStatus('Burst 10 done (sequential): ' + committed + ' committed, ' + pending + ' pending, ' + other + ' other/duplicate/rejected.');
          pollSoon([400, 1600]);
          return;
        }
        i++;
        var payload = Object.assign({}, base, { idempotencyKey: newKey() });
        lastTx = payload;
        submitTx(payload).then(function (r) {
          if (r.body && r.body.committed) committed++;
          else if (r.body && r.body.pending) pending++;
          else other++;
          setStatus('Burst ' + i + '/10 — ' + describeTxResult(r, 'tx'));
          step();
        }).catch(function () { other++; step(); });
      }
      setStatus('Burst 10 starting (sequential, one at a time)…');
      step();
    });

    $('btn-partition').addEventListener('click', function () {
      setStatus('Partitioning: [A,B,D,E] | [C] applied to all nodes…');
      postAll('/admin/partition', { groups: [['A', 'B', 'D', 'E'], ['C']] }).then(function () {
        setStatus('C partitioned off. New payments seal with A+B+D+E majority (3-of-5); C falls behind, then catches up on heal.');
        pollSoon();
      });
    });
    $('btn-heal').addEventListener('click', function () {
      setStatus('Healing partition: [A,B,C,D,E] on all nodes — catch-up sync running…');
      postAll('/admin/partition', { groups: [['A', 'B', 'C', 'D', 'E']] }).then(function () {
        setStatus('Healed. Leader pushes missing blocks to lagging nodes (retry loop every 1.5s) — watch heights converge.');
        pollSoon([400, 1800, 4200, 7000]);
      });
    });

    $('btn-crash-leader').addEventListener('click', function () {
      var lid = leaderId();
      fetchJson(node(lid).url + '/admin/crash', { method: 'POST', body: {} }, 3000).then(function () {
        setStatus('Leader ' + lid + ' crashed (simulated process crash). Promote B or C, then restart the node to replay its persisted chain.');
        pollSoon([400, 1600]);
      }).catch(function () { setStatus('Crash leader failed — leader unreachable already?'); });
    });

    $('btn-restart').addEventListener('click', function () {
      var id = $('restart-node').value;
      fetchJson(node(id).url + '/admin/restart', { method: 'POST', body: {} }, 5000).then(function (r) {
        if (r.body && r.body.ok) {
          setStatus('Node ' + id + ' restarted: chain.json reloaded, balances rebuilt by replay. Verify: ' + (r.body.verifyOk ? 'OK' : 'BROKEN @ block ' + r.body.brokenIndex) + ', height ' + r.body.height + '.');
        } else setStatus('Restart of node ' + id + ' failed: ' + ((r.body && r.body.error) || 'no response'));
        pollSoon([400, 1600]);
      }).catch(function () { setStatus('Restart of node ' + id + ' failed — node unreachable.'); });
    });

    ['a', 'b', 'c', 'd', 'e'].forEach(function (letter) {
      $('btn-promote-' + letter).addEventListener('click', function () {
        var target = letter.toUpperCase();
        var maxTerm = 1;
        NODES.map(function (n) { return n.id; }).forEach(function (id) { if (states[id] && states[id].term > maxTerm) maxTerm = states[id].term; });
        postAll('/admin/set-leader', { leaderId: target, term: maxTerm + 1 }).then(function () {
          setStatus('Leader promoted to ' + target + ' (admin-driven, term ' + (maxTerm + 1) + ') on all reachable nodes. Send payments to the new leader.');
          pollSoon([400, 1600]);
        });
      });
    });

    $('btn-tamper').addEventListener('click', function () {
      fetchJson(node('A').url + '/state', {}, 3000).then(function (r) {
        var txs = (r.body && r.body.txs) || [];
        var block1 = txs.filter(function (t) { return t.blockIndex === 1; })[0];
        if (!block1) { setStatus('Tamper skipped: node A has no block 1 yet — create a payment first.'); return null; }
        var tampered = Number(block1.amount) + 7;
        return fetchJson(node('A').url + '/admin/tamper', { method: 'POST', body: { blockIndex: 1, amount: tampered } }, 3000)
          .then(function (tr) {
            setStatus('Tampered block 1 amount on A: ' + block1.amount + ' → ' + tampered + ' WITHOUT rehashing. Now press “Verify chains” — A should report brokenIndex=1.');
            return verifyAll();
          });
      }).catch(function () { setStatus('Tamper failed — node A unreachable.'); });
    });

    $('btn-verify').addEventListener('click', verifyAll);
    $('btn-recon').addEventListener('click', function () {
      setStatus('Running reconciliation across reachable nodes…');
      runReconciliation();
    });
    $('btn-reset').addEventListener('click', function () {
      if (!window.confirm('Reset the whole cluster to genesis? All committed blocks on reachable nodes will be wiped.')) return;
      postAll('/admin/reset', {}).then(function () {
        setStatus('Cluster reset to genesis on reachable nodes (crashed nodes need Restart first).');
        pollSoon([400, 1600]);
      });
    });
  }

  wire();
  poll();
  setInterval(poll, 1500);
})();
