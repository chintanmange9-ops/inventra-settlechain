'use strict';
/* SettleChain Reconciler — Raft-style simulator subset, NOT production Raft. Fictional money only. */
const $ = id => document.getElementById(id);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const ACCOUNTS = ['ALICE','BOB','CAROL','DAN','OPS'];
const INITIAL = {ALICE:1000,BOB:800,CAROL:600,DAN:400,OPS:200};
const TOTAL = ACCOUNTS.reduce((s,a)=>s+INITIAL[a],0);
const USD_INITIAL = {ALICE:120,BOB:80,CAROL:60,DAN:40,OPS:20,DUST:0};
const USD_TOTAL = ACCOUNTS.reduce((s,a)=>s+USD_INITIAL[a],0);
const FX_RATE = 83.333; /* fixed demo rate: ₹83.333 = $1 */
const NODE_IDS = ['A','B','C','D','E'];
const MERCHANTS = ['Cafe','Store','Utility','Transit','Books'];
const POS = {A:[200,42],B:[342,140],C:[288,272],D:[112,272],E:[58,140]};
function uuid(){ if(window.crypto && crypto.randomUUID) return crypto.randomUUID(); return 'k-'+Date.now().toString(36)+'-'+Math.floor(Math.random()*1e9).toString(36); }
function mulberry32(a){return function(){a|=0;a=a+0x6D2B79F5|0;let t=Math.imul(a^a>>>15,1|a);t=t+Math.imul(t^t>>>7,61|t)^t;return((t^t>>>14)>>>0)/4294967296;};}
function rand(){ return (S && S.fuzz.active && S.fuzz.rng) ? S.fuzz.rng() : Math.random(); }
function stableStringify(v){
  if(v===null||typeof v!=='object') return JSON.stringify(v);
  if(Array.isArray(v)) return '['+v.map(stableStringify).join(',')+']';
  return '{'+Object.keys(v).sort().map(k=>JSON.stringify(k)+':'+stableStringify(v[k])).join(',')+'}';
}
function fallbackHash(str){ /* FNV-1a based, only if crypto.subtle unavailable (non-secure ctx) */
  let h1=0x811c9dc5,h2=0x01000193,out='';
  for(let r=0;r<8;r++){let h=h1^(r*2654435761);for(let i=0;i<str.length;i++){h^=str.charCodeAt(i);h=Math.imul(h,16777619);}out+=('00000000'+(h>>>0).toString(16)).slice(-8);} return out;
}
async function sha256Hex(str){
  if(window.crypto && crypto.subtle){ try{ const buf=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(str)); return [...new Uint8Array(buf)].map(b=>b.toString(16).padStart(2,'0')).join(''); }catch(e){ return fallbackHash(str);} }
  return fallbackHash(str);
}
const clone = o => JSON.parse(JSON.stringify(o));
const short = (s,n=10)=> !s?'—':(s.length>n?s.slice(0,n)+'…':s);

/* ---------------- state ---------------- */
let S;
function makeNode(id){
  return { id, role:'follower', term:1, votedFor:null, leaderId:null,
    balances:{...INITIAL,DUST:0}, balancesUSD:{...USD_INITIAL}, log:[], commitIndex:0, lastApplied:0,
    reputation:1,
    inbox:new Map(), appliedKeys:new Set(), reversedKeys:new Set(), voucherNonces:new Set(), effectCounts:{}, txRecords:[],
    wal:[], walPrevHash:'0'.repeat(64), walQueue:Promise.resolve(),
    hlc:{p:Date.now(),l:0}, hlcStr:'', lastContact:Date.now(), electionTimeout:1100+Math.random()*700,
    lastHeartbeat:0, votes:new Set(), matchIndex:{}, nextIndex:{},
    crashed:false, excluded:false, dupDetected:0, byzSeen:new Map(),
    restartStartedAt:0, recoveryPending:false };
}
function newState(epoch){
  return { epoch, nodes:{}, held:[], packets:[], packetSeq:0, msgSeq:0,
    traces:new Map(), snapshots:[], snapshotSeq:0, flightIdx:null,
    partition:{active:false,minority:new Set()}, pendingClient:[], pendingNetting:null, pendingReversal:null,
    link:{latency:140,loss:0,dup:0,jitter:60}, holdNextAck:false,
    metrics:{processed:0,dupDetected:0,lost:0,dupDeliveries:0,sent:0}, droppedPartition:0,
    lastPayment:null, lastFuzzPayment:null, selectedTx:null,
    dispute:null, byzEvidence:[], byzFlagged:null,
    healStartedAt:0, lastRecoveryMs:null, lastHealRecoveryMs:null,
    eventLog:[], walBroken:null, mode:'protected',
    naive:{balances:{...INITIAL,DUST:0},balancesUSD:{...USD_INITIAL},processed:0,dupEffects:0,ledger:[],effects:{}},
    fuzz:{active:false,rng:null,seed:42,ops:0,passes:0,violations:[],log:[],started:0},
    simTick:0, privateMode:false, commitments:{}, commitmentPending:{},
    merkle:null, merkleComputing:false, merkleSig:'', merkleProofOut:'',
    vouchers:[], voucherChainPrev:'0'.repeat(64), voucherDoubleBlocked:0, redeemedVoucherNonces:new Set(),
    repairProposals:[], repairSeq:0, branch:null,
    bots:{double:{attempts:0,blocked:0},replay:{floods:0,detected:0},delayed:{count:0}}, botFeed:[],
    challenge:{active:false,startedAt:0,attempts:0,ops:[],violations:[],flashed:false},
    vaultReady:{}, pendingReversalTier:null,
    scriptRunning:false, disputeSig:'', walNodeCache:'' };
}
function resetSimulation(){
  const epoch = S ? S.epoch+1 : 1;
  const link = S ? S.link : {latency:140,loss:0,dup:0,jitter:60};
  const mode = S ? S.mode : 'protected';
  S = newState(epoch); S.link = link; S.mode = mode;
  NODE_IDS.forEach(id=>{ S.nodes[id]=makeNode(id); });
  const A=S.nodes.A; A.role='leader'; A.votedFor='A'; A.leaderId='A'; A.lastContact=Date.now();
  A.matchIndex={A:0}; NODE_IDS.forEach(id=>{ A.nextIndex[id]=1; });
  NODE_IDS.forEach(id=>{ if(id!=='A'){ S.nodes[id].votedFor='A'; S.nodes[id].leaderId='A'; } S.nodes[id].matchIndex={}; });
  logEvent('Cluster initialised: 5 independent nodes, A leader term 1, total fictional money ₹'+TOTAL);
  announce('Cluster started. A is leader (term 1). Create a payment or run a scenario.');
  setTimeout(()=>{ const a=S.nodes.A; if(a && !a.crashed && a.role==='leader') appendToLog(a,'NOOP',{key:'genesis-1',sender:'—',receiver:'—',amount:0,merchant:'genesis'}); },120);
  takeSnapshot('genesis');
  renderAll();
}

/* ---------------- HLC ---------------- */
function tickHlc(node){
  if(!node||typeof node!=='object') return Date.now()+'.0';
  const now=Date.now();
  if(now>node.hlc.p){node.hlc.p=now;node.hlc.l=0;} else node.hlc.l++;
  node.hlcStr=node.hlc.p+'.'+node.hlc.l; return node.hlcStr;
}
function receiveHlc(node,remote){
  if(!node||typeof node!=='object'||!remote) return;
  const [p,l]=String(remote).split('.').map(Number);
  if(isNaN(p)) return;
  if(p>node.hlc.p){node.hlc.p=p;node.hlc.l=(l||0)+1;}
  else if(p===node.hlc.p){node.hlc.l=Math.max(node.hlc.l,l||0)+1;}
  else node.hlc.l++;
  node.hlcStr=node.hlc.p+'.'+node.hlc.l;
}
function resetElectionTimer(node){ node.lastContact=Date.now(); node.electionTimeout=900+rand()*800; }

/* ---------------- trace / log / announce ---------------- */
function addTrace(key,nodeId,action,detail,opts){
  opts=opts||{}; if(!key) return;
  if(!S.traces.has(key)) S.traces.set(key,[]);
  const nodeObj = (nodeId && S.nodes[nodeId]) ? S.nodes[nodeId] : null;
  S.traces.get(key).push({node:nodeId||'—',action,detail:detail||'',term:opts.term!=null?opts.term:(nodeObj?nodeObj.term:'—'),hlc:opts.hlc||(nodeObj?nodeObj.hlcStr||tickHlc(nodeObj):'—'),delay:opts.delay!=null?opts.delay+'ms':'—',at:new Date().toLocaleTimeString()});
}
function logEvent(msg){ if(!S) return; S.eventLog.unshift({at:new Date().toLocaleTimeString(),msg}); if(S.eventLog.length>90)S.eventLog.length=90; }
function announce(msg){ const el=$('statusBar'); if(el) el.textContent=msg; logEvent(msg); }

/* ---------------- hash-chained WAL (async ordered queue) ---------------- */
function walAppend(node,event){
  const ev=clone(event); ev.hlc=tickHlc(node);
  node.walQueue=node.walQueue.then(async()=>{
    const seq=node.wal.length+1;
    const core={seq,hlc:ev.hlc,event:ev,prevHash:node.walPrevHash};
    const hash=await sha256Hex(node.walPrevHash+stableStringify(core));
    node.wal.push({seq,hlc:ev.hlc,event:ev,prevHash:node.walPrevHash,hash});
    node.walPrevHash=hash;
  }).catch(()=>{});
  return node.walQueue;
}
function setTerm(node,term,votedFor){
  if(node.term!==term||node.votedFor!==votedFor){ node.term=term; node.votedFor=votedFor; walAppend(node,{type:'TERM',term,votedFor}); }
}

/* ---------------- membership / leaders ---------------- */
function members(){ return NODE_IDS.map(id=>S.nodes[id]).filter(n=>!n.excluded); }
function quorumNeeded(){ return Math.floor(members().length/2)+1; }
/* Reputation-weighted quorum: acking weight must exceed 50% of total member weight. */
function totalWeight(){ return members().reduce((s,n)=>s+(n.reputation||1),0); }
function weightOf(id){ const n=S.nodes[id]; return n?(n.reputation||1):0; }
function weightedMajority(ids){
  const set=ids instanceof Set?ids:new Set(ids||[]);
  let w=0; set.forEach(id=>{ const n=S.nodes[id]; if(n&&!n.excluded) w+=(n.reputation||1); });
  return totalWeight()>0 && w>totalWeight()/2;
}
function adjustReputation(node,delta,reason){
  const before=node.reputation||1;
  node.reputation=Math.max(0.1,Math.min(1,Math.round((before+delta)*100)/100));
  if(node.reputation!==before) logEvent('Reputation '+node.id+': '+before.toFixed(2)+' → '+node.reputation.toFixed(2)+' ('+reason+')');
}
function findLeader(){
  const ls=NODE_IDS.map(id=>S.nodes[id]).filter(n=>n.role==='leader'&&!n.crashed&&!n.excluded).sort((a,b)=>b.term-a.term);
  return ls[0]||null;
}
function leaderLabel(){ const l=findLeader(); return l? l.id+' / term '+l.term : 'none'; }
function isPartitionedBetween(a,b){
  if(!S.partition.active) return false;
  const inMin = x=>S.partition.minority.has(x);
  return inMin(a)!==inMin(b);
}
function pairLatency(a,b){
  let h=0; const s=String(a)+String(b); for(let i=0;i<s.length;i++) h=(h*31+s.charCodeAt(i))>>>0;
  return S.link.latency + (h%70) + rand()*S.link.jitter;
}

/* ---------------- message queue ---------------- */
function sendMessage(from,to,type,payload,opts){
  opts=opts||{};
  if(!S.nodes[from] && from!=='CLIENT') return;
  if(S.nodes[from] && S.nodes[from].crashed && type!=='CLIENT_PAYMENT') return;
  S.metrics.sent++;
  const fromNode=S.nodes[from]||null;
  const msg={id:++S.msgSeq,from,to,type,payload,epoch:S.epoch,hlc:fromNode?tickHlc(fromNode):(Date.now()+'.0'),heldQueued:false};
  if(S.link.loss>0 && rand()*100<S.link.loss){ S.metrics.lost++; return; }
  let delay=pairLatency(from,to);
  if(type==='AE_RESP' && S.holdNextAck){ S.holdNextAck=false; delay+=2800; msg.delayNote='held confirmation +2800ms'; }
  if(POS[from]&&POS[to]){ S.packets.push({id:++S.packetSeq,from,to,start:Date.now(),dur:Math.max(180,delay),color:type==='AE_RESP'?'#d29922':(type==='BYZ_PROPOSE'||type==='GOSSIP')?'#f85149':'#1f9d8f'}); }
  const dup = S.link.dup>0 && rand()*100<S.link.dup;
  const deliver=()=>deliverAttempt(msg);
  setTimeout(deliver,delay);
  if(dup){ const copy={...msg,id:++S.msgSeq,heldQueued:false}; setTimeout(()=>{S.metrics.dupDeliveries++; deliverAttempt(copy);},delay+40); }
}
function deliverAttempt(msg){
  if(msg.epoch!==S.epoch) return;
  if(msg.from!=='CLIENT' && isPartitionedBetween(msg.from,msg.to)){
    if(!msg.heldQueued){ msg.heldQueued=true; S.held.push(msg); S.droppedPartition++; }
    return;
  }
  const target=S.nodes[msg.to];
  if(!target) return;
  if(target.crashed){ S.metrics.lost++; return; }
  receiveHlc(target,msg.hlc);
  handleMessage(target,msg);
}
function flushHeld(){
  const held=S.held.splice(0,S.held.length);
  held.forEach((m,i)=>setTimeout(()=>{ m.heldQueued=false; deliverAttempt(m); },i*25));
  if(held.length) logEvent('Partition healed: delivering '+held.length+' held messages.');
}
function handleMessage(node,msg){
  switch(msg.type){
    case 'CLIENT_PAYMENT': return handleClientPayment(node,msg.payload);
    case 'AE': return handleAppendEntries(node,msg);
    case 'AE_RESP': return handleAppendResp(node,msg);
    case 'RV': return handleRequestVote(node,msg);
    case 'RV_RESP': return handleRequestVoteResp(node,msg);
    case 'CLIENT_ACK': {
      const p=msg.payload;
      addTrace(p.key,'CLIENT','ACK '+p.status,p.note||'',{hlc:msg.hlc});
      if(p.status==='CONFIRMED') announce('Payment '+short(p.key,8)+' confirmed (majority committed).');
      return;
    }
    case 'BYZ_PROPOSE': return handleByzPropose(node,msg);
    case 'GOSSIP': return handleGossip(node,msg);
  }
}

/* ---------------- Raft-style consensus ---------------- */
function lastLogIndex(n){return n.log.length;}
function lastLogTerm(n){return n.log.length?n.log[n.log.length-1].term:0;}
function startElection(node){
  if(node.crashed||node.excluded||node.role==='leader') return;
  node.role='candidate'; node.term++; node.votedFor=node.id; node.votes=new Set([node.id]);
  walAppend(node,{type:'TERM',term:node.term,votedFor:node.id});
  resetElectionTimer(node);
  logEvent('Node '+node.id+' election timeout → candidate term '+node.term);
  NODE_IDS.forEach(id=>{ if(id!==node.id) sendMessage(node.id,id,'RV',{term:node.term,candidateId:node.id,lastLogIndex:lastLogIndex(node),lastLogTerm:lastLogTerm(node)}); });
  if(weightedMajority(node.votes)) becomeLeader(node);
}
function becomeLeader(node){
  node.role='leader'; node.leaderId=node.id; node.lastHeartbeat=0; resetElectionTimer(node);
  node.matchIndex={}; node.nextIndex={};
  NODE_IDS.forEach(id=>{ node.matchIndex[id]= id===node.id?lastLogIndex(node):0; node.nextIndex[id]=lastLogIndex(node)+1; });
  logEvent('👑 Node '+node.id+' elected leader term '+node.term);
  announce('New leader: node '+node.id+' (term '+node.term+').');
  // append a no-op in this term so prior entries can commit
  appendToLog(node,'NOOP',{key:'noop-'+node.id+'-'+node.term+'-'+uuid().slice(0,6),sender:'—',receiver:'—',amount:0,merchant:'election'});
  sendAppendEntries(node);
  flushPendingClient();
}
function stepDown(node,term){
  if(term>node.term){ setTerm(node,term,null); }
  if(node.role!=='follower'){ node.role='follower'; node.votes=new Set(); }
  node.leaderId=null;
}
function handleRequestVote(node,msg){
  const p=msg.payload;
  if(p.term<node.term){ sendMessage(node.id,p.candidateId,'RV_RESP',{term:node.term,granted:false}); return; }
  if(p.term>node.term) stepDown(node,p.term);
  const candUpToDate = (p.lastLogTerm>lastLogTerm(node)) || (p.lastLogTerm===lastLogTerm(node) && p.lastLogIndex>=lastLogIndex(node));
  const canVote = (node.votedFor===null||node.votedFor===p.candidateId);
  if(canVote&&candUpToDate&&!node.excluded){
    setTerm(node,node.term,p.candidateId); resetElectionTimer(node);
    sendMessage(node.id,p.candidateId,'RV_RESP',{term:node.term,granted:true});
  } else {
    sendMessage(node.id,p.candidateId,'RV_RESP',{term:node.term,granted:false,reason:'already voted / log not up-to-date (restricted voting)'});
  }
}
function handleRequestVoteResp(node,msg){
  if(msg.payload.term>node.term){ stepDown(node,msg.payload.term); return; }
  if(node.role!=='candidate'||msg.payload.term!==node.term) return;
  if(msg.payload.granted){ node.votes.add(msg.from); if(weightedMajority(node.votes)) becomeLeader(node); }
}
function appendToLog(leader,kind,payload){
  const entry={index:leader.log.length+1,term:leader.term,kind,payload:clone(payload),key:payload.key||uuid(),hlc:tickHlc(leader)};
  leader.log.push(entry);
  leader.matchIndex[leader.id]=entry.index;
  walAppend(leader,{type:'LOG_APPEND',entry:clone(entry)});
  if(payload.key) addTrace(payload.key,leader.id,'LEADER APPEND','idx '+entry.index+' term '+entry.term+' kind '+kind);
  sendAppendEntries(leader);
  if(kind==='PAYMENT'&&payload.tier==='Instant'){
    const st=applySingle(leader,entry,{recordWal:true,provisional:true});
    addTrace(payload.key,leader.id,'PROVISIONAL APPLY (Instant tier)','leader applied pre-commit → '+st+' (revocable until majority commit)');
  }
  return entry;
}
function sendAppendEntries(leader,onlyTo){
  if(leader.role!=='leader'||leader.crashed) return;
  const targets=onlyTo?[onlyTo]:NODE_IDS.filter(id=>id!==leader.id&&!S.nodes[id].excluded);
  targets.forEach(fid=>{
    const f=S.nodes[fid]; if(!f||f.crashed) return;
    if(!leader.nextIndex[fid]) leader.nextIndex[fid]=leader.log.length+1;
    let next=leader.nextIndex[fid];
    if(next>leader.log.length+1) next=leader.log.length+1;
    const prevLogIndex=next-1;
    const prevLogTerm=prevLogIndex>0?leader.log[prevLogIndex-1].term:0;
    const entries=leader.log.slice(prevLogIndex,prevLogIndex+30).map(e=>clone(e));
    sendMessage(leader.id,fid,'AE',{term:leader.term,leaderId:leader.id,prevLogIndex,prevLogTerm,entries,leaderCommit:leader.commitIndex});
  });
}
function handleAppendEntries(node,msg){
  const p=msg.payload;
  if(p.term<node.term){ sendMessage(node.id,msg.from,'AE_RESP',{term:node.term,success:false,suggestedNext:node.log.length+1}); return; }
  if(p.term>node.term||node.role==='candidate') stepDown(node,p.term);
  node.role='follower'; node.leaderId=p.leaderId; resetElectionTimer(node);
  const prevIdx=p.prevLogIndex;
  if(prevIdx>node.log.length){
    sendMessage(node.id,msg.from,'AE_RESP',{term:node.term,success:false,suggestedNext:node.log.length+1}); return;
  }
  if(prevIdx>0 && node.log[prevIdx-1].term!==p.prevLogTerm){
    sendMessage(node.id,msg.from,'AE_RESP',{term:node.term,success:false,suggestedNext:Math.max(1,prevIdx)}); return;
  }
  let conflictCommitted=false;
  for(const e of p.entries){
    const pos=e.index-1; const existing=node.log[pos];
    if(existing&&existing.term===e.term&&existing.key===e.key) continue;
    if(existing&&pos<node.commitIndex){ conflictCommitted=true; break; }
    if(existing){
      for(let ri=pos;ri<node.log.length;ri++){
        const removed=node.log[ri]; const rp=removed.payload||{};
        const prov=node.txRecords.find(r=>r.key===rp.key&&r.status==='PROVISIONAL');
        if(prov&&removed.kind==='PAYMENT'){
          const rbal=(rp.asset==='USD')?node.balancesUSD:node.balances;
          rbal[rp.sender]+=rp.amount; rbal[rp.receiver]-=rp.amount;
          prov.status='REVERSED'; node.appliedKeys.delete(rp.key); delete node.effectCounts[rp.key];
          if(rp.voucherNonce) node.voucherNonces.delete(rp.voucherNonce);
          addTrace(rp.key,node.id,'PROVISIONAL REVERSED','uncommitted Instant entry truncated by new leader — compensating local reversal, chain intact');
          logEvent('Instant provisional on '+node.id+' reversed locally (commit failed/truncated)');
        }
      }
      node.log.length=pos; walAppend(node,{type:'TRUNCATE',toLength:pos}); node.inbox.forEach((v,k)=>{ if(v.index>pos) node.inbox.delete(k); }); }
    node.log[pos]=clone(e);
    walAppend(node,{type:'LOG_APPEND',entry:clone(e)});
    if(e.payload&&e.payload.key) addTrace(e.payload.key,node.id,'FOLLOWER APPEND','idx '+e.index+' term '+e.term);
  }
  if(conflictCommitted){
    logEvent('⚠ Node '+node.id+' refused to truncate committed idx (safety guard).');
    sendMessage(node.id,msg.from,'AE_RESP',{term:node.term,success:false,suggestedNext:Math.max(1,node.commitIndex)}); return;
  }
  const newCommit=Math.min(p.leaderCommit,node.log.length);
  if(newCommit>node.commitIndex){ node.commitIndex=newCommit; walAppend(node,{type:'COMMIT',commitIndex:newCommit}); applyCommitted(node); }
  if(node.recoveryPending){ node.recoveryPending=false; S.lastRecoveryMs=Math.round(performance.now()-node.restartStartedAt); logEvent('Node '+node.id+' resynced after restart in '+S.lastRecoveryMs+'ms'); }
  sendMessage(node.id,msg.from,'AE_RESP',{term:node.term,success:true,matchIndex:prevIdx+p.entries.length,commitIndex:node.commitIndex});
}
function handleAppendResp(leader,msg){
  const p=msg.payload;
  if(p.term>leader.term){ stepDown(leader,p.term); return; }
  if(leader.role!=='leader') return;
  if(!p.success){
    leader.nextIndex[msg.from]=Math.max(1,p.suggestedNext||1);
    sendAppendEntries(leader,msg.from); return;
  }
  leader.matchIndex[msg.from]=p.matchIndex; leader.nextIndex[msg.from]=p.matchIndex+1;
  advanceCommit(leader);
}
function advanceCommit(leader){
  let changed=false;
  for(let idx=leader.commitIndex+1;idx<=leader.log.length;idx++){
    const e=leader.log[idx-1]; if(e.term!==leader.term) continue;
    const ackers=new Set([leader.id]);
    NODE_IDS.forEach(id=>{ if(id!==leader.id&&(leader.matchIndex[id]||0)>=idx) ackers.add(id); });
    if(weightedMajority(ackers)){
      leader.commitIndex=idx; changed=true;
      if(e.payload&&e.payload.tier==='Vault'&&!S.vaultReady[e.payload.key]){
        S.vaultReady[e.payload.key]={index:idx,commitAt:Date.now(),ready:false};
      }
    } else break;
  }
  if(changed){
    walAppend(leader,{type:'COMMIT',commitIndex:leader.commitIndex});
    applyCommitted(leader);
    takeSnapshot('commit idx '+leader.commitIndex+' (leader '+leader.id+' term '+leader.term+')');
    sendAppendEntries(leader);
    flushPendingClient();
  }
}

/* ---------------- state machine apply (exactly once per node per key) ---------------- */
function vaultCanApply(node,entry){
  const p=entry.payload||{};
  if(p.tier!=='Vault') return true;
  const info=S.vaultReady[p.key];
  if(!info) return false;
  if(Date.now()-info.commitAt<2000) return false; /* 2-second (Vault) delay window after majority commit */
  const leader=findLeader();
  if(leader){
    const full=members().every(m=>m.id===leader.id||(leader.matchIndex[m.id]||0)>=entry.index);
    if(!full) return false;
  }
  return true;
}
function pollVaultApplies(){
  for(const id of NODE_IDS){
    const n=S.nodes[id];
    if(n.crashed) continue;
    if(n.lastApplied<n.commitIndex) applyCommitted(n);
  }
}
function applyCommitted(node){
  while(node.lastApplied<node.commitIndex && node.lastApplied<node.log.length){
    const entry=node.log[node.lastApplied];
    const replayOnly=node.log[node.lastApplied]&&node._replaying;
    if(entry.payload&&entry.payload.tier==='Vault'&&!replayOnly&&!vaultCanApply(node,entry)) break;
    applySingle(node,entry,{recordWal:!replayOnly});
    node.lastApplied++;
  }
}
function applySingle(node,entry,opts){
  opts=opts||{}; const record=opts.recordWal!==false; const replaying=!!opts.replaying;
  const p=entry.payload||{};
  const trace=(action,detail)=>{ if(!replaying&&p.key) addTrace(p.key,node.id,action,detail); };
  let status='APPLIED';
  if(entry.kind==='PAYMENT'){
    const key=p.key;
    const bal=(p.asset==='USD')?node.balancesUSD:node.balances;
    if(node.appliedKeys.has(key)){
      const prov=node.txRecords.find(r=>r.key===key&&r.status==='PROVISIONAL');
      if(prov&&!opts.provisional){
        prov.status='CONFIRMED'; prov.index=entry.index;
        trace('FINALIZED','Instant provisional entry majority-committed → CONFIRMED (single effect)');
        if(record) walAppend(node,{type:'APPLY',entryKey:key,status:'CONFIRMED',kind:entry.kind});
        return 'CONFIRMED';
      }
      status='DUPLICATE-SUPPRESSED'; node.dupDetected++; S.metrics.dupDetected++;
      trace('DEDUP','inbox hit for '+short(key,8)+' — no second effect');
      if(record) walAppend(node,{type:'APPLY',entryKey:key,status,kind:entry.kind});
      return status;
    }
    if(p.voucherNonce&&node.voucherNonces.has(p.voucherNonce)){
      status='DUPLICATE-SUPPRESSED'; node.dupDetected++; S.metrics.dupDetected++;
      trace('VOUCHER DEDUP','nonce already redeemed on this node — rejected, counted');
      return status;
    }
    node.appliedKeys.add(key);
    if(p.voucherNonce) node.voucherNonces.add(p.voucherNonce);
    const valid = ACCOUNTS.includes(p.sender)&&ACCOUNTS.includes(p.receiver)&&p.sender!==p.receiver&&Number(p.amount)>0;
    if(!valid||bal[p.sender]<p.amount){
      status='FAILED';
      node.inbox.set(key,{status,index:entry.index});
      node.txRecords.push({key,kind:'PAYMENT',sender:p.sender,receiver:p.receiver,amount:p.amount,merchant:p.merchant,asset:p.asset||'INR',tier:p.tier||'Standard',voucherNonce:p.voucherNonce||null,status:'FAILED',index:entry.index,term:entry.term});
      trace('APPLY FAILED',(!valid?'validation failed':'insufficient funds ('+(p.asset||'INR')+')')+' — entry logged, no movement');
    } else {
      bal[p.sender]-=p.amount; bal[p.receiver]+=p.amount;
      node.effectCounts[key]=(node.effectCounts[key]||0)+1;
      status=opts.provisional?'PROVISIONAL':'CONFIRMED';
      node.inbox.set(key,{status,index:entry.index});
      node.txRecords.push({key,kind:'PAYMENT',sender:p.sender,receiver:p.receiver,amount:p.amount,merchant:p.merchant,asset:p.asset||'INR',tier:p.tier||'Standard',voucherNonce:p.voucherNonce||null,status,index:entry.index,term:entry.term});
      trace(opts.provisional?'PROVISIONAL APPLY':'APPLY CONFIRMED','debit '+p.sender+' / credit '+p.receiver+' '+p.amount+' '+(p.asset||'INR'));
    }
  } else if(entry.kind==='REVERSAL'){
    const revKey=p.key, origKey=p.origKey;
    if(node.appliedKeys.has(revKey)||node.reversedKeys.has(origKey)){
      status='DUPLICATE-SUPPRESSED'; trace('DEDUP','reversal already applied on this node'); return status;
    }
    node.appliedKeys.add(revKey);
    const rbal=(p.asset==='USD')?node.balancesUSD:node.balances;
    if(rbal[p.sender]<p.amount){
      status='FAILED';
      node.txRecords.push({key:revKey,kind:'REVERSAL',origKey,sender:p.sender,receiver:p.receiver,amount:p.amount,merchant:p.merchant,asset:p.asset||'INR',tier:p.tier||'Standard',status:'FAILED',index:entry.index,term:entry.term});
      trace('REVERSAL FAILED','original receiver lacks funds');
    } else {
      rbal[p.sender]-=p.amount; rbal[p.receiver]+=p.amount;
      node.reversedKeys.add(origKey); node.effectCounts[revKey]=(node.effectCounts[revKey]||0)+1;
      const orig=node.txRecords.find(r=>r.key===origKey); if(orig) orig.status='REVERSED';
      node.txRecords.push({key:revKey,kind:'REVERSAL',origKey,sender:p.sender,receiver:p.receiver,amount:p.amount,merchant:p.merchant,asset:p.asset||'INR',tier:p.tier||'Standard',status:'CONFIRMED',index:entry.index,term:entry.term});
      status='CONFIRMED'; trace('REVERSAL APPLIED','compensating entry for '+short(origKey,8));
    }
  } else if(entry.kind==='NETTING'){
    if(node.appliedKeys.has(p.key)){ status='DUPLICATE-SUPPRESSED'; return status; }
    node.appliedKeys.add(p.key);
    (p.dustEntries||[]).forEach(d=>{
      node.balances[d.account]=(node.balances[d.account]||0)+d.amount;
      node.balances.DUST=(node.balances.DUST||0)-d.amount;
    });
    node.txRecords.push({key:p.key,kind:'NETTING',sender:'—',receiver:'—',amount:p.totalNet||0,merchant:'netting window',asset:p.asset||'INR',tier:'Standard',status:'CONFIRMED',index:entry.index,term:entry.term});
    status='CONFIRMED'; trace('NETTING APPLIED',(p.transfers||[]).length+' net transfers recorded');
  } else { status='NOOP'; }
  if(record) walAppend(node,{type:'APPLY',entryKey:p.key||entry.key,status,kind:entry.kind});
  return status;
}

/* ---------------- payments: outbox/inbox, idempotency ---------------- */
function makePayment(sender,receiver,amount,merchant,key,asset,tier,extra){
  return {key:key||uuid(),txId:uuid().slice(0,8),sender,receiver,amount:Number(amount),merchant:merchant||'Store',asset:asset||'INR',tier:tier||'Standard',salt:'salt-'+uuid(),...(extra||{}),createdHlc:Date.now()+'.0'};
}
function sendPayment(p,isRetry,forceProtected){
  if(!isRetry){ S.metrics.processed++; S.lastPayment=p; if(S.fuzz.active) S.lastFuzzPayment=p; }
  addTrace(p.key,'CLIENT',isRetry?'RETRY (same key)':'INITIATED','key '+short(p.key,13)+' '+p.sender+'→'+p.receiver+' '+p.amount);
  if(S.mode==='naive'&&!forceProtected){ naiveApply(p,isRetry); return; }
  routePayment(p);
}
function routePayment(p){
  const leader=findLeader();
  if(!leader){ S.pendingClient.push(p); addTrace(p.key,'CLIENT','QUEUED','no leader — awaiting election'); announce('No leader available; payment queued as PENDING.'); return; }
  sendMessage('CLIENT',leader.id,'CLIENT_PAYMENT',p);
}
function flushPendingClient(){
  if(!S.pendingClient.length&&!S.pendingNetting&&!S.pendingReversal) return;
  const leader=findLeader(); if(!leader) return;
  while(S.pendingClient.length){ const p=S.pendingClient.shift(); sendMessage('CLIENT',leader.id,'CLIENT_PAYMENT',p); }
  if(S.pendingNetting){ const pl=S.pendingNetting; S.pendingNetting=null; appendToLog(leader,'NETTING',pl); }
  if(S.pendingReversal){ const pl=S.pendingReversal; S.pendingReversal=null; appendToLog(leader,'REVERSAL',pl); }
}
function handleClientPayment(node,p){
  if(node.role!=='leader'){
    addTrace(p.key,node.id,'REDIRECT','not leader → redirect to leader');
    setTimeout(()=>routePayment(p),60); return;
  }
  const existing=node.log.find(e=>e.payload&&e.payload.key===p.key);
  if(existing||node.inbox.has(p.key)){
    node.dupDetected++; S.metrics.dupDetected++;
    if(p.voucherNonce){ S.voucherDoubleBlocked++; const v=S.vouchers.find(x=>x.nonce===p.voucherNonce); if(v){ v.doubleAttempts=(v.doubleAttempts||0)+1; v.doubleBlocked=(v.doubleBlocked||0)+1; } addTrace(p.key,node.id,'VOUCHER DOUBLE-REDEEM BLOCKED','nonce '+p.voucherNonce+' already redeemed'); }
    addTrace(p.key,node.id,'DUPLICATE SUPPRESSED','leader log/inbox already has key at idx '+(existing?existing.index:'?'));
    walAppend(node,{type:'DUP_SUPPRESSED',key:p.key});
    sendMessage(node.id,'CLIENT','CLIENT_ACK',{key:p.key,status:'DUPLICATE_SUPPRESSED',note:'already in log'});
    return;
  }
  const entry=appendToLog(node,'PAYMENT',p);
  // confirmation ack when this leader commits it (poll-ish: check in apply via watcher)
  watchCommit(node,p.key,entry.index,p.tier||'Standard');
}
const commitWatchers=[];
function watchCommit(leader,key,index,tier){
  commitWatchers.push({key,index,leaderId:leader.id,epoch:S.epoch,tier:tier||'Standard'});
}
setInterval(()=>{
  if(!S) return;
  for(let i=commitWatchers.length-1;i>=0;i--){
    const w=commitWatchers[i]; if(w.epoch!==S.epoch){commitWatchers.splice(i,1);continue;}
    const leader=S.nodes[w.leaderId]; if(!leader){commitWatchers.splice(i,1);continue;}
    if(leader.commitIndex>=w.index){
      const rec=[...leader.txRecords].reverse().find(r=>r.key===w.key);
      if(rec&&rec.status==='PROVISIONAL') continue;
      if(rec&&rec.status==='PENDING') continue;
      if(w.tier==='Vault'&&!rec) continue;
      sendMessage(leader.id,'CLIENT','CLIENT_ACK',{key:w.key,status:rec?rec.status:'CONFIRMED',note:'committed idx '+w.index});
      commitWatchers.splice(i,1);
    }
  }
},250);

/* ---------------- naive baseline (deliberately simple shared ledger) ---------------- */
function naiveApply(p,isRetry){
  const n=S.naive; n.processed++;
  if(n.effects[p.key]){ n.dupEffects++; }
  n.effects[p.key]=(n.effects[p.key]||0)+1;
  const nbal=(p.asset==='USD')?(n.balancesUSD=n.balancesUSD||{...USD_INITIAL}):n.balances;
  if(nbal[p.sender]!=null&&nbal[p.receiver]!=null){ nbal[p.sender]-=p.amount; nbal[p.receiver]+=p.amount; }
  n.ledger.push({key:p.key,sender:p.sender,receiver:p.receiver,amount:p.amount,asset:p.asset||'INR',status:'CONFIRMED',retry:!!isRetry});
  addTrace(p.key,'NAIVE','APPLIED '+(isRetry?'(retry re-applied!)':''),'no consensus, no idempotency check');
  announce('Naive mode: payment applied immediately to the shared ledger (no dedup protection).');
}
function simulateScript(protectedMode){
  const script=[
    {key:'script-1',sender:'ALICE',receiver:'BOB',amount:100,merchant:'Cafe'},
    {key:'script-2',sender:'BOB',receiver:'CAROL',amount:80,merchant:'Store'},
    {key:'script-3',sender:'ALICE',receiver:'DAN',amount:50,merchant:'Utility'},
    {key:'script-4',sender:'CAROL',receiver:'OPS',amount:60,merchant:'Transit'},
    {key:'script-5',sender:'DAN',receiver:'BOB',amount:30,merchant:'Books'},
    {key:'script-6',sender:'OPS',receiver:'ALICE',amount:40,merchant:'Cafe'}
  ];
  const occurrences=[...script, script[1], script[3]]; // fixed replays of script-2 and script-4
  const balances={...INITIAL}; const applied=new Set(); let dupEffects=0, dupDetected=0, failed=0;
  for(const p of occurrences){
    if(applied.has(p.key)){
      if(protectedMode){ dupDetected++; continue; }
      dupEffects++; // naive re-applies below
    }
    if(protectedMode){
      if(balances[p.sender]<p.amount){ failed++; applied.add(p.key); continue; }
      applied.add(p.key);
    } else applied.add(p.key);
    balances[p.sender]-=p.amount; balances[p.receiver]+=p.amount;
  }
  return {balances,dupEffects,dupDetected,failed,occurrences:occurrences.length,logical:script.length};
}
function runComparison(){
  const prot=simulateScript(true), naive=simulateScript(false);
  const err=s=>ACCOUNTS.reduce((t,a)=>t+Math.abs(s.balances[a]-prot.balances[a]),0);
  const row=(label,a,b)=>'<tr><td>'+label+'</td><td style="color:#ff9d97">'+a+'</td><td style="color:#7ee2a0">'+b+'</td></tr>';
  $('compareOut').innerHTML='<div class="tablewrap"><table><thead><tr><th>Metric (same fixed script)</th><th>Naive</th><th>Protected</th></tr></thead><tbody>'+
    row('Duplicate financial effects',naive.dupEffects,prot.dupEffects)+
    row('Duplicates detected & suppressed',0,prot.dupDetected)+
    row('Final balance error vs expected (₹ Σ|Δ|)',err(naive),err(prot))+
    row('Failed (insufficient funds)',naive.failed,prot.failed)+
    row('Unresolved after script',0,0)+
    '</tbody></table></div><p class="hint">Script: 6 logical payments + 2 replays (same keys). Naive re-applies retries and drifts; protected dedups by idempotency key. Naive final: '+ACCOUNTS.map(a=>a+' '+naive.balances[a]).join(' · ')+'</p>';
  announce('Scripted comparison done: naive duplicate effects = '+naive.dupEffects+', protected = 0.');
}

/* ---------------- summaries, derivation, reconciliation ---------------- */
function nodeSummary(n){
  return {id:n.id,role:n.crashed?n.role+' (down)':n.role,rawRole:n.role,crashed:n.crashed,excluded:n.excluded,term:n.term,leaderId:n.leaderId,
    commitIndex:n.commitIndex,lastApplied:n.lastApplied,logLength:n.log.length,balances:{...n.balances},balancesUSD:{...(n.balancesUSD||USD_INITIAL)},reputation:n.reputation||1,
    log:n.log.map(e=>({index:e.index,term:e.term,kind:e.kind,key:e.payload.key||e.key,payload:clone(e.payload)})),
    txRecords:n.txRecords.map(r=>({...r})),effectCounts:{...n.effectCounts},dupDetected:n.dupDetected,walLength:n.wal.length};
}
function liveSummaries(){ return NODE_IDS.map(id=>nodeSummary(S.nodes[id])); }
function txSaltHint(key){ return 'salt-'+key; }
function deriveTxs(summaries){
  const map=new Map(); let seq=0;
  const rank={INITIATED:0,PENDING:1,PROVISIONAL:2,FAILED:2,CONFIRMED:3,REVERSED:4};
  function ensure(key,base){ if(!map.has(key)) map.set(key,{key,...base,status:'PENDING',_seq:seq++,present:new Set()}); return map.get(key); }
  for(const s of summaries){
    for(const e of s.log){
      if(e.kind==='NOOP') continue;
      const p=e.payload; const tx=ensure(p.key,{kind:e.kind,sender:p.sender,receiver:p.receiver,amount:p.amount,merchant:p.merchant||'',asset:p.asset||'INR',tier:p.tier||'Standard',salt:p.salt||null,voucherNonce:p.voucherNonce||null,index:e.index,term:e.term,origKey:p.origKey||null});
      tx.present.add(s.id);
      if(s.commitIndex>=e.index&&tx.status==='PENDING') tx.index=e.index;
    }
  }
  for(const s of summaries){
    for(const r of s.txRecords){
      const tx=ensure(r.key,{kind:r.kind,sender:r.sender,receiver:r.receiver,amount:r.amount,merchant:r.merchant||'',asset:r.asset||'INR',tier:r.tier||'Standard',salt:r.salt||txSaltHint(r.key),voucherNonce:r.voucherNonce||null,index:r.index,term:r.term,origKey:r.origKey||null});
      tx.present.add(s.id);
      if((rank[r.status]||0)>(rank[tx.status]||0)) tx.status=r.status;
      if(r.kind==='PAYMENT'&&r.status==='REVERSED') tx.status='REVERSED';
    }
  }
  const out=[...map.values()].map(t=>({...t,present:[...t.present].sort()}));
  out.sort((a,b)=>(b.index-a.index)||(b._seq-a._seq));
  return out;
}
function computeReconciliation(summaries){
  const live=summaries.filter(s=>!s.crashed);
  const committedByIndex=new Map(); let committedConflicts=0;
  for(const s of summaries) for(const e of s.log){
    if(s.commitIndex>=e.index){
      const prev=committedByIndex.get(e.index);
      if(!prev) committedByIndex.set(e.index,e);
      else if(prev.key!==e.key||prev.term!==e.term) committedConflicts++;
    }
  }
  const committed=[...committedByIndex.values()];
  let missing=0; const missingList=[];
  for(const ce of committed) for(const s of live){
    const e=s.log[ce.index-1];
    if(!e||e.key!==ce.key||e.term!==ce.term||s.commitIndex<ce.index){ missing++; if(missingList.length<15) missingList.push(s.id+' missing idx '+ce.index+' ('+short(ce.key,10)+')'); }
  }
  let dupFx=0;
  for(const s of summaries) for(const k in s.effectCounts){ const c=s.effectCounts[k]; if(c>1) dupFx+=c-1; }
  const txs=deriveTxs(summaries);
  const statusSets=new Map();
  for(const s of summaries){
    const seen=new Map();
    for(const e of s.log){ if(e.kind!=='NOOP') seen.set(e.payload.key,'PENDING'); }
    for(const r of s.txRecords) seen.set(r.key,r.status);
    for(const [k,st] of seen){ if(!statusSets.has(k))statusSets.set(k,new Set()); statusSets.get(k).add(st); }
  }
  let statusMismatch=0; const mismatchList=[];
  statusSets.forEach((set,k)=>{ if(set.size>1){statusMismatch++; if(mismatchList.length<10)mismatchList.push(short(k,12)+' → '+[...set].join('/'));} });
  let balanceMismatch=0; const balList=[];
  for(const a of [...ACCOUNTS,'DUST']){
    const vals=new Set(live.map(s=>(s.balances||{})[a]||0));
    if(vals.size>1){ balanceMismatch++; balList.push('INR '+a+': '+live.map(s=>s.id+'='+(s.balances[a]||0)).join(', ')); }
  }
  for(const a of [...ACCOUNTS,'DUST']){
    const vals=new Set(live.map(s=>((s.balancesUSD||USD_INITIAL)[a]||0)));
    if(vals.size>1){ balanceMismatch++; balList.push('USD '+a+': '+live.map(s=>s.id+'='+((s.balancesUSD||USD_INITIAL)[a]||0)).join(', ')); }
  }
  const unresolvedTxs=txs.filter(t=>t.status==='PENDING'||t.status==='INITIATED'||t.status==='PROVISIONAL');
  const consistent = missing===0&&dupFx===0&&statusMismatch===0&&balanceMismatch===0&&unresolvedTxs.length===0&&committedConflicts===0&&live.length>0;
  return {consistent,committedCount:committed.length,committedConflicts,missing,missingList,dupFx,statusMismatch,mismatchList,balanceMismatch,balList,
    unresolved:unresolvedTxs,unresolvedCount:unresolvedTxs.length,liveCount:live.length,txs};
}

/* ---------------- flight recorder ---------------- */
function takeSnapshot(label){
  if(!S) return;
  const state=clone(liveSummaries());
  S.snapshots.push({seq:++S.snapshotSeq,label,at:new Date().toISOString(),state});
  if(S.snapshots.length>400) S.snapshots.shift();
}
function displaySummaries(){
  if(S.flightIdx!=null && S.snapshots[S.flightIdx]) return clone(S.snapshots[S.flightIdx].state);
  return liveSummaries();
}

/* ---------------- invariants + fuzzer ---------------- */
function checkInvariants(){
  const v=[];
  for(const id of NODE_IDS){
    const n=S.nodes[id];
    const sumINR=ACCOUNTS.reduce((t,a)=>t+n.balances[a],0)+(n.balances.DUST||0);
    const sumUSD=ACCOUNTS.reduce((t,a)=>t+(n.balancesUSD||USD_INITIAL)[a],0)+((n.balancesUSD||{}).DUST||0);
    if(Math.abs(sumINR-TOTAL)>0.01) v.push(id+' INR conservation: sum '+sumINR+' ≠ '+TOTAL);
    if(Math.abs(sumUSD-USD_TOTAL)>0.01) v.push(id+' USD conservation: sum '+sumUSD+' ≠ '+USD_TOTAL);
    for(const a of ACCOUNTS){
      if(n.balances[a]<0) v.push(id+' negative settled INR balance '+a+'='+n.balances[a]);
      if((n.balancesUSD||{})[a]<0) v.push(id+' negative settled USD balance '+a+'='+n.balancesUSD[a]);
    }
    for(const k in n.effectCounts) if(n.effectCounts[k]>1) v.push(id+' duplicate financial effect for '+short(k,10));
  }
  const leadersByTerm={};
  NODE_IDS.forEach(id=>{ const n=S.nodes[id]; if(n.role==='leader'&&!n.crashed){ if(leadersByTerm[n.term]) v.push('two leaders in term '+n.term+' ('+leadersByTerm[n.term]+','+id+')'); leadersByTerm[n.term]=id; }});
  const nodes=NODE_IDS.map(id=>S.nodes[id]);
  for(let i=0;i<nodes.length;i++) for(let j=i+1;j<nodes.length;j++){
    const a=nodes[i],b=nodes[j]; const m=Math.min(a.commitIndex,b.commitIndex);
    for(let idx=1;idx<=m;idx++){ const ea=a.log[idx-1],eb=b.log[idx-1]; if(!ea||!eb||ea.term!==eb.term||ea.key!==eb.key){ v.push('committed prefix mismatch '+a.id+'/'+b.id+' at idx '+idx); break; } }
  }
  return v;
}
function fuzzLog(line){ S.fuzz.log.push(line); if(S.fuzz.log.length>70)S.fuzz.log.shift(); const el=$('fuzzOut'); if(el) el.textContent=S.fuzz.log.join('\n'); }
function fuzzStep(rng){
  const r=rng(); let label='noop';
  if(r<0.42){
    const si=Math.floor(rng()*ACCOUNTS.length); let ri=Math.floor(rng()*ACCOUNTS.length); if(ri===si)ri=(ri+1)%ACCOUNTS.length;
    const asset=rng()<0.15?'USD':'INR';
    const amt=asset==='USD'?1+Math.floor(rng()*40):5+Math.floor(rng()*240);
    const p=makePayment(ACCOUNTS[si],ACCOUNTS[ri],amt,MERCHANTS[Math.floor(rng()*MERCHANTS.length)],null,asset,'Standard');
    label='pay '+p.sender+'->'+p.receiver+' '+p.amount+' '+asset+' key='+p.key;
    sendPayment(p,false,true);
  } else if(r<0.56){
    const p=S.lastFuzzPayment||S.lastPayment; if(p){ label='replay key='+p.key; sendPayment(p,true,true); }
  } else if(r<0.68){
    if(S.partition.active){ label='heal'; healPartition(); } else { const nid=NODE_IDS[Math.floor(rng()*NODE_IDS.length)]; label='partition isolate '+nid; applyPartition([nid]); }
  } else if(r<0.80){
    const crashed=NODE_IDS.filter(id=>S.nodes[id].crashed);
    if(crashed.length&&rng()<0.6){ const nid=crashed[Math.floor(rng()*crashed.length)]; label='restart '+nid; restartNode(S.nodes[nid]); }
    else { const l=findLeader(); if(l){ label='kill leader '+l.id; killNode(l,'fuzz'); } }
  } else if(r<0.90){
    const l=findLeader(); if(l){ label='kill leader '+l.id; killNode(l,'fuzz'); } else { const c=NODE_IDS.find(id=>S.nodes[id].crashed); if(c){ label='restart '+c; restartNode(S.nodes[c]); } }
  } else { S.holdNextAck=true; label='delay next confirmation'; }
  if(S.challenge.active){ S.challenge.ops.push({op:S.fuzz.ops,label,at:new Date().toISOString()}); S.challenge.attempts++; }
  return label;
}
async function startFuzz(){
  if(S.fuzz.active) return;
  if(S.flightIdx!=null){ announce('Return to LIVE before fuzzing.'); return; }
  const seed=parseInt($('fuzz-seed').value,10)||42;
  S.fuzz={active:true,rng:mulberry32(seed),seed,ops:0,passes:0,violations:[],log:[],started:Date.now()};
  fuzzLog('Fuzz started seed='+seed+' ops=200 (deterministic op sequence per seed)');
  while(S.fuzz.ops<200&&S.fuzz.active){
    S.fuzz.ops++;
    try{ fuzzStep(S.fuzz.rng); }catch(e){ fuzzLog('op '+S.fuzz.ops+' error: '+e.message); }
    await sleep(120);
    const v=checkInvariants();
    if(v.length){
      S.fuzz.violations.push({op:S.fuzz.ops,violations:v});
      fuzzLog('✗ FAIL op '+S.fuzz.ops+': '+v.join(' | '));
      S.fuzz.active=false; break;
    }
    S.fuzz.passes++;
    if(S.fuzz.ops%10===0) fuzzLog('op '+S.fuzz.ops+' ✓ invariants pass (conservation, exactly-once, ≤1 leader/term, committed prefix, no negative)');
  }
  const done=S.fuzz.ops>=200;
  fuzzLog((done?'✓ FUZZ COMPLETE':'■ FUZZ STOPPED')+' seed='+S.fuzz.seed+' ops='+S.fuzz.ops+' passes='+S.fuzz.passes+' violations='+S.fuzz.violations.length+' elapsed='+((Date.now()-S.fuzz.started)/1000).toFixed(1)+'s');
  announce('Fuzz '+(done?'complete':'stopped')+': '+S.fuzz.ops+' ops, '+S.fuzz.violations.length+' violation(s).');
  renderAll();
}

/* ---------------- chaos actions ---------------- */
function requireLive(action){
  if(S.flightIdx!=null){ announce('Historical (flight recorder) view is read-only — Return to Live before: '+action); return false; }
  return true;
}
function applyPartition(minority){
  const min=[...new Set(minority)];
  if(min.length<1||min.length>2){ announce('Minority group must be 1–2 nodes (of 5). Selected: '+min.join(', ')); return; }
  S.partition={active:true,minority:new Set(min)};
  const majority=NODE_IDS.filter(id=>!S.partition.minority.has(id));
  logEvent('PARTITION: minority {'+min.join(',')+'} | majority {'+majority.join(',')+'} — cross messages held');
  announce('Partition created: minority {'+min.join(', ')+'} cannot reach majority {'+majority.join(', ')+'} . Cross-partition messages are held until heal.');
  takeSnapshot('partition minority '+min.join(','));
}
function healPartition(){
  if(!S.partition.active){ announce('No active partition.'); return; }
  S.partition.active=false; S.partition.minority=new Set(); S.healStartedAt=performance.now();
  flushHeld(); takeSnapshot('partition healed');
  settleQueuedVouchers();
  setTimeout(()=>maybeGenerateRepair('post-heal'),1200);
  if(S.challenge.active){ S.challenge.ops.push({op:S.challenge.ops.length+1,label:'heal partition',at:new Date().toISOString()}); S.challenge.attempts++; }
  announce('Partition healed — held messages delivering, logs will converge via AppendEntries repair.');
}
function killNode(node,reason){
  if(node.crashed) return;
  node.crashed=true; node.crashedAt=Date.now();
  logEvent('💥 Node '+node.id+' killed ('+(reason||'manual')+') role was '+node.role+' term '+node.term);
  announce('Node '+node.id+' crashed. '+(node.role==='leader'?'Followers will elect a new leader.':''));
  if(walNodeSelectSync()){}
}
function walNodeSelectSync(){ return false; }
async function restartNode(node){
  if(!node.crashed){ announce('Node '+node.id+' is already up. Kill it first (Kill leader / fuzz), then restart.'); return null; }
  node.restartStartedAt=performance.now();
  await node.walQueue; await sleep(30);
  const walCopy=node.wal.slice();
  const before={...node.balances}; const beforeUSD={...(node.balancesUSD||USD_INITIAL)}; const beforeCommit=node.commitIndex;
  // rebuild from WAL: LOG_APPEND / TRUNCATE define log, last COMMIT defines apply horizon, TERM restores term
  node.balances={...INITIAL,DUST:0}; node.balancesUSD={...USD_INITIAL}; node.log=[]; node.commitIndex=0; node.lastApplied=0;
  node.inbox=new Map(); node.appliedKeys=new Set(); node.reversedKeys=new Set(); node.voucherNonces=new Set(); node.effectCounts={}; node.txRecords=[];
  node.term=1; node.votedFor=null;
  for(const rec of walCopy){
    const ev=rec.event;
    if(ev.type==='TERM'){ node.term=ev.term; node.votedFor=ev.votedFor; }
    else if(ev.type==='LOG_APPEND'){ const e=clone(ev.entry); if(e.index-1<node.log.length) node.log.length=e.index-1; node.log[e.index-1]=e; }
    else if(ev.type==='TRUNCATE'){ node.log.length=ev.toLength; }
    else if(ev.type==='COMMIT'){ node.commitIndex=ev.commitIndex; }
  }
  while(node.lastApplied<node.commitIndex&&node.lastApplied<node.log.length){
    applySingle(node,node.log[node.lastApplied],{recordWal:false,replaying:true}); node.lastApplied++;
  }
  node.role='follower'; node.crashed=false; node.leaderId=null; node.votes=new Set();
  node.matchIndex={}; node.nextIndex={}; resetElectionTimer(node);
  node.recoveryPending=true;
  const replayMs=Math.round(performance.now()-node.restartStartedAt);
  const identical=ACCOUNTS.every(a=>Math.abs((before[a]||0)-node.balances[a])<0.001&&Math.abs((beforeUSD[a]||0)-(node.balancesUSD[a]||0))<0.001)&&Math.abs((before.DUST||0)-(node.balances.DUST||0))<0.001;
  S.lastRecoveryMs=replayMs;
  $('restartOut').textContent='Node '+node.id+' restarted: WAL replay of '+walCopy.length+' events in '+replayMs+'ms. Balances identical to pre-crash: '+(identical?'YES':'NO — check divergence')+' (commit idx was '+beforeCommit+', replayed '+node.commitIndex+'). '+ACCOUNTS.map(a=>a+' '+before[a]+'→'+node.balances[a]).join(' · ');
  logEvent('♻ Node '+node.id+' WAL replay complete ('+replayMs+'ms), balances identical='+(identical?'yes':'NO'));
  announce('Node '+node.id+' restarted from WAL replay in '+replayMs+'ms; balances '+(identical?'identical.':'DIFFER — investigate.'));
  renderAll(); return node;
}

/* ---------------- netting & disputes ---------------- */
function committedConfirmedPayments(){
  const summaries=liveSummaries(); const txs=deriveTxs(summaries);
  return txs.filter(t=>t.kind==='PAYMENT'&&t.status==='CONFIRMED');
}
function runNetting(){
  if(!requireLive('netting')) return;
  const pays=committedConfirmedPayments();
  if(!pays.length){ $('nettingOut').textContent='No confirmed payments to net yet.'; return; }
  const gross=new Map(); let grossVolumeINR=0, grossVolumeUSD=0;
  for(const p of pays){ const asset=p.asset||'INR'; const k=asset+'|'+p.sender+'|'+p.receiver; gross.set(k,(gross.get(k)||0)+p.amount); if(asset==='USD')grossVolumeUSD+=p.amount; else grossVolumeINR+=p.amount; }
  const pairs=new Map();
  gross.forEach((amt,k)=>{ const [asset,a,b]=k.split('|'); const key=asset+'|'+[a,b].sort().join('|'); if(!pairs.has(key))pairs.set(key,{asset,flows:{}}); pairs.get(key).flows[a+'->'+b]=amt; });
  const transfers=[]; const dustEntries=[]; let netVolumeINR=0, netVolumeUSD=0;
  pairs.forEach(pair=>{
    const asset=pair.asset; const flows=pair.flows; const entries=Object.entries(flows);
    const pushTransfer=(f,t,amount)=>{
      transfers.push({from:f,to:t,amount,asset}); if(asset==='USD')netVolumeUSD+=amount; else netVolumeINR+=amount;
      /* FX conversion to INR-equivalent for dust accounting: exact ₹83.333/$1, rounded to whole ₹, residual to/from DUST */
      const exactINR=asset==='USD'?amount*FX_RATE:amount;
      const rounded=Math.round(exactINR);
      let dust=Math.round((exactINR-rounded)*1000)/1000;
      if(asset==='INR') dust=0;
      if(dust!==0) dustEntries.push({account:f,amount:dust,from:f,to:t,asset,exactINR,rounded});
    };
    if(entries.length===1){ const [f,t]=entries[0][0].split('->'); pushTransfer(f,t,entries[0][1]); }
    else {
      const diff=entries[0][1]-entries[1][1];
      if(diff>0){ const [f,t]=entries[0][0].split('->'); pushTransfer(f,t,diff); }
      else if(diff<0){ const [f,t]=entries[1][0].split('->'); pushTransfer(f,t,-diff); }
    }
  });
  const grossVolume=grossVolumeINR+grossVolumeUSD*FX_RATE;
  const payload={key:'net-'+uuid(),grossCount:pays.length,netCount:transfers.length,grossVolume,totalNet:netVolumeINR+netVolumeUSD*FX_RATE,transfers,dustEntries,asset:'MIXED'};
  const leader=findLeader();
  if(leader) appendToLog(leader,'NETTING',payload);
  else S.pendingNetting=payload;
  const reduction=pays.length?Math.round((1-transfers.length/pays.length)*100):0;
  $('nettingOut').innerHTML='<b>'+pays.length+' gross payments → '+transfers.length+' net transfers ('+reduction+'% fewer)</b> · gross INR ₹'+grossVolumeINR.toFixed(2)+' + USD $'+grossVolumeUSD+' · net INR ₹'+netVolumeINR+' + USD $'+netVolumeUSD+'<br>'+transfers.map(t=>t.from+' → '+t.to+' '+(t.asset==='USD'?'$':'₹')+t.amount+' '+t.asset).join(' · ')+'<br>FX ₹'+FX_RATE+'/$1 (demo). Dust rounding entries: '+(dustEntries.length?dustEntries.map(d=>d.account+' '+d.amount+' (exact ₹'+d.exactINR.toFixed(3)+' → ₹'+d.rounded+')').join(' · '):'none (exact)')+' — residuals settle against the visible DUST account in the NETTING entry so per-currency conservation holds exactly.<br>Appended as a linked NETTING log entry via consensus (queued if no leader). Gross movements are already settled; netting records collapsed instructions plus paired dust adjustments — conservation preserved.';
  announce('Netting window appended: '+pays.length+' gross → '+transfers.length+' net transfers ('+dustEntries.length+' dust entries).');
}
function openDispute(){
  if(!requireLive('dispute')) return;
  const key=$('dispute-tx').value;
  if(!key){ announce('Pick a CONFIRMED transaction to dispute.'); return; }
  const tx=deriveTxs(liveSummaries()).find(t=>t.key===key);
  if(!tx){ announce('Selected transaction no longer found.'); return; }
  S.dispute={key,tx:{...tx},votes:{},appended:false};
  logEvent('Dispute opened for '+short(key,10)+' (needs 2-of-3 approvals A,B,C)');
  announce('Dispute opened for '+tx.sender+'→'+tx.receiver+' ₹'+tx.amount+'. Approve with 2 of nodes A/B/C.');
  renderAll();
}
function disputeVote(nodeId){
  if(!requireLive('dispute vote')) return;
  if(!S.dispute){ announce('Open a dispute first.'); return; }
  S.dispute.votes[nodeId]=true;
  const n=Object.keys(S.dispute.votes).length;
  logEvent('Dispute vote: '+nodeId+' approves ('+n+'/2 needed)');
  if(n>=2&&!S.dispute.appended){
    S.dispute.appended=true;
    const tx=S.dispute.tx;
    const payload={key:tx.key+':rev',origKey:tx.key,sender:tx.receiver,receiver:tx.sender,amount:tx.amount,asset:tx.asset||'INR',tier:'Standard',merchant:'reversal of '+short(tx.key,8)};
    const leader=findLeader();
    if(leader) appendToLog(leader,'REVERSAL',payload); else S.pendingReversal=payload;
    announce('Dispute approved 2-of-3 — compensating REVERSAL entry appended via consensus (original entry untouched).');
  }
  renderAll();
}

/* ---------------- Byzantine demo ---------------- */
async function runByzantine(){
  if(!requireLive('byzantine demo')) return;
  const targetId=$('byz-node').value; const node=S.nodes[targetId];
  if(!node||node.crashed){ announce('Designated Byzantine node must be live.'); return; }
  const idx=node.log.length+1;
  const mk=(variant,amount,receiver)=>({index:idx,term:node.term,kind:'PAYMENT',payload:{key:'byz-'+targetId+'-'+idx+'-v'+variant,sender:'ALICE',receiver,amount,merchant:'ByzantineProbe'}});
  const e0=mk(0,111,'BOB'), e1=mk(1,999,'DAN');
  const sig0=await sha256Hex('PROPKEY-'+targetId+stableStringify(e0));
  const sig1=await sha256Hex('PROPKEY-'+targetId+stableStringify(e1));
  const peers=NODE_IDS.filter(id=>id!==targetId);
  peers.forEach((pid,i)=>{
    const variant=i<2?{entry:e0,sig:sig0,variant:0}:{entry:e1,sig:sig1,variant:1};
    sendMessage(targetId,pid,'BYZ_PROPOSE',{byz:targetId,idx,variantHash:await0(variant),sig:variant.sig,signedEntry:variant.entry,validSig:true});
  });
  logEvent('🗡 Byzantine node '+targetId+' equivocated at idx '+idx+' (2 signed variants sent to disjoint peers)');
  announce('Byzantine node '+targetId+' sent conflicting signed entries for index '+idx+'. Watch gossip detection…');
  function await0(v){ return v.sig; }
}
function recordProposal(node,prop,via){
  const k=prop.byz+':'+prop.idx;
  const prev=node.byzSeen.get(k);
  const cur={hash:prop.variantHash||prop.sig,sig:prop.sig,entry:prop.signedEntry,validSig:!!prop.validSig,via};
  if(prev&&prev.hash!==cur.hash&&prev.validSig&&cur.validSig){ detectByzantine(prop.byz,prev,cur,node.id); return; }
  if(!prev) node.byzSeen.set(k,cur);
}
function handleByzPropose(node,msg){
  recordProposal(node,msg.payload,'direct from '+msg.payload.byz);
  // gossip digest/proposal to other peers for cross-check
  NODE_IDS.forEach(id=>{ if(id!==node.id&&id!==msg.payload.byz) sendMessage(node.id,id,'GOSSIP',msg.payload); });
}
function handleGossip(node,msg){ recordProposal(node,msg.payload,'gossip from '+msg.from); }
function detectByzantine(byzId,ev1,ev2,witness){
  if(S.byzFlagged===byzId) return;
  S.byzFlagged=byzId;
  const node=S.nodes[byzId]; if(node){ node.excluded=true; if(node.role==='leader') node.role='follower'; adjustReputation(node,-0.8,'equivocation evidence'); }
  const evidence={byz:byzId,idx:(ev1.entry&&ev1.entry.index)||'?',a:{amount:ev1.entry&&ev1.entry.payload?ev1.entry.payload.amount:'?',receiver:ev1.entry&&ev1.entry.payload?ev1.entry.payload.receiver:'?',sig:short(ev1.sig,12)},b:{amount:ev2.entry&&ev2.entry.payload?ev2.entry.payload.amount:'?',receiver:ev2.entry&&ev2.entry.payload?ev2.entry.payload.receiver:'?',sig:short(ev2.sig,12)},witness,at:new Date().toLocaleTimeString()};
  S.byzEvidence.unshift(evidence);
  $('byzBanner').classList.remove('hidden');
  $('byzBanner').textContent='⛔ BYZANTINE DETECTED: node '+byzId+' double-signed conflicting entries for index '+evidence.idx+' (₹'+evidence.a.amount+' to '+evidence.a.receiver+' vs ₹'+evidence.b.amount+' to '+evidence.b.receiver+'). Witness: '+witness+'. Node excluded from quorum count.';
  logEvent('⛔ Byzantine equivocation DETECTED (witness '+witness+'), node '+byzId+' excluded from quorum');
  announce('Byzantine equivocation detected by witness '+witness+'. Node '+byzId+' flagged and excluded from quorum display.');
  renderAll();
}
function forgiveByzantine(){
  const targetId=S.byzFlagged||$('byz-node').value; const node=S.nodes[targetId]; if(!node) return;
  node.excluded=false; NODE_IDS.forEach(id=>{ const n=S.nodes[id]; [...n.byzSeen.keys()].forEach(k=>{ if(k.startsWith(targetId+':')) n.byzSeen.delete(k); }); });
  if(S.byzFlagged===targetId) S.byzFlagged=null;
  $('byzBanner').classList.add('hidden');
  logEvent('Node '+targetId+' forgiven/rejoined membership (evidence retained)');
  announce('Node '+targetId+' rejoined. Evidence retained in the Byzantine panel below.');
  renderAll();
}

/* ---------------- WAL tamper / verify ---------------- */
async function tamperWal(){
  const node=S.nodes[$('wal-node').value]; if(!node) return;
  await node.walQueue; await sleep(20);
  let idx=-1;
  for(let i=Math.floor(node.wal.length/2);i>=0;i--){
    const ev=node.wal[i].event;
    if(ev.entry&&ev.entry.payload&&ev.entry.payload.amount>0){ idx=i; break; }
  }
  if(idx<0) idx=Math.max(0,Math.floor(node.wal.length/2)-1);
  if(!node.wal[idx]){ $('walResult').textContent='WAL too short to tamper yet — create a payment first.'; return; }
  const rec=node.wal[idx];
  if(rec.event.entry&&rec.event.entry.payload) rec.event.entry.payload.amount+=777;
  else if(rec.event.entry) rec.event.entry.note='tampered';
  else rec.event.tampered=true;
  S.walBroken=null;
  $('walResult').textContent='✗ Tampered WAL seq '+rec.seq+' on node '+node.id+' (amount +777 in stored event, hash NOT updated). Now press Verify chain.';
  logEvent('Tamper demo: WAL seq '+rec.seq+' on '+node.id+' modified');
}
async function verifyWal(){
  const node=S.nodes[$('wal-node').value]; if(!node) return;
  await node.walQueue; await sleep(20);
  let broken=null;
  for(const rec of node.wal){
    const core={seq:rec.seq,hlc:rec.hlc,event:rec.event,prevHash:rec.prevHash};
    const expected=await sha256Hex(rec.prevHash+stableStringify(core));
    if(expected!==rec.hash){ broken={seq:rec.seq,expected,stored:rec.hash}; break; }
  }
  if(broken&&!S.walBroken) adjustReputation(node,-0.3,'WAL tamper evidence seq '+broken.seq);
  S.walBroken=broken?{node:node.id,seq:broken.seq}:null;
  if(broken) $('walResult').textContent='⛔ CHAIN BROKEN on node '+node.id+' at WAL seq '+broken.seq+' — recomputed '+short(broken.expected,16)+'… ≠ stored '+short(broken.stored,16)+'… (tamper-evident pinpoint).';
  else $('walResult').textContent='✓ CHAIN VALID on node '+node.id+' ('+node.wal.length+' entries verified, SHA-256).';
  logEvent('WAL verify '+node.id+': '+(broken?'BROKEN at seq '+broken.seq:'valid ('+node.wal.length+' entries)'));
  announce(broken?'Hash chain broken at WAL seq '+broken.seq+' on node '+node.id+'.':'Hash chain valid on node '+node.id+'.');
  renderAll();
}

/* ---------------- scenarios ---------------- */
async function waitFor(fn,label,timeout){
  timeout=timeout||9000; const t0=Date.now();
  while(Date.now()-t0<timeout){ if(fn()) return true; await sleep(120); }
  announce('Scenario timeout waiting: '+label); return false;
}
async function runScenario(name){
  if(S.scriptRunning){ announce('A scenario is already running.'); return; }
  if(!requireLive('scenario')) return;
  S.scriptRunning=true;
  try{
    if(name==='happy'){
      announce('Scenario: Happy path — 3 payments, majority commit.');
      for(const [s,r,a,m] of [['ALICE','BOB',45,'Cafe'],['BOB','CAROL',35,'Store'],['CAROL','DAN',25,'Utility']]){
        sendPayment(makePayment(s,r,a,m),false);
        await waitFor(()=>findLeader()&&findLeader().commitIndex>= (S.nodes[findLeader().id].log.length), 'commit',4000);
        await sleep(350);
      }
      announce('Happy path done. Check Reconciliation → CONSISTENT when all live nodes catch up.');
    } else if(name==='split'){
      announce('Scenario: Split-brain heal — isolate leader alone, payment must commit on majority, then heal.');
      const leader=findLeader(); const victim=leader?leader.id:'A';
      applyPartition([victim]); logEvent('Split-brain: isolated '+victim);
      await sleep(600);
      sendPayment(makePayment('ALICE','CAROL',70,'Store'),false);
      await waitFor(()=>{ const l=findLeader(); return l&&l.id!==victim&&l.term>(leader?leader.term:1); },'new majority leader',9000);
      await sleep(700);
      healPartition();
      await waitFor(()=>computeReconciliation(liveSummaries()).consistent,'convergence after heal',12000);
      announce('Split-brain heal scenario finished — see reconciliation verdict.');
    } else if(name==='dup'){
      announce('Scenario: Duplicate flood — one logical payment, 10 retries with same key.');
      const p=makePayment('BOB','DAN',55,'Cafe'); sendPayment(p,false);
      await sleep(400);
      for(let i=0;i<10;i++) setTimeout(()=>sendPayment(p,true),i*180);
      await waitFor(()=>{ const tx=deriveTxs(liveSummaries()).find(t=>t.key===p.key); return tx&&(tx.status==='CONFIRMED'||tx.status==='FAILED'); },'flooded payment settles',9000);
      announce('Duplicate flood done: exactly one effect expected; duplicate effects must remain 0.');
    } else if(name==='assassin'){
      announce('Scenario: Leader assassination — kill leader, await re-election, pay.');
      const l=findLeader(); const oldTerm=l?l.term:0;
      if(l) killNode(l,'scenario'); else announce('No live leader to assassinate.');
      await waitFor(()=>{ const nl=findLeader(); return nl&&nl.term>oldTerm; },'re-election',9000);
      sendPayment(makePayment('DAN','ALICE',40,'Transit'),false);
      await sleep(600);
      announce('Leader assassination scenario: new leader elected, payment issued — watch it commit.');
    }
  } finally { S.scriptRunning=false; renderAll(); }
}

/* ---------------- NOVEL 1: Merkle reconciliation certificates ---------------- */
function merkleCommittedTxs(summaries){
  return deriveTxs(summaries).filter(t=>['CONFIRMED','FAILED','REVERSED'].includes(t.status)&&(t.kind==='PAYMENT'||t.kind==='REVERSAL'))
    .sort((a,b)=>(a.index-b.index)||String(a.key).localeCompare(String(b.key)));
}
async function leafHashFor(tx){
  return sha256Hex(stableStringify({key:tx.key,kind:tx.kind,sender:tx.sender,receiver:tx.receiver,amount:tx.amount,asset:tx.asset||'INR',status:tx.status,index:tx.index}));
}
async function buildMerkle(txs){
  const leaves=[]; for(const tx of txs) leaves.push({key:tx.key,hash:await leafHashFor(tx),index:tx.index});
  if(!leaves.length) return {root:'0'.repeat(64),leaves:[],layers:[],txs:[]};
  const layers=[leaves.map(l=>l.hash)]; let cur=layers[0];
  while(cur.length>1){
    const next=[];
    for(let i=0;i<cur.length;i+=2){ const left=cur[i], right=cur[i+1]||cur[i]; next.push(await sha256Hex(left+right)); }
    layers.push(next); cur=next;
  }
  return {root:cur[0],leaves,layers,txs:txs.map(t=>({key:t.key,kind:t.kind,sender:t.sender,receiver:t.receiver,amount:t.amount,asset:t.asset||'INR',status:t.status,index:t.index}))};
}
function merkleProofFor(merkle,key){
  if(!merkle) return null;
  let idx=merkle.leaves.findIndex(l=>l.key===key); if(idx<0) return null;
  const path=[]; let curIdx=idx;
  for(let level=0;level<merkle.layers.length-1;level++){
    const layer=merkle.layers[level]; const siblingIdx=curIdx%2===0?curIdx+1:curIdx-1;
    const siblingHash=layer[siblingIdx]||layer[curIdx];
    path.push({hash:siblingHash,side:curIdx%2===0?'R':'L'});
    curIdx=Math.floor(curIdx/2);
  }
  return {key,leafHash:merkle.leaves[idx].hash,index:idx,path,root:merkle.root};
}
async function ensureMerkle(recon){
  const txs=merkleCommittedTxs(liveSummaries().filter(s=>!s.crashed).length?liveSummaries():liveSummaries());
  const sig=txs.map(t=>t.key+':'+t.status+':'+t.index).join('|');
  if(sig===S.merkleSig||S.merkleComputing) return;
  S.merkleComputing=true;
  try{ S.merkle=await buildMerkle(txs); S.merkleSig=sig; }catch(e){ console.error(e); }
  S.merkleComputing=false; renderAll();
}
async function verifySelectedMerkle(){
  const key=$('merkle-tx')?$('merkle-tx').value:'';
  if(!S.merkle||!key){ S.merkleProofOut='No Merkle tree yet — create/commit a payment first.'; renderAll(); return; }
  const proof=merkleProofFor(S.merkle,key); const tx=S.merkle.txs.find(t=>t.key===key);
  if(!proof||!tx){ S.merkleProofOut='Transaction not in committed Merkle set.'; renderAll(); return; }
  let acc=await leafHashFor(tx);
  for(const step of proof.path){ acc=step.side==='R'?await sha256Hex(acc+step.hash):await sha256Hex(step.hash+acc); }
  const ok=acc===proof.root;
  S.merkleProofOut=(ok?'✓ PROOF VALID':'✗ PROOF INVALID')+' for '+short(key,14)+' — leaf '+short(proof.leafHash,16)+'… → root '+short(proof.root,16)+'… via '+proof.path.length+' sibling(s): '+proof.path.map((s,i)=>'#'+i+' '+s.side+' '+short(s.hash,12)+'…').join(' · ');
  logEvent('Merkle proof '+(ok?'valid':'INVALID')+' for '+short(key,10));
  announce('Merkle inclusion proof '+(ok?'verified against root.':'FAILED verification.'));
  renderAll();
}
function merkleProofsForExport(){
  if(!S.merkle) return [];
  return S.merkle.leaves.map(l=>merkleProofFor(S.merkle,l.key));
}

/* ---------------- NOVEL 2: private reconciliation commitments ---------------- */
function commitmentFor(cacheKey,input){
  if(S.commitments[cacheKey]) return S.commitments[cacheKey];
  if(!S.commitmentPending[cacheKey]){
    S.commitmentPending[cacheKey]=true;
    sha256Hex(input).then(h=>{ S.commitments[cacheKey]=h; delete S.commitmentPending[cacheKey]; renderAll(); }).catch(()=>{ delete S.commitmentPending[cacheKey]; });
  }
  return 'computing…';
}
function txCommitment(tx){
  const salt=tx.salt||txSaltHint(tx.key);
  return commitmentFor('tx:'+tx.key, String(tx.amount)+'|'+salt+'|'+tx.key);
}
function balanceCommitment(nodeId,account,asset,value){
  return commitmentFor('bal:'+nodeId+':'+asset+':'+account+':'+value, String(value)+'|salt-node-'+nodeId+'-'+account+'|bal-'+nodeId+'-'+account);
}

/* ---------------- NOVEL 3: offline signed vouchers ---------------- */
async function issueVoucher(){
  if(!requireLive('issue voucher')) return;
  const payer=$('v-payer').value, receiver=$('v-receiver').value;
  const amount=parseInt($('v-amount').value,10), expiryTicks=parseInt($('v-expiry').value,10)||300;
  if(!(amount>0)||payer===receiver){ announce('Voucher: amount must be positive and payer ≠ merchant/receiver.'); return; }
  const nonce=uuid();
  const core={nonce,payer,receiver,amount,asset:$('v-asset').value,expiryTick:S.simTick+expiryTicks,prev:S.voucherChainPrev,issuedTick:S.simTick};
  const sig=await sha256Hex('VOUCHERKEY-'+payer+stableStringify(core));
  const v={...core,sig,txKey:'voucher-'+nonce,status:'QUEUED',doubleAttempts:0,doubleBlocked:0,payment:null,createdAt:new Date().toLocaleTimeString()};
  S.vouchers.unshift(v); S.voucherChainPrev=sig;
  logEvent('Offline voucher issued by '+payer+' nonce '+short(nonce,8)+' ₹'+amount+' (hash-chained sig '+short(sig,10)+'…)');
  announce('Offline voucher queued (nonce '+short(nonce,8)+'). It settles through consensus on heal or via Settle button.');
  renderAll();
}
function settleVoucher(v){
  if(!v||['SETTLING','REDEEMED','EXPIRED'].includes(v.status)) return;
  if(S.simTick>v.expiryTick){ v.status='EXPIRED'; logEvent('Voucher '+short(v.nonce,8)+' expired before settlement'); return; }
  const p=makePayment(v.payer,v.receiver,v.amount,'VoucherMerchant',v.txKey,v.asset,'Standard',{voucherNonce:v.nonce});
  v.payment=p; v.status='SETTLING'; S.redeemedVoucherNonces.add(v.nonce);
  sendPayment(p,false,true);
  logEvent('Voucher '+short(v.nonce,8)+' submitted for consensus settlement (exactly-once by nonce+key)');
}
function settleQueuedVouchers(){
  let n=0;
  for(const v of S.vouchers){ if(v.status==='QUEUED'){ settleVoucher(v); n++; } }
  if(n) announce('Settling '+n+' queued voucher(s) through consensus…');
}
function doubleRedeemLastVoucher(){
  if(!requireLive('double-redeem voucher')) return;
  const v=S.vouchers.find(x=>x.payment)||S.vouchers[0];
  if(!v||!v.payment){ announce('Settle a voucher first, then double-redeem it.'); return; }
  v.doubleAttempts++;
  sendPayment(v.payment,true,true);
  announce('Double-redeem attempt for voucher '+short(v.nonce,8)+' — same key+nonce, leader must reject and count it.');
  setTimeout(()=>{ if(v.doubleBlocked>0) v.status='REDEEMED (double blocked ×'+v.doubleBlocked+')'; renderAll(); },900);
}

/* ---------------- NOVEL 5: auto-repair proposals (no silent overwrites) ---------------- */
function committedCanonicalEntries(summaries){
  const byIndex=new Map();
  for(const s of summaries) for(const e of s.log){ if(s.commitIndex>=e.index&&!byIndex.has(e.index)) byIndex.set(e.index,e); }
  return byIndex;
}
function generateRepair(reason){
  const summaries=liveSummaries(); const recon=computeReconciliation(summaries);
  const byIndex=committedCanonicalEntries(summaries);
  const items=[]; const entryMap=new Map();
  for(const [idx,ce] of byIndex){
    entryMap.set(idx,ce);
    for(const s of summaries){
      if(s.crashed) continue;
      const e=s.log[idx-1];
      if(!e||e.key!==ce.key||e.term!==ce.term||s.commitIndex<idx) items.push({nodeId:s.id,index:idx,key:ce.key,term:ce.term});
    }
  }
  if(!items.length&&!recon.committedConflicts){ announce('Auto-repair check ('+reason+'): no divergence/missing entries — no proposal needed.'); return null; }
  const sig=items.map(i=>i.nodeId+':'+i.index+':'+i.key).join('|')+'#'+recon.committedConflicts;
  const dup=S.repairProposals.find(p=>p.sig===sig&&['PENDING','APPROVED-QUEUED'].includes(p.status));
  if(dup) return dup;
  const prop={id:++S.repairSeq,sig,status:'PENDING',reason,items,entries:[...entryMap.values()].filter(ce=>items.some(i=>i.index===ce.index)),votes:{},createdAt:new Date().toLocaleTimeString()};
  S.repairProposals.unshift(prop);
  logEvent('Auto-repair proposal #'+prop.id+' generated ('+reason+'): '+items.length+' missing item(s) — awaiting node votes, nothing overwritten yet');
  announce('Repair proposal #'+prop.id+' needs node approvals before any catch-up entries are appended.');
  return prop;
}
function maybeGenerateRepair(reason){
  const recon=computeReconciliation(liveSummaries());
  if(recon.missing>0||recon.committedConflicts>0) return generateRepair(reason);
  return null;
}
function repairVote(propId,nodeId){
  if(!requireLive('repair vote')) return;
  const prop=S.repairProposals.find(p=>p.id===propId); if(!prop||prop.status!=='PENDING') return;
  prop.votes[nodeId]=true;
  logEvent('Repair #'+propId+' vote: '+nodeId+' approves ('+Object.keys(prop.votes).length+' weighted '+Object.keys(prop.votes).reduce((s,k)=>s+weightOf(k),0).toFixed(2)+')');
  if(weightedMajority(Object.keys(prop.votes))) executeRepair(prop);
  renderAll();
}
function rejectRepair(propId){
  const prop=S.repairProposals.find(p=>p.id===propId); if(!prop||prop.status!=='PENDING') return;
  prop.status='REJECTED'; prop.reason+=' | rejected by operator vote';
  logEvent('Repair #'+propId+' REJECTED — divergence remains listed, nothing silently overwritten');
  announce('Repair proposal #'+propId+' rejected. Divergence stays visible in reconciliation.');
  renderAll();
}
function executeRepair(prop){
  const leader=findLeader();
  if(!leader){ prop.status='APPROVED-QUEUED'; logEvent('Repair #'+prop.id+' approved but no leader — queued'); return; }
  const appended=[];
  const distinct=new Map();
  prop.entries.forEach(ce=>distinct.set(ce.key,ce));
  distinct.forEach(ce=>{
    if(ce.kind==='NOOP') return;
    const e=appendToLog(leader,ce.kind,clone(ce.payload));
    appended.push(e.index);
  });
  prop.status='EXECUTED — catch-up entries appended at idx '+appended.join(',')+' (additive only)';
  logEvent('Repair #'+prop.id+' EXECUTED: appended catch-up idx '+appended.join(',')+' via consensus (nodes that already applied dedup by key — no second effect, no silent overwrite)');
  announce('Approved repair executed additively via consensus. Missing nodes catch up; already-applied nodes dedup.');
}
function pollApprovedRepairs(){
  for(const p of S.repairProposals){ if(p.status==='APPROVED-QUEUED') executeRepair(p); }
}

/* ---------------- NOVEL 6: what-if timeline branching ---------------- */
function createBranch(){
  const idx=S.flightIdx!=null?S.flightIdx:Math.max(0,S.snapshots.length-1);
  const snap=S.snapshots[idx]; if(!snap){ announce('No snapshot to branch from yet.'); return; }
  S.branch={id:uuid().slice(0,6),fromSeq:snap.seq,fromLabel:snap.label,summaries:clone(snap.state),ops:[],createdAt:new Date().toLocaleTimeString()};
  logEvent('🌿 Branch created from snapshot #'+snap.seq+' ('+snap.label+') — deep clone sandbox, live untouched');
  announce('Branch created from snapshot #'+snap.seq+'. Chaos buttons below mutate ONLY the clone.');
  renderAll();
}
function branchTarget(){ return S.branch?S.branch.summaries.find(s=>s.id==='A'):null; }
function branchPayment(){
  if(!S.branch){ announce('Create a branch first.'); return; }
  const a=branchTarget(); const before=a?(a.balances.ALICE||0):0;
  const p=makePayment('ALICE','BOB',60,'BranchCafe',null,'INR','Standard');
  let applied=false;
  if(a&&a.balances.ALICE>=60){
    for(const s of S.branch.summaries){
      if(s.balances.ALICE>=60){ s.balances.ALICE-=60; s.balances.BOB+=60; s.txRecords.push({key:p.key,kind:'PAYMENT',sender:'ALICE',receiver:'BOB',amount:60,merchant:'BranchCafe',asset:'INR',tier:'Standard',status:'CONFIRMED',index:s.log.length+1,term:s.term}); s.log.push({index:s.log.length+1,term:s.term,kind:'PAYMENT',key:p.key,payload:{...p}}); s.commitIndex=s.log.length; s.lastApplied=s.commitIndex; }
    }
    applied=true;
  }
  S.branch.ops.push('branch payment ALICE→BOB ₹60 '+(applied?'applied in clone (ALICE '+before+'→'+(branchTarget().balances.ALICE)+')':'FAILED insufficient in clone'));
  logEvent('🌿 Branch op: payment '+(applied?'applied':'failed (funds)')+' — live ledger untouched');
  renderAll();
}
function branchKillNode(){
  if(!S.branch){ announce('Create a branch first.'); return; }
  const c=S.branch.summaries.find(s=>s.id==='C'); if(c){ c.crashed=!c.crashed; S.branch.ops.push('branch node C '+(c.crashed?'killed in clone':'restored in clone')); }
  renderAll();
}
function discardBranch(){ if(S.branch){ logEvent('🌿 Branch discarded — live timeline was never touched'); S.branch=null; announce('Branch discarded. Live state unchanged by branch chaos.'); renderAll(); } }

/* ---------------- NOVEL 7: adversarial bots ---------------- */
function botFeedAdd(msg){ S.botFeed.unshift({at:new Date().toLocaleTimeString(),msg}); if(S.botFeed.length>50)S.botFeed.length=50; logEvent('🤖 '+msg); }
function runDoubleSpendBot(){
  if(!requireLive('double-spend bot')) return;
  const leader=findLeader(); if(!leader){ announce('Double-spend bot needs a leader.'); return; }
  const sender='ALICE'; const bal=leader.balances[sender]||0;
  if(bal<20){ announce('Double-spend bot needs ALICE with ≥₹20 on the leader ledger (currently '+bal+').'); return; }
  const amount=bal; /* both races try to spend ALL funds; second must FAIL */
  S.bots.double.attempts++;
  const p1=makePayment(sender,'BOB',amount,'RaceMerchant1',null,'INR','Standard');
  const p2=makePayment(sender,'CAROL',amount,'RaceMerchant2',null,'INR','Standard');
  botFeedAdd('Double-spend bot: two fresh-key races of ₹'+amount+' (entire ALICE balance) to BOB vs CAROL');
  sendPayment(p1,false,true);
  setTimeout(()=>sendPayment(p2,false,true),150);
  setTimeout(()=>{
    const tx2=deriveTxs(liveSummaries()).find(t=>t.key===p2.key);
    const tx1=deriveTxs(liveSummaries()).find(t=>t.key===p1.key);
    if(tx2&&tx2.status==='FAILED'){ S.bots.double.blocked++; botFeedAdd('Double-spend BLOCKED: second race FAILED insufficient-funds at apply (never negative). First: '+(tx1?tx1.status:'?')); }
    else botFeedAdd('Double-spend check: second race status = '+(tx2?tx2.status:'not yet visible')+' (first '+(tx1?tx1.status:'?')+')');
    renderAll();
  },5000);
  renderAll();
}
function runReplayBot(){
  if(!requireLive('replay bot')) return;
  if(!S.lastPayment){ announce('Replay bot needs a last payment — create one first.'); return; }
  const before=S.metrics.dupDetected; S.bots.replay.floods++;
  const p=S.lastPayment;
  botFeedAdd('Replay bot flooding key '+short(p.key,10)+' ×20');
  for(let i=0;i<20;i++) setTimeout(()=>sendPayment(p,true,true),i*90);
  setTimeout(()=>{ const det=S.metrics.dupDetected-before; S.bots.replay.detected+=det; botFeedAdd('Replay bot flood done: '+det+' duplicates detected/suppressed, effects still 0'); renderAll(); },3200);
}
function runDelayedBot(){
  if(!requireLive('delayed-confirmation bot')) return;
  S.holdNextAck=true; S.bots.delayed.count++;
  botFeedAdd('Delayed-confirmation bot armed (+2.8s hold on next AE ack)');
  sendPayment(makePayment('BOB','OPS',20,'DelayedMerchant',null,'INR','Standard'),false,true);
  announce('Delayed-confirmation bot: next confirmation held — watch PENDING then commit.');
}

/* ---------------- NOVEL 10: Judge Challenge mode ---------------- */
function challengeAttempt(label){
  if(!S.challenge.active) return;
  S.challenge.attempts++; S.challenge.ops.push({op:S.challenge.ops.length+1,label,at:new Date().toISOString()});
}
function toggleChallenge(){
  if(S.challenge.active){
    S.challenge.active=false; document.body.classList.remove('challenge-flash');
    announce('Judge Challenge OFF. Survived '+((Date.now()-S.challenge.startedAt)/1000).toFixed(1)+'s with '+S.challenge.attempts+' attempts, '+S.challenge.violations.length+' violation(s).');
  } else {
    S.challenge={active:true,startedAt:Date.now(),attempts:0,ops:[],violations:[],flashed:false};
    S.link={latency:300,loss:10,dup:15,jitter:200};
    const set=(id,v,vid)=>{ const el=$(id); if(el)el.value=v; const lab=$(vid); if(lab)lab.textContent=v; };
    set('net-latency',300,'v-latency'); set('net-loss',10,'v-loss'); set('net-dup',15,'v-dup'); set('net-jitter',200,'v-jitter');
    logEvent('🏆 JUDGE CHALLENGE started — high chaos, invariant panel armed. Break it if you can.');
    announce('Judge Challenge ON: latency/loss/dup/jitter raised. Attempts counter and survival clock running.');
  }
  renderAll();
}
function challengeRandomOp(){
  if(!requireLive('challenge op')) return;
  const ops=[
    ()=>{ for(let i=0;i<5;i++) sendPayment(makePayment(ACCOUNTS[Math.floor(Math.random()*5)],ACCOUNTS[Math.floor(Math.random()*5)],10+Math.floor(Math.random()*80),'Challenge'),false,true); return 'burst 5 payments'; },
    ()=>{ const nid=NODE_IDS[Math.floor(Math.random()*5)]; applyPartition([nid]); return 'partition isolate '+nid; },
    ()=>{ healPartition(); return 'heal partition'; },
    ()=>{ const l=findLeader(); if(l){killNode(l,'judge challenge');return 'kill leader '+l.id;} return 'kill leader (none)'; },
    ()=>{ const c=NODE_IDS.find(id=>S.nodes[id].crashed); if(c){restartNode(S.nodes[c]);return 'restart '+c;} return 'restart (none down)'; },
    ()=>{ S.holdNextAck=true; return 'delay next confirmation'; },
    ()=>{ if(S.lastPayment){sendPayment(S.lastPayment,true,true);return 'replay last payment';} return 'replay (none)'; }
  ];
  const label=ops[Math.floor(Math.random()*ops.length)]();
  if(S.challenge.active) challengeAttempt(label);
  announce('Challenge op: '+label);
  renderAll();
}
function checkChallengeInvariants(){
  if(!S.challenge.active||S.challenge.flashed) return;
  const v=checkInvariants();
  if(v.length){
    S.challenge.flashed=true; S.challenge.violations=v;
    document.body.classList.add('challenge-flash');
    logEvent('🚨 INVARIANT VIOLATION: '+v.join(' | ')+' — op sequence ('+S.challenge.ops.length+' ops, seed '+($('fuzz-seed').value)+') exportable below');
    announce('🚨 Challenge invariant violation: '+v[0]+' — see Judge Challenge panel (red) and export the op sequence.');
  }
}
function exportChallengeOps(){
  download('settlechain-judge-challenge.json',JSON.stringify({seed:parseInt($('fuzz-seed').value,10)||42,attempts:S.challenge.attempts,ops:S.challenge.ops,violations:S.challenge.violations,active:S.challenge.active},null,2),'application/json');
}

/* ---------------- novel panel rendering ---------------- */
function renderNovel(summaries,recon,txs){
  const el=id=>$(id);
  if(el('merkleRoot')){
    ensureMerkle(recon);
    el('merkleRoot').textContent=S.merkle?short(S.merkle.root,20)+'… ('+S.merkle.leaves.length+' leaves)':'computing…';
    el('merkleRoot').title=S.merkle?S.merkle.root:'';
    const committed=merkleCommittedTxs(summaries);
    const sel=el('merkle-tx'); const sig=committed.map(t=>t.key).join(',');
    if(sel&&sel.dataset.sig!==sig){ const cur=sel.value; sel.innerHTML=committed.map(t=>'<option value="'+t.key+'">'+t.sender+'→'+t.receiver+' '+(t.asset==='USD'?'$':'₹')+t.amount+' ('+short(t.key,8)+')</option>').join('')||'<option value="">(no committed tx)</option>'; if([...sel.options].some(o=>o.value===cur))sel.value=cur; sel.dataset.sig=sig; }
    if(el('merkleProofOut')) el('merkleProofOut').textContent=S.merkleProofOut||'Pick a committed transaction and press Verify inclusion proof.';
  }
  if(el('privateState')){
    el('privateState').textContent=S.privateMode?'ON — amounts masked as commitments in panels (commitment demo, not ZK proofs)':'OFF — amounts visible';
    el('btn-private').textContent=S.privateMode?'Disable private mode':'Enable private mode';
    if(el('privateAssert')){
      const live=summaries.filter(s=>!s.crashed);
      const inrOk=live.every(s=>Math.abs(ACCOUNTS.reduce((t,a)=>t+(s.balances[a]||0),0)+(s.balances.DUST||0)-TOTAL)<0.01);
      const usdOk=live.every(s=>Math.abs(ACCOUNTS.reduce((t,a)=>t+((s.balancesUSD||USD_INITIAL)[a]||0),0)+(((s.balancesUSD||{}).DUST)||0)-USD_TOTAL)<0.01);
      el('privateAssert').textContent=S.privateMode?('Aggregate assertion (underlying demo state): INR total ₹'+TOTAL+' equal on all live nodes = '+(inrOk?'YES':'NO')+' · USD total $'+USD_TOTAL+' equal = '+(usdOk?'YES':'NO')+' — panels reveal only commitments, recon asserts totals without per-tx amounts.'):('Private mode off. When on, per-tx/balance amounts are replaced by SHA-256(amount|salt|txid) commitments (demo-grade, not ZK).');
    }
  }
  if(el('repOut')){
    el('repOut').innerHTML='Weights: '+NODE_IDS.map(id=>{const n=S.nodes[id];return id+' '+(n.reputation||1).toFixed(2)+(n.excluded?' (excluded)':'')+(n.crashed?' (down)':'');}).join(' · ')+'<br>Total weight '+totalWeight().toFixed(2)+' — weighted majority needs &gt; '+(totalWeight()/2).toFixed(2)+'. Equivocation −0.8, tamper −0.3; clean participation restores slowly.';
  }
  if(el('voucherList')){
    el('voucherList').innerHTML=S.vouchers.length?S.vouchers.slice(0,12).map(v=>'<div>'+short(v.nonce,8)+' '+v.payer+'→'+v.receiver+' '+(v.asset==='USD'?'$':'₹')+v.amount+' · '+v.status+' · expiry tick '+v.expiryTick+' (now '+S.simTick+') · sig '+short(v.sig,10)+'… · double attempts '+v.doubleAttempts+' / blocked '+v.doubleBlocked+(v.payment?'':'')+'</div>').join(''):'No vouchers yet. Issue one (works while partitioned/offline), then Heal or Settle.';
  }
  if(el('repairList')){
    el('repairList').innerHTML=S.repairProposals.length?S.repairProposals.slice(0,5).map(p=>'<div><b>Proposal #'+p.id+'</b> '+p.status+' · '+p.items.length+' missing · '+p.reason+'<br>'+p.items.slice(0,8).map(i=>i.nodeId+' missing idx '+i.index).join(' · ')+'<br>'+(p.status==='PENDING'?NODE_IDS.map(nid=>'<button type="button" data-repair-vote="'+p.id+'" data-node="'+nid+'"'+(p.votes[nid]?' disabled':'')+'>'+nid+' approve'+(p.votes[nid]?' ✓':'')+'</button>').join('')+' <button type="button" data-repair-reject="'+p.id+'">Reject</button>':'')+'</div>').join(''):'No repair proposals. Divergence after heal auto-generates one — nothing is overwritten without votes.';
  }
  if(el('branchOut')){
    if(S.branch){
      const bRecon=computeReconciliation(S.branch.summaries);
      const liveA=summaries.find(s=>s.id==='A'), branchA=S.branch.summaries.find(s=>s.id==='A');
      const balList=s=>S.privateMode?'masked (commitments)':ACCOUNTS.map(a=>a+' '+(s?s.balances[a]:'?')).join(', ');
      el('branchOut').innerHTML='🌿 Branch #'+S.branch.id+' from snapshot #'+S.branch.fromSeq+' ('+S.branch.fromLabel+'). Ops: '+(S.branch.ops.length?S.branch.ops.join(' · '):'none yet')+'<br>Side-by-side — Live A: '+balList(liveA)+' · unresolved '+recon.unresolvedCount+'<br>Branch A: '+balList(branchA)+' · unresolved '+bRecon.unresolvedCount+'<br>Branch mutations touch only the deep-cloned summaries; live nodes are separate objects.';
    } else el('branchOut').textContent='No branch. Scrub the flight recorder, then Branch from here.';
  }
  if(el('botCounters')){
    el('botCounters').textContent='Double-spend: attempts '+S.bots.double.attempts+' · blocked '+S.bots.double.blocked+' · Replay bot: floods '+S.bots.replay.floods+' · detected '+S.bots.replay.detected+' · Delayed bot: '+S.bots.delayed.count+' · Voucher double-redeem blocked '+S.voucherDoubleBlocked;
    el('botFeed').innerHTML=S.botFeed.length?S.botFeed.slice(0,12).map(f=>'<div>'+f.at+' — '+f.msg+'</div>').join(''):'Bot feed empty. Run a bot above.';
  }
  if(el('finalityCounts')){
    const counts={Instant:{},Standard:{},Vault:{}};
    txs.forEach(t=>{ const tier=t.tier||'Standard'; if(!counts[tier])counts[tier]={}; counts[tier][t.status]=(counts[tier][t.status]||0)+1; });
    el('finalityCounts').innerHTML=Object.keys(counts).map(tier=>tier+': '+(Object.keys(counts[tier]).length?Object.entries(counts[tier]).map(([s,c])=>s+' '+c).join(', '):'0')).join('<br>')+
      '<br>Instant = leader provisional (revocable) → CONFIRMED on majority commit. Standard = majority commit (default). Vault = full quorum + 2s delay before apply.';
    const a=summaries.find(s=>s.id==='A');
    if(el('dustOut')) el('dustOut').textContent='Dust account (live A, INR): '+(a?(a.balances.DUST||0):'?')+' · USD: '+(a?((a.balancesUSD||{}).DUST||0):'?')+' · FX ₹'+FX_RATE+' = $1 fixed demo rate · INR total ₹'+TOTAL+', USD total $'+USD_TOTAL+' asserted per currency in fuzzer.';
  }
  if(el('challengeOut')){
    const ch=S.challenge;
    const elapsed=ch.startedAt?((Date.now()-ch.startedAt)/1000).toFixed(1):'0.0';
    el('challengeOut').innerHTML=(ch.active?'🏆 ACTIVE':'Judge Challenge off')+' · attempts '+ch.attempts+' · time-to-survive '+elapsed+'s · recorded ops '+ch.ops.length+' · violations '+ch.violations.length+(ch.flashed?'<br><b style="color:#ff9d97">🚨 VIOLATION: '+ch.violations.join(' | ')+'</b>':'');
    el('btn-challenge').textContent=ch.active?'Stop Judge Challenge':'Judge Challenge: Break it if you can';
  }
}

/* ---------------- exports ---------------- */
function download(name,content,type){
  const blob=new Blob([content],{type}); const url=URL.createObjectURL(blob);
  const a=document.createElement('a'); a.href=url; a.download=name; document.body.appendChild(a); a.click(); a.remove();
  setTimeout(()=>URL.revokeObjectURL(url),2000);
}
function exportJSON(summaries,recon){
  const payload={report:'SettleChain Reconciler',simulator:true,fictionalMoney:true,generatedAt:new Date().toISOString(),
    metrics:{processed:S.metrics.processed,duplicatesDetected:S.metrics.dupDetected,duplicateFinancialEffects:recon.dupFx,unresolved:recon.unresolvedCount,committed:recon.committedCount,leader:leaderLabel(),lastRecoveryMs:S.lastRecoveryMs},
    reconciliation:{consistent:recon.consistent,missing:recon.missing,statusMismatch:recon.statusMismatch,balanceMismatch:recon.balanceMismatch,committedConflicts:recon.committedConflicts,unresolved:recon.unresolved.map(t=>({key:t.key,status:t.status}))},
    merkleRoot:S.merkle?S.merkle.root:null, merkleLeaves:S.merkle?S.merkle.leaves:[],
    merkleProofs:merkleProofsForExport(),
    finalityCounts:recon.txs.reduce((acc,t)=>{acc[t.tier||'Standard']=(acc[t.tier||'Standard']||0)+1;return acc;},{}),
    vouchers:S.vouchers.map(v=>({nonce:v.nonce,payer:v.payer,receiver:v.receiver,amount:v.amount,asset:v.asset,status:v.status,signature:v.sig,doubleBlocked:v.doubleBlocked})),
    challenge:{attempts:S.challenge.attempts,ops:S.challenge.ops,violations:S.challenge.violations},
    nodes:summaries.map(s=>({id:s.id,role:s.role,term:s.term,commitIndex:s.commitIndex,logLength:s.logLength,balances:s.balances,balancesUSD:s.balancesUSD,reputation:s.reputation,walLength:s.walLength})),
    transactions:recon.txs.map(t=>({key:t.key,kind:t.kind,from:t.sender,to:t.receiver,amount:t.amount,asset:t.asset||'INR',tier:t.tier||'Standard',status:t.status,index:t.index,presentOn:t.present}))};
  download('settlechain-reconciliation.json',JSON.stringify(payload,null,2),'application/json');
}
function csvEscape(v){ const s=String(v==null?'':v); return /[",\n]/.test(s)?'"'+s.replace(/"/g,'""')+'"':s; }
function exportCSV(summaries,recon){
  const rows=[['section','key','from','to','amount','status','index','present_on'],...recon.txs.map(t=>['tx',t.key,t.sender,t.receiver,t.amount,t.status,t.index,(t.present||[]).join(';')])];
  rows.push([]); rows.push(['section','node','account','balance','term','commit_index','log_length']);
  summaries.forEach(s=>ACCOUNTS.forEach(a=>rows.push(['balanceINR',s.id,a,s.balances[a],s.term,s.commitIndex,s.logLength])));
  summaries.forEach(s=>ACCOUNTS.forEach(a=>rows.push(['balanceUSD',s.id,a,(s.balancesUSD||USD_INITIAL)[a]||0,s.term,s.commitIndex,s.logLength])));
  download('settlechain-reconciliation.csv',rows.map(r=>r.map(csvEscape).join(',')).join('\n'),'text/csv');
}

/* ---------------- rendering ---------------- */
function summariesStatusOf(s,key){
  const r=[...s.txRecords].reverse().find(x=>x.key===key); if(r) return r.status;
  const e=s.log.find(x=>x.payload&&x.payload.key===key); return e?'PENDING':null;
}
function renderTopology(summaries){
  const byId={}; summaries.forEach(s=>byId[s.id]=s);
  for(let i=0;i<NODE_IDS.length;i++) for(let j=i+1;j<NODE_IDS.length;j++){
    const a=NODE_IDS[i],b=NODE_IDS[j]; const line=document.getElementById('edge-'+a+'-'+b); if(!line) continue;
    const cut=S.partition.active&&isPartitionedBetween(a,b);
    const down=byId[a].crashed||byId[b].crashed;
    line.setAttribute('stroke',cut||down?'#f85149':'#2ea043');
    line.setAttribute('stroke-dasharray',cut?'6 5':'none');
    line.setAttribute('stroke-width','2');
  }
  NODE_IDS.forEach(id=>{
    const s=byId[id]; const g=document.getElementById('node-'+id); if(!g||!s) return;
    const circ=g.querySelector('circle'); const label=g.querySelector('.nlabel'); const sub=g.querySelector('.nsub'); const crown=g.querySelector('.crown');
    if(circ) circ.setAttribute('fill',s.crashed?'#3a1512':s.excluded?'#5c1a1a':s.rawRole==='leader'?'#3a2d08':'#1c2330');
    if(circ) circ.setAttribute('stroke',s.rawRole==='leader'&&!s.crashed?'#d29922':s.excluded?'#f85149':'#388bfd');
    if(label) label.textContent='Node '+id+(s.crashed?' ✕':'');
    if(sub) sub.textContent=(s.rawRole==='leader'?'leader':s.rawRole)+' t'+s.term+' log '+s.logLength+' c'+s.commitIndex;
    if(crown) crown.textContent=(s.rawRole==='leader'&&!s.crashed)?'👑':'';
  });
}
function renderAll(){
  if(!S) return;
  try{
    const historical=S.flightIdx!=null;
    const summaries=displaySummaries();
    const recon=computeReconciliation(summaries);
    const leader=findLeader();
    // heal recovery timing
    if(S.healStartedAt&&recon.consistent&&S.flightIdx==null){ S.lastHealRecoveryMs=Math.round(performance.now()-S.healStartedAt); S.lastRecoveryMs=S.lastHealRecoveryMs; S.healStartedAt=0; logEvent('Heal convergence in '+S.lastHealRecoveryMs+'ms → CONSISTENT'); }
    $('m-processed').textContent=S.metrics.processed;
    $('m-dups').textContent=S.metrics.dupDetected;
    const liveSum=liveSummaries(); const liveReconHolder=S.flightIdx!=null?computeReconciliation(liveSum):recon;
    $('m-dupfx').textContent=liveReconHolder.dupFx;
    $('m-unresolved').textContent=recon.unresolvedCount;
    $('m-committed').textContent=recon.committedCount;
    $('m-leader').textContent=leader?leader.id+' / '+leader.term:'none';
    $('m-recovery').textContent=S.lastRecoveryMs==null?'—':S.lastRecoveryMs+'ms';
    const mem=members().length; $('m-quorum').textContent='weighted >'+(totalWeight()/2).toFixed(2)+' of '+totalWeight().toFixed(2)+' ('+quorumNeeded()+' nodes nominal, '+mem+' members'+(S.byzFlagged?', excl. '+S.byzFlagged:'')+')';
    $('liveBadge').textContent=historical?'● HISTORICAL':'● LIVE';
    $('liveBadge').className='badge'+(historical?' hist':'');
    $('flightMode').textContent=historical?'HISTORICAL (read-only)':'LIVE';
    $('flightMode').className='badge'+(historical?' hist':'');
    $('netStats').textContent='messages: '+S.metrics.sent+' sent · '+S.metrics.lost+' lost · '+S.metrics.dupDeliveries+' duplicated-delivery · '+(S.droppedPartition)+' partition-held (queued '+S.held.length+')';
    renderTopology(summaries);
    // node panels
    $('nodePanels').innerHTML=summaries.map(s=>{
      const usd=s.balancesUSD||USD_INITIAL;
      const totalINR=ACCOUNTS.reduce((t,a)=>t+(s.balances[a]||0),0)+(s.balances.DUST||0);
      const totalUSD=ACCOUNTS.reduce((t,a)=>t+(usd[a]||0),0)+(usd.DUST||0);
      const balSpan=(a,asset,val)=>'<span>'+a+' '+(S.privateMode?short(balanceCommitment(s.id,a,asset,val),12)+'…':(asset==='USD'?'$':'₹')+val)+'</span>';
      return '<div class="nodecard '+(s.crashed?'down':'')+(s.rawRole==='leader'&&!s.crashed?' leader':'')+(s.excluded?' byz':'')+'">'+
        '<h3>'+(s.rawRole==='leader'?'👑 ':'')+'Node '+s.id+(s.crashed?' — DOWN':'')+(s.excluded?' — BYZANTINE/EXCLUDED':'')+'</h3>'+
        '<div class="kv">role <b>'+s.role+'</b> · term <b>'+s.term+'</b> · leader <b>'+(s.leaderId||'—')+'</b> · reputation weight <b>'+((s.reputation||1).toFixed(2))+'</b><br>log <b>'+s.logLength+'</b> · commit <b>'+s.commitIndex+'</b> · applied <b>'+s.lastApplied+'</b><br>WAL entries <b>'+s.walLength+'</b> · duplicates suppressed <b>'+s.dupDetected+'</b></div>'+
        '<div class="bal">'+ACCOUNTS.map(a=>balSpan(a,'INR',s.balances[a]||0)).join('')+(s.balances.DUST?balSpan('DUST','INR',s.balances.DUST):'')+'</div>'+
        '<div class="bal">'+ACCOUNTS.map(a=>balSpan(a,'USD',usd[a]||0)).join('')+(usd.DUST?balSpan('DUST','USD',usd.DUST):'')+'</div>'+
        '<div class="kv">'+(S.privateMode?'totals masked by commitment (aggregate asserted in Novel panel)':'total ₹'+totalINR+' · total $'+totalUSD)+'</div></div>';
    }).join('');
    // transactions
    const txs=recon.txs; const shown=txs.slice(0,100);
    $('txTable').querySelector('tbody').innerHTML=shown.map(t=>{
      const amt=S.privateMode?short(txCommitment(t),12)+'…':((t.asset==='USD'?'$':'₹')+(Math.round((t.amount||0)*1000)/1000));
      const tier=t.tier||'Standard';
      return '<tr data-key="'+t.key+'" tabindex="0" class="'+(S.selectedTx===t.key?'selected':'')+'"><td title="'+t.key+'">'+short(t.key,12)+'</td><td>'+t.sender+' → '+t.receiver+'</td><td>'+amt+'</td><td>'+t.merchant+'</td><td><span class="pill '+t.status+'">'+t.status+'</span> <span class="kv">'+tier+(t.asset?' · '+t.asset:'')+(t.voucherNonce?' · voucher':'')+'</span></td><td>'+(t.kind==='NETTING'?'—':t.index)+'</td><td>'+t.present.join(',')+'</td></tr>';
    }).join('')||'<tr><td colspan="7">No transactions yet.</td></tr>';
    $('txCount').textContent='Showing latest '+shown.length+' of '+txs.length+' transactions (rendering capped at 100).';
    renderTrace();
    // reconciliation
    const verdict=recon.consistent
      ? '<span class="verdict ok">✓ CONSISTENT</span>'
      : '<span class="verdict bad">⚠ UNRESOLVED / PENDING — not consistent</span>';
    $('reconOut').innerHTML=verdict+'<div class="tablewrap"><table><tbody>'+
      '<tr><td>Committed entries</td><td>'+recon.committedCount+'</td></tr>'+
      '<tr><td>Missing on live node (pairs)</td><td>'+recon.missing+'</td></tr>'+
      '<tr><td>Duplicate financial effects</td><td>'+recon.dupFx+'</td></tr>'+
      '<tr><td>Status mismatches</td><td>'+recon.statusMismatch+'</td></tr>'+
      '<tr><td>Balance mismatch accounts</td><td>'+recon.balanceMismatch+'</td></tr>'+
      '<tr><td>Committed conflicts</td><td>'+recon.committedConflicts+'</td></tr>'+
      '<tr><td>Unresolved pending</td><td>'+recon.unresolvedCount+'</td></tr>'+
      '<tr><td>Live nodes considered</td><td>'+recon.liveCount+'</td></tr>'+
      '</tbody></table></div>'+
      (recon.missingList.length?'<p class="hint">Missing: '+recon.missingList.join('<br>')+'</p>':'')+
      (recon.balList.length?'<p class="hint">Balance divergence:<br>'+(S.privateMode?'masked in private mode — see aggregate assertion in Novel panel (commitment demo, not ZK proofs)':recon.balList.join('<br>'))+'</p>':'')+
      (recon.unresolved.length?'<p class="hint">Unresolved: '+recon.unresolved.slice(0,15).map(t=>short(t.key,12)+' '+t.status+' '+t.sender+'→'+t.receiver+' '+(S.privateMode?short(txCommitment(t),10)+'…':t.amount)).join('<br>')+'</p>':'')+
      '<p class="hint">CONSISTENT requires: every committed entry present on all live nodes + equal balances + no unresolved. Anything else is honestly reported above.</p>';
    // flight
    const slider=$('flight-slider'); const max=Math.max(0,S.snapshots.length-1);
    slider.max=max; if(!historical) slider.value=max;
    const cur=S.snapshots[S.flightIdx!=null?S.flightIdx:max];
    $('flightInfo').textContent=S.snapshots.length?('snapshot '+(S.flightIdx!=null?S.flightIdx+1:S.snapshots.length)+' / '+S.snapshots.length+' · '+(cur?cur.label+' · '+cur.at:'')+' (keeps last 400)'):'No snapshots yet.';
    // WAL
    renderWal();
    $('eventLog').innerHTML=S.eventLog.slice(0,40).map(e=>'<li>'+e.at+' — '+e.msg+'</li>').join('');
    // naive
    $('naiveBalances').textContent=ACCOUNTS.map(a=>a+' '+S.naive.balances[a]).join(' · ')+' | USD: '+ACCOUNTS.map(a=>a+' '+((S.naive.balancesUSD||USD_INITIAL)[a]||0)).join(' · ')+' | processed '+S.naive.processed+' · dup effects '+S.naive.dupEffects;
    // dispute select + votes
    renderDisputeControls(txs);
    // byz evidence
    $('byzEvidence').innerHTML=S.byzEvidence.length?S.byzEvidence.map(e=>'⛔ '+e.byz+' idx '+e.idx+' ₹'+e.a.amount+'→'+e.a.receiver+' vs ₹'+e.b.amount+'→'+e.b.receiver+' (witness '+e.witness+' '+e.at+')').join('<br>'):'No Byzantine evidence.';
    renderNovel(summaries,recon,txs);
    checkChallengeInvariants();
    $('clock').textContent=new Date().toLocaleTimeString();
  }catch(err){ console.error(err); }
}
function renderTrace(){
  const el=$('tracePanel');
  if(!S.selectedTx){ el.innerHTML='<h3>Causal trace</h3><p class="hint">Click a transaction row.</p>'; return; }
  const hops=S.traces.get(S.selectedTx)||[];
  const tx=deriveTxs(displaySummaries()).find(t=>t.key===S.selectedTx||t.origKey===S.selectedTx);
  el.innerHTML='<h3>Causal trace — '+short(S.selectedTx,18)+(tx?' ('+tx.status+', '+tx.sender+'→'+tx.receiver+' '+(S.privateMode?short(txCommitment(tx),10)+'…':('₹'+tx.amount))+')':'')+'</h3>'+
    (hops.length?'<ol>'+hops.map(h=>'<li><b>'+h.node+'</b> '+h.action+' — '+h.detail+' <span class="kv">term '+h.term+' · HLC '+h.hlc+' · delay '+h.delay+' · '+h.at+'</span></li>').join('')+'</ol>':'<p class="hint">No hops recorded (may predate trace or be a reversal key).</p>');
}
function renderWal(){
  const id=$('wal-node').value||'B'; const node=S.nodes[id]; if(!node) return;
  const recs=node.wal.slice(-25).reverse();
  $('walList').innerHTML='<div><b>Node '+id+' WAL (latest 25, '+node.wal.length+' total, head '+short(node.walPrevHash,12)+'…)</b></div>'+
    recs.map(r=>{
      const ev=r.event; let summary=ev.type;
      if(ev.entry&&ev.entry.payload) summary+=' idx '+ev.entry.index+' '+ev.entry.kind+' '+short(ev.entry.payload.key,10)+' amt '+(S.privateMode?'masked':ev.entry.payload.amount);
      else if(ev.key) summary+=' '+short(ev.key,12);
      else if(ev.commitIndex!=null) summary+=' commit='+ev.commitIndex;
      else if(ev.term!=null) summary+=' term='+ev.term+' voted='+ev.votedFor;
      else if(ev.status) summary+=' '+ev.status+' '+short(ev.entryKey||'',10);
      const broken=S.walBroken&&S.walBroken.node===id&&S.walBroken.seq===r.seq;
      return '<div class="'+(broken?'broken':'')+'">#'+r.seq+' '+summary+' · HLC '+r.hlc+' · hash '+short(r.hash,12)+'… · prev '+short(r.prevHash,12)+'…</div>';
    }).join('')||'<div>WAL empty.</div>';
}
function renderDisputeControls(txs){
  const confirmed=txs.filter(t=>t.kind==='PAYMENT'&&t.status==='CONFIRMED');
  const sig=confirmed.map(t=>t.key).join(',');
  const sel=$('dispute-tx');
  if(sig!==S.disputeSig){ const cur=sel.value; sel.innerHTML=confirmed.map(t=>'<option value="'+t.key+'">'+t.sender+'→'+t.receiver+' ₹'+t.amount+' ('+short(t.key,8)+')</option>').join('')||'<option value="">(no confirmed tx)</option>'; if([...sel.options].some(o=>o.value===cur)) sel.value=cur; S.disputeSig=sig; }
  const wrap=$('disputeVotes');
  ['A','B','C'].forEach((nid,i)=>{
    let btn=wrap.children[i];
    if(!btn){ btn=document.createElement('button'); btn.type='button'; btn.addEventListener('click',()=>disputeVote(nid)); wrap.appendChild(btn); }
    const voted=S.dispute&&S.dispute.votes[nid];
    btn.textContent='Node '+nid+' approve'+(voted?' ✓':'');
    btn.disabled=!S.dispute||!!voted;
  });
  if(S.dispute){
    const txNow=txs.find(t=>t.key===S.dispute.key);
    const votes=Object.keys(S.dispute.votes).length;
    $('disputeOut').innerHTML='Dispute open on '+short(S.dispute.key,12)+' — approvals '+votes+'/2 needed (A,B,C).'+(S.dispute.appended?' Reversal appended via consensus; watch status → REVERSED.':'')+(txNow&&txNow.status==='REVERSED'?' <b>Original now REVERSED (compensating entry; original log entry untouched).</b>':'');
  }
}

/* ---------------- topology static build + packet animation ---------------- */
function buildTopology(){
  const edges=$('edges'), nodesG=$('nodesG');
  let eh='';
  for(let i=0;i<NODE_IDS.length;i++) for(let j=i+1;j<NODE_IDS.length;j++){
    const a=NODE_IDS[i],b=NODE_IDS[j];
    eh+='<line id="edge-'+a+'-'+b+'" x1="'+POS[a][0]+'" y1="'+POS[a][1]+'" x2="'+POS[b][0]+'" y2="'+POS[b][1]+'" stroke="#2ea043" stroke-width="2"/>';
  }
  edges.innerHTML=eh;
  nodesG.innerHTML=NODE_IDS.map(id=>'<g id="node-'+id+'"><circle cx="'+POS[id][0]+'" cy="'+POS[id][1]+'" r="30" fill="#1c2330" stroke="#388bfd" stroke-width="2"/><text class="nlabel" x="'+POS[id][0]+'" y="'+(POS[id][1]-2)+'" text-anchor="middle" fill="#e6edf3" font-weight="700" font-size="13">Node '+id+'</text><text class="nsub" x="'+POS[id][0]+'" y="'+(POS[id][1]+14)+'" text-anchor="middle" fill="#8b98a9" font-size="10">follower</text><text class="crown" x="'+POS[id][0]+'" y="'+(POS[id][1]-38)+'" text-anchor="middle" font-size="18"></text></g>').join('')+
    '<text x="200" y="330" text-anchor="middle" fill="#8b98a9" font-size="11">every node talks only via the message queue (latency · loss · duplication · jitter · partitions)</text>';
}
function packetLoop(){
  const layer=$('packets'); if(!layer||!S){ requestAnimationFrame(packetLoop); return; }
  const now=Date.now();
  S.packets=S.packets.filter(p=>now-p.start<=p.dur);
  const alive=new Set(S.packets.map(p=>p.id));
  [...layer.children].forEach(c=>{ if(!alive.has(Number(c.dataset.pid))) c.remove(); });
  for(const p of S.packets){
    const t=Math.min(1,(now-p.start)/p.dur);
    let c=document.getElementById('pkt-'+p.id);
    if(!c){ c=document.createElementNS('http://www.w3.org/2000/svg','circle'); c.setAttribute('id','pkt-'+p.id); c.dataset.pid=p.id; c.setAttribute('r','4.5'); c.setAttribute('fill',p.color); layer.appendChild(c); }
    c.setAttribute('cx',POS[p.from][0]+(POS[p.to][0]-POS[p.from][0])*t);
    c.setAttribute('cy',POS[p.from][1]+(POS[p.to][1]-POS[p.from][1])*t);
  }
  requestAnimationFrame(packetLoop);
}

/* ---------------- main ticking loop ---------------- */
setInterval(()=>{
  if(!S) return;
  const now=Date.now();
  S.simTick++;
  flushPendingClient();
  pollVaultApplies();
  pollApprovedRepairs();
  if(S.simTick%80===0){
    NODE_IDS.forEach(id=>{ const n=S.nodes[id]; if(!n.crashed&&!n.excluded&&(n.reputation||1)<1&&n.lastApplied>=n.commitIndex) n.reputation=Math.min(1,Math.round(((n.reputation||1)+0.01)*100)/100); });
  }
  for(const id of NODE_IDS){
    const n=S.nodes[id];
    if(n.crashed||n.excluded) continue;
    if(n.role==='leader'){
      if(now-n.lastHeartbeat>=350){ n.lastHeartbeat=now; sendAppendEntries(n); }
    } else if(n.role==='follower'||n.role==='candidate'){
      if(now-n.lastContact>n.electionTimeout) startElection(n);
    }
  }
},60);

/* ---------------- UI wiring ---------------- */
function fillAccounts(sel,def){ sel.innerHTML=ACCOUNTS.map(a=>'<option'+(a===def?' selected':'')+'>'+a+'</option>').join(''); }
function fillNodes(sel,def){ sel.innerHTML=NODE_IDS.map(id=>'<option'+(id===def?' selected':'')+'>'+id+'</option>').join(''); }
function initUI(){
  fillAccounts($('p-sender'),'ALICE'); fillAccounts($('p-receiver'),'BOB');
  fillAccounts($('v-payer'),'ALICE'); fillAccounts($('v-receiver'),'BOB');
  fillNodes($('restart-node'),'B'); fillNodes($('wal-node'),'B'); fillNodes($('byz-node'),'C');
  $('minorityChecks').innerHTML=NODE_IDS.map((id,i)=>'<label class="inline"><input type="checkbox" data-minority="'+id+'"'+(id==='A'?' checked':'')+'> isolate '+id+'</label>').join('');
  const bindSlider=(id,vid,key)=>{ $(id).addEventListener('input',e=>{ S.link[key]=Number(e.target.value); $(vid).textContent=e.target.value; }); };
  bindSlider('net-latency','v-latency','latency'); bindSlider('net-loss','v-loss','loss'); bindSlider('net-dup','v-dup','dup'); bindSlider('net-jitter','v-jitter','jitter');

  $('btn-pay').addEventListener('click',()=>{
    if(!requireLive('create payment')) return;
    const amount=parseInt($('p-amount').value,10);
    if(!(amount>0)){ announce('Amount must be positive.'); return; }
    sendPayment(makePayment($('p-sender').value,$('p-receiver').value,amount,$('p-merchant').value||'Store',null,$('p-asset').value,$('p-tier').value),false);
  });
  $('btn-burst').addEventListener('click',()=>{
    if(!requireLive('burst')) return;
    announce('Burst: submitting 20 concurrent payments…');
    for(let i=0;i<20;i++){
      const si=Math.floor(Math.random()*ACCOUNTS.length); let ri=Math.floor(Math.random()*ACCOUNTS.length); if(ri===si)ri=(ri+1)%ACCOUNTS.length;
      const _usd=Math.random()<0.15;
      sendPayment(makePayment(ACCOUNTS[si],ACCOUNTS[ri],_usd?1+Math.floor(Math.random()*30):5+Math.floor(Math.random()*115),MERCHANTS[Math.floor(Math.random()*MERCHANTS.length)],null,_usd?'USD':'INR','Standard'),false);
    }
  });
  $('btn-replay3').addEventListener('click',()=>{ if(!S.lastPayment){announce('Create a payment first, then replay it.');return;} if(!requireLive('replay'))return; for(let i=0;i<3;i++) setTimeout(()=>sendPayment(S.lastPayment,true),i*250); announce('Replaying last payment ×3 with same idempotency key…'); });
  $('btn-flood').addEventListener('click',()=>{
    if(!requireLive('duplicate flood')) return;
    if(!S.lastPayment) sendPayment(makePayment('ALICE','BOB',25,'Cafe'),false);
    const p=S.lastPayment; for(let i=0;i<10;i++) setTimeout(()=>sendPayment(p,true),300+i*160);
    announce('Duplicate flood: 10 retries of the same key — watch duplicates-detected rise, effects stay 0.');
  });
  $('mode-protected').addEventListener('click',()=>{ S.mode='protected'; $('mode-protected').classList.add('active'); $('mode-naive').classList.remove('active'); announce('Protected mode: consensus + idempotency.'); });
  $('mode-naive').addEventListener('click',()=>{ S.mode='naive'; $('mode-naive').classList.add('active'); $('mode-protected').classList.remove('active'); announce('Naive mode: shared ledger, no consensus/dedup — retries re-apply. Use Run scripted comparison for the side-by-side.'); });
  $('btn-compare').addEventListener('click',runComparison);
  $('btn-partition').addEventListener('click',()=>{ if(!requireLive('partition'))return; const sel=[...document.querySelectorAll('[data-minority]:checked')].map(c=>c.dataset.minority); applyPartition(sel); });
  $('btn-heal').addEventListener('click',()=>{ if(!requireLive('heal'))return; healPartition(); });
  $('btn-kill-leader').addEventListener('click',()=>{ if(!requireLive('kill leader'))return; const l=findLeader(); if(l) killNode(l,'manual Kill leader button'); else announce('No live leader to kill.'); });
  $('btn-delay-ack').addEventListener('click',()=>{ S.holdNextAck=true; announce('Next AppendEntries confirmation will be delayed +2.8s (watch the payment stay PENDING, then commit).'); });
  $('btn-restart').addEventListener('click',async()=>{ if(!requireLive('restart'))return; await restartNode(S.nodes[$('restart-node').value]); });
  $('btn-reset').addEventListener('click',()=>{ document.body.classList.remove('challenge-flash'); resetSimulation(); $('byzBanner').classList.add('hidden'); $('walResult').textContent='Hash chain: SHA-256 (crypto.subtle) over prevHash + canonical JSON, async-ordered queue.'; $('restartOut').textContent=''; $('nettingOut').textContent='No netting window run yet.'; $('compareOut').innerHTML=''; });
  $('btn-netting').addEventListener('click',runNetting);
  $('btn-dispute-open').addEventListener('click',openDispute);
  $('btn-byz').addEventListener('click',runByzantine);
  $('btn-byz-forgive').addEventListener('click',forgiveByzantine);
  $('btn-tamper').addEventListener('click',tamperWal);
  $('btn-verify').addEventListener('click',verifyWal);
  $('btn-fuzz').addEventListener('click',startFuzz);
  $('btn-fuzz-stop').addEventListener('click',()=>{ if(S.fuzz.active){ S.fuzz.active=false; fuzzLog('■ fuzz stopped by user at op '+S.fuzz.ops); } });
  $('sc-happy').addEventListener('click',()=>runScenario('happy'));
  $('sc-split').addEventListener('click',()=>runScenario('split'));
  $('sc-dup').addEventListener('click',()=>runScenario('dup'));
  $('sc-assassin').addEventListener('click',()=>runScenario('assassin'));
  $('btn-export-json').addEventListener('click',async()=>{ await ensureMerkle(); const s=liveSummaries(); exportJSON(s,computeReconciliation(s)); });
  $('btn-export-csv').addEventListener('click',()=>{ const s=liveSummaries(); exportCSV(s,computeReconciliation(s)); });
  $('btn-recon').addEventListener('click',()=>{ renderAll(); announce('Reconciliation recomputed from all live node ledgers.'); });
  /* Novel features wiring */
  $('btn-merkle-verify').addEventListener('click',verifySelectedMerkle);
  $('btn-private').addEventListener('click',()=>{ S.privateMode=!S.privateMode; announce('Private reconciliation mode '+(S.privateMode?'ON — commitment demo, not ZK proofs. Amounts masked in panels.':'OFF.')); renderAll(); });
  $('btn-voucher-issue').addEventListener('click',issueVoucher);
  $('btn-voucher-settle').addEventListener('click',()=>{ if(requireLive('settle vouchers')) settleQueuedVouchers(); });
  $('btn-voucher-double').addEventListener('click',doubleRedeemLastVoucher);
  $('btn-repair-gen').addEventListener('click',()=>{ const p=generateRepair('manual'); if(p) announce('Repair proposal #'+p.id+' generated — vote in the Novel panel. No silent overwrites.'); renderAll(); });
  $('repairList').addEventListener('click',e=>{
    const vb=e.target.closest('button[data-repair-vote]'); if(vb){ repairVote(Number(vb.dataset.repairVote),vb.dataset.node); return; }
    const rb=e.target.closest('button[data-repair-reject]'); if(rb){ rejectRepair(Number(rb.dataset.repairReject)); }
  });
  $('btn-branch').addEventListener('click',createBranch);
  $('btn-branch-pay').addEventListener('click',branchPayment);
  $('btn-branch-kill').addEventListener('click',branchKillNode);
  $('btn-branch-exit').addEventListener('click',discardBranch);
  $('btn-bot-double').addEventListener('click',runDoubleSpendBot);
  $('btn-bot-replay').addEventListener('click',runReplayBot);
  $('btn-bot-delay').addEventListener('click',runDelayedBot);
  $('btn-challenge').addEventListener('click',toggleChallenge);
  $('btn-challenge-op').addEventListener('click',challengeRandomOp);
  $('btn-challenge-export').addEventListener('click',exportChallengeOps);
  $('flight-slider').addEventListener('input',e=>{
    const idx=Number(e.target.value), max=S.snapshots.length-1;
    if(idx>=max){ S.flightIdx=null; } else { S.flightIdx=idx; }
    renderAll();
  });
  $('btn-live').addEventListener('click',()=>{ S.flightIdx=null; announce('Returned to LIVE state.'); renderAll(); });
  $('txTable').querySelector('tbody').addEventListener('click',e=>{
    const tr=e.target.closest('tr[data-key]'); if(!tr) return;
    S.selectedTx=tr.dataset.key; renderAll();
  });
  $('txTable').querySelector('tbody').addEventListener('keydown',e=>{
    if(e.key!=='Enter') return; const tr=e.target.closest('tr[data-key]'); if(!tr) return;
    S.selectedTx=tr.dataset.key; renderAll();
  });
}

/* ---------------- boot ---------------- */
buildTopology();
initUI();
resetSimulation();
setInterval(renderAll,450);
requestAnimationFrame(packetLoop);
