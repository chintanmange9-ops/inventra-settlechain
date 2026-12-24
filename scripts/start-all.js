'use strict';
const { spawn } = require('child_process');
const path = require('path');
const ROOT = path.join(__dirname, '..');
const SERVER = path.join(ROOT, 'server', 'server.js');
const NODES = [
  { id: 'A', port: 4101 }, { id: 'B', port: 4102 }, { id: 'C', port: 4103 },
  { id: 'D', port: 4104 }, { id: 'E', port: 4105 },
];
const PEERS = NODES.map(n => n.id + '=' + 'http://127.0.0.1:' + n.port).join(',');
const children = NODES.map(n => {
  const dataDir = path.join(ROOT, 'server', 'data', n.id);
  const child = spawn(process.execPath, [SERVER], {
    cwd: ROOT,
    env: Object.assign({}, process.env, { NODE_ID: n.id, PORT: String(n.port), DATA_DIR: dataDir, PEERS }),
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout.on('data', (d) => process.stdout.write('[' + n.id + '] ' + d));
  child.stderr.on('data', (d) => process.stderr.write('[' + n.id + '-ERR] ' + d));
  return child;
});
console.log('Started 5 nodes on ports 4101-4105. PEERS=' + PEERS);
process.on('SIGINT', () => {
  for (const c of children) { try { c.kill('SIGTERM'); } catch (e) { /* ignore */ } }
  process.exit(0);
});
