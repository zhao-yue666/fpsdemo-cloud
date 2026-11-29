/* FPS Demo 云端服务：账号 + 好友/房间/对战 WebSocket
 * 可直接部署到 Render / Railway / 任意 Node 主机（也支持本机 node index.js）
 * 环境变量：PORT（平台自动给）、FPS_KEY（同步密钥，默认 7GJGHW37）、DATA_DIR（落盘目录）
 */
const http = require('http');
const fs = require('fs');
const path = require('path');

const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const KEY = (process.env.FPS_KEY || '7GJGHW37').toUpperCase();
const PORT = parseInt(process.env.PORT || '8788', 10);

fs.mkdirSync(DATA_DIR, { recursive: true });
const accountsFile = path.join(DATA_DIR, 'accounts.json');

function readAccountsFile() {
  try { return JSON.parse(fs.readFileSync(accountsFile, 'utf8')); } catch (e) { return { accounts: {}, updated: 0 }; }
}
function writeAccountsFile(d) {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    fs.writeFileSync(accountsFile, JSON.stringify(d, null, 2), 'utf8');
    return true;
  } catch (e) { return false; }
}
/* 合并：保留最近游玩，统计取各项最大值 */
function mergeAccountData(a, b) {
  const out = { accounts: {}, updated: Math.max((a && a.updated) || 0, (b && b.updated) || 0) };
  for (const src of [a, b]) {
    if (!src || !src.accounts) continue;
    for (const k of Object.keys(src.accounts)) {
      const inc = src.accounts[k], cur = out.accounts[k];
      if (!cur) { out.accounts[k] = inc; continue; }
      const pick = ((inc.stats && inc.stats.last) || 0) > ((cur.stats && cur.stats.last) || 0) ? inc : cur;
      const st = Object.assign({}, pick.stats || {});
      for (const f of ['matches', 'kills', 'heads', 'best'])
        st[f] = Math.max((cur.stats && cur.stats[f]) || 0, (inc.stats && inc.stats[f]) || 0);
      st.last = Math.max((cur.stats && cur.stats.last) || 0, (inc.stats && inc.stats.last) || 0);
      out.accounts[k] = Object.assign({}, pick, { stats: st, sel: pick.sel || cur.sel });
    }
  }
  return out;
}

const social = require('./social');
const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, X-Acct-Key');
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  const u = req.url.split('?')[0];

  if (u === '/' || u === '/api/id') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify({ app: 'fpsdemo', key: KEY, port: PORT, cloud: true }));
  }
  if (u.indexOf('/api/social') === 0 && socialSvc) return socialSvc.http(req, res, u);

  if (u !== '/api/accounts') { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('Not found'); }
  const got = String(req.headers['x-acct-key'] || '').trim().toUpperCase();
  if (got !== KEY) {
    res.writeHead(401, { 'Content-Type': 'application/json; charset=utf-8' });
    return res.end(JSON.stringify({ error: 'bad-key' }));
  }
  if (req.method === 'GET') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify(readAccountsFile()));
  }
  if (req.method === 'POST') {
    let body = '';
    req.on('data', c => { body += c; if (body.length > 4e6) req.destroy(); });
    req.on('end', () => {
      let inc = null;
      try { inc = JSON.parse(body); } catch (e) {}
      const merged = mergeAccountData(readAccountsFile(), inc);
      merged.updated = Date.now();
      writeAccountsFile(merged);
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify(merged));
    });
    return;
  }
  res.writeHead(405); res.end();
});

const socialSvc = social.attach(server, { userData: DATA_DIR, key: KEY, readAccounts: readAccountsFile });
server.listen(PORT, '0.0.0.0', () => {
  console.log('FPS Demo cloud server on :' + PORT + ' key=' + KEY);
});
