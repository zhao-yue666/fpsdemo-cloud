/* 好友 / 房间 / 实时对战中转 —— 挂在主机的 8788 端口上
   HTTP: /api/social/*（好友名单、申请、状态）
   WS:   /ws?name=xx&key=xx（在线状态、房间、位置同步、命中/击杀）
   只做 1v1 房间。服务器不跑物理，只做权威的血量/击杀与消息转发。 */
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

function attach(server, ctx) {
  const S = {
    userData: ctx.userData,
    key: ctx.key,
    readAccounts: ctx.readAccounts,
    conns: new Set(),
    rooms: new Map(),
    invites: new Map()
  };
  server.on('upgrade', (req, socket, head) => onUpgrade(S, req, socket, head));
  return { http: (req, res, u) => onHttp(S, req, res, u), state: S };
}

/* ---------------- 工具 ---------------- */
const lk = (n) => String(n || '').trim().toLowerCase();
const now = () => Date.now();

function socialPath(S) { return path.join(S.userData, 'social.json'); }
function readSocial(S) {
  try {
    const d = JSON.parse(fs.readFileSync(socialPath(S), 'utf8'));
    return { friends: d.friends || {}, reqs: d.reqs || [], updated: d.updated || 0 };
  } catch (e) { return { friends: {}, reqs: [], updated: 0 }; }
}
function writeSocial(S, d) {
  try {
    fs.mkdirSync(S.userData, { recursive: true });
    d.updated = now();
    fs.writeFileSync(socialPath(S), JSON.stringify(d, null, 2), 'utf8');
  } catch (e) {}
}
function nameOf(S, key) {
  for (const c of S.conns) if (c.nameKey === key) return c.name;
  try {
    const a = S.readAccounts().accounts || {};
    if (a[key] && a[key].name) return a[key].name;
  } catch (e) {}
  return key;
}
function presence(S, key) {
  let online = false, status = 'offline', code = '';
  for (const c of S.conns) {
    if (c.nameKey === key) { online = true; status = c.status || 'lobby'; code = c.code || ''; }
  }
  return { online, status, code };
}
function sendTo(S, nameKey, obj) {
  for (const c of S.conns) if (c.nameKey === nameKey) wsSend(c.socket, obj);
}
function roomBroadcast(S, r, obj, skipKey) {
  for (const p of r.players) if (p.key !== skipKey) sendTo(S, p.key, obj);
}
function roomView(r) {
  return {
    code: r.code, host: r.host, state: r.state, max: 2,
    players: r.players.map(p => ({ name: p.name, hp: p.hp, kills: p.kills, dead: p.dead, idx: p.idx, online: p.online !== false }))
  };
}
function roomOf(S, key) {
  for (const r of S.rooms.values()) if (r.players.some(p => p.key === key)) return r;
  return null;
}
function dropFromRoom(S, key, silent) {
  const r = roomOf(S, key);
  if (!r) return;
  const wasMatch = r.state === 'match';
  const p = r.players.find(x => x.key === key);
  r.players = r.players.filter(x => x.key !== key);
  if (p) p.online = false;
  if (!r.players.length) { S.rooms.delete(r.code); return; }
  if (r.host === key) r.host = r.players[0].key;
  if (wasMatch && r.players.length < 2) r.state = 'wait';
  roomBroadcast(S, r, { t: 'room', room: roomView(r), ended: wasMatch });
}

/* ---------------- WebSocket 帧 ---------------- */
function wsAccept(key) { return crypto.createHash('sha1').update(key + WS_GUID).digest('base64'); }
function wsSend(socket, obj) {
  if (!socket || socket.destroyed || !socket.writable) return;
  const data = Buffer.from(JSON.stringify(obj));
  let head;
  if (data.length < 126) head = Buffer.from([0x81, data.length]);
  else if (data.length < 65536) { head = Buffer.alloc(4); head[0] = 0x81; head[1] = 126; head.writeUInt16BE(data.length, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x81; head[1] = 127; head.writeBigUInt64BE(BigInt(data.length), 2); }
  try { socket.write(Buffer.concat([head, data])); } catch (e) {}
}

function onUpgrade(S, req, socket, head) {
  let u;
  try { u = new URL(req.url, 'http://x'); } catch (e) { socket.destroy(); return; }
  if (u.pathname !== '/ws') { socket.destroy(); return; }
  const key = String(u.searchParams.get('key') || '').trim().toUpperCase();
  const name = String(u.searchParams.get('name') || '').trim();
  if (!name || key !== S.key) {
    socket.write('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }
  const sec = req.headers['sec-websocket-key'];
  if (!sec) { socket.destroy(); return; }
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\nConnection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + wsAccept(sec) + '\r\n\r\n'
  );
  if (head && head.length) { /* 首个包已在 head 里，交给解析器 */ }

  const conn = { name, nameKey: lk(name), socket, status: 'lobby', code: '', buf: Buffer.alloc(0) };
  S.conns.add(conn);

  socket.on('data', (chunk) => {
    conn.buf = Buffer.concat([conn.buf, chunk]);
    let out;
    while ((out = readFrame(conn))) {
      if (out.op === 8) { try { socket.end(); } catch (e) {} ; return; }
      if (out.op === 9) { /* ping：忽略，客户端自带心跳 */ continue; }
      if (out.op === 1) handleMsg(S, conn, out.data.toString('utf8'));
    }
  });
  socket.on('close', () => {
    S.conns.delete(conn);
    dropFromRoom(S, conn.nameKey);
    broadcastPresence(S);
  });
  socket.on('error', () => { try { socket.destroy(); } catch (e) {} });

  /* 上线：把离线期间的好友申请/邀请补发一次 */
  const soc = readSocial(S);
  const waiting = (S.invites.get(conn.nameKey) || []).slice();
  S.invites.set(conn.nameKey, []);
  wsSend(socket, { t: 'hi_ok', name, key: S.key });
  for (const it of waiting) wsSend(socket, { t: 'invite', from: it.from, code: it.code });
  const r = roomOf(S, conn.nameKey);
  wsSend(socket, { t: 'social', friends: friendsOf(S, conn.nameKey), reqs: reqsOf(S, conn.nameKey) });
  if (r) { reconnectInto(S, conn, r); }
  broadcastPresence(S);
}

/* 只解文本帧，够用（客户端→服务器的帧必须带掩码） */
function readFrame(conn) {
  const buf = conn.buf;
  if (buf.length < 2) return null;
  const op = buf[0] & 0x0f;
  const masked = !!(buf[1] & 0x80);
  let len = buf[1] & 0x7f, off = 2;
  if (len === 126) { if (buf.length < 4) return null; len = buf.readUInt16BE(2); off = 4; }
  else if (len === 127) { if (buf.length < 10) return null; len = Number(buf.readBigUInt64BE(2)); off = 10; }
  if (masked) off += 4;
  if (buf.length < off + len) return null;
  const mask = masked ? buf.slice(off - 4, off) : null;
  const raw = Buffer.from(buf.slice(off, off + len));
  if (mask) for (let i = 0; i < raw.length; i++) raw[i] ^= mask[i % 4];
  conn.buf = buf.slice(off + len);
  return { op, data: raw };
}

function broadcastPresence(S) {
  for (const c of S.conns) wsSend(c.socket, { t: 'social', friends: friendsOf(S, c.nameKey), reqs: reqsOf(S, c.nameKey) });
}

/* ---------------- 好友 ---------------- */
function friendsOf(S, key) {
  const soc = readSocial(S);
  const list = (soc.friends[key] || []).map(k => {
    const pr = presence(S, k);
    return { name: nameOf(S, k), online: pr.online, status: pr.status, code: pr.code };
  });
  return list;
}
function reqsOf(S, key) {
  const soc = readSocial(S);
  return {
    incoming: soc.reqs.filter(r => r.to === key).map(r => ({ from: nameOf(S, r.from), name: nameOf(S, r.from) })),
    outgoing: soc.reqs.filter(r => r.from === key).map(r => ({ to: nameOf(S, r.to), name: nameOf(S, r.to) }))
  };
}

/* ---------------- 游戏消息 ---------------- */
function handleMsg(S, conn, text) {
  let m = null;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || !m.t) return;
  const key = conn.nameKey;

  if (m.t === 'ping') { wsSend(conn.socket, { t: 'pong', n: m.n || 0, ts: now() }); return; }

  if (m.t === 'status') {          /* 大厅/房间/对局状态给好友看 */
    conn.status = m.s === 'match' ? 'match' : (m.s === 'room' ? 'room' : 'lobby');
    broadcastPresence(S);
    return;
  }

  if (m.t === 'create') {
    dropFromRoom(S, key);
    let code;
    do { code = Array.from({ length: 4 }, () => CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)]).join(''); }
    while (S.rooms.has(code));
    const r = { code, host: key, state: 'wait', created: now(), players: [{ key, name: conn.name, hp: 100, kills: 0, dead: false, idx: 0, online: true }] };
    S.rooms.set(code, r);
    conn.status = 'room'; conn.code = code;
    wsSend(conn.socket, { t: 'room', room: roomView(r), you: key });
    broadcastPresence(S);
    return;
  }

  if (m.t === 'join') {
    const r = S.rooms.get(String(m.code || '').trim().toUpperCase());
    if (!r) { wsSend(conn.socket, { t: 'err', msg: '房间不存在或已解散' }); return; }
    const exist = r.players.find(p => p.key === key);
    if (!exist && r.players.length >= 2) { wsSend(conn.socket, { t: 'err', msg: '房间已满' }); return; }
    if (r.state === 'match' && !exist) { wsSend(conn.socket, { t: 'err', msg: '这局已经开打了' }); return; }
    if (!exist) {
      dropFromRoom(S, key);
      r.players.push({ key, name: conn.name, hp: 100, kills: 0, dead: false, idx: r.players.length, online: true });
    } else { exist.online = true; exist.name = conn.name; }
    conn.status = r.state === 'match' ? 'match' : 'room'; conn.code = r.code;
    wsSend(conn.socket, { t: 'room', room: roomView(r), you: key });
    roomBroadcast(S, r, { t: 'room', room: roomView(r) }, key);
    broadcastPresence(S);
    return;
  }

  if (m.t === 'leave') {
    dropFromRoom(S, key);
    conn.status = 'lobby'; conn.code = '';
    wsSend(conn.socket, { t: 'room', room: null });
    broadcastPresence(S);
    return;
  }

  if (m.t === 'start') {
    const r = roomOf(S, key);
    if (!r || r.host !== key) return;
    if (r.players.length < 2) { wsSend(conn.socket, { t: 'err', msg: '还没人来，先把房间号发给好友' }); return; }
    r.state = 'match';
    for (const p of r.players) { p.hp = 100; p.kills = 0; p.dead = false; }
    for (const c of S.conns) {
      const p = r.players.find(x => x.key === c.nameKey);
      if (p) { c.status = 'match'; c.code = r.code; }
    }
    const spawns = [[0, 10, 0], [0, -10, Math.PI]];
    for (const p of r.players) {
      const sp = spawns[p.idx % 2];
      wsSend2(S, p.key, { t: 'start', room: roomView(r), you: p.key, spawn: sp, idx: p.idx });
    }
    broadcastPresence(S);
    return;
  }

  if (m.t === 'end') {
    const r = roomOf(S, key);
    if (!r || r.host !== key) return;
    r.state = 'wait';
    for (const c of S.conns) { const p = r.players.find(x => x.key === c.nameKey); if (p) { c.status = 'room'; } }
    roomBroadcast(S, r, { t: 'room', room: roomView(r), ended: true });
    wsSend(conn.socket, { t: 'room', room: roomView(r), ended: true });
    broadcastPresence(S);
    return;
  }

  /* 位置/朝向同步：只转发给房里另一个人 */
  if (m.t === 'p') {
    const r = roomOf(S, key);
    if (!r || r.state !== 'match') return;
    roomBroadcast(S, r, {
      t: 'p', from: key, fromName: conn.name,
      x: +m.x || 0, y: +m.y || 0, z: +m.z || 0, yaw: +m.yaw || 0, pitch: +m.pitch || 0,
      hp: m.hp, dead: !!m.dead
    }, key);
    return;
  }

  /* 命中：客户端做射线，服务器记血和击杀 */
  if (m.t === 'hit') {
    const r = roomOf(S, key);
    if (!r || r.state !== 'match') return;
    const me2 = r.players.find(p => p.key === key);
    const foe = r.players.find(p => p.key !== key);
    if (!me2 || !foe || foe.dead) return;
    const dmg = Math.max(1, Math.min(100, Math.round(+m.dmg || 34)));
    foe.hp = Math.max(0, foe.hp - dmg);
    if (foe.hp <= 0) {
      foe.dead = true; foe.kills = foe.kills || 0;
      me2.kills = (me2.kills || 0) + 1;
      roomBroadcast(S, r, { t: 'kill', by: key, victim: foe.key, head: !!m.head, room: roomView(r) });
      sendTo(S, foe.key, { t: 'hp', hp: 0, dead: true, by: conn.name, head: !!m.head });
      sendTo(S, key, { t: 'sb', room: roomView(r) });
    } else {
      sendTo(S, foe.key, { t: 'hp', hp: foe.hp, dead: false, dmg });
    }
    return;
  }

  /* 复活 */
  if (m.t === 'resp') {
    const r = roomOf(S, key);
    if (!r) return;
    const p = r.players.find(x => x.key === key);
    if (!p) return;
    p.hp = 100; p.dead = false;
    const idx = p.idx % 2;
    const sp = idx === 0 ? [0, 10, 0] : [0, -10, Math.PI];
    wsSend2(S, key, { t: 'res', hp: 100, spawn: sp });
    roomBroadcast(S, r, { t: 'res', name: key, hp: 100 }, key);
    return;
  }

  /* 邀请好友进房 */
  if (m.t === 'invite') {
    const to = lk(m.to);
    if (!to || to === key) return;
    const r = roomOf(S, key);
    if (!r) { wsSend(conn.socket, { t: 'err', msg: '先开一个房间再邀请' }); return; }
    const soc = readSocial(S);
    if (!(soc.friends[key] || []).includes(to)) { wsSend(conn.socket, { t: 'err', msg: '对方还不是你的好友' }); return; }
    const pkg = { t: 'invite', from: conn.name, code: r.code, fromKey: key };
    const online = presence(S, to).online;
    if (online) sendTo(S, to, pkg);
    else { const q = S.invites.get(to) || []; q.push({ from: conn.name, code: r.code }); S.invites.set(to, q); }
    wsSend(conn.socket, { t: 'invited', to: nameOf(S, to), code: r.code, online });
    return;
  }

  if (m.t === 'friend-add') {
    const target = lk(m.target);
    if (!target || target === key) return;
    addReq(S, key, target, conn.socket);
    return;
  }
  if (m.t === 'friend-accept') { acceptReq(S, key, lk(m.from)); broadcastPresence(S); return; }
  if (m.t === 'friend-decline') { declineReq(S, key, lk(m.from)); return; }
}

function wsSend2(S, key, obj) { sendTo(S, key, obj); }

/* ---------------- 好友申请 ---------------- */
function addReq(S, from, to, socket) {
  const acc = (S.readAccounts().accounts || {});
  if (!acc[to] && !presence(S, to).online) { if (socket) wsSend(socket, { t: 'err', msg: '没有这个玩家（要在同一台主机上建过号）' }); return; }
  const soc = readSocial(S);
  if ((soc.friends[from] || []).includes(to)) { if (socket) wsSend(socket, { t: 'err', msg: '你们已经是好友了' }); return; }
  if (!soc.reqs.some(r => r.from === from && r.to === to)) { soc.reqs.push({ from, to, t: now() }); writeSocial(S, soc); }
  sendTo(S, to, { t: 'req', from: nameOf(S, from), fromKey: from });
  if (socket) wsSend(socket, { t: 'req-sent', to: nameOf(S, to) });
}
function acceptReq(S, me, from) {
  const soc = readSocial(S);
  soc.reqs = soc.reqs.filter(r => !((r.from === from && r.to === me) || (r.from === me && r.to === from)));
  soc.friends[me] = Array.from(new Set([...(soc.friends[me] || []), from]));
  soc.friends[from] = Array.from(new Set([...(soc.friends[from] || []), me]));
  writeSocial(S, soc);
  sendTo(S, me, { t: 'social', friends: friendsOf(S, me), reqs: reqsOf(S, me) });
  sendTo(S, from, { t: 'social', friends: friendsOf(S, from), reqs: reqsOf(S, from) });
}
function declineReq(S, me, from) {
  const soc = readSocial(S);
  soc.reqs = soc.reqs.filter(r => !(r.from === from && r.to === me));
  writeSocial(S, soc);
  sendTo(S, me, { t: 'social', friends: friendsOf(S, me), reqs: reqsOf(S, me) });
}

/* ---------------- HTTP ---------------- */
function json(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}
function onHttp(S, req, res, u) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, X-Acct-Key');
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  const got = String(req.headers['x-acct-key'] || '').trim().toUpperCase();
  if (got !== S.key) return json(res, 401, { error: 'bad-key' });
  const qs = new URL('http://x' + (req.url || '')).searchParams;
  const name = String(qs.get('name') || '').trim();
  const key = lk(name);
  if (!key) return json(res, 400, { error: 'no-name' });

  const route = u.replace(/\/+$/, '');
  if (route === '/api/social' && req.method === 'GET') {
    return json(res, 200, {
      ok: true, name: nameOf(S, key),
      friends: friendsOf(S, key), reqs: reqsOf(S, key),
      room: (() => { const r = roomOf(S, key); return r ? roomView(r) : null; })(),
      key: S.key
    });
  }
  if (req.method === 'POST') {
    let body = '';
    req.on('data', c => { body += c; if (body.length > 1e5) req.destroy(); });
    req.on('end', () => {
      let b = {};
      try { b = JSON.parse(body || '{}'); } catch (e) {}
      if (route === '/api/social/add') { addReq(S, key, lk(b.target), null); return json(res, 200, { ok: true }); }
      if (route === '/api/social/accept') { acceptReq(S, key, lk(b.from)); return json(res, 200, { ok: true }); }
      if (route === '/api/social/decline') { declineReq(S, key, lk(b.from)); return json(res, 200, { ok: true }); }
      if (route === '/api/social/remove') {
        const soc = readSocial(S); const t = lk(b.target);
        soc.friends[key] = (soc.friends[key] || []).filter(x => x !== t);
        soc.friends[t] = (soc.friends[t] || []).filter(x => x !== key);
        writeSocial(S, soc);
        sendTo(S, key, { t: 'social', friends: friendsOf(S, key), reqs: reqsOf(S, key) });
        sendTo(S, t, { t: 'social', friends: friendsOf(S, t), reqs: reqsOf(S, t) });
        return json(res, 200, { ok: true });
      }
      return json(res, 404, { error: 'no-route' });
    });
    return;
  }
  return json(res, 404, { error: 'no-route' });
}

/* 重连回来还在房里：恢复玩家位 */
function reconnectInto(S, conn, r) {
  const p = r.players.find(x => x.key === conn.nameKey);
  if (!p) return;
  p.online = true;
  conn.status = r.state === 'match' ? 'match' : 'room';
  conn.code = r.code;
  wsSend(conn.socket, { t: 'room', room: roomView(r), you: p.key, rejoin: true });
  if (r.state === 'match') {
    const sp = p.idx % 2 === 0 ? [0, 10, 0] : [0, -10, Math.PI];
    wsSend(conn.socket, { t: 'start', room: roomView(r), you: p.key, spawn: sp, idx: p.idx, rejoin: true });
  }
  roomBroadcast(S, r, { t: 'room', room: roomView(r) }, conn.nameKey);
}

module.exports = { attach };
