// Gilla multiplayer server: serves the game and runs rooms over WebSockets.
// No dependencies: plain Node (18+). Start with `node server.js`.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
// The game folder: GAME_DIR if set, else ./public, else the first folder next to this file that has an index.html
function findRoot() {
  if (process.env.GAME_DIR) return path.resolve(__dirname, process.env.GAME_DIR);
  if (fs.existsSync(path.join(__dirname, 'public', 'index.html'))) return path.join(__dirname, 'public');
  if (fs.existsSync(path.join(__dirname, 'index.html'))) return __dirname;
  for (const d of fs.readdirSync(__dirname, { withFileTypes: true }))
    if (d.isDirectory() && !d.name.startsWith('.') && d.name !== 'node_modules' && fs.existsSync(path.join(__dirname, d.name, 'index.html'))) return path.join(__dirname, d.name);
  return path.join(__dirname, 'public');
}
const ROOT = findRoot();
const MAX_PLAYERS = 8;
const HUNT_SECONDS = 180;   // GillaModeRound: lights go out after this
const CAP_SECONDS = 300;    // hard end of a round
const TICK_MS = 66;

/* ---------------- static files ---------------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.json': 'application/json', '.txt': 'text/plain; charset=utf-8',
  '.jpg': 'image/jpeg', '.png': 'image/png', '.mp3': 'audio/mpeg', '.css': 'text/css', '.ico': 'image/x-icon' };
const server = http.createServer((req, res) => {
  let url = decodeURIComponent((req.url || '/').split('?')[0]);
  if (url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (url.endsWith('/')) url += 'index.html';
  const file = path.normalize(path.join(ROOT, url));
  if (!file.startsWith(ROOT) || /server\.js$|package\.json$|\.git/.test(file)) { res.writeHead(403); return res.end(); }
  fs.stat(file, (err, st) => {
    if (err || !st.isFile()) { res.writeHead(404); return res.end('not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream', 'Content-Length': st.size,
      'Cache-Control': url.startsWith('/assets/') ? 'public, max-age=86400' : 'no-cache' });
    fs.createReadStream(file).pipe(res);
  });
});

/* ---------------- minimal WebSocket (RFC 6455) ---------------- */
server.on('upgrade', (req, socket) => {
  if (!req.url.startsWith('/ws') || (req.headers.upgrade || '').toLowerCase() !== 'websocket') return socket.destroy();
  const key = req.headers['sec-websocket-key'];
  if (!key) return socket.destroy();
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const c = new Conn(socket);
  onConnect(c);
});

class Conn {
  constructor(socket) {
    this.socket = socket; this.buf = Buffer.alloc(0); this.frag = []; this.alive = true; this.open = true;
    socket.on('data', d => this.onData(d));
    socket.on('close', () => this.close());
    socket.on('error', () => this.close());
  }
  onData(d) {
    this.buf = Buffer.concat([this.buf, d]);
    if (this.buf.length > 1 << 20) return this.close();
    for (;;) {
      if (this.buf.length < 2) return;
      const b0 = this.buf[0], b1 = this.buf[1], fin = b0 & 0x80, op = b0 & 0x0f, masked = b1 & 0x80;
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (this.buf.length < 10) return; len = Number(this.buf.readBigUInt64BE(2)); off = 10; }
      if (len > 65536) return this.close();
      const need = off + (masked ? 4 : 0) + len;
      if (this.buf.length < need) return;
      let payload = this.buf.subarray(off + (masked ? 4 : 0), need);
      if (masked) { const m = this.buf.subarray(off, off + 4); payload = Buffer.from(payload); for (let i = 0; i < payload.length; i++) payload[i] ^= m[i & 3]; }
      this.buf = this.buf.subarray(need);
      if (op === 8) return this.close();
      if (op === 9) { this.frame(10, payload); continue; }
      if (op === 10) { this.alive = true; continue; }
      if (op === 1 || op === 0) {
        this.frag.push(payload);
        if (fin) { const text = Buffer.concat(this.frag).toString('utf8'); this.frag = []; let msg; try { msg = JSON.parse(text); } catch (e) { continue; } if (msg && typeof msg === 'object' && this.onmessage) this.onmessage(msg); }
      }
    }
  }
  frame(op, data) {
    if (!this.open) return;
    const len = data.length; let head;
    if (len < 126) head = Buffer.from([0x80 | op, len]);
    else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
    try { this.socket.write(Buffer.concat([head, data])); } catch (e) { this.close(); }
  }
  send(obj) { this.frame(1, Buffer.from(JSON.stringify(obj))); }
  close() { if (!this.open) return; this.open = false; try { this.socket.destroy(); } catch (e) {} if (this.onclose) this.onclose(); }
}
setInterval(() => { for (const p of players.values()) { if (!p.c.alive) { p.c.close(); continue; } p.c.alive = false; p.c.frame(9, Buffer.alloc(0)); } }, 25000);

/* ---------------- rooms ---------------- */
const players = new Map(); // id -> player
const rooms = new Map();   // code -> room
let nextId = 1;
const MAPS = ['backrooms', 'plant'];
const MONS = ['skull3', 'grinner', 'stare3', 'weaver', 'mako', 'gullet', 'mannequin', 'angel'];
const COLOR = /^#[0-9a-fA-F]{6}$/;
const clean = (s, n) => String(s || '').replace(/[^\w \-!?.]/g, '').trim().slice(0, n);
const num = v => (typeof v === 'number' && isFinite(v) ? Math.round(v * 100) / 100 : 0);
function code() { const A = 'BCDFGHJKLMNPQRSTVWXZ'; for (;;) { let s = ''; for (let i = 0; i < 4; i++) s += A[Math.random() * A.length | 0]; if (!rooms.has(s)) return s; } }

function onConnect(c) {
  const p = { id: nextId++, c, name: 'APE', col: '#FF6A1C', room: null, vol: false, last: 0, budget: 60 };
  players.set(p.id, p);
  c.onmessage = m => { p.budget--; if (p.budget < -200) return c.close(); try { handle(p, m); } catch (e) { console.error(e); } };
  c.onclose = () => { leave(p); players.delete(p.id); };
  c.send({ t: 'welcome', id: p.id });
}
setInterval(() => { for (const p of players.values()) p.budget = Math.min(60, p.budget + 30); }, 1000);

function handle(p, m) {
  const r = p.room;
  switch (m.t) {
    case 'hello': p.name = clean(m.name, 12).toUpperCase() || 'APE'; if (COLOR.test(m.col)) p.col = m.col; if (p.room) { fixColor(p, p.room); lobby(p.room); } break;
    case 'create': { leave(p); const room = { code: code(), players: new Map(), host: p.id, cfg: { map: 'backrooms', mon: 'skull3' }, phase: 'lobby', g: null };
      rooms.set(room.code, room); join(p, room); break; }
    case 'join': { const room = rooms.get(clean(m.code, 4).toUpperCase());
      if (!room) return p.c.send({ t: 'err', msg: 'No room with that code.' });
      if (room.players.size >= MAX_PLAYERS) return p.c.send({ t: 'err', msg: 'That room is full.' });
      if (room !== r) { leave(p); join(p, room); } break; }
    case 'leave': leave(p); p.c.send({ t: 'left' }); break;
    case 'cfg': if (r && r.host === p.id && r.phase === 'lobby') { if (MAPS.includes(m.map)) r.cfg.map = m.map; if (MONS.includes(m.mon)) r.cfg.mon = m.mon; lobby(r); } break;
    case 'vol': if (r && r.phase === 'lobby') { p.vol = !!m.on; lobby(r); } break;
    case 'start': if (r && r.host === p.id && r.phase === 'lobby') {
      if (r.players.size < 2) return p.c.send({ t: 'err', msg: 'You need at least 2 players.' });
      start(r); } break;
    case 'st': if (r && r.phase === 'game' && r.g.state[p.id]) {
      const s = r.g.state[p.id]; s.x = num(m.x); s.y = num(m.y); s.z = num(m.z); s.yaw = num(m.yaw); s.pitch = num(m.pitch);
      s.h = Array.isArray(m.h) && m.h.length === 6 ? m.h.map(num) : 0; s.w = m.w ? 1 : 0; s.l = m.l ? 1 : 0; } break;
    case 'grab': if (r && r.phase === 'game' && r.g.monster === p.id) {
      const v = r.g.state[m.id], me = r.g.state[p.id];
      if (v && v.role === 'ape' && v.alive && !v.out && Math.hypot(v.x - me.x, v.z - me.z) < 3.2) {
        v.alive = false; r.g.caught.push(v.name);
        bcast(r, { t: 'dead', id: m.id, by: p.id, x: v.x, z: v.z, yaw: v.yaw });
      } } break;
    case 'gold': if (r && r.phase === 'game') { const s = r.g.state[p.id], i = m.i | 0;
      if (s && s.role === 'ape' && s.alive && !s.out && i >= 0 && i < 8 && !r.g.gold[i]) { r.g.gold[i] = p.id;
        const n = r.g.gold.filter(Boolean).length; bcast(r, { t: 'gold', i, by: p.id, n }); } } break;
    case 'escape': if (r && r.phase === 'game') { const s = r.g.state[p.id];
      if (s && s.role === 'ape' && s.alive && !s.out && r.g.gold.filter(Boolean).length >= 8) { s.out = true; r.g.escaped.push(s.name); bcast(r, { t: 'escaped', id: p.id }); } } break;
    case 'ping': p.c.send({ t: 'pong', at: m.at }); break;
  }
}
const PALETTE = ['#FF6A1C', '#d9d2bd', '#3da5ff', '#55c46a', '#b04cff', '#ff3a6a', '#ffd23a', '#38e0d0'];
function fixColor(p, room) { // every ape in a room gets its own colour
  const used = new Set([...room.players.values()].filter(q => q !== p).map(q => q.col.toLowerCase()));
  if (used.has(p.col.toLowerCase())) p.col = PALETTE.find(c => !used.has(c.toLowerCase())) || p.col; }
function join(p, room) { p.room = room; p.vol = false; room.players.set(p.id, p); fixColor(p, room); lobby(room);
  if (room.phase === 'game') p.c.send({ t: 'busy', msg: 'A round is on. You will join the next one.' }); }
function leave(p) {
  const r = p.room; if (!r) return; r.players.delete(p.id); p.room = null;
  if (!r.players.size) { rooms.delete(r.code); return; }
  if (r.host === p.id) r.host = r.players.keys().next().value;
  if (r.phase === 'game' && r.g.state[p.id]) { const s = r.g.state[p.id]; s.gone = true; bcast(r, { t: 'gone', id: p.id });
    if (r.g.monster === p.id) end(r, 'apes', 'The monster left the game.'); }
  lobby(r);
}
function lobby(r) {
  bcast(r, { t: 'lobby', code: r.code, host: r.host, cfg: r.cfg, phase: r.phase,
    players: [...r.players.values()].map(q => ({ id: q.id, name: q.name, col: q.col, vol: q.vol })) });
}
function bcast(r, msg) { const s = JSON.stringify(msg), b = Buffer.from(s); for (const q of r.players.values()) q.c.frame(1, b); }

function start(r) {
  const list = [...r.players.values()];
  const vols = list.filter(q => q.vol);
  const mon = (vols.length ? vols : list)[Math.random() * (vols.length || list.length) | 0];
  const g = { seed: (Math.random() * 2 ** 31) | 0, monster: mon.id, t0: Date.now(), state: {}, gold: Array(8).fill(0), caught: [], escaped: [], lightsOut: false, over: false };
  let k = 0;
  for (const q of list) g.state[q.id] = { id: q.id, name: q.name, col: q.col, role: q.id === mon.id ? 'monster' : 'ape', spawn: q.id === mon.id ? 0 : k++, x: 0, y: 0, z: 0, yaw: 0, pitch: 0, h: 0, w: 0, l: 1, alive: true, out: false, gone: false };
  r.g = g; r.phase = 'game';
  bcast(r, { t: 'start', seed: g.seed, map: r.cfg.map, mon: r.cfg.mon, monster: mon.id, hunt: HUNT_SECONDS, cap: CAP_SECONDS,
    players: Object.values(g.state).map(s => ({ id: s.id, name: s.name, col: s.col, role: s.role, spawn: s.spawn })) });
  lobby(r);
}
function end(r, winner, why) {
  if (!r.g || r.g.over) return; r.g.over = true;
  bcast(r, { t: 'end', winner, why, caught: r.g.caught, escaped: r.g.escaped, time: Math.round((Date.now() - r.g.t0) / 1000) });
  r.phase = 'lobby'; r.g = null; lobby(r);
}
setInterval(() => {
  for (const r of rooms.values()) {
    if (r.phase !== 'game') continue;
    const g = r.g, el = (Date.now() - g.t0) / 1000;
    if (!g.lightsOut && el >= HUNT_SECONDS) { g.lightsOut = true; bcast(r, { t: 'lightsout' }); }
    const apes = Object.values(g.state).filter(s => s.role === 'ape' && !s.gone);
    const inPlay = apes.filter(s => s.alive && !s.out);
    if (!inPlay.length) { end(r, g.escaped.length ? 'apes' : 'monster', g.escaped.length ? 'Apes escaped.' : 'Every ape was torn apart.'); continue; }
    if (el >= CAP_SECONDS) { end(r, 'apes', 'The apes outlasted the hunt.'); continue; }
    bcast(r, { t: 'ps', left: Math.max(0, Math.ceil(HUNT_SECONDS - el)), cap: Math.max(0, Math.ceil(CAP_SECONDS - el)),
      p: Object.values(g.state).filter(s => !s.gone).map(s => [s.id, s.x, s.y, s.z, s.yaw, s.pitch, s.h, s.w, s.l, s.alive ? 1 : 0, s.out ? 1 : 0]) });
  }
}, TICK_MS);

server.listen(PORT, () => console.log('Gilla server on :' + PORT + ', serving ' + ROOT));
