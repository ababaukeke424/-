// 청풍검객 비무 서버 — 의존성 없는 Node.js 서버 (게임 파일 제공 + WebSocket 대전)
'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const COUNT_MS = +process.env.COUNT_MS || 3000;   // 라운드 시작 카운트다운
const ROUND_MS = +process.env.ROUND_MS || 90000;  // 라운드 제한 시간
const END_MS = +process.env.END_MS || 3200;       // 라운드 사이 쉬는 시간
const MAPS = ['stage', 'peak', 'bamboo'];
const SECTS = new Set(['hwasan', 'sorim', 'mudang', 'paeng', 'namgung', 'dangga']);
const CODE_CH = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

/* ---------- 게임 파일 ---------- */
// index.html 하나만 내보낸다 (같은 폴더 또는 public 폴더 안)
function gameFile() {
  for (const f of [path.join(__dirname, 'index.html'), path.join(__dirname, 'public', 'index.html')]) if (fs.existsSync(f)) return f;
  return null;
}
/* ---------- 이벤트 순위표 ---------- */
// 메모리 + rank.json 파일. Render 무료 서버는 재배포·재시작하면 파일이 지워질 수 있어요
const RANK_FILE = process.env.RANK_FILE || path.join(__dirname, 'rank.json');
let ranks = [];
try { ranks = JSON.parse(fs.readFileSync(RANK_FILE, 'utf8')); if (!Array.isArray(ranks)) ranks = []; } catch (e) { ranks = []; }
let rankId = ranks.reduce((m, r) => Math.max(m, +r.id || 0), 0);
const saveRanks = () => fs.writeFile(RANK_FILE, JSON.stringify(ranks), () => {});
const topRanks = () => ranks.slice(0, 20).map(r => ({ id: r.id, name: r.name, sect: r.sect, score: r.score, clear: r.clear }));
const sendJson = (res, code, obj) => { res.writeHead(code, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' }); res.end(JSON.stringify(obj)); };
const rankHits = new Map();
function rankApi(req, res) {
  if (req.method === 'GET') return sendJson(res, 200, { top: topRanks(), count: ranks.length });
  if (req.method !== 'POST') return sendJson(res, 405, { error: 'method' });
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim(), now = Date.now();
  const h = (rankHits.get(ip) || []).filter(t => now - t < 60000);
  if (h.length >= 10) return sendJson(res, 429, { error: 'slow' });
  h.push(now); rankHits.set(ip, h);
  let body = '';
  req.on('data', d => { body += d; if (body.length > 2000) req.destroy(); });
  req.on('end', () => {
    let o; try { o = JSON.parse(body); } catch (e) { return sendJson(res, 400, { error: 'json' }); }
    const name = String(o.name || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 8);
    const score = Math.round(+o.score);
    if (!name || !(score >= 0 && score <= 100)) return sendJson(res, 400, { error: 'bad' });
    const r = { id: ++rankId, name, sect: String(o.sect || '').slice(0, 4), score, clear: !!o.clear, at: now };
    ranks.push(r); ranks.sort((a, b) => b.score - a.score || a.at - b.at);
    if (ranks.length > 500) ranks.length = 500;
    saveRanks();
    sendJson(res, 200, { id: r.id, rank: ranks.indexOf(r) + 1, count: ranks.length, top: topRanks() });
  });
}

const server = http.createServer((req, res) => {
  let p = '/';
  try { p = new URL(req.url, 'http://x').pathname; } catch (e) {}
  if (p === '/healthz') { res.writeHead(200, { 'content-type': 'text/plain' }); res.end('ok'); return; }
  if (p === '/api/rank') return rankApi(req, res);
  if (p !== '/' && p !== '/index.html') { res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' }); res.end('없는 페이지예요'); return; }
  const f = gameFile();
  if (!f) { res.writeHead(500, { 'content-type': 'text/plain; charset=utf-8' }); res.end('index.html 파일을 server.js 옆에 올려 주세요'); return; }
  fs.readFile(f, (err, data) => {
    if (err) { res.writeHead(500); res.end(); return; }
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
    res.end(data);
  });
});

/* ---------- WebSocket (RFC 6455, 최소 구현) ---------- */
const conns = new Set();
let ids = 0;
class Conn {
  constructor(sock) {
    this.sock = sock; this.buf = Buffer.alloc(0); this.frag = null; this.alive = true; this.dead = false;
    this.id = ++ids; this.name = '무명검객'; this.sect = 'hwasan'; this.room = null; this.tokens = 400; this.tt = Date.now();
    sock.on('data', d => this.feed(d)); sock.on('close', () => this.gone()); sock.on('error', () => this.gone());
    conns.add(this);
  }
  feed(d) {
    this.buf = this.buf.length ? Buffer.concat([this.buf, d]) : d;
    for (;;) {
      if (this.dead || this.buf.length < 2) return;
      const b0 = this.buf[0], b1 = this.buf[1], fin = b0 & 0x80, op = b0 & 0x0f;
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (this.buf.length < 10) return; if (this.buf.readUInt32BE(2) !== 0) return this.close(1009); len = this.buf.readUInt32BE(6); off = 10; }
      if (len > 16384) return this.close(1009);
      if (!(b1 & 0x80)) return this.close(1002);           // 클라이언트 프레임은 반드시 마스킹
      if (this.buf.length < off + 4 + len) return;
      const mask = this.buf.subarray(off, off + 4), data = Buffer.from(this.buf.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3];
      this.buf = this.buf.subarray(off + 4 + len);
      if (op === 0x8) return this.close(1000);
      if (op === 0x9) { this.frame(0xA, data); continue; }
      if (op === 0xA) { this.alive = true; continue; }
      if (op === 0x1 || op === 0x2 || op === 0x0) {
        if (op !== 0x0 || !this.frag) this.frag = [];
        this.frag.push(data);
        if (fin) { const t = Buffer.concat(this.frag).toString('utf8'); this.frag = null; this.alive = true; this.onText(t); }
        continue;
      }
      return this.close(1003);
    }
  }
  frame(op, payload) {
    if (this.dead || this.sock.destroyed) return;
    const n = payload.length; let h;
    if (n < 126) { h = Buffer.alloc(2); h[1] = n; }
    else if (n < 65536) { h = Buffer.alloc(4); h[1] = 126; h.writeUInt16BE(n, 2); }
    else { h = Buffer.alloc(10); h[1] = 127; h.writeUInt32BE(0, 2); h.writeUInt32BE(n, 6); }
    h[0] = 0x80 | op;
    try { this.sock.write(Buffer.concat([h, payload])); } catch (e) { this.gone(); }
  }
  sendRaw(text) { this.frame(0x1, Buffer.from(text, 'utf8')); }
  send(o) { this.sendRaw(JSON.stringify(o)); }
  close(code) {
    if (!this.sock.destroyed) { const b = Buffer.alloc(2); b.writeUInt16BE(code || 1000, 0); this.frame(0x8, b); try { this.sock.end(); } catch (e) {} setTimeout(() => this.sock.destroy(), 1000).unref(); }
    this.gone();
  }
  gone() { if (this.dead) return; this.dead = true; conns.delete(this); leave(this, true); }
  onText(text) {
    const now = Date.now(); this.tokens = Math.min(400, this.tokens + (now - this.tt) * 0.25); this.tt = now;   // 초당 250개까지
    if (this.tokens < 1) return; this.tokens--;
    let m; try { m = JSON.parse(text); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    handle(this, m, text);
  }
}
server.on('upgrade', (req, socket, head) => {
  let p = ''; try { p = new URL(req.url, 'http://x').pathname; } catch (e) {}
  const key = req.headers['sec-websocket-key'];
  if (p !== '/ws' || !key || String(req.headers.upgrade || '').toLowerCase() !== 'websocket') { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const c = new Conn(socket);
  if (head && head.length) c.feed(head);
});
setInterval(() => { for (const c of conns) { if (!c.alive) { c.sock.destroy(); c.gone(); continue; } c.alive = false; c.frame(0x9, Buffer.alloc(0)); } }, 25000).unref();

/* ---------- 방과 매칭 ---------- */
const rooms = new Map();
let queue = null;
const clean = s => String(s || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 8);
function newRoom() {
  let code; do { code = Array.from({ length: 4 }, () => CODE_CH[crypto.randomInt(CODE_CH.length)]).join(''); } while (rooms.has(code));
  const r = { code, players: [], score: [0, 0], round: 0, phase: 'idle', hp: [1, 1], want: [false, false], timers: [] };
  rooms.set(code, r); return r;
}
function clearT(r) { for (const t of r.timers) clearTimeout(t); r.timers = []; }
function later(r, ms, f) { r.timers.push(setTimeout(f, ms)); }
function both(r, o) { const t = JSON.stringify(o); for (const p of r.players) p.sendRaw(t); }
function startMatch(r) {
  clearT(r); r.score = [0, 0]; r.round = 0; r.phase = 'start'; r.want = [false, false];
  r.players.forEach((p, i) => { const o = r.players[1 - i]; p.send({ t: 'start', you: i, opp: { name: o.name, sect: o.sect }, code: r.code }); });
  later(r, 700, () => nextRound(r));
}
function nextRound(r) {
  clearT(r); r.round++; r.phase = 'count'; r.hp = [1, 1];
  both(r, { t: 'round', n: r.round, map: MAPS[(r.round - 1) % MAPS.length] });
  later(r, COUNT_MS, () => { r.phase = 'fight'; both(r, { t: 'go' }); later(r, ROUND_MS, () => timeUp(r)); });
}
function timeUp(r) {
  if (r.phase !== 'fight') return;
  const [a, b] = r.hp; roundEnd(r, Math.abs(a - b) < 0.005 ? -1 : (a > b ? 0 : 1), 'time');
}
function roundEnd(r, w, why) {
  clearT(r); r.phase = 'end'; if (w >= 0) r.score[w]++;
  both(r, { t: 'rend', w, sc: r.score, why });
  const done = r.score[0] >= 3 || r.score[1] >= 3 || r.round >= 9;
  later(r, END_MS, () => {
    if (!done) return nextRound(r);
    r.phase = 'over';
    both(r, { t: 'mend', w: r.score[0] === r.score[1] ? -1 : (r.score[0] > r.score[1] ? 0 : 1), sc: r.score });
  });
}
function leave(c, disconnected) {
  if (queue === c) queue = null;
  const r = c.room; if (!r) return;
  c.room = null;
  const i = r.players.indexOf(c); if (i < 0) return;
  clearT(r); rooms.delete(r.code);
  const other = r.players[1 - i];
  if (other && r.phase !== 'idle') {
    other.room = null;
    other.send({ t: 'mend', w: other === r.players[0] ? 0 : 1, sc: r.score, left: 1 });
  }
  r.players = [];
}
function handle(c, m, raw) {
  const r = c.room, idx = r ? r.players.indexOf(c) : -1, other = r && idx >= 0 ? r.players[1 - idx] : null;
  switch (m.t) {
    case 'hello':
      c.name = clean(m.name) || '무명검객'; if (SECTS.has(m.sect)) c.sect = m.sect; break;
    case 'quick':
      leave(c);
      if (queue && queue !== c && !queue.dead) { const a = queue; queue = null; const nr = newRoom(); nr.players = [a, c]; a.room = c.room = nr; startMatch(nr); }
      else { queue = c; c.send({ t: 'wait' }); }
      break;
    case 'create': {
      leave(c); const nr = newRoom(); nr.players = [c]; c.room = nr; c.send({ t: 'room', code: nr.code }); break;
    }
    case 'join': {
      const code = clean(m.code).toUpperCase(), jr = rooms.get(code);
      if (!jr || jr.players.length !== 1 || jr.players[0] === c) { c.send({ t: 'err', msg: '그 코드의 방이 없거나 이미 꽉 찼어요' }); break; }
      leave(c); jr.players.push(c); c.room = jr; startMatch(jr); break;
    }
    case 'cancel': case 'leave':
      leave(c); break;
    case 's':
      if (!other || raw.length > 600) break;
      if (r.phase === 'fight' && m.mh > 0 && isFinite(m.hp)) r.hp[idx] = Math.max(0, Math.min(1, m.hp / m.mh));
      other.sendRaw(raw); break;
    case 'h': case 'hr': case 'fx':
      if (!other || raw.length > 600 || (m.t === 'h' && r.phase !== 'fight')) break;
      other.sendRaw(raw); break;
    case 'dead':
      if (r && idx >= 0 && r.phase === 'fight') roundEnd(r, 1 - idx, m.why === 'ring' ? 'ring' : 'ko');
      break;
    case 'rematch':
      if (!r || idx < 0 || r.phase !== 'over' || !other) break;
      r.want[idx] = true;
      if (r.want[0] && r.want[1]) startMatch(r); else other.send({ t: 'rematch' });
      break;
  }
}

server.listen(PORT, () => console.log('청풍검객 서버가 ' + PORT + '번 포트에서 돌고 있어요'));
