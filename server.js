// Servidor online do "Mar das Frutas" - sem dependências (só Node.js 18+).
// Uso:  node server.js        (porta 3000, ou a variável PORT)
// Serve o jogo (index.html) e o multijogador (WebSocket em /ws) no mesmo endereço.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 40;
const TICK_MS = 100;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const INDEX = path.join(__dirname, 'index.html');

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); res.end('ok ' + clients.size); return; }
  if (req.url === '/' || req.url.startsWith('/?') || req.url === '/index.html') {
    fs.readFile(INDEX, (err, data) => {
      if (err) { res.writeHead(500); res.end('index.html nao encontrado'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
    return;
  }
  res.writeHead(404); res.end('nao encontrado');
});

/* ---------- WebSocket mínimo (texto) ---------- */
function frame(str) {
  const payload = Buffer.from(str);
  const n = payload.length;
  let head;
  if (n < 126) head = Buffer.from([0x81, n]);
  else if (n < 65536) { head = Buffer.alloc(4); head[0] = 0x81; head[1] = 126; head.writeUInt16BE(n, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x81; head[1] = 127; head.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([head, payload]);
}
function pongFrame(data) { return Buffer.concat([Buffer.from([0x8a, data.length]), data]); }

const clients = new Map(); // id -> { sock, buf, st }
let nextId = 1;

function send(c, obj) { if (c.sock.writable) c.sock.write(frame(JSON.stringify(obj))); }
function drop(c) {
  if (!clients.has(c.id)) return;
  clients.delete(c.id);
  try { c.sock.destroy(); } catch (e) {}
}

server.on('upgrade', (req, sock) => {
  if (!req.url.startsWith('/ws') || clients.size >= MAX_PLAYERS) { sock.destroy(); return; }
  const key = req.headers['sec-websocket-key'];
  if (!key) { sock.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { id: nextId++, sock, buf: Buffer.alloc(0), st: null, seen: Date.now() };
  clients.set(c.id, c);
  send(c, { t: 'hi', id: c.id });
  sock.on('data', (d) => {
    c.buf = Buffer.concat([c.buf, d]);
    if (c.buf.length > 8192) { drop(c); return; }
    while (c.buf.length >= 2) {
      const b0 = c.buf[0], b1 = c.buf[1];
      const op = b0 & 0x0f, masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (c.buf.length < 4) return; len = c.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { drop(c); return; }
      if (!masked) { drop(c); return; }
      if (c.buf.length < off + 4 + len) return;
      const mask = c.buf.slice(off, off + 4);
      const data = Buffer.alloc(len);
      for (let i = 0; i < len; i++) data[i] = c.buf[off + 4 + i] ^ mask[i % 4];
      c.buf = c.buf.slice(off + 4 + len);
      if (op === 0x8) { drop(c); return; }
      if (op === 0x9) { sock.write(pongFrame(data)); continue; }
      if (op === 0x1) onMessage(c, data.toString('utf8'));
    }
  });
  sock.on('close', () => drop(c));
  sock.on('error', () => drop(c));
});

const num = (v, lo, hi) => (typeof v === 'number' && isFinite(v)) ? Math.max(lo, Math.min(hi, v)) : 0;
function onMessage(c, text) {
  if (text.length > 600) return;
  let m; try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  c.seen = Date.now();
  if (m.t === 'u') {
    const name = String(m.n || 'Pirata').replace(/[^\p{L}\p{N} _.-]/gu, '').slice(0, 16) || 'Pirata';
    c.st = {
      i: c.id, n: name,
      x: num(m.x, -5000, 5000), y: num(m.y, -200, 400), z: num(m.z, -5000, 5000), f: num(m.f, -10, 10),
      a: num(m.a, 0, 1e9) | 0, m: m.m ? 1 : 0, md: m.md ? 1 : 0,
      fr: String(m.fr || '').slice(0, 12), hp: num(m.hp, 0, 1e6), mh: num(m.mh, 1, 1e6), lv: num(m.lv, 1, 1000) | 0,
    };
  } else if (m.t === 'c') {
    const msg = String(m.m || '').slice(0, 120).trim();
    if (!msg || !c.st) return;
    const out = { t: 'c', n: c.st.n, m: msg };
    for (const o of clients.values()) send(o, out);
  }
}

setInterval(() => {
  const now = Date.now();
  for (const c of [...clients.values()]) if (now - c.seen > 20000) drop(c);
  const all = [];
  for (const c of clients.values()) if (c.st) all.push(c.st);
  for (const c of clients.values()) send(c, { t: 's', n: all.length, p: all.filter((s) => s.i !== c.id) });
}, TICK_MS);

server.listen(PORT, () => console.log('Mar das Frutas online na porta ' + PORT + '  (abra http://localhost:' + PORT + ')'));
