const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PUB = __dirname;
const TYPES = { '.html': 'text/html; charset=utf-8', '.txt': 'text/plain; charset=utf-8', '.xml': 'application/xml', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.png': 'image/png', '.webp': 'image/webp' };

const server = http.createServer((req, res) => {
  let p = req.url.split('?')[0];
  if (p === '/') p = '/index.html';
  const f = path.join(PUB, path.normalize(p));
  if (!f.startsWith(PUB + path.sep)) { res.writeHead(403); return res.end(); }
  fs.readFile(f, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Introuvable'); }
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(f)] || 'application/octet-stream' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server, maxPayload: 2048 });
let queue = [];

// Pays : en-tête ajouté par Cloudflare (utilisé par Render), sinon langue du navigateur.
function country(req) {
  const c = String(req.headers['cf-ipcountry'] || '').toUpperCase();
  if (/^[A-Z]{2}$/.test(c) && c !== 'XX' && c !== 'T1') return c;
  const m = /-([A-Za-z]{2})\b/.exec(req.headers['accept-language'] || '');
  return m ? m[1].toUpperCase() : '';
}
function send(ws, o) { if (ws.readyState === 1) ws.send(JSON.stringify(o)); }
function broadcastOnline() {
  const n = wss.clients.size;
  for (const c of wss.clients) send(c, { t: 'online', n });
}
function leave(ws) {
  queue = queue.filter(q => q !== ws);
  const p = ws.partner;
  if (p) { ws.partner = null; p.partner = null; ws.last = p; p.last = ws; send(p, { t: 'left' }); }
}
function search(ws) {
  leave(ws);
  const i = queue.findIndex(q => q !== ws && q !== ws.last && ws !== q.last && q.readyState === 1);
  if (i === -1) { queue.push(ws); return; }
  const other = queue.splice(i, 1)[0];
  ws.partner = other; other.partner = ws;
  send(ws, { t: 'matched', c: other.country });
  send(other, { t: 'matched', c: ws.country });
}

wss.on('connection', (ws, req) => {
  ws.country = country(req);
  ws.isAlive = true;
  ws.partner = null; ws.last = null; ws.stamps = [];
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    const now = Date.now();
    ws.stamps = ws.stamps.filter(t => now - t < 3000);
    if (ws.stamps.length >= 6) return;           // anti-spam : 6 messages / 3 s
    ws.stamps.push(now);
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (m.t === 'next') search(ws);
    else if (m.t === 'msg' && ws.partner && typeof m.text === 'string') {
      const text = m.text.trim().slice(0, 500);
      if (text) send(ws.partner, { t: 'msg', text });
    }
  });
  ws.on('close', () => { leave(ws); broadcastOnline(); });
  search(ws);
  broadcastOnline();
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false; ws.ping();
  }
}, 30000);

server.listen(process.env.PORT || 3000, () => console.log('Chat anonyme en ligne'));
