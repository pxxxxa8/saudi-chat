const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const geoip = require('geoip-lite');

const PORT = process.env.PORT || 3000;
const cookieId = req => (/(?:^|; )did=([a-f0-9-]{36})/.exec(req.headers.cookie || '') || [])[1];
function fromSaudi(req) {
  if (process.env.ALLOW_ALL === '1') return true;   // للتجربة فقط
  const ip = (req.headers['cf-connecting-ip'] || (req.headers['x-forwarded-for'] || '').split(',')[0] || req.socket.remoteAddress).trim();
  return geoip.lookup(ip)?.country === 'SA';
}

const server = http.createServer((req, res) => {
  const stop = (code, msg) => { res.writeHead(code, {'Content-Type':'text/html; charset=utf-8'}); res.end(`<meta name=viewport content="width=device-width"><h2 dir=rtl style="font-family:sans-serif;text-align:center;margin-top:30vh">${msg}</h2>`); };
  if (!fromSaudi(req)) return stop(403, 'الموقع متاح داخل السعودية فقط');
  let id = cookieId(req);
  if (req.url !== '/') return stop(404, 'الصفحة غير موجودة');
  const head = {'Content-Type':'text/html; charset=utf-8', 'Cache-Control':'no-store'};
  if (!id) head['Set-Cookie'] = `did=${crypto.randomUUID()}; Max-Age=315360000; Path=/; HttpOnly; SameSite=Strict`;
  res.writeHead(200, head);
  fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
});

// ===== الدردشة =====
const wss = new WebSocketServer({ server, maxPayload: 4096,
  verifyClient: ({ req }) => { const id = cookieId(req); return fromSaudi(req) && !!id; } });
let waiting = [];
const send = (ws, o) => ws && ws.readyState === 1 && ws.send(JSON.stringify(o));
const online = () => wss.clients.size;

function leave(ws) {
  waiting = waiting.filter(x => x !== ws);
  const p = ws.partner;
  ws.partner = null;
  if (p) { p.partner = null; send(p, { type: 'left' }); }
}
function find(ws) {
  leave(ws);
  const i = waiting.findIndex(o => o.id !== ws.id && !ws.blocked.has(o.id) && !o.blocked.has(ws.id));
  if (i < 0) { waiting.push(ws); return send(ws, { type: 'waiting' }); }
  const o = waiting.splice(i, 1)[0];
  ws.partner = o; o.partner = ws;
  [ws, o].forEach(c => send(c, { type: 'matched' }));
}

wss.on('connection', (ws, req) => {
  Object.assign(ws, { id: cookieId(req), partner: null, blocked: new Set(), times: [], alive: true });
  ws.on('pong', () => ws.alive = true);
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));
  ws.on('message', data => {
    let m; try { m = JSON.parse(data); } catch { return; }
    const now = Date.now();
    ws.times = ws.times.filter(t => now - t < 5000);
    if (ws.times.length >= 10) return send(ws, { type: 'warn', text: 'على هونك، لا ترسل بسرعة' });
    ws.times.push(now);
    if (m?.type === 'find') return find(ws);
    if (m?.type === 'report' && ws.partner) {
      console.log('REPORT', new Date().toISOString(), 'device:', ws.partner.id);
      ws.blocked.add(ws.partner.id);
      return find(ws);
    }
    if (m?.type !== 'msg' || !ws.partner || typeof m.text !== 'string') return;
    const text = m.text.trim().slice(0, 500);
    if (!text) return;
    if (/https?:|www\.|[\d٠-٩][\d٠-٩\s.-]{7,}/i.test(text)) return send(ws, { type: 'warn', text: 'الروابط والأرقام ممنوعة' });
    send(ws.partner, { type: 'msg', text });
    send(ws, { type: 'sent', text });
  });
});
setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false; ws.ping(); send(ws, { type: 'online', n: online() });
}), 25000);

server.listen(PORT, () => console.log('running on ' + PORT));
