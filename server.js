const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');
const webpush = require('web-push');
const { VAPID_PUBLIC, VAPID_PRIVATE, UPSTASH_REDIS_REST_URL: DB, UPSTASH_REDIS_REST_TOKEN: TOKEN, PORT = 3000 } = process.env;
const push = VAPID_PUBLIC && VAPID_PRIVATE;
if (push) webpush.setVapidDetails(process.env.RENDER_EXTERNAL_URL || 'https://example.com', VAPID_PUBLIC, VAPID_PRIVATE);

const server = http.createServer((req, res) => {
  if (req.url === '/key') return res.end(push ? VAPID_PUBLIC : '');
  const types = { 'index.html': 'text/html; charset=utf-8', 'sw.js': 'text/javascript', 'manifest.webmanifest': 'application/manifest+json', 'icon-192.png': 'image/png', 'icon-512.png': 'image/png' };
  const asked = req.url.split('?')[0].slice(1);
  const file = Object.hasOwn(types, asked) ? asked : 'index.html';
  fs.readFile(path.join(__dirname, 'public', file), (err, body) => {
    if (err) { res.writeHead(404); return res.end('Missing file: ' + file); }
    res.writeHead(200, { 'Content-Type': types[file] });
    res.end(body);
  });
});

// Each family: { name: pushSubscription }. Kept in Upstash if set up, otherwise only in memory.
const families = new Map(), online = new Map(), ringing = new Map(), calls = new Map();
const redis = cmd => fetch(DB, { method: 'POST', headers: { Authorization: 'Bearer ' + TOKEN }, body: JSON.stringify(cmd) }).then(r => r.json());
function load(id) {
  if (!families.has(id)) families.set(id, (async () => {
    try { return JSON.parse((DB && (await redis(['GET', id])).result) || '{}'); } catch { return {}; }
  })());
  return families.get(id);
}
const send = (ws, msg) => ws?.readyState === WebSocket.OPEN && ws.send(JSON.stringify(msg));

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });
wss.on('connection', ws => {
  let id, name;
  ws.alive = true;
  ws.on('pong', () => ws.alive = true);
  ws.on('message', async data => {
    let m;
    try { m = JSON.parse(data); } catch { return; }
    if (!m) return;

    if (m.type === 'join') {
      if (name || typeof m.code !== 'string' || m.code.length < 12 || typeof m.name !== 'string' || !/^[\p{L}\p{N} ]{1,20}$/u.test(m.name)) return;
      id = 'fc:' + crypto.createHash('sha256').update(m.code).digest('hex');
      const family = await load(id);
      delete family.undefined; // left behind by the old page without names
      if (!(m.name in family) && Object.keys(family).length >= 8) return send(ws, { type: 'full' });
      name = m.name;
      family[name] = String(m.sub?.endpoint).startsWith('https://') ? m.sub : family[name] || null;
      if (DB) redis(['SET', id, JSON.stringify(family)]).catch(console.error);
      if (!online.has(id)) online.set(id, new Map());
      online.get(id).get(name)?.close(4000);
      online.get(id).set(name, ws);
      online.get(id).forEach(p => send(p, { type: 'members', names: Object.keys(family) }));
      const r = ringing.get(id + name);
      if (r && Date.now() - r.at < 45000 && calls.get(id)?.size) send(ws, { type: 'ring', from: r.from });
      return;
    }
    if (!name) return;
    if (!calls.has(id)) calls.set(id, new Set());
    const call = calls.get(id);

    if (m.type === 'enter') {
      send(ws, { type: 'peers', names: [...call].filter(n => n !== name) });
      call.add(name);
      ringing.delete(id + name);
    } else if (m.type === 'leave') {
      leave(id, name);
    } else if (m.type === 'ring') {
      const family = await load(id);
      for (const to of m.to === '*' ? Object.keys(family) : [m.to]) {
        if (to === name || !(to in family) || call.has(to)) continue;
        ringing.set(id + to, { from: name, at: Date.now() });
        send(online.get(id)?.get(to), { type: 'ring', from: name });
        if (push && family[to]) webpush.sendNotification(family[to], JSON.stringify({ from: name }), { TTL: 45, urgency: 'high' }).catch(e => console.error('Push failed', e.statusCode));
      }
    } else if (['offer', 'answer', 'ice'].includes(m.type)) {
      send(online.get(id)?.get(m.to), { ...m, from: name });
    }
  });
  ws.on('close', () => {
    const family = online.get(id);
    if (family?.get(name) !== ws) return;
    family.delete(name);
    leave(id, name);
  });
});

function leave(id, name) {
  const call = calls.get(id);
  call?.delete(name);
  ringing.delete(id + name);
  online.get(id)?.forEach((ws, n) => n !== name && send(ws, { type: 'left', from: name, empty: !call?.size }));
}

setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false;
  ws.ping();
}), 30000);

server.listen(PORT, () => console.log('Listening on ' + PORT));
