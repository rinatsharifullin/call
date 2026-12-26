const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');
const webpush = require('web-push');
const { VAPID_PUBLIC, VAPID_PRIVATE, UPSTASH_REDIS_REST_URL: DB, UPSTASH_REDIS_REST_TOKEN: TOKEN, PORT = 3000 } = process.env;
const push = VAPID_PUBLIC && VAPID_PRIVATE;
if (push) webpush.setVapidDetails(process.env.RENDER_EXTERNAL_URL || 'https://example.com', VAPID_PUBLIC, VAPID_PRIVATE);

const server = http.createServer((req, res) => {
  if (req.url === '/key') return res.end(push ? VAPID_PUBLIC : '');
  const [file, type] = req.url === '/sw.js' ? ['sw.js', 'text/javascript'] : ['index.html', 'text/html; charset=utf-8'];
  res.writeHead(200, { 'Content-Type': type });
  fs.createReadStream(path.join(__dirname, 'public', file)).pipe(res);
});

// Each family: { name: pushSubscription }. Kept in Upstash if set up, otherwise only in memory.
const families = new Map(), online = new Map(), ringing = new Map();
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
      if (name || typeof m.code !== 'string' || m.code.length < 12 || !/^[\p{L}\p{N} ]{1,20}$/u.test(m.name)) return;
      id = 'fc:' + crypto.createHash('sha256').update(m.code).digest('hex');
      const family = await load(id);
      if (!(m.name in family) && Object.keys(family).length >= 8) return send(ws, { type: 'full' });
      name = m.name;
      family[name] = String(m.sub?.endpoint).startsWith('https://') ? m.sub : family[name] || null;
      if (DB) redis(['SET', id, JSON.stringify(family)]).catch(console.error);
      if (!online.has(id)) online.set(id, new Map());
      online.get(id).get(name)?.close(4000);
      online.get(id).set(name, ws);
      online.get(id).forEach(p => send(p, { type: 'members', names: Object.keys(family) }));
      const r = ringing.get(id + name);
      if (r && Date.now() - r.at < 45000) send(ws, { type: 'ring', from: r.from });
      return;
    }
    if (!name || typeof m.to !== 'string') return;

    if (m.type === 'ring') {
      ringing.set(id + m.to, { from: name, at: Date.now() });
      const sub = (await load(id))[m.to];
      if (push && sub) webpush.sendNotification(sub, JSON.stringify({ from: name }), { TTL: 45, urgency: 'high' }).catch(e => console.error('Push failed', e.statusCode));
    } else if (['accept', 'hangup'].includes(m.type)) {
      ringing.delete(id + name);
      ringing.delete(id + m.to);
    }
    send(online.get(id)?.get(m.to), { ...m, from: name });
  });
  ws.on('close', () => {
    const family = online.get(id);
    if (family?.get(name) !== ws) return;
    family.delete(name);
    family.forEach(p => send(p, { type: 'gone', from: name }));
  });
});

setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false;
  ws.ping();
}), 30000);

server.listen(PORT, () => console.log('Listening on ' + PORT));
