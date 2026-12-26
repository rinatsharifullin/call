const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer, WebSocket } = require('ws');
const page = path.join(__dirname, 'public', 'index.html');

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  fs.createReadStream(page).pipe(res);
});

// Signalling only: at most two people per family code. Audio and video never pass here.
const rooms = new Map();
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });
const send = (ws, msg) => ws.readyState === WebSocket.OPEN && ws.send(JSON.stringify(msg));

wss.on('connection', ws => {
  let code;
  ws.alive = true;
  ws.on('pong', () => ws.alive = true);
  ws.on('message', data => {
    let msg;
    try { msg = JSON.parse(data); } catch { return; }
    if (!msg) return;
    if (msg.type === 'join') {
      if (code || typeof msg.code !== 'string' || msg.code.length < 12) return;
      const room = rooms.get(msg.code) || new Set();
      if (room.size >= 2) return send(ws, { type: 'full' });
      code = msg.code;
      rooms.set(code, room.add(ws));
      return;
    }
    rooms.get(code)?.forEach(p => p !== ws && send(p, msg));
  });
  ws.on('close', () => {
    const room = rooms.get(code);
    if (!room) return;
    room.delete(ws);
    room.forEach(p => send(p, { type: 'hangup' }));
    if (!room.size) rooms.delete(code);
  });
});

// Drop phones that vanished without saying goodbye, so they free their place.
setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false;
  ws.ping();
}), 30000);

server.listen(process.env.PORT || 3000, () => console.log('Open http://localhost:' + (process.env.PORT || 3000)));
