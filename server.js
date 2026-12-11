// RibhLife Watch Together — signaling server only.
// Video bytes NEVER pass through this server: host phone -> viewer devices
// directly over WebRTC (same Wi-Fi = local peer connections).
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUBLIC = path.join(__dirname, 'public');
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
};

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/api/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }
  let file = url.pathname === '/' ? '/index.html' : url.pathname;
  file = path.normalize(file).replace(/^(\.\.[/\\])+/, '');
  const full = path.join(PUBLIC, file);
  if (!full.startsWith(PUBLIC)) { res.writeHead(403); res.end(); return; }
  fs.readFile(full, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('Not found'); return; }
    res.writeHead(200, {
      'Content-Type': MIME[path.extname(full)] || 'application/octet-stream',
      'Cache-Control': 'no-cache',
    });
    res.end(data);
  });
});

// ---- Signaling ----
const rooms = new Map(); // code -> { host: ws, viewers: Map<id, ws>, state: object|null }
const CODE_CHARS = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'; // no confusing 0/O/1/I/L

function makeCode() {
  let code;
  do {
    code = Array.from({ length: 6 }, () => CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)]).join('');
  } while (rooms.has(code));
  return code;
}

function send(ws, obj) {
  if (ws && ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

function viewerCount(room) { return room.viewers.size; }

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.role = null;      // 'host' | 'viewer'
  ws.roomCode = null;
  ws.viewerId = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'create' && !ws.role) {
      const code = makeCode();
      rooms.set(code, { host: ws, viewers: new Map(), state: null });
      ws.role = 'host';
      ws.roomCode = code;
      send(ws, { type: 'created', code });
      return;
    }

    if (msg.type === 'join' && !ws.role) {
      const code = String(msg.code || '').trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) { send(ws, { type: 'join-error', error: 'room-not-found' }); return; }
      const viewerId = 'v' + Math.random().toString(36).slice(2, 10);
      room.viewers.set(viewerId, ws);
      ws.role = 'viewer';
      ws.roomCode = code;
      ws.viewerId = viewerId;
      send(ws, { type: 'joined', code, viewerId, state: room.state });
      send(room.host, { type: 'viewer-joined', viewerId, count: viewerCount(room) });
      return;
    }

    const room = ws.roomCode ? rooms.get(ws.roomCode) : null;
    if (!room) return;

    if (msg.type === 'signal') {
      // Relay WebRTC offer/answer/ICE between host and one viewer.
      if (ws.role === 'host' && typeof msg.to === 'string') {
        send(room.viewers.get(msg.to), { type: 'signal', from: 'host', data: msg.data });
      } else if (ws.role === 'viewer') {
        send(room.host, { type: 'signal', from: ws.viewerId, data: msg.data });
      }
      return;
    }

    if (msg.type === 'state' && ws.role === 'host') {
      // Host playback state (playing/paused/time/title) -> all viewers.
      room.state = {
        playing: !!msg.playing,
        time: typeof msg.time === 'number' ? msg.time : 0,
        duration: typeof msg.duration === 'number' ? msg.duration : 0,
        title: typeof msg.title === 'string' ? msg.title.slice(0, 200) : '',
      };
      for (const v of room.viewers.values()) send(v, { type: 'state', state: room.state });
      return;
    }
  });

  ws.on('close', () => {
    const room = ws.roomCode ? rooms.get(ws.roomCode) : null;
    if (!room) return;
    if (ws.role === 'host') {
      for (const v of room.viewers.values()) send(v, { type: 'host-left' });
      rooms.delete(ws.roomCode);
    } else if (ws.role === 'viewer') {
      room.viewers.delete(ws.viewerId);
      send(room.host, { type: 'viewer-left', viewerId: ws.viewerId, count: viewerCount(room) });
    }
  });
});

// Keep connections alive through proxies; drop dead ones.
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, () => {
  console.log(`ribhlife-watch listening on ${PORT}`);
});
