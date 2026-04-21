const { WebSocketServer } = require('ws');
const http = require('http');

const PORT = process.env.PORT || 3001;

// rooms[roomCode] = { host: ws, clients: Set<ws>, state: {} }
const rooms = {};

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('UNO Relay Server OK');
});

const wss = new WebSocketServer({ server });

function send(ws, data) {
  if (ws && ws.readyState === 1) {
    try { ws.send(JSON.stringify(data)); } catch {}
  }
}

function broadcast(room, data, excludeWs = null) {
  if (!rooms[room]) return;
  const all = [rooms[room].host, ...rooms[room].clients];
  all.forEach(ws => { if (ws && ws !== excludeWs) send(ws, data); });
}

wss.on('connection', ws => {
  ws.room = null;
  ws.pid = null;
  ws.isHost = false;

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    const { type } = msg;

    // ── CREATE ROOM ────────────────────────────────────
    if (type === 'create') {
      const { room, pid, gs } = msg;
      // Clean up old room if host reconnects
      if (rooms[room]) {
        broadcast(room, { type: 'err', msg: 'Host reconectado' });
      }
      rooms[room] = { host: ws, clients: new Set(), state: gs };
      ws.room = room; ws.pid = pid; ws.isHost = true;
      send(ws, { type: 'created', room });
      console.log(`Room created: ${room} by ${pid}`);
    }

    // ── JOIN ROOM ──────────────────────────────────────
    else if (type === 'join') {
      const { room, pid, name } = msg;
      if (!rooms[room]) { send(ws, { type: 'err', msg: 'Sala no encontrada' }); return; }
      if (rooms[room].state?.phase !== 'lobby') { send(ws, { type: 'err', msg: 'El juego ya comenzó' }); return; }
      if ((rooms[room].state?.players?.length || 0) >= 10) { send(ws, { type: 'err', msg: 'Sala llena' }); return; }
      rooms[room].clients.add(ws);
      ws.room = room; ws.pid = pid; ws.isHost = false;
      // Send current state to new joiner
      send(ws, { type: 'state', gs: rooms[room].state });
      // Forward join action to host
      send(rooms[room].host, { type: 'action', data: { type: 'join', pid, name } });
      console.log(`${name} joined room ${room}`);
    }

    // ── ACTION (client → host) ─────────────────────────
    else if (type === 'action') {
      const r = rooms[ws.room];
      if (!r) return;
      send(r.host, { type: 'action', data: msg.data });
    }

    // ── STATE UPDATE (host → all clients) ─────────────
    else if (type === 'state') {
      const r = rooms[ws.room];
      if (!r || !ws.isHost) return;
      r.state = msg.gs;
      broadcast(ws.room, { type: 'state', gs: msg.gs }, ws);
    }

    // ── PING ───────────────────────────────────────────
    else if (type === 'ping') {
      send(ws, { type: 'pong' });
    }
  });

  ws.on('close', () => {
    const r = rooms[ws.room];
    if (!r) return;
    if (ws.isHost) {
      // Notify all clients host disconnected
      broadcast(ws.room, { type: 'host_left' });
      delete rooms[ws.room];
      console.log(`Room ${ws.room} closed (host left)`);
    } else {
      r.clients.delete(ws);
      // Notify host that client left
      send(r.host, { type: 'action', data: { type: 'client_left', pid: ws.pid } });
    }
  });

  ws.on('error', () => {});
});

// Clean up empty rooms every 10 minutes
setInterval(() => {
  const now = Date.now();
  Object.keys(rooms).forEach(r => {
    if (!rooms[r].host || rooms[r].host.readyState !== 1) {
      delete rooms[r];
    }
  });
}, 600000);

server.listen(PORT, () => console.log(`UNO relay running on port ${PORT}`));
