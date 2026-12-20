// Kart GP 8DX - Render WebSocket Multiplayer Relay Server
// Node.js >= 18 / Dependency: ws
'use strict';

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 10000);
const MAX_PLAYERS = 12;
const rooms = new Map(); // code -> { code, hostId, status, settings, members: Map<peerId, {ws, slot}> }

function sanitizeName(v) {
  const s = String(v || 'プレイヤー').trim().slice(0, 12);
  return s || 'プレイヤー';
}

function clampInt(v, min, max, fallback) {
  const n = parseInt(v, 10);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, n));
}

function sanitizeProfile(p, peerId, fallbackHost = false) {
  p = p || {};
  return {
    peerId,
    name: sanitizeName(p.name),
    driverId: clampInt(p.driverId, 0, 11, 0),
    bodyId: clampInt(p.bodyId, 0, 11, 0),
    tireId: clampInt(p.tireId, 0, 11, 0),
    gliderId: clampInt(p.gliderId, 0, 11, 0),
    ready: true,
    isHost: !!fallbackHost
  };
}

function sanitizeSettings(s, prev) {
  const base = prev || { courseId: 0, cc: '150', laps: 3, aiLevel: 1, itemRule: 'normal' };
  s = s || {};
  const validCC = ['50', '100', '150', 'mirror', '200'];
  const validRule = ['normal', 'chaos', 'none'];
  return {
    courseId: clampInt(s.courseId, 0, 95, base.courseId),
    cc: validCC.includes(s.cc) ? s.cc : base.cc,
    laps: clampInt(s.laps, 1, 9, base.laps),
    aiLevel: clampInt(s.aiLevel, 0, 3, base.aiLevel),
    itemRule: validRule.includes(s.itemRule) ? s.itemRule : base.itemRule
  };
}

function sendJson(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    try { ws.send(JSON.stringify(obj)); } catch (_) {}
  }
}

function genRoomCode() {
  for (let i = 0; i < 200; i++) {
    const code = String(1000 + Math.floor(Math.random() * 9000));
    if (!rooms.has(code)) return code;
  }
  return Math.random().toString(36).slice(2, 6).toUpperCase();
}

function getRoomSlots(room) {
  const list = [];
  for (const m of room.members.values()) {
    list.push({ ...m.slot, isHost: m.slot.peerId === room.hostId });
  }
  return list;
}

function broadcastRoom(room, obj, exceptPeerId = null) {
  const raw = JSON.stringify(obj);
  for (const [pid, m] of room.members.entries()) {
    if (exceptPeerId && pid === exceptPeerId) continue;
    if (m.ws.readyState === WebSocket.OPEN) {
      try { m.ws.send(raw); } catch (_) {}
    }
  }
}

// High-frequency position snapshots: drop old frame for congested clients instead of queueing lag
function broadcastRoomVolatile(room, obj, exceptPeerId = null, maxBuffered = 32768) {
  const raw = JSON.stringify(obj);
  for (const [pid, m] of room.members.entries()) {
    if (exceptPeerId && pid === exceptPeerId) continue;
    const sock = m.ws;
    if (sock.readyState === WebSocket.OPEN && sock.bufferedAmount <= maxBuffered) {
      try { sock.send(raw); } catch (_) {}
    }
  }
}

function getRoomSummaryList() {
  const out = [];
  for (const room of rooms.values()) {
    const host = room.members.get(room.hostId);
    out.push({
      code: room.code,
      count: room.members.size,
      max: MAX_PLAYERS,
      status: room.status,
      courseId: room.settings.courseId,
      cc: room.settings.cc,
      laps: room.settings.laps,
      hostName: host ? host.slot.name : '---'
    });
  }
  return out;
}

function broadcastLobbyRooms() {
  const msg = JSON.stringify({ type: 'rooms', rooms: getRoomSummaryList() });
  for (const ws of wss.clients) {
    if (ws.readyState === WebSocket.OPEN && !ws.roomCode) {
      try { ws.send(msg); } catch (_) {}
    }
  }
}

function leaveCurrentRoom(ws) {
  const code = ws.roomCode;
  if (!code) return;
  ws.roomCode = null;
  const room = rooms.get(code);
  if (!room) return;
  room.members.delete(ws.peerId);

  if (room.members.size === 0) {
    rooms.delete(code);
    broadcastLobbyRooms();
    return;
  }

  let hostChanged = false;
  if (room.hostId === ws.peerId) {
    const nextPeerId = room.members.keys().next().value;
    room.hostId = nextPeerId;
    hostChanged = true;
  }

  const slots = getRoomSlots(room);
  broadcastRoom(room, { type: 'peer_left', peerId: ws.peerId, hostId: room.hostId, hostChanged });
  broadcastRoom(room, { type: 'lobby', code: room.code, hostId: room.hostId, slots, settings: room.settings, status: room.status });
  broadcastLobbyRooms();
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }
  const urlPath = (req.url || '/').split('?')[0];
  if (urlPath === '/' || urlPath === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({
      ok: true,
      service: 'kart-gp-8dx-ws',
      rooms: rooms.size,
      clients: wss ? wss.clients.size : 0,
      uptime: Math.floor(process.uptime())
    }));
    return;
  }
  res.writeHead(404, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ error: 'Not Found' }));
});

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024, perMessageDeflate: false });

wss.on('connection', (ws) => {
  if (ws._socket && typeof ws._socket.setNoDelay === 'function') {
    try { ws._socket.setNoDelay(true); } catch (_) {}
  }
  ws.isAlive = true;
  ws.peerId = 'P_' + Math.random().toString(36).slice(2, 10);
  ws.roomCode = null;
  ws.lastStateAt = 0;

  ws.on('pong', () => { ws.isAlive = true; });

  sendJson(ws, { type: 'welcome', peerId: ws.peerId, rooms: getRoomSummaryList() });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { return; }
    if (!msg || typeof msg.type !== 'string') return;

    switch (msg.type) {
      case 'ping':
        sendJson(ws, { type: 'pong', t: Number(msg.t) || 0, serverTime: Date.now() });
        break;

      case 'list_rooms':
        sendJson(ws, { type: 'rooms', rooms: getRoomSummaryList() });
        break;

      case 'create_room': {
        leaveCurrentRoom(ws);
        const code = genRoomCode();
        const settings = sanitizeSettings(msg.settings);
        const slot = sanitizeProfile(msg.profile, ws.peerId, true);
        const room = { code, hostId: ws.peerId, status: 'lobby', settings, members: new Map() };
        room.members.set(ws.peerId, { ws, slot });
        rooms.set(code, room);
        ws.roomCode = code;
        const slots = getRoomSlots(room);
        sendJson(ws, { type: 'room_joined', code, hostId: room.hostId, slots, settings, status: room.status });
        broadcastLobbyRooms();
        break;
      }

      case 'join_room': {
        const code = String(msg.code || '').trim().toUpperCase().slice(0, 8);
        const room = rooms.get(code);
        if (!room) {
          sendJson(ws, { type: 'error', message: 'ルーム ' + code + ' が見つかりませんでした。' });
          break;
        }
        if (room.members.size >= MAX_PLAYERS) {
          sendJson(ws, { type: 'error', message: 'ルームが満員（12/12人）です。' });
          break;
        }
        if (room.status === 'racing') {
          sendJson(ws, { type: 'error', message: 'このルームは現在レース中です。終了後に参加してください。' });
          break;
        }
        leaveCurrentRoom(ws);
        const slot = sanitizeProfile(msg.profile, ws.peerId, false);
        room.members.set(ws.peerId, { ws, slot });
        ws.roomCode = code;
        const slots = getRoomSlots(room);
        sendJson(ws, { type: 'room_joined', code, hostId: room.hostId, slots, settings: room.settings, status: room.status });
        broadcastRoom(room, { type: 'lobby', code, hostId: room.hostId, slots, settings: room.settings, status: room.status }, ws.peerId);
        broadcastLobbyRooms();
        break;
      }

      case 'leave_room':
        leaveCurrentRoom(ws);
        sendJson(ws, { type: 'left_room', rooms: getRoomSummaryList() });
        break;

      case 'update_profile': {
        const room = rooms.get(ws.roomCode);
        if (!room) break;
        const member = room.members.get(ws.peerId);
        if (!member) break;
        member.slot = sanitizeProfile(msg.profile, ws.peerId, ws.peerId === room.hostId);
        broadcastRoom(room, { type: 'lobby', code: room.code, hostId: room.hostId, slots: getRoomSlots(room), settings: room.settings, status: room.status });
        broadcastLobbyRooms();
        break;
      }

      case 'update_settings': {
        const room = rooms.get(ws.roomCode);
        if (!room || room.hostId !== ws.peerId) break;
        room.settings = sanitizeSettings(msg.settings, room.settings);
        broadcastRoom(room, { type: 'lobby', code: room.code, hostId: room.hostId, slots: getRoomSlots(room), settings: room.settings, status: room.status });
        broadcastLobbyRooms();
        break;
      }

      case 'start_race': {
        const room = rooms.get(ws.roomCode);
        if (!room || room.hostId !== ws.peerId) break;
        room.settings = sanitizeSettings(msg.settings, room.settings);
        room.status = 'racing';
        const slots = getRoomSlots(room);
        const startAt = Date.now() + 250;
        const raceSeed = Math.floor(Math.random() * 2147483647) || 1;
        broadcastRoom(room, { type: 'start', code: room.code, hostId: room.hostId, slots, settings: room.settings, startAt, raceSeed });
        broadcastLobbyRooms();
        break;
      }

      case 'return_lobby': {
        const room = rooms.get(ws.roomCode);
        if (!room || room.hostId !== ws.peerId) break;
        room.status = 'lobby';
        broadcastRoom(room, { type: 'return_lobby', code: room.code, hostId: room.hostId, slots: getRoomSlots(room), settings: room.settings });
        broadcastLobbyRooms();
        break;
      }

      case 'state': {
        const room = rooms.get(ws.roomCode);
        if (!room || !msg.st || typeof msg.st !== 'object') break;
        const now = Date.now();
        if (now - ws.lastStateAt < 25) break; // guard <=40Hz per client
        ws.lastStateAt = now;
        broadcastRoomVolatile(room, { type: 'state', peerId: ws.peerId, st: msg.st }, ws.peerId, 32768);
        break;
      }

      case 'cpu_states': {
        const room = rooms.get(ws.roomCode);
        if (!room || room.hostId !== ws.peerId || !Array.isArray(msg.cpus)) break;
        const now = Date.now();
        if (now - (ws.lastCpuAt || 0) < 25) break; // guard <=40Hz
        ws.lastCpuAt = now;
        const out = { type: 'cpu_states', hostId: room.hostId, cpus: msg.cpus };
        if (typeof msg.seq === 'number') out.seq = msg.seq;
        if (typeof msg.rt === 'number') out.rt = msg.rt;
        broadcastRoomVolatile(room, out, ws.peerId, 49152);
        break;
      }

      case 'item_fx': {
        const room = rooms.get(ws.roomCode);
        if (!room || !msg.fx || typeof msg.fx !== 'object') break;
        broadcastRoom(room, { type: 'item_fx', fromPeer: ws.peerId, fx: msg.fx }, ws.peerId);
        break;
      }

      case 'race_finish': {
        const room = rooms.get(ws.roomCode);
        if (!room) break;
        broadcastRoom(room, {
          type: 'race_finish',
          peerId: ws.peerId,
          fTime: Number(msg.fTime) || 0,
          coins: clampInt(msg.coins, 0, 10, 0),
          rank: clampInt(msg.rank, 1, 12, 1)
        }, ws.peerId);
        break;
      }
    }
  });

  ws.on('close', () => leaveCurrentRoom(ws));
  ws.on('error', () => leaveCurrentRoom(ws));
});

// Keepalive ping every 25s (safe for Render proxy timeouts)
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      leaveCurrentRoom(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch (_) {}
  }
}, 25000);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, '0.0.0.0', () => {
  console.log('Kart GP 8DX WebSocket server listening on port ' + PORT);
});

process.on('SIGTERM', () => {
  clearInterval(heartbeat);
  wss.close(() => server.close(() => process.exit(0)));
});
