import { createServer } from 'node:http';
import { randomBytes, randomInt, randomUUID, scrypt as scryptCb, timingSafeEqual } from 'node:crypto';
import { promisify } from 'node:util';
import { WebSocketServer, WebSocket } from 'ws';

const scrypt = promisify(scryptCb);
const PORT = Number(process.env.PORT || 10000);
const MAX_PLAYERS = 10;
const MAX_PACKET = 32 * 1024;
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const rooms = new Map();
const clients = new Map();
const iceServers = parseIceServers();

function parseIceServers() {
  const fallback = [{ urls: 'stun:stun.l.google.com:19302' }, { urls: 'stun:stun1.l.google.com:19302' }];
  if (!process.env.ICE_SERVERS_JSON) return fallback;
  try {
    const parsed = JSON.parse(process.env.ICE_SERVERS_JSON);
    return Array.isArray(parsed) && parsed.length ? parsed : fallback;
  } catch {
    console.error('ICE_SERVERS_JSON is inválido; usando STUN público.');
    return fallback;
  }
}

const http = createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, rooms: rooms.size, clients: clients.size }));
  }
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('Grau Brasil 3D room server · WebSocket ready\n');
});
const wss = new WebSocketServer({ server: http, maxPayload: MAX_PACKET, perMessageDeflate: false });

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function sendError(ws, message) { send(ws, { type: 'room_error', message }); }
function randomCode(length = 6) {
  let value = '';
  for (let i = 0; i < length; i++) value += CODE_CHARS[randomInt(CODE_CHARS.length)];
  return value;
}
function newRoomCode() {
  let code;
  do { code = randomCode(); } while (rooms.has(code));
  return code;
}
function publicPlayers(room) {
  return Object.fromEntries([...room.players.values()].map(p => [p.id, {
    ...p.state, name: p.name, b: Number(p.state.b) || 0,
    x: Number(p.state.x) || 0, z: Number(p.state.z) || 0,
    h: Number(p.state.h) || 0, w: Number(p.state.w) || 0
  }]));
}
function publicRoomList() {
  return [...rooms.values()].map(room => ({
    code: room.code, name: room.name, players: room.players.size,
    limit: MAX_PLAYERS, hasPassword: !!room.passwordHash
  })).sort((a, b) => a.name.localeCompare(b.name, 'pt-BR'));
}
function broadcast(room, data, except = null) {
  for (const player of room.players.values()) if (player.ws !== except) send(player.ws, data);
}
function joinRoom(ws, room, name) {
  const id = ws.clientId;
  const existing = [...room.players.values()];
  ws.roomCode = room.code;
  ws.playerName = name;
  const player = { id, name, ws, state: { x: 0, z: 0, h: 0, w: 0, b: 0, name } };
  room.players.set(id, player);
  send(ws, { type: 'room_joined', roomId: room.code, code: room.code, roomName: room.name, playerId: id,
    name, players: publicPlayers(room), iceServers });
  for (const other of existing) send(other.ws, { type: 'peer_joined', id, name });
  room.dirty = true;
}
async function setRoomPassword(room, password) {
  if (!password) { room.passwordSalt = ''; room.passwordHash = null; return; }
  const salt = randomBytes(16);
  room.passwordSalt = salt.toString('hex');
  room.passwordHash = Buffer.from(await scrypt(password, salt, 32));
}
async function passwordMatches(room, password) {
  if (!room.passwordHash) return !password;
  if (typeof password !== 'string' || !password) return false;
  const candidate = Buffer.from(await scrypt(password, Buffer.from(room.passwordSalt, 'hex'), 32));
  return candidate.length === room.passwordHash.length && timingSafeEqual(candidate, room.passwordHash);
}
function cleanName(value) {
  const result = typeof value === 'string' ? value.trim().replace(/[<>\u0000-\u001f]/g, '').slice(0, 20) : '';
  return result;
}
function cleanRoomName(value, owner) {
  const result = typeof value === 'string' ? value.trim().replace(/[<>\u0000-\u001f]/g, '').slice(0, 32) : '';
  return result || `Sala de ${owner}`;
}
function getRoom(ws) { return ws.roomCode ? rooms.get(ws.roomCode) : null; }

async function handle(ws, packet) {
  if (!packet || typeof packet !== 'object' || Array.isArray(packet)) return;
  const type = packet.type;
  if (type === 'room_list') {
    send(ws, { type: 'room_list', rooms: publicRoomList() });
    return;
  }
  if (type === 'leave_room') {
    removeFromRoom(ws);
    return;
  }
  if (type === 'room_create') {
    if (ws.roomCode) return sendError(ws, 'Você já está em uma sala.');
    const playerName = cleanName(packet.playerName ?? packet.name);
    if (!playerName) return sendError(ws, 'Digite seu nome para criar uma sala.');
    const password = typeof packet.password === 'string' ? packet.password.slice(0, 40) : '';
    const room = { code: newRoomCode(), name: cleanRoomName(packet.roomName, playerName), players: new Map(), passwordSalt: '', passwordHash: null, dirty: true };
    await setRoomPassword(room, password);
    rooms.set(room.code, room);
    joinRoom(ws, room, playerName);
    return;
  }
  if (type === 'room_join') {
    if (ws.roomCode) return sendError(ws, 'Você já está em uma sala.');
    const playerName = cleanName(packet.playerName ?? packet.name);
    if (!playerName) return sendError(ws, 'Digite seu nome antes de entrar em uma sala.');
    const code = typeof packet.code === 'string' ? packet.code.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8) : '';
    const room = rooms.get(code);
    if (!room) return sendError(ws, 'Sala não encontrada. Confira o código.');
    if (room.players.size >= MAX_PLAYERS) return sendError(ws, 'A sala já atingiu o limite de 10 jogadores.');
    if (!await passwordMatches(room, packet.password)) return sendError(ws, 'Senha incorreta.');
    if (room.players.size >= MAX_PLAYERS) return sendError(ws, 'A sala já atingiu o limite de 10 jogadores.');
    joinRoom(ws, room, playerName);
    return;
  }

  const room = getRoom(ws);
  if (!room || !room.players.has(ws.clientId)) return;
  if (type === 'state') {
    const d = packet.data || {};
    const player = room.players.get(ws.clientId);
    player.state = {
      x: clampFinite(d.x, -600, 600), z: clampFinite(d.z, -600, 600),
      h: clampFinite(d.h, -1000, 1000), w: clampFinite(d.w, 0, 5),
      b: Math.round(clampFinite(d.b, 0, 9)), name: player.name
    };
    room.dirty = true;
    return;
  }
  if (type === 'chat') {
    const text = typeof packet.text === 'string' ? packet.text.trim().replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/g, '').slice(0, 300) : '';
    if (!text) return;
    broadcast(room, { type: 'chat', id: ws.clientId, name: ws.playerName, text, at: Date.now() });
    return;
  }
  if (type === 'voice_signal') {
    const targetId = typeof packet.target === 'string' ? packet.target : '';
    const target = room.players.get(targetId);
    if (!target || targetId === ws.clientId) return;
    const data = packet.data;
    if (!data || typeof data !== 'object') return;
    const payload = JSON.stringify(data);
    if (payload.length > 20000) return;
    send(target.ws, { type: 'voice_signal', from: ws.clientId, data });
  }
}
function clampFinite(value, min, max) {
  const n = Number(value);
  return Number.isFinite(n) ? Math.max(min, Math.min(max, n)) : 0;
}
function removeFromRoom(ws) {
  const room = getRoom(ws);
  if (room) {
    room.players.delete(ws.clientId);
    broadcast(room, { type: 'peer_left', id: ws.clientId, name: ws.playerName || 'Piloto' });
    room.dirty = true;
    ws.roomCode = null;
    if (room.players.size === 0) rooms.delete(room.code);
  }
}
function leave(ws) {
  removeFromRoom(ws);
  clients.delete(ws.clientId);
}

wss.on('connection', ws => {
  ws.clientId = randomUUID();
  ws.roomCode = null;
  ws.playerName = 'Piloto';
  ws.msgWindow = Date.now();
  ws.msgCount = 0;
  clients.set(ws.clientId, ws);
  send(ws, { type: 'welcome', id: ws.clientId });
  ws.on('message', raw => {
    const now = Date.now();
    if (now - ws.msgWindow >= 1000) { ws.msgWindow = now; ws.msgCount = 0; }
    if (++ws.msgCount > 120) { sendError(ws, 'Muitas mensagens. Aguarde um instante.'); return; }
    let packet;
    try { packet = JSON.parse(raw.toString()); } catch { return; }
    handle(ws, packet).catch(err => { console.error('packet error', err); sendError(ws, 'Erro ao processar a solicitação.'); });
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

// Consolidate player positions into a compact room snapshot at ~8 Hz.
setInterval(() => {
  for (const room of rooms.values()) {
    if (!room.dirty) continue;
    room.dirty = false;
    broadcast(room, { type: 'players', players: publicPlayers(room) });
  }
}, 125).unref();
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);
wss.on('connection', ws => { ws.isAlive = true; ws.on('pong', () => { ws.isAlive = true; }); });

http.listen(PORT, '0.0.0.0', () => console.log(`Grau Brasil room server on :${PORT} · max ${MAX_PLAYERS} players/room`));
process.on('SIGTERM', () => { clearInterval(heartbeat); for (const ws of wss.clients) ws.close(); http.close(() => process.exit(0)); });
