// Battle for Orlando relay server.
// It never runs the fight. It only pairs players and passes their messages along.
//
// Connect with a WebSocket to:  /?mode=quick|wifi|host|join&name=...&v=<MP_VERSION>[&room=<id>]
//   quick  join the open online room that has waited longest, or open a new one if none is free
//   wifi   the same, but only with players on the same network (same public address)
//   host   always open a new room (it shows in the lobby)
//   join   join the room given in &room=
// Messages from one player are forwarded unchanged to the other player in the room.
// The server's own messages are JSON objects with a "sys" field.
// GET /health  -> {"ok":true,"rooms":n,"open":n,"players":n}
// GET /rooms?v=<MP_VERSION> -> open lobby rooms [{id,name,age}]
'use strict';
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 8080;
const MAX_ROOMS = +process.env.MAX_ROOMS || 50;
const PER_ROOM = 2;
const MAX_MSG = 64 * 1024;
const SALT = crypto.randomBytes(16).toString('hex'); // new each start, so network keys can't be reversed

const rooms = new Map(); // id -> {id, v, lan, open, lobby, name, t, players:[ws]}
let nextId = 1;

const cors = { 'Access-Control-Allow-Origin': '*', 'Content-Type': 'application/json', 'Cache-Control': 'no-store' };
function openRooms(v) { return [...rooms.values()].filter(r => r.open && r.players.length < PER_ROOM && (!v || r.v === v)); }

const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (req.method === 'OPTIONS') { res.writeHead(204, { ...cors, 'Access-Control-Allow-Methods': 'GET' }); return res.end(); }
  if (u.pathname === '/health') {
    let players = 0; for (const r of rooms.values()) players += r.players.length;
    res.writeHead(200, cors);
    return res.end(JSON.stringify({ ok: true, rooms: rooms.size, open: openRooms().length, players }));
  }
  if (u.pathname === '/rooms') {
    const v = u.searchParams.get('v') || '';
    const list = openRooms(v).filter(r => r.lobby).map(r => ({ id: r.id, name: r.name, age: Math.round((Date.now() - r.t) / 1000) }));
    res.writeHead(200, cors); return res.end(JSON.stringify(list));
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('Battle for Orlando relay is running.');
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG, perMessageDeflate: { threshold: 512 } });

function send(ws, obj) { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); }
function clientIP(req) {
  const xf = (req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  return xf || req.socket.remoteAddress || '';
}
function lanKey(ip) { return crypto.createHash('sha256').update(SALT + ip).digest('hex').slice(0, 16); }
function cleanName(s) { return String(s || 'Player').replace(/[^\w .'-]/g, '').trim().slice(0, 14) || 'Player'; }

function makeRoom(ws, lobby) {
  if (rooms.size >= MAX_ROOMS) { send(ws, { sys: 'full' }); ws.close(); return null; }
  const r = { id: String(nextId++), v: ws.v, lan: ws.lan, open: true, lobby, name: ws.name, t: Date.now(), players: [ws] };
  rooms.set(r.id, r); ws.room = r; ws.seat = 0;
  send(ws, { sys: 'hosting', room: r.id });
  return r;
}
function joinRoom(ws, r) {
  ws.room = r; ws.seat = r.players.length; r.players.push(ws);
  if (r.players.length >= PER_ROOM) r.open = false;
  const [h, g] = r.players;
  send(h, { sys: 'paired', seat: 0, peer: g.name, room: r.id });
  send(g, { sys: 'paired', seat: 1, peer: h.name, room: r.id });
}
function leave(ws) {
  const r = ws.room; if (!r) return; ws.room = null;
  r.players = r.players.filter(p => p !== ws);
  for (const p of r.players) { send(p, { sys: 'left', who: ws.name }); p.room = null; p.close(4000, 'peer left'); }
  rooms.delete(r.id);
}

wss.on('connection', (ws, req) => {
  const q = new URL(req.url, 'http://x').searchParams;
  ws.v = String(q.get('v') || '0').slice(0, 16);
  ws.name = cleanName(q.get('name'));
  ws.lan = lanKey(clientIP(req));
  ws.alive = true; ws.on('pong', () => { ws.alive = true; });
  const mode = q.get('mode') || 'quick';

  if (mode === 'join') {
    const r = rooms.get(q.get('room') || '');
    if (!r || !r.open || r.v !== ws.v) { send(ws, { sys: 'gone' }); return ws.close(); }
    joinRoom(ws, r);
  } else if (mode === 'host') {
    makeRoom(ws, true);
  } else {
    const wifi = mode === 'wifi';
    // the room that has waited longest, same version, same kind (wifi rooms only match the same network)
    const r = openRooms(ws.v).filter(r => !r.lobby && (wifi ? r.wifi && r.lan === ws.lan : !r.wifi)).sort((a, b) => a.t - b.t)[0];
    if (r) joinRoom(ws, r); else { const n = makeRoom(ws, false); if (n) n.wifi = wifi; }
  }

  ws.on('message', (data, isBin) => {
    const r = ws.room; if (!r) return;
    const s = isBin ? data : data.toString();
    if (!isBin && s[0] === '@') { // control from a player
      if (s === '@close') r.open = false;
      if (s === '@open' && r.players.length < PER_ROOM) r.open = true;
      return;
    }
    for (const p of r.players) if (p !== ws && p.readyState === 1) p.send(s, { binary: isBin });
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

// drop connections that stopped answering
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { leave(ws); ws.terminate(); continue; }
    ws.alive = false; try { ws.ping(); } catch (e) {}
  }
}, 30000);

server.listen(PORT, () => console.log('relay listening on ' + PORT));
