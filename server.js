// Battle for Orlando relay server.
// It never runs the fight. It only pairs players and passes their messages along.
//
// Connect with a WebSocket to:  /?mode=quick|wifi|host|join|rejoin&name=...&v=<MP_VERSION>[&room=<id>][&key=<rejoin key>]
//   quick   join the open online room that has waited longest, or open a new one if none is free
//   wifi    the same, but only with players on the same network (same public address)
//   host    always open a new room (it shows in the lobby)
//   join    join the room given in &room=
//   rejoin  take your seat back after losing signal, with the room and the key from "paired"
// Messages from one player are forwarded unchanged to the other player in the room.
// The server's own messages are JSON objects with a "sys" field.
// Text messages starting with "@" are for the server only:
//   @hb     heartbeat, answered with @hb. A player who sent one and then goes quiet for
//           DROP_MS is treated as having lost signal.
//   @bye    leaving on purpose: end the match now instead of holding the seat.
//   @close / @open  stop / start accepting new players into the room.
// If a paired player drops, the other player gets {sys:'away',who,secs} and the seat is held
// for GRACE_MS. Back in time: both get {sys:'back'} / {sys:'rejoined'}. Too late: the other
// player gets {sys:'forfeit',who} and the room is closed.
// GET /health  -> {"ok":true,"rooms":n,"open":n,"players":n}
// GET /rooms?v=<MP_VERSION> -> open lobby rooms [{id,name,age}]
'use strict';
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 8080;
const MAX_ROOMS = +process.env.MAX_ROOMS || 50;
const GRACE_MS = (+process.env.GRACE_SECS || 45) * 1000;
const DROP_MS = 5000;
const PER_ROOM = 2;
const MAX_MSG = 64 * 1024;
const SALT = crypto.randomBytes(16).toString('hex'); // new each start, so network keys can't be reversed

// id -> {id, v, lan, open, lobby, wifi, name, t, players:[ws], paired, keys:[k0,k1], names:[n0,n1], away:[t0|0,t1|0], timer}
const rooms = new Map();
let nextId = 1;

const cors = { 'Access-Control-Allow-Origin': '*', 'Content-Type': 'application/json', 'Cache-Control': 'no-store' };
function openRooms(v) { return [...rooms.values()].filter(r => r.open && !r.paired && r.players.length < PER_ROOM && (!v || r.v === v)); }

const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (req.method === 'OPTIONS') { res.writeHead(204, { ...cors, 'Access-Control-Allow-Methods': 'GET' }); return res.end(); }
  if (u.pathname === '/health') {
    let players = 0; for (const r of rooms.values()) players += r.players.filter(Boolean).length;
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

function send(ws, obj) { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)); }
function clientIP(req) {
  const xf = (req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  return xf || req.socket.remoteAddress || '';
}
function lanKey(ip) { return crypto.createHash('sha256').update(SALT + ip).digest('hex').slice(0, 16); }
function cleanName(s) { return String(s || 'Player').replace(/[^\w .'-]/g, '').trim().slice(0, 14) || 'Player'; }
function other(r, seat) { return r.players[1 - seat]; }

function makeRoom(ws, lobby) {
  if (rooms.size >= MAX_ROOMS) { send(ws, { sys: 'full' }); ws.close(); return null; }
  const r = { id: String(nextId++), v: ws.v, lan: ws.lan, open: true, lobby, name: ws.name, t: Date.now(), players: [ws], paired: false, away: [0, 0] };
  rooms.set(r.id, r); ws.room = r; ws.seat = 0;
  send(ws, { sys: 'hosting', room: r.id });
  return r;
}
function joinRoom(ws, r) {
  ws.room = r; ws.seat = r.players.length; r.players.push(ws);
  r.open = false; r.paired = true;
  r.keys = [crypto.randomBytes(12).toString('hex'), crypto.randomBytes(12).toString('hex')];
  r.names = r.players.map(p => p.name);
  const [h, g] = r.players;
  send(h, { sys: 'paired', seat: 0, peer: g.name, room: r.id, key: r.keys[0], grace: GRACE_MS / 1000 });
  send(g, { sys: 'paired', seat: 1, peer: h.name, room: r.id, key: r.keys[1], grace: GRACE_MS / 1000 });
}
function closeRoom(r) {
  clearTimeout(r.timer); rooms.delete(r.id);
  for (const p of r.players) if (p) { p.room = null; try { p.close(4000, 'room closed'); } catch (e) {} }
}
// leaving on purpose, or losing a player before anyone was paired: the room ends now
function leave(ws) {
  const r = ws.room; if (!r) return; ws.room = null;
  const o = r.paired ? other(r, ws.seat) : null;
  if (o) send(o, { sys: 'left', who: ws.name });
  closeRoom(r);
}
// lost signal: hold the seat for GRACE_MS
function drop(ws) {
  const r = ws.room; if (!r) return; ws.room = null;
  if (!r.paired) return closeRoom(r);
  const seat = ws.seat;
  if (r.players[seat] !== ws) return; // an old connection that was already replaced
  r.players[seat] = null; r.away[seat] = Date.now();
  const o = other(r, seat);
  if (!o) return closeRoom(r); // both gone
  send(o, { sys: 'away', who: r.names[seat], secs: GRACE_MS / 1000 });
  clearTimeout(r.timer);
  r.timer = setTimeout(() => {
    if (r.players[seat]) return;
    send(other(r, seat), { sys: 'forfeit', who: r.names[seat] });
    closeRoom(r);
  }, GRACE_MS);
}
function rejoin(ws, q) {
  const r = rooms.get(q.get('room') || '');
  const key = q.get('key') || '';
  const seat = r && r.keys ? r.keys.indexOf(key) : -1;
  if (!r || seat < 0 || r.v !== ws.v) { send(ws, { sys: 'gone' }); return ws.close(); }
  const old = r.players[seat];
  if (old) { old.room = null; try { old.terminate(); } catch (e) {} } // a stale connection the server hadn't noticed yet
  r.players[seat] = ws; ws.room = r; ws.seat = seat; ws.name = r.names[seat]; r.away[seat] = 0;
  if (!r.players[1 - seat]) { // the other player is the one away now; their countdown keeps running
    send(ws, { sys: 'rejoined', seat, peer: r.names[1 - seat], waiting: true });
    return;
  }
  clearTimeout(r.timer); r.timer = null;
  send(ws, { sys: 'rejoined', seat, peer: r.names[1 - seat] });
  send(other(r, seat), { sys: 'back', who: r.names[seat] });
}

wss.on('connection', (ws, req) => {
  const q = new URL(req.url, 'http://x').searchParams;
  ws.v = String(q.get('v') || '0').slice(0, 16);
  ws.name = cleanName(q.get('name'));
  ws.lan = lanKey(clientIP(req));
  ws.alive = true; ws.last = Date.now(); ws.hb = false;
  ws.on('pong', () => { ws.alive = true; });
  const mode = q.get('mode') || 'quick';

  if (mode === 'rejoin') {
    rejoin(ws, q);
  } else if (mode === 'join') {
    const r = rooms.get(q.get('room') || '');
    if (!r || !r.open || r.paired || r.v !== ws.v) { send(ws, { sys: 'gone' }); return ws.close(); }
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
    ws.last = Date.now(); ws.alive = true;
    const r = ws.room; if (!r) return;
    const s = isBin ? data : data.toString();
    if (!isBin && s[0] === '@') { // control from a player
      if (s === '@hb') { ws.hb = true; if (ws.readyState === 1) ws.send('@hb'); }
      else if (s === '@bye') leave(ws);
      else if (s === '@close') r.open = false;
      else if (s === '@open' && !r.paired && r.players.length < PER_ROOM) r.open = true;
      return;
    }
    const o = r.paired ? other(r, ws.seat) : null;
    if (o && o.readyState === 1) o.send(s, { binary: isBin });
  });
  ws.on('close', () => drop(ws));
  ws.on('error', () => drop(ws));
});

// players who send heartbeats and then go quiet have lost signal
setInterval(() => {
  const now = Date.now();
  for (const ws of wss.clients) if (ws.hb && ws.room && now - ws.last > DROP_MS) { drop(ws); ws.terminate(); }
}, 1000);
// drop connections that stopped answering (older players without heartbeats)
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { drop(ws); ws.terminate(); continue; }
    ws.alive = false; try { ws.ping(); } catch (e) {}
  }
}, 30000);

server.listen(PORT, () => console.log('relay listening on ' + PORT));
