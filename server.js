'use strict';
/**
 * Servidor multijugador para el cliente desofuscado de Mario Royale.
 * Protocolo: JSON sobre WebSocket (deducido de juego_desofuscado.js).
 *
 * Cliente -> servidor            Servidor -> cliente
 *   0  estado del jugador          0  estado de otro jugador (+ id)
 *   4  unirse (nick, pvp, invade)  1  inicio de partida (mapa y modificadores)
 *   5  bloque                      2  tu posición final (placing)
 *   6  objeto/enemigo              3  contadores (cada 1s)
 *   7  creación (vanishing block)  5/6/7 reenvío de eventos del mundo
 *   10 chat                        8  podio (place 0..2, nickname)
 *   21 lista de mapas              9  "ya", termina la cuenta atrás
 *                                  10 chat
 *                                  21 lista de mapas
 */

const http = require('http');
const { WebSocketServer } = require('ws');

// ───────────────────────── Configuración ─────────────────────────
const CFG = {
  port: parseInt(process.env.PORT, 10) || 8080,
  // DEBE coincidir con version.globalVersion del cliente, si no el cliente recarga la página en bucle.
  globalVersion: process.env.GLOBAL_VERSION || 'a1cb92b4-8244-4653-9915-5264564cd19d',
  maxPlayersPerRoom: parseInt(process.env.MAX_PLAYERS, 10) || 50,
  minPlayersToStart: parseInt(process.env.MIN_PLAYERS, 10) || 1,   // pon 2 o más en producción
  lobbyWaitMs: parseInt(process.env.LOBBY_WAIT_MS, 10) || 30000,
  countdownMs: 10000,                    // el cliente muestra 10 s de cuenta atrás
  matchMaxMs: parseInt(process.env.MATCH_MAX_MS, 10) || 6 * 60 * 1000,
  endGraceMs: 45000,                     // tras el primer finalista, tiempo para que lleguen los demás
  classicMode: process.env.RUSH !== '1', // classic=false => modo rush
  modifierChance: 0.12,                  // prob. de rayos / espejo / gravedad
  allowedOrigins: (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean),
  chatMaxLen: 120,
};

// Mapas (archivos en maps/ del cliente, sin prefijo). Edítalos a tu gusto.
const RACE_MAPS = [
  'world-1.json',
  'world-2.json',
  'world-3.json',
  'world-4.json',
  'world-5.json',
  'world-6.json',
  'world-7.json',
  'world-8.json',
  'world-smb2.json',
  'world-smb3.json',
  'world-snow.json',
  'world-neon.json',
  'world-yi.json',
  'world-pastel.json',
  'world-minecraft.json',
  'world-virtual.json',
  'world-xexyz.json',
  'Mega_World.json',
  'XP_World_1.json',
  'night-1.json',
  'world-7Rev.json',
  'world-XP1.json',
  'world-XP2.json',
  'world-lost1.json',
  'world-lost2.json',
  'world-lost3.json',
  'world-lost4.json',
  'world-lost5.json',
  'world-lost6.json',
  'world-lost7.json',
  'world-lost8.json',
  'world-lost9.json',
  'world-losta.json',
  'world-lostb.json',
  'world-lostc.json',
  'world-lostd.json',
  'world-m.json',
  'world-ml.json',
  'world-mleap.json',
  'world-p.json',
  'world-s.json',
  'world-special2.json',
  'world-special3.json',
  'world-special6-v1.0.2.json',
  'world-stiz-w1.json',
  'world-wingy.json',
  'world-yi[!].json',
  'race_pastel.json',
  'surprise.json'
];

const FEATURED_RACE_MAPS = [
  'world-snow.json',
  'night-1.json',
  'world-pastel.json',
  'world-minecraft.json',
  'world-lost1.json',
  'world-lost2.json',
  'world-lost3.json',
  'world-lost4.json',
  'world-lost5.json',
  'world-lost6.json',
  'world-lost7.json',
  'world-lost8.json',
  'world-lost9.json',
  'world-losta.json',
  'world-lostb.json',
  'world-lostc.json',
  'world-lostd.json',
  'surprise.json'
];

const PVP_MAPS = [
  'pvp-overworld1.json',
  'pvp-goodgrief.json',
  'pvp-l-0-1-2.json',
  'pvp-l-all.json',
  'pvp-snow.json'
];

// ───────────────────────── Utilidades ─────────────────────────
const num = (v, def = 0, min = -1e7, max = 1e7) =>
  (typeof v === 'number' && Number.isFinite(v)) ? Math.min(max, Math.max(min, v)) : def;
const int = (v, def = 0, min = -1e7, max = 1e7) => Math.trunc(num(v, def, min, max));
const bool = v => v === true;
const pick = arr => arr[Math.floor(Math.random() * arr.length)];
const cleanText = (s, max) =>
  String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, max);
const cleanColor = c => (typeof c === 'string' && /^#[0-9a-fA-F]{3,8}$/.test(c)) ? c : '#FFFFFF';
const log = (...a) => console.log(new Date().toISOString(), ...a);

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj));
}

// ───────────────────────── Estado ─────────────────────────
let nextPlayerId = 1;
const players = new Set();   // todos los sockets conectados (objetos Player)
const rooms = new Set();

class Room {
  constructor(mode) {
    this.mode = mode;                 // 'race' | 'pvp' | 'invade'
    this.status = 'lobby';            // 'lobby' | 'playing' | 'ended'
    this.members = new Set();
    this.createdAt = Date.now();
    this.nextPlace = 0;
    this.startedAt = 0;               // cuando se envió type 9
    this.startCount = 0;
    this.timers = [];
    rooms.add(this);
  }
  later(fn, ms) { const t = setTimeout(fn, ms); this.timers.push(t); return t; }
  broadcast(obj, except = null) {
    const msg = typeof obj === 'string' ? obj : JSON.stringify(obj);
    for (const m of this.members) if (m !== except) send(m.ws, msg);
  }
  add(p) { this.members.add(p); p.room = this; p.finished = false; p.dead = false; p.place = -1; }
  remove(p) {
    this.members.delete(p);
    if (p.room === this) p.room = null;
    if (this.members.size === 0) this.destroy();
    else if (this.status === 'playing') this.checkEnd();
  }
  destroy() {
    this.timers.forEach(clearTimeout);
    this.timers = [];
    rooms.delete(this);
  }

  // ── Lobby → partida ──
  tryStart() {
    if (this.status !== 'lobby') return;
    const n = this.members.size;
    const full = n >= CFG.maxPlayersPerRoom;
    const waited = Date.now() - this.createdAt >= CFG.lobbyWaitMs;
    if (n >= CFG.minPlayersToStart && (full || waited)) this.start();
  }
  start() {
    this.status = 'playing';
    this.startCount = this.members.size;
    const isPvp = this.mode === 'pvp';
    const msg = {
      type: 1,
      map: pick(isPvp ? PVP_MAPS : FEATURED_RACE_MAPS),
      classic: CFG.classicMode,
      lightning: false, mirror: false, gravity: false,
    };
    if (!isPvp && Math.random() < CFG.modifierChance) {
      msg[pick(['lightning', 'mirror', 'gravity'])] = true;
    }
    log(`Partida ${this.mode} iniciada: ${msg.map} (${this.startCount} jugadores)`);
    this.broadcast(msg);
    // El cliente espera type 9 para soltar a los jugadores.
    this.later(() => {
      if (this.status !== 'playing') return;
      this.startedAt = Date.now();
      this.broadcast({ type: 9 });
    }, CFG.countdownMs);
    this.later(() => this.end('timeout'), CFG.countdownMs + CFG.matchMaxMs);
  }

  // ── Resultados ──
  onPlayerState(p, s) {
    if (this.status !== 'playing' || !this.startedAt) return;
    if (this.mode === 'pvp') {
      if (s.died && !p.dead) { p.dead = true; this.checkEnd(); }
      return;
    }
    if (s.flagFinished && !p.finished) {
      p.finished = true;
      p.place = this.nextPlace++;
      send(p.ws, { type: 2, placing: p.place + 1 });
      if (p.place < 3) this.broadcast({ type: 8, place: p.place, nickname: p.nickname });
      if (p.place === 0 && this.startCount > 1) {
        this.later(() => this.end('grace'), CFG.endGraceMs);
      }
      this.checkEnd();
    }
  }
  checkEnd() {
    if (this.status !== 'playing') return;
    if (this.mode === 'pvp') {
      if (this.startCount < 2 || !this.startedAt) return;
      const alive = [...this.members].filter(m => !m.dead);
      if (alive.length <= 1) {
        const w = alive[0];
        if (w) {
          send(w.ws, { type: 2, placing: 1 });
          this.broadcast({ type: 8, place: 0, nickname: w.nickname });
        }
        this.later(() => this.end('winner'), 8000);
        this.status = 'ending';
      }
    } else if ([...this.members].every(m => m.finished)) {
      this.end('all-finished');
    }
  }
  end(reason) {
    if (this.status === 'ended') return;
    log(`Partida ${this.mode} terminada (${reason})`);
    this.status = 'ended';
    // Los jugadores quedan libres: el cliente vuelve a enviar type 4 al volver a jugar.
    for (const m of this.members) m.room = null;
    this.members.clear();
    this.destroy();
  }
}

function findRoom(mode) {
  for (const r of rooms) {
    if (r.mode === mode && r.status === 'lobby' && r.members.size < CFG.maxPlayersPerRoom) return r;
  }
  return new Room(mode);
}

class Player {
  constructor(ws, ip) {
    this.ws = ws;
    this.ip = ip;
    this.id = nextPlayerId++;
    this.nickname = 'MARIO';
    this.room = null;
    this.finished = false;
    this.dead = false;
    this.place = -1;
    this.alive = true;
    this.tokens = 300;
    this.lastRefill = Date.now();
    this.strikes = 0;
    this.lastChat = 0;
  }
  allow() { // token bucket: ~150 msg/s sostenidos, ráfaga 300
    const now = Date.now();
    this.tokens = Math.min(300, this.tokens + (now - this.lastRefill) * 0.15);
    this.lastRefill = now;
    if (this.tokens < 1) return false;
    this.tokens--;
    return true;
  }
}

// ───────────────────────── Manejo de mensajes ─────────────────────────
function sanitizeState(p, m) {
  const pos = (m.pos && typeof m.pos === 'object') ? m.pos : {};
  const fireballs = (Array.isArray(m.fireballs) ? m.fireballs : []).slice(0, 10).map(f => ({
    fbId: int(f && f.fbId), x: num(f && f.x), y: num(f && f.y),
    direction: int(f && f.direction, 1, -1, 1),
    world: int(f && f.world, 0, 0, 999), zone: int(f && f.zone, 0, 0, 999),
  }));
  const spawns = (Array.isArray(m.spawns) ? m.spawns : []).slice(0, 8).map(s => ({
    spawnType: int(s && s.spawnType, 0, 0, 99),
    x: num(s && s.x), y: num(s && s.y), destY: num(s && s.destY),
    slowHammer: bool(s && s.slowHammer),
    direction: int(s && s.direction, 1, -1, 1),
    world: int(s && s.world, 0, 0, 999), zone: int(s && s.zone, 0, 0, 999),
  }));
  return {
    type: 0,
    id: p.id,
    nickname: p.nickname,
    skin: int(m.skin, 0, 0, 999),
    animationState: int(m.animationState, 0, 0, 999),
    speedFactor: num(m.speedFactor, 1, -100, 100),
    direction: int(m.direction, -1, -1, 1),
    deltaTime: num(m.deltaTime, 0, 0, 1e12),
    pos: { x: num(pos.x), y: num(pos.y) },
    transformation: int(m.transformation, 0, 0, 20),
    world: int(m.world, 0, 0, 999),
    zone: int(m.zone, 0, 0, 999),
    flagFinished: bool(m.flagFinished),
    fireballs,
    starPower: bool(m.starPower),
    fireAnim: bool(m.fireAnim),
    died: bool(m.died),
    spawns,
    isGhost: bool(m.isGhost),
    ghostType: int(m.ghostType, 0, 0, 10),
    ghostAnimState: int(m.ghostAnimState, 0, 0, 999),
    ghostAnimSpeed: num(m.ghostAnimSpeed, 1, -100, 100),
    ghostDead: bool(m.ghostDead),
    frameOverride: bool(m.frameOverride),
    frameIndex: int(m.frameIndex, 0, 0, 9999),
    ghostly: bool(m.ghostly),
  };
}

const handlers = {
  // Unirse a una sala
  4(p, m) {
    if (p.room) p.room.remove(p);
    p.nickname = cleanText(m.nickname, 21) || 'MARIO';
    const mode = m.invadeMode === true ? 'invade' : (m.pvpMode === true ? 'pvp' : 'race');
    const room = findRoom(mode);
    room.add(p);
    log(`#${p.id} "${p.nickname}" -> sala ${mode} (${room.members.size})`);
    room.tryStart();
  },

  // Estado del jugador
  0(p, m) {
    const room = p.room;
    if (!room || room.status === 'ended') return;
    const state = sanitizeState(p, m);
    room.onPlayerState(p, state);
    room.broadcast(state, p);
  },

  // Eventos del mundo: solo se reenvían durante la partida
  5(p, m) {
    if (!p.room || p.room.status !== 'playing') return;
    p.room.broadcast({
      type: 5, event: int(m.event, -1, -1, 2), world: int(m.world, 0, 0, 999),
      zone: int(m.zone, 0, 0, 999), layer: int(m.layer, 0, 0, 99),
      x: int(m.x, 0, 0, 99999), y: int(m.y, 0, 0, 99999),
    }, p);
  },
  6(p, m) {
    if (!p.room || p.room.status !== 'playing') return;
    let data = m.data;
    if (data && typeof data === 'object') {
      data = {
        fromTop: bool(data.fromTop), stompDirection: int(data.stompDirection, 1, -1, 1),
        popped: bool(data.popped), popDir: int(data.popDir, 1, -1, 1),
        spawnIndex: int(data.spawnIndex, -1, -1, 99999),
      };
    } else data = int(data, 0, -1e6, 1e6);
    p.room.broadcast({
      type: 6, event: int(m.event, -1, -1, 4), data,
      mapIndex: int(m.mapIndex, -1, -1, 99999),
      mapSpawnerIndex: int(m.mapSpawnerIndex, -1, -1, 99999),
      spawnIndex: int(m.spawnIndex, -1, -1, 99999),
    }, p);
  },
  7(p, m) {
    if (!p.room || p.room.status !== 'playing') return;
    p.room.broadcast({
      type: 7, event: int(m.event, 0, 0, 9), world: int(m.world, 0, 0, 999),
      zone: int(m.zone, 0, 0, 999), x: num(m.x, 0, 0, 99999), y: num(m.y, 0, 0, 99999),
      state: null,
    }, p);
  },

  // Chat
  10(p, m) {
    if (!p.room) return;
    const now = Date.now();
    if (now - p.lastChat < 700) return;
    p.lastChat = now;
    const text = cleanText(m.text, CFG.chatMaxLen);
    if (!text) return;
    p.room.broadcast({
      type: 10, name: p.nickname + ': ', text,
      color: cleanColor(m.color), userId: String(p.id),
    }, p);
  },

  // Lista de mapas (el cliente la pide al entrar offline o con /add /remove)
  21(p) { send(p.ws, { type: 21, maps: [] }); },
};

function onMessage(p, raw, isBinary) {
  if (isBinary) return;
  if (!p.allow()) {
    if (++p.strikes > 50) p.ws.terminate();
    return;
  }
  let m;
  try { m = JSON.parse(raw.toString()); } catch { return; }
  if (!m || typeof m !== 'object' || typeof m.type !== 'number') return;
  const h = handlers[m.type];
  if (h) {
    try { h(p, m); } catch (e) { log('Error en handler', m.type, e); }
  }
}

// ───────────────────────── Servidor ─────────────────────────
const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, players: players.size, rooms: rooms.size }));
  }
  res.writeHead(404); res.end();
});

const wss = new WebSocketServer({
  server,
  maxPayload: 64 * 1024,
  perMessageDeflate: false,
  verifyClient: ({ origin }) =>
    CFG.allowedOrigins.length === 0 || CFG.allowedOrigins.includes(origin),
});

wss.on('connection', (ws, req) => {
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').toString().split(',')[0].trim();
  const p = new Player(ws, ip);
  players.add(p);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (data, isBinary) => onMessage(p, data, isBinary));
  ws.on('close', () => {
    players.delete(p);
    if (p.room) p.room.remove(p);
  });
  ws.on('error', () => {});
  log(`Conexión #${p.id} (${ip}) — total ${players.size}`);
});

// Contadores (type 3) cada segundo + arranque de lobbies
setInterval(() => {
  let race = 0, fight = 0;
  for (const r of rooms) {
    if (r.mode === 'pvp') fight += r.members.size; else race += r.members.size;
    r.tryStart();
  }
  const base = {
    type: 3,
    totalPlayerCount: players.size,
    totalRacePlayerCount: race,
    totalFightPlayerCount: fight,
    globalVersion: CFG.globalVersion,
  };
  for (const p of players) {
    const r = p.room;
    send(p.ws, JSON.stringify({
      ...base,
      lobbySize: r ? r.members.size : 0,
      matchPlayerCount: r && r.status === 'playing' ? r.members.size : 0,
    }));
  }
}, 1000);

// Latidos para limpiar conexiones muertas
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

server.listen(CFG.port, () => log(`Servidor Mario Royale escuchando en el puerto ${CFG.port}`));

process.on('SIGTERM', () => { wss.close(); server.close(() => process.exit(0)); });
