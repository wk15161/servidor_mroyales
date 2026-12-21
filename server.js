'use strict';

/**
 * Servidor multijugador para el cliente desofuscado de Mario Royale (v2).
 * Protocolo: JSON sobre WebSocket, optimizado para gastar poco ancho de banda.
 *
 * ─────────────────────────── Resumen de la v2 ───────────────────────────
 *  1. Estado de jugadores (lo que más tráfico generaba):
 *       - El cliente ya NO manda un objeto JSON de ~700 bytes por tick. Manda
 *         un arreglo compacto  [mascara, v1, v2, ...]  con SOLO los campos que
 *         cambiaron desde su último envío (ver tabla FIELDS más abajo).
 *       - El servidor NO reenvía cada paquete al instante. Acumula el estado
 *         más reciente de cada jugador y cada CFG.stateTickMs (50 ms) manda UN
 *         solo lote por receptor, con deltas calculados contra lo último que
 *         ESE receptor ya tiene (si se perdió algo, recibe el estado completo).
 *       - Solo recibe a un jugador quien está en su mismo mundo/zona (los demás
 *         no lo dibujan), y los muy lejanos se actualizan a menor frecuencia.
 *       - Salas grandes bajan solas su frecuencia de lote.
 *  2. Contadores (type 3): ya no se mandan cada segundo a todos; solo cuando
 *     cambia algo (más un latido cada 10 s). globalVersion solo ocasionalmente.
 *  3. Mapas: el servidor ya no conoce la lista. Los pide a PHP externo
 *     (MAPS_BASE_URL) con caché y varios respaldos.
 *  4. Eventos nuevos: 31 = un jugador salió de la sala, 32 = la sala terminó.
 *  5. /health muestra bytes enviados/recibidos para medir el consumo real.
 *
 * Cliente -> servidor                 Servidor -> cliente
 *   [mask, ...]  estado (delta)         [[id,mask,...],...] lote de estados
 *   4  unirse (nick, pvp, invade)       1  inicio de partida
 *   5  bloque                           2  posición final
 *   6  objeto/enemigo                   3  contadores
 *   7  creación                         5/6/7 eventos del mundo
 *   10 chat (GLOBAL: menú, lobby, juego) 8  podio
 *   21 lista de mapas                   9  termina cuenta atrás
 *   22 modo offline/crear nivel         (en ese modo SOLO se atiende chat 10,
 *      {offline:true|false}              lista de mapas 21 y el aviso 22)
 *                                       10 chat
 *                                       21 lista de mapas
 *                                       31 jugador salió  {type:31,id}
 *                                       32 sala terminada {type:32}
 *
 * Requiere Node 18+ (usa fetch global).
 */

const http = require('http');
const crypto = require('crypto');
const os = require('os');
const { WebSocketServer } = require('ws');

// ───────────────────────── Configuración ─────────────────────────

// true  = el host de mapas es InfinityFree (kesug.com, etc.) y tiene el reto
//         anti-bot AES: se resuelve y se envía la cookie __test.
// false = host normal, sin esa verificación: fetch directo.
// También se puede cambiar con la variable de entorno ACTIVAR_AES=1 / 0.
const activarAES = process.env.ACTIVAR_AES
  ? process.env.ACTIVAR_AES === '1'
  : true;

const CFG = {
  port: parseInt(process.env.PORT, 10) || 8080,
  globalVersion: process.env.GLOBAL_VERSION || 'a1cb92b4-8244-4653-9915-5264564cd19d',
  maxPlayersPerRoom: parseInt(process.env.MAX_PLAYERS, 10) || 50,

  // Mínimo obligatorio de jugadores.
  minPlayersToStart: Math.max(2, parseInt(process.env.MIN_PLAYERS, 10) || 2),

  // Espera configurable desde que entra el segundo jugador.
  lobbyWaitMs: parseInt(process.env.LOBBY_WAIT_MS, 10) || 30000,

  countdownMs: 10000,
  matchMaxMs: parseInt(process.env.MATCH_MAX_MS, 10) || 6 * 60 * 1000,
  endGraceMs: 45000,
  // Cuando ya no queda nadie con vida en una sala, espera este tiempo (ms) antes
  // de devolver a SUS jugadores al lobby (deja ver la animación de muerte).
  // 0 = al instante. Se puede cambiar con ALL_DEAD_DELAY_MS.
  allDeadDelayMs: Number.isFinite(parseInt(process.env.ALL_DEAD_DELAY_MS, 10))
    ? Math.max(0, parseInt(process.env.ALL_DEAD_DELAY_MS, 10))
    : 3000,
  classicMode: process.env.RUSH !== '1',
  modifierChance: 0.12,
  allowedOrigins: (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean),
  chatMaxLen: 120,

  // Contraseña para entrar a /info. Cámbiala aquí o con la variable de
  // entorno INFO_PASSWORD. Si queda vacía, /info queda bloqueado para todos.
  infoPassword: process.env.INFO_PASSWORD || 'idiotañ',

  // Intentos fallidos permitidos en /info antes de bloquear la IP un minuto.
  // También se puede cambiar con la variable de entorno INFO_MAX_INTENTOS.
  infoMaxIntentos: parseInt(process.env.INFO_MAX_INTENTOS, 10) || 3,

  // ── Red ──
  // Cada cuántos ms se envía el lote de estados a cada jugador.
  // 50 = 20 lotes/s. Súbelo (ej. 66 o 100) para gastar aún menos.
  stateTickMs: parseInt(process.env.STATE_TICK_MS, 10) || 50,
  // Jugadores a más de esta distancia horizontal (px) se actualizan menos.
  farDistance: parseInt(process.env.FAR_DISTANCE, 10) || 2500,
  // Los lejanos se mandan 1 de cada N lotes.
  farEveryTicks: Math.max(1, parseInt(process.env.FAR_EVERY_TICKS, 10) || 4),
  // Si un socket tiene más de esto sin enviar (conexión lenta) se omiten lotes.
  maxBufferedBytes: 512 * 1024,
  // Latido de contadores aunque no cambien (ms).
  countersKeepaliveMs: 10000,
  // Cada cuánto repetir globalVersion al mismo cliente (ms).
  versionRepeatMs: 5 * 60 * 1000,
  // Registro de tráfico en consola (ms). 0 = desactivado.
  bandwidthLogMs: parseInt(process.env.BW_LOG_MS, 10) || 5 * 60 * 1000,

  // ── Mapas externos (PHP) ──
  // ── API de cuentas (PHP en mroyales) ──
  // API_KEY debe ser igual a 'api_key' en configLogin.php del hosting.
  api: {
    baseUrl: (process.env.API_BASE_URL || 'https://mroyales.kesug.com/logic/api').replace(/\/+$/, ''),
    key: process.env.API_KEY || 'idiotañ',
    flushMs: parseInt(process.env.STATS_FLUSH_MS, 10) || 30000,
  },
  maps: {
    baseUrl: (process.env.MAPS_BASE_URL || 'https://mroyales.kesug.com/logic/').replace(/\/+$/, ''),
    // Clave opcional; se envía como ?key=... para que solo tu servidor use los PHP.
    token: process.env.MAPS_TOKEN || '',
    timeoutMs: parseInt(process.env.MAPS_TIMEOUT_MS, 10) || 3000,
    cacheMs: parseInt(process.env.MAPS_CACHE_MS, 10) || 10 * 60 * 1000,
  },
};

// ───────────────────────── Mapas (externos) ─────────────────────────
//
// Cada modo de juego usa una "categoría" del sitio externo.
//   race -> correr   (también las partidas donde entran invasores)
//   pvp  -> pvp
//   special -> especial (hoy NO lo usa ningún modo; queda listo para cuando
//                        se defina para qué sirven los mapas especiales)
//
// list   : PHP que devuelve la lista de mapas en JSON  (["a.json","b.json"])
// chosen : PHP que ELIGE el mapa y devuelve su nombre  ({"mapa":"a.json"})
// fallback: último recurso si el sitio externo no responde y no hay caché.
const MAP_ENDPOINTS = {
  race: {
    list: 'mapas_correr.php',
    chosen: 'mapa_elegido_correr.php',
    fallback: process.env.FALLBACK_MAP_RACE || 'world-1.json',
  },
  pvp: {
    list: 'mapas_pvp.php',
    chosen: 'mapa_elegido_pvp.php',
    fallback: process.env.FALLBACK_MAP_PVP || 'pvp-overworld1.json',
  },
  special: {
    list: 'mapas_especiales.php',
    chosen: 'mapa_elegido_especial.php',
    fallback: process.env.FALLBACK_MAP_SPECIAL || 'world-1.json',
  },
  // Lista COMPLETA de niveles: la usan los jugadores en modo offline (type 21).
  all: {
    list: 'mapas_todos.php',
    fallback: 'world-1.json',
  },
};

// El cliente carga "maps/" + nombre, así que solo se aceptan nombres seguros.
const MAP_NAME_RE = /^[A-Za-z0-9_\-.\[\]!() ]{1,80}$/;

const mapListCache = {};   // modo -> { at, list }
const lastGoodMap = {};    // modo -> último mapa válido recibido

function normalizeMapName(v) {
  if (typeof v !== 'string') return null;
  let s = v.trim();
  if (!s) return null;
  if (!/\.json$/i.test(s)) s += '.json';
  if (s.includes('..') || !MAP_NAME_RE.test(s)) return null;
  return s;
}

// Acepta {"mapa":"x.json"}, "x.json", ["x.json"], {"map":...}, texto plano...
function extractMapName(data) {
  if (typeof data === 'string') return normalizeMapName(data);

  if (Array.isArray(data)) {
    for (const item of data) {
      const n = extractMapName(item);
      if (n) return n;
    }
    return null;
  }

  if (data && typeof data === 'object') {
    for (const k of ['mapa', 'map', 'archivo', 'file', 'nombre', 'name', 'json']) {
      if (typeof data[k] === 'string') {
        const n = normalizeMapName(data[k]);
        if (n) return n;
      }
    }
  }

  return null;
}

// Acepta ["a.json",...], {"mapas":[...]}, [{"nombre":"a.json"},...]
function extractMapList(data) {
  let arr = data;

  if (!Array.isArray(arr) && arr && typeof arr === 'object') {
    for (const k of ['mapas', 'maps', 'lista', 'list', 'data']) {
      if (Array.isArray(arr[k])) {
        arr = arr[k];
        break;
      }
    }
  }

  if (!Array.isArray(arr)) return [];

  const out = [];

  for (const item of arr) {
    const n = extractMapName(item);
    if (n && !out.includes(n)) out.push(n);
  }

  return out;
}

// ───────────────────────── Anti-bot de InfinityFree (AES) ─────────────────────────
//
// Si activarAES es true, las peticiones a los PHP resuelven primero el reto
// de InfinityFree (var a/b/c = toNumbers("...")) y envían la cookie __test.
// Si es false, se hace un fetch normal (hosting sin esa verificación).
// La cookie calculada se guarda en memoria y se reutiliza; solo se vuelve a
// resolver el reto si el host la rechaza (vuelve a mostrar el desafío).

const RE_RETO = /toNumbers\("[0-9a-f]+"\)/;
let cookieAES = null;

function conParam(url, clave, valor) {
  return url + (url.includes('?') ? '&' : '?') + clave + '=' + valor;
}

// Equivale a slowAES.decrypt(c, 2, a, b) del JavaScript de la página.
function resolverCookieAES(html) {
  const sacar = (re) => {
    const m = html.match(re);
    if (!m) throw new Error('no se encontró en el desafío AES: ' + re);
    return m[1];
  };

  const a = sacar(/var a=toNumbers\("([0-9a-f]+)"\)/);
  const b = sacar(/b=toNumbers\("([0-9a-f]+)"\)/);
  const c = sacar(/c=toNumbers\("([0-9a-f]+)"\)/);

  const clave = Buffer.from(a, 'hex');
  const iv = Buffer.from(b, 'hex');
  const cifrado = Buffer.from(c, 'hex');

  const d = crypto.createDecipheriv(`aes-${clave.length * 8}-cbc`, clave, iv);
  d.setAutoPadding(false); // AES/CBC/NoPadding

  return Buffer.concat([d.update(cifrado), d.final()]).toString('hex');
}

// Una petición con su propio timeout. Devuelve { ok, status, text }.
async function pedir(url, extra = {}, redirect = 'follow', init = {}) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), CFG.maps.timeoutMs);

  try {
    const res = await fetch(url, {
      ...init,
      signal: ctrl.signal,
      redirect,
      headers: {
        'Accept': 'application/json, text/plain;q=0.8',
        'User-Agent': 'mroyale-server/2.0',
        ...extra
      }
    });

    const text = (await res.text()).replace(/^\uFEFF/, '').trim();

    return { ok: res.ok, status: res.status, text };
  } finally {
    clearTimeout(timer);
  }
}

async function pedirConAES(url, init = {}, cab = {}) {
  const ua = { 'User-Agent': 'Mozilla/5.0' };
  const conCookie = () => ({ ...ua, ...cab, Cookie: `__test=${cookieAES}` });

  // 1) Intentar con la cookie guardada.
  if (cookieAES) {
    const r = await pedir(conParam(url, 'i', '2'), conCookie(), 'manual', init);

    if (!RE_RETO.test(r.text)) return r;

    cookieAES = null; // caducó o fue rechazada: rehacer el reto
  }

  // 2) Pedir el desafío.
  const r1 = await pedir(conParam(url, 'i', '1'), ua, 'manual');

  if (!RE_RETO.test(r1.text)) return r1; // el host no puso reto esta vez

  // 3) Resolverlo y repetir la petición con la cookie.
  cookieAES = resolverCookieAES(r1.text);

  const r2 = await pedir(conParam(url, 'i', '2'), conCookie(), 'manual', init);

  if (RE_RETO.test(r2.text)) {
    cookieAES = null;
    throw new Error('el reto AES sigue apareciendo aun enviando la cookie __test');
  }

  return r2;
}

async function fetchJson(file) {
  let url = `${CFG.maps.baseUrl}/${file}`;

  if (CFG.maps.token) {
    url += `?key=${encodeURIComponent(CFG.maps.token)}`;
  }

  const r = activarAES ? await pedirConAES(url) : await pedir(url);

  if (!r.ok) throw new Error('HTTP ' + r.status);

  const text = r.text;

  if (text.startsWith('<')) {
    throw new Error(
      'la respuesta es HTML, no JSON (' +
      (activarAES
        ? 'revisa que la URL y el PHP sean correctos'
        : '¿protección anti-bot del hosting? prueba con activarAES = true') +
      ')'
    );
  }

  try {
    return JSON.parse(text);
  } catch {
    // Texto plano con solo el nombre del mapa.
    return text.slice(0, 200);
  }
}

// ───────────────────────── API de cuentas (PHP) ─────────────────────────
//
// Solo este servidor llama a la API, con la cabecera X-API-Key. Node NO valida
// los tokens de sesión: los reenvía y el PHP decide si son válidos.
async function apiPost(archivo, cuerpo) {
  const url = `${CFG.api.baseUrl}/${archivo}`;
  const cab = {
    'Content-Type': 'application/json',
    'X-API-Key': CFG.api.key
  };
  const init = { method: 'POST', body: JSON.stringify(cuerpo) };

  const r = activarAES
    ? await pedirConAES(url, init, cab)
    : await pedir(url, cab, 'follow', init);

  if (r.text.startsWith('<')) {
    throw new Error('la API devolvió HTML (revisa la URL o el anti-bot del hosting)');
  }

  let data = null;

  try {
    data = JSON.parse(r.text);
  } catch {
    throw new Error('la API no devolvió JSON');
  }

  return { ok: r.ok && !!data && data.ok === true, status: r.status, data: data || {} };
}

async function getMapList(mode) {
  const ep = MAP_ENDPOINTS[mode] || MAP_ENDPOINTS.race;
  const cached = mapListCache[mode];

  if (cached && Date.now() - cached.at < CFG.maps.cacheMs) {
    return cached.list;
  }

  try {
    const list = extractMapList(await fetchJson(ep.list));

    if (!list.length) throw new Error('lista vacía');

    mapListCache[mode] = { at: Date.now(), list };
    return list;
  } catch (e) {
    // Mejor una lista vieja que ninguna.
    if (cached) return cached.list;
    throw e;
  }
}

// Lista completa para el modo offline. Si varios la piden a la vez comparten
// una sola petición a mapas_todos.php (además de la caché de getMapList).
let allMapsInflight = null;

function getAllMaps() {
  if (!allMapsInflight) {
    allMapsInflight = getMapList('all').finally(() => {
      allMapsInflight = null;
    });
  }

  return allMapsInflight;
}

// Nunca lanza error: siempre devuelve algún mapa.
async function chooseMap(mode) {
  const ep = MAP_ENDPOINTS[mode] || MAP_ENDPOINTS.race;

  // 1) Que el sitio externo elija.
  try {
    const name = extractMapName(await fetchJson(ep.chosen));

    if (name) {
      lastGoodMap[mode] = name;
      return name;
    }

    throw new Error('respuesta sin nombre de mapa válido');
  } catch (e) {
    log(`Mapas[${mode}]: falló ${ep.chosen}: ${e.message}`);
  }

  // 2) Elegir al azar de la lista (caché o recién pedida).
  try {
    const name = pick(await getMapList(mode));
    lastGoodMap[mode] = name;
    return name;
  } catch (e) {
    log(`Mapas[${mode}]: falló ${ep.list}: ${e.message}`);
  }

  // 3) Último mapa que sí funcionó, 4) respaldo fijo.
  return lastGoodMap[mode] || normalizeMapName(ep.fallback) || 'world-1.json';
}

// ───────────────────────── Utilidades ─────────────────────────

// ───────────────────────── Estadísticas de cuenta ─────────────────────────
//
// Solo se guardan estadísticas de jugadores con sesión (token válido en el
// join). Se acumulan en memoria y cada CFG.api.flushMs, y al desconectarse, se
// envían a stats.php en un solo paquete.

const STAT_KEYS = [
  'monedas',
  'muertesJuego',
  'muertesLobby',
  'afectadasJuego',
  'afectadasLobby',
  'victoriasPvp',
  'victoriasRun'
];

const TOKEN_RE = /^[A-Za-z0-9_\-.]{20,600}$/;

// Suma `n` a una estadística pendiente del jugador (invitados: no hace nada).
function sumar(p, clave, n = 1) {
  if (!p.token) return;
  p.pend[clave] += n;
}

async function vaciarEstadisticas(p) {
  if (!CFG.api.key || !p.token || p.flushing) return;

  const enviar = {};
  let hay = false;

  for (const k of STAT_KEYS) {
    enviar[k] = p.pend[k];
    if (p.pend[k]) hay = true;
  }

  if (!hay) return;

  p.flushing = true;

  try {
    const r = await apiPost('stats.php', { token: p.token, ...enviar });

    if (r.ok) {
      // Se resta solo lo enviado: lo que llegó mientras tanto queda pendiente.
      for (const k of STAT_KEYS) p.pend[k] -= enviar[k];
    } else if (r.data.codigo === 'token' || r.data.codigo === 'deshabilitada') {
      // Sesión inválida o cuenta deshabilitada: se descarta lo pendiente.
      p.token = '';
      for (const k of STAT_KEYS) p.pend[k] = 0;
    } else {
      log(`Estadísticas #${p.id}: la API respondió ${r.status}`);
    }
  } catch (e) {
    log(`Estadísticas #${p.id}: ${e.message}`);
  } finally {
    p.flushing = false;
  }
}

setInterval(() => {
  for (const p of players) vaciarEstadisticas(p);
}, CFG.api.flushMs);

// Pisotón sobre un jugador remoto (spawn tipo 3): destY trae el id de la víctima.
// Se cuenta una vez por cada muerte de la víctima.
function registrarAfectado(p, idVictima) {
  if (p.invader || !p.room) return;

  let victima = null;

  for (const q of players) {
    if (q.id === idVictima) {
      victima = q;
      break;
    }
  }

  if (!victima || victima === p || victima.room !== p.room) return;

  if (victima.hitBy.get(p.id) === victima.deathSeq) return;

  victima.hitBy.set(p.id, victima.deathSeq);

  sumar(p, p.room.status === 'lobby' ? 'afectadasLobby' : 'afectadasJuego');
}

const num = (v, def = 0, min = -1e7, max = 1e7) =>
  (typeof v === 'number' && Number.isFinite(v))
    ? Math.min(max, Math.max(min, v))
    : def;

const int = (v, def = 0, min = -1e7, max = 1e7) =>
  Math.trunc(num(v, def, min, max));

const bool = v => v === true;
const pick = arr => arr[Math.floor(Math.random() * arr.length)];
const r1 = v => Math.round(v * 10) / 10;
const r2 = v => Math.round(v * 100) / 100;

const cleanText = (s, max) =>
  String(s == null ? '' : s)
    .replace(/[\u0000-\u001f\u007f<>]/g, '')
    .trim()
    .slice(0, max);

const cleanColor = c =>
  (typeof c === 'string' && /^#[0-9a-fA-F]{3,8}$/.test(c))
    ? c
    : '#FFFFFF';

const log = (...a) => console.log(new Date().toISOString(), ...a);

// Contadores de tráfico (para /health y el registro periódico).
const traffic = { bytesIn: 0, bytesOut: 0, msgsIn: 0, msgsOut: 0 };

// Envía un texto ya serializado.
function sendRaw(ws, str) {
  if (ws.readyState === 1) {
    traffic.bytesOut += Buffer.byteLength(str);
    traffic.msgsOut++;
    ws.send(str);
  }
}

function send(ws, obj) {
  sendRaw(ws, typeof obj === 'string' ? obj : JSON.stringify(obj));
}

// ───────────────────────── Campos del estado ─────────────────────────
//
// Mismo orden en cliente y servidor. Cada mensaje de estado es
//   [mascara, valor, valor, ...]
// y el bit i de la máscara indica que el campo i viene en el mensaje.
//
//  idx  campo             notas
//   0   skin
//   1   animationState
//   2   speedFactor       2 decimales
//   3   direction         -1, 0, 1
//   4   x                 1 decimal
//   5   y                 1 decimal
//   6   world
//   7   zone
//   8   flags             bit0 flagFinished, bit1 starPower, bit2 fireAnim,
//                         bit3 died, bit4 isGhost, bit5 ghostDead,
//                         bit6 frameOverride, bit7 ghostly
//   9   fireballs         [[fbId,x,y,dir,world,zone,animState],...]
//  10   ghostType
//  11   ghostAnimState
//  12   ghostAnimSpeed    2 decimales
//  13   frameIndex
//  14   spawns            EVENTOS de un solo uso (no se guardan en el estado)
//                         [[spawnType,x,y,destY,slow,dir,world,zone],...]
//  15   nickname          solo servidor -> cliente, en el estado completo
const STATE_FIELDS = 14;           // campos 0..13 son "estado persistente"
const BIT_SPAWNS = 1 << 14;
const BIT_NICK = 1 << 15;
const FLAG_FINISHED = 1;
const FLAG_DIED = 8;

function newFields() {
  return [0, 0, 1, -1, 0, 0, 0, 0, 0, '[]', 0, 0, 1, 0];
}

function cleanFireballs(v) {
  if (!Array.isArray(v)) return '[]';

  const out = [];

  for (const f of v.slice(0, 10)) {
    if (!Array.isArray(f)) continue;

    out.push([
      int(f[0]),
      r1(num(f[1])),
      r1(num(f[2])),
      int(f[3], 1, -1, 1),
      int(f[4], 0, 0, 999),
      int(f[5], 0, 0, 999),
      int(f[6], 0, 0, 99)
    ]);
  }

  return JSON.stringify(out);
}

function cleanSpawns(v) {
  if (!Array.isArray(v)) return [];

  const out = [];

  for (const s of v.slice(0, 8)) {
    if (!Array.isArray(s)) continue;

    out.push([
      int(s[0], 0, 0, 99),
      r1(num(s[1])),
      r1(num(s[2])),
      r1(num(s[3])),
      s[4] === 1 ? 1 : 0,
      int(s[5], 1, -1, 1),
      int(s[6], 0, 0, 999),
      int(s[7], 0, 0, 999)
    ]);
  }

  return out;
}

// Normaliza el valor `v` del campo `i` que mandó el cliente.
function cleanField(i, v) {
  switch (i) {
    case 0: return int(v, 0, 0, 999);
    case 1: return int(v, 0, 0, 999);
    case 2: return r2(num(v, 1, -100, 100));
    case 3: return int(v, -1, -1, 1);
    case 4: return r1(num(v));
    case 5: return r1(num(v));
    case 6: return int(v, 0, 0, 999);
    case 7: return int(v, 0, 0, 999);
    case 8: return int(v, 0, 0, 255);
    case 9: return cleanFireballs(v);
    case 10: return int(v, 0, 0, 10);
    case 11: return int(v, 0, 0, 999);
    case 12: return r2(num(v, 1, -100, 100));
    case 13: return int(v, 0, 0, 9999);
    default: return 0;
  }
}

// ───────────────────────── Estado ─────────────────────────

let nextPlayerId = 1;
let nextRoomId = 1;

const players = new Set();
const rooms = new Set();

const FULL = {}; // clave de caché para "estado completo"

class Room {
  constructor(mode) {
    this.id = nextRoomId++;
    this.mode = mode;
    this.map = null;
    this.status = 'lobby';
    this.members = new Set();
    this.createdAt = Date.now();
    this.nextPlace = 0;
    this.startedAt = 0;
    this.startCount = 0;
    this.timers = [];

    // Control de la espera del lobby.
    this.lobbyTimer = null;
    this.lobbyDeadline = 0;

    // Arranque asíncrono (espera el mapa externo).
    this.starting = false;
    this.mapPromise = null;

    this.tickN = 0;
    this.aliveCount = 0;
    this.mapMsg = null; // type 1 serializado, para invasores que entran con la partida en curso

    rooms.add(this);
  }

  // Jugadores que corren de verdad (los invasores no cuentan para iniciar,
  // terminar ni para los contadores de "corriendo").
  racers() {
    let n = 0;

    for (const m of this.members) {
      if (!m.invader) n++;
    }

    return n;
  }

  later(fn, ms) {
    const t = setTimeout(fn, ms);
    this.timers.push(t);
    return t;
  }

  broadcast(obj, except = null) {
    const msg = typeof obj === 'string' ? obj : JSON.stringify(obj);

    for (const m of this.members) {
      if (m !== except) sendRaw(m.ws, msg);
    }
  }

  add(p) {
    this.members.add(p);
    p.room = this;
    p.finished = false;
    p.dead = false;
    p.place = -1;

    // Estado de red limpio para esta sala.
    p.f = newFields();
    p.snap = null;
    p.dirty = false;
    p.diffCache = new Map();
    p.spawnsOut = [];
    p.known = new Map();

    scheduleCounters();
  }

  remove(p) {
    const wasMember = this.members.delete(p);

    if (p.room === this) {
      p.room = null;
    }

    if (wasMember) {
      // Avisar a los demás para que borren a este jugador (el cliente ya no
      // depende de un timeout por falta de paquetes).
      for (const m of this.members) {
        m.known.delete(p.id);
      }

      this.broadcast('{"type":31,"id":' + p.id + '}');
    }

    if (this.members.size === 0) {
      this.destroy();
    } else if (this.status === 'playing') {
      this.checkEnd();
    } else if (this.status === 'lobby') {
      // Si quedan menos de dos jugadores, cancelar la cuenta.
      this.tryStart();
    }

    scheduleCounters();
  }

  destroy() {
    if (this.lobbyTimer) {
      clearTimeout(this.lobbyTimer);
    }

    this.lobbyTimer = null;
    this.lobbyDeadline = 0;
    this.mapPromise = null;

    this.timers.forEach(clearTimeout);
    this.timers = [];

    rooms.delete(this);
  }

  // ───────────────────────── Lobby → partida ─────────────────────────

  tryStart() {
    if (this.status !== 'lobby' || this.starting) return;

    // Nunca iniciar con menos de dos jugadores.
    if (this.racers() < CFG.minPlayersToStart) {
      if (this.lobbyTimer) {
        clearTimeout(this.lobbyTimer);
      }

      this.lobbyTimer = null;
      this.lobbyDeadline = 0;
      this.mapPromise = null;

      return;
    }

    // Ya existe una cuenta regresiva.
    // Los jugadores adicionales no reinician la espera.
    if (this.lobbyTimer) return;

    this.lobbyDeadline = Date.now() + CFG.lobbyWaitMs;

    // Pedir el mapa al sitio externo YA, mientras corre la cuenta, para que
    // al iniciar la partida no haya que esperar la respuesta.
    this.mapPromise = chooseMap(this.mode);

    log(
      `Lobby ${this.mode}: ${this.members.size} jugadores; ` +
      `inicio en ${Math.ceil(CFG.lobbyWaitMs / 1000)} segundos`
    );

    this.lobbyTimer = setTimeout(() => {
      this.lobbyTimer = null;
      this.lobbyDeadline = 0;

      if (this.status !== 'lobby') return;

      // Comprobar nuevamente el mínimo antes de iniciar.
      if (this.racers() < CFG.minPlayersToStart) {
        this.mapPromise = null;
        return;
      }

      this.start();

    }, CFG.lobbyWaitMs);
  }

  async start() {
    if (this.status !== 'lobby' || this.starting) return;

    if (this.racers() < CFG.minPlayersToStart) {
      return;
    }

    if (this.lobbyTimer) {
      clearTimeout(this.lobbyTimer);
    }

    this.lobbyTimer = null;
    this.lobbyDeadline = 0;

    // Resolver el mapa (normalmente ya está listo).
    this.starting = true;

    const isPvp = this.mode === 'pvp';
    const isHell = this.mode === 'hell';
    let map;

    try {
      map = await (this.mapPromise || chooseMap(this.mode));
    } catch {
      map = null;
    }

    this.mapPromise = null;
    this.starting = false;

    if (!map) {
      map = (MAP_ENDPOINTS[this.mode] || MAP_ENDPOINTS.race).fallback;
    }

    // Mientras se esperaba el mapa pudo cambiar la sala.
    if (this.status !== 'lobby') return;

    if (this.racers() < CFG.minPlayersToStart) {
      this.tryStart();
      return;
    }

    this.status = 'playing';
    this.startCount = this.racers();

    // Reiniciar el estado de cada participante al comenzar esta partida.
    for (const m of this.members) {
      m.dead = false;
      m.finished = false;
      m.place = -1;
    }

    // Infierno: classic invertido (el jugador reaparece en su último punto),
    // sin modificadores. Las vidas no se descuentan (lo aplica el cliente con hell).
    const msg = {
      type: 1,
      map,
      classic: isHell ? !CFG.classicMode : CFG.classicMode,
      lightning: false,
      mirror: false,
      gravity: false,
      hell: isHell
    };

    if (!isPvp && !isHell && Math.random() < CFG.modifierChance) {
      msg[pick(['lightning', 'mirror', 'gravity'])] = true;
    }

    log(
      `Partida ${this.mode} iniciada: ${msg.map} ` +
      `(${this.startCount} jugadores)`
    );

    this.map = msg.map;
    this.mapMsg = JSON.stringify(msg);
    this.broadcast(this.mapMsg);
    scheduleCounters();

    // El cliente espera type 9 para comenzar.
    this.later(() => {
      if (this.status !== 'playing') return;

      this.startedAt = Date.now();
      this.broadcast({ type: 9 });

    }, CFG.countdownMs);

    this.later(
      () => this.end('timeout'),
      CFG.countdownMs + CFG.matchMaxMs
    );
  }

  // ───────────────────────── Resultados ─────────────────────────

  onPlayerState(p, s) {
    // Los invasores no compiten: no mueren, no llegan a la meta, no puntúan.
    if (p.invader) return;

    if (this.status !== 'playing' || !this.startedAt) return;

    // La muerte se registra para todos los modos y queda guardada.
    if (s.died && !p.dead && this.mode !== 'hell') {
      p.dead = true;
      this.checkEnd();
    }

    if (this.mode === 'pvp') {
      return;
    }

    if (s.flagFinished && !p.finished) {
      p.finished = true;
      p.place = this.nextPlace++;
      if (p.place === 0) sumar(p, 'victoriasRun');

      send(p.ws, {
        type: 2,
        placing: p.place + 1
      });

      if (p.place < 3) {
        this.broadcast({
          type: 8,
          place: p.place,
          nickname: p.nickname
        });
      }

      if (p.place === 0 && this.startCount > 1) {
        this.later(
          () => this.end('grace'),
          CFG.endGraceMs
        );
      }

      this.checkEnd();
    }
  }

  // Pasa ESTA sala a 'ending' y, pasado ms, la termina (todos sus jugadores
  // reciben type 32 y vuelven al lobby). No toca a ninguna otra sala.
  finishSoon(reason, ms) {
    if (this.status !== 'playing') return;

    this.status = 'ending';

    if (ms > 0) {
      this.later(() => this.end(reason), ms);
      scheduleCounters();
    } else {
      this.end(reason);
    }
  }

  checkEnd() {
    if (this.status !== 'playing') return;

    // ── PVP: termina cuando queda 1 vivo o ninguno ──
    if (this.mode === 'pvp') {
      if (this.startCount < 2 || !this.startedAt) return;

      const alive = [...this.members].filter(m => !m.dead && !m.invader);

      if (alive.length <= 1) {
        const w = alive[0];

        if (w) {
          sumar(w, 'victoriasPvp');
          send(w.ws, {
            type: 2,
            placing: 1
          });

          this.broadcast({
            type: 8,
            place: 0,
            nickname: w.nickname
          });
        }

        // Con ganador se deja ver el podio; si murieron todos, vuelta rápida.
        this.finishSoon(
          w ? 'winner' : 'all-dead',
          w ? 8000 : CFG.allDeadDelayMs
        );
      }

      return;
    }

    // ── Correr (e invasores que van dentro de la sala de correr) ──
    const racers = [...this.members].filter(m => !m.invader);

    if (racers.length === 0) {
      // Solo quedan invasores: no hay nadie a quien estorbar.
      this.end('no-racers');
    } else if (racers.every(m => m.finished)) {
      this.end('all-finished');
    } else if (racers.every(m => m.dead || m.finished)) {
      // Nadie sigue con vida en carrera: todos murieron (o murieron los que
      // no llegaron a la meta). Los invasores también vuelven al lobby.
      this.finishSoon(
        racers.some(m => m.finished) ? 'all-done' : 'all-dead',
        CFG.allDeadDelayMs
      );
    }
  }

  end(reason) {
    if (this.status === 'ended') return;

    log(`Partida ${this.mode} terminada (${reason})`);

    this.status = 'ended';

    // Avisar: el cliente deja de enviar su estado hasta volver a unirse.
    this.broadcast('{"type":32}');

    // Liberar jugadores.
    // El cliente enviará type 4 para volver a unirse.
    for (const m of this.members) {
      m.room = null;
    }

    this.members.clear();
    this.destroy();
    scheduleCounters();
  }

  // ───────────────────────── Lotes de estado ─────────────────────────

  // Frecuencia de lote según el tamaño de la sala.
  stateDivisor() {
    const n = this.members.size;
    return n > 40 ? 3 : (n > 20 ? 2 : 1);
  }

  flushStates() {
    if (this.members.size < 2) {
      // Nadie a quien enviar; solo descartar lo pendiente.
      for (const s of this.members) {
        s.spawnsOut = [];
        if (s.dirty) {
          s.snap = s.f.slice();
          s.diffCache = new Map();
          s.dirty = false;
        }
      }

      return;
    }

    this.tickN++;

    if (this.tickN % this.stateDivisor() !== 0) return;

    const members = [...this.members];
    let any = false;

    // 1) Congelar una "foto" del estado de cada jugador que cambió.
    for (const s of members) {
      if (s.dirty) {
        s.snap = s.f.slice();
        s.diffCache = new Map();
        s.dirty = false;
        any = true;
      }

      s.spawnsJson = s.spawnsOut.length ? JSON.stringify(s.spawnsOut) : '';

      if (s.spawnsJson) any = true;
    }

    if (!any) return;

    // 2) Un lote por receptor.
    for (const r of members) {
      const rs = r.snap;
      const entries = [];
      const commits = [];

      for (const s of members) {
        if (s === r || !s.snap) continue;

        const known = r.known.get(s.id);
        const snap = s.snap;
        let needState = known !== snap;

        if (needState && rs) {
          const sameNow = snap[6] === rs[6] && snap[7] === rs[7];
          const wasSame = known && known[6] === rs[6] && known[7] === rs[7];

          if (!sameNow && !wasSame) {
            // Otro mundo/zona: el receptor no lo dibuja.
            needState = false;
          } else if (sameNow && wasSame) {
            // Muy lejos: actualizar con menos frecuencia.
            if (
              Math.abs(snap[4] - rs[4]) > CFG.farDistance &&
              this.tickN % CFG.farEveryTicks !== 0
            ) {
              needState = false;
            }
          }
        }

        const hasSpawns = s.spawnsJson !== '' && (needState || known);

        if (!needState && !hasSpawns) continue;

        let d = { mask: 0, vals: '' };

        if (needState) {
          const key = known || FULL;

          d = s.diffCache.get(key);

          if (!d) {
            let mask = 0;
            const vals = [];

            for (let i = 0; i < STATE_FIELDS; i++) {
              if (!known || snap[i] !== known[i]) {
                mask |= 1 << i;
                vals.push(snap[i]);
              }
            }

            d = { mask, vals: vals.join(',') };
            s.diffCache.set(key, d);
          }
        }

        let mask = d.mask;
        let out = d.vals;

        if (hasSpawns) {
          mask |= BIT_SPAWNS;
          out += (out ? ',' : '') + s.spawnsJson;
        }

        if (needState && !known) {
          mask |= BIT_NICK;
          out += (out ? ',' : '') + s.nickJson;
        }

        entries.push('[' + s.id + ',' + mask + (out ? ',' + out : '') + ']');

        if (needState) commits.push(s, snap);
      }

      if (!entries.length) continue;

      // Conexión lenta: omitir el lote (no se confirma nada, así el próximo
      // lote vuelve a calcular el delta correcto).
      if (r.ws.bufferedAmount > CFG.maxBufferedBytes) continue;

      sendRaw(r.ws, '[' + entries.join(',') + ']');

      for (let i = 0; i < commits.length; i += 2) {
        r.known.set(commits[i].id, commits[i + 1]);
      }
    }

    for (const s of members) {
      s.spawnsOut = [];
    }
  }
}

// ───────────────────────── Buscar sala ─────────────────────────

function findRoom(mode) {
  for (const r of rooms) {
    if (
      r.mode === mode &&
      r.status === 'lobby' &&
      r.members.size < CFG.maxPlayersPerRoom
    ) {
      return r;
    }
  }

  return new Room(mode);
}

// Los invasores entran a una sala de carrera: prefieren una partida en curso
// con corredores; si no hay, esperan en un lobby de carrera.
function findInvadeRoom() {
  let lobby = null;

  for (const r of rooms) {
    if (r.mode !== 'race' || r.members.size >= CFG.maxPlayersPerRoom) continue;

    if (r.status === 'playing' && r.racers() > 0) return r;

    if (r.status === 'lobby' && !lobby) lobby = r;
  }

  return lobby || new Room('race');
}

// ───────────────────────── Jugadores ─────────────────────────

class Player {
  constructor(ws, ip) {
    this.ws = ws;
    this.ip = ip;
    this.id = nextPlayerId++;
    this.nickname = 'MARIO';
    this.nickJson = '"MARIO"';
    this.invader = false;
    this.room = null;
    this.finished = false;
    this.dead = false;
    this.place = -1;
    this.alive = true;

    // Modo offline / crear nivel: sigue conectado (para el chat y la lista de
    // mapas) pero NO está en ninguna sala y no recibe ni manda nada más.
    this.offline = false;
    this.tokens = 300;
    this.lastRefill = Date.now();
    this.strikes = 0;
    this.lastChat = 0;

    // Cuenta (solo si envió un token válido al unirse).
    this.token = '';
    this.pend = {
      monedas: 0, muertesJuego: 0, muertesLobby: 0,
      afectadasJuego: 0, afectadasLobby: 0,
      victoriasPvp: 0, victoriasRun: 0
    };
    this.flushing = false;
    this.deathSeq = 0;
    this.hitBy = new Map();

    // Estado de red.
    this.f = newFields();
    this.snap = null;
    this.dirty = false;
    this.diffCache = new Map();
    this.spawnsOut = [];
    this.spawnsJson = '';
    this.known = new Map();

    // Contadores (type 3).
    this.lastCountersKey = '';
    this.lastCountersAt = 0;
    this.versionSentAt = 0;
  }

  setNickname(n) {
    this.nickname = n;
    this.nickJson = JSON.stringify(n);
  }

  allow() {
    const now = Date.now();

    this.tokens = Math.min(
      300,
      this.tokens + (now - this.lastRefill) * 0.15
    );

    this.lastRefill = now;

    if (this.tokens < 1) return false;

    this.tokens--;
    return true;
  }
}

// ───────────────────────── Estado del jugador (delta) ─────────────────────────

function applyStateFrame(p, m) {
  const room = p.room;

  if (!room || room.status === 'ended') return;

  const mask = int(m[0], 0, 0, 0xFFFF);

  if (!mask) return;

  let k = 1;
  let changed = false;

  for (let i = 0; i <= 14; i++) {
    if (!(mask & (1 << i))) continue;

    const v = m[k++];

    if (i === 14) {
      // Eventos de un solo uso; se reenvían una vez y no se guardan.
      for (const s of cleanSpawns(v)) {
        // Tipo 3 = pisotón sobre un fantasma; destY es el id del jugador pisado.
        if (s[0] === 3) registrarAfectado(p, s[3]);

        if (p.spawnsOut.length < 16) p.spawnsOut.push(s);
      }

      continue;
    }

    const clean = cleanField(i, v);

    if (p.f[i] !== clean) {
      p.f[i] = clean;
      changed = true;
    }
  }

  if (changed) p.dirty = true;

  const flags = p.f[8];

  room.onPlayerState(p, {
    died: (flags & FLAG_DIED) !== 0,
    flagFinished: (flags & FLAG_FINISHED) !== 0
  });
}

// ───────────────────────── Mensajes ─────────────────────────

// Mensajes que se aceptan de un jugador en modo offline / crear nivel.
const OFFLINE_ALLOWED = new Set([4, 10, 21, 22]);

function setOffline(p, on) {
  if (p.offline === on) return;

  p.offline = on;

  if (on && p.room) {
    // Por si acaso seguía en una sala: sale de ella.
    p.room.remove(p);
  }

  // Al volver al modo normal se le mandan de nuevo los contadores.
  p.lastCountersKey = '';
  p.lastCountersAt = 0;

  log(`#${p.id} ${on ? 'entra al' : 'sale del'} modo offline/crear nivel`);

  scheduleCounters();
}

const handlers = {

  // Unirse o regresar al lobby.
  4(p, m) {
    // Quien se une a una sala ya no está en modo offline.
    setOffline(p, false);

    const previousRoom = p.room;

    if (previousRoom) {
      log(
        `#${p.id} sale de sala ${previousRoom.mode} ` +
        `(${previousRoom.status}) para volver a unirse`
      );

      previousRoom.remove(p);
    }

    p.setNickname(cleanText(m.nickname, 21) || 'MARIO');

    p.token = typeof m.token === 'string' && TOKEN_RE.test(m.token) ? m.token : '';

    // Invasión = rol dentro de una sala de carrera, no un modo aparte.
    p.invader = m.invadeMode === true && m.pvpMode !== true;

    const hell = m.hellMode === true && !p.invader && m.pvpMode !== true;
    const mode = m.pvpMode === true ? 'pvp' : (hell ? 'hell' : 'race');

    const room = p.invader ? findInvadeRoom() : findRoom(mode);

    room.add(p);

    log(
      `#${p.id} "${p.nickname}"${p.invader ? ' (invasor)' : ''} -> sala ${mode} ` +
      `(${room.members.size})`
    );

    // Invasor que entra con la partida ya en marcha: darle el mapa y el inicio.
    if (p.invader && room.status === 'playing' && room.mapMsg) {
      sendRaw(p.ws, room.mapMsg);

      if (room.startedAt) send(p.ws, { type: 9 });
    }

    room.tryStart();
  },

  // Bloques.
  5(p, m) {
    if (!p.room || p.room.status !== 'playing') return;

    p.room.broadcast({
      type: 5,
      event: int(m.event, -1, -1, 2),
      world: int(m.world, 0, 0, 999),
      zone: int(m.zone, 0, 0, 999),
      layer: int(m.layer, 0, 0, 99),
      x: int(m.x, 0, 0, 99999),
      y: int(m.y, 0, 0, 99999)
    }, p);
  },

  // Objetos y enemigos.
  6(p, m) {
    if (!p.room || p.room.status !== 'playing') return;

    let data = m.data;

    if (data && typeof data === 'object') {
      data = {
        fromTop: bool(data.fromTop),
        stompDirection: int(data.stompDirection, 1, -1, 1),
        popped: bool(data.popped),
        popDir: int(data.popDir, 1, -1, 1),
        spawnIndex: int(data.spawnIndex, -1, -1, 99999)
      };
    } else {
      data = int(data, 0, -1e6, 1e6);
    }

    p.room.broadcast({
      type: 6,
      event: int(m.event, -1, -1, 4),
      data,
      mapIndex: int(m.mapIndex, -1, -1, 99999),
      mapSpawnerIndex: int(m.mapSpawnerIndex, -1, -1, 99999),
      spawnIndex: int(m.spawnIndex, -1, -1, 99999)
    }, p);
  },

  // Creación de objetos.
  7(p, m) {
    if (!p.room || p.room.status !== 'playing') return;

    p.room.broadcast({
      type: 7,
      event: int(m.event, 0, 0, 9),
      world: int(m.world, 0, 0, 999),
      zone: int(m.zone, 0, 0, 999),
      x: num(m.x, 0, 0, 99999),
      y: num(m.y, 0, 0, 99999),
      state: null
    }, p);
  },

  // Chat.
  // Es GLOBAL: lo ven todos los conectados (menú principal, lobby y partida).
  10(p, m) {
    const now = Date.now();

    if (now - p.lastChat < 700) return;

    p.lastChat = now;

    const text = cleanText(m.text, CFG.chatMaxLen);

    if (!text) return;

    // En sala se usa el nick registrado al unirse; en el menú, el que
    // manda el cliente en el propio mensaje.
    const nick = p.room
      ? p.nickname
      : (cleanText(m.name, 21) || p.nickname);

    // Se serializa UNA vez y se reparte a todos.
    const msg = JSON.stringify({
      type: 10,
      name: nick + ': ',
      text,
      color: cleanColor(m.color),
      userId: String(p.id)
    });

    for (const other of players) {
      if (other !== p) sendRaw(other.ws, msg);
    }
  },

  // Lista de mapas. Solo los jugadores en modo offline reciben la lista
  // COMPLETA (mapas_todos.php); al resto se le responde vacío.
  21(p) {
    if (!p.offline) {
      send(p.ws, { type: 21, maps: [] });
      return;
    }

    getAllMaps()
      .then((list) => {
        if (!p.offline) return; // ya salió del modo offline: no mandarle nada
        send(p.ws, { type: 21, maps: list.slice(0, 1000) });
      })
      .catch((e) => {
        log(`Mapas[all]: falló ${MAP_ENDPOINTS.all.list}: ${e.message}`);
        if (p.offline) send(p.ws, { type: 21, maps: [] });
      });
  },

  // El cliente avisa que entra (o sale) del modo offline / crear nivel.
  // Monedas recogidas por el jugador (suman al total de su cuenta).
  12(p, m) {
    if (p.invader) return;
    sumar(p, 'monedas', int(m.coins, 0, 0, 50));
  },

  // El cliente avisa que SU jugador murió (cuenta como muerte de lobby o de juego).
  13(p) {
    if (!p.room) return;

    p.deathSeq++;

    if (p.invader) return;

    if (p.room.status === 'lobby') {
      sumar(p, 'muertesLobby');
    } else if (p.room.status === 'playing' || p.room.status === 'ending') {
      sumar(p, 'muertesJuego');
    }
  },

  22(p, m) {
    setOffline(p, m.offline === true);
  }
};

// ───────────────────────── Procesamiento ─────────────────────────

function onMessage(p, raw, isBinary) {
  if (isBinary) return;

  traffic.bytesIn += raw.length;
  traffic.msgsIn++;

  if (!p.allow()) {
    if (++p.strikes > 50) {
      p.ws.terminate();
    }

    return;
  }

  let m;

  try {
    m = JSON.parse(raw.toString());
  } catch {
    return;
  }

  // Modo offline / crear nivel: solo chat, lista de mapas, aviso de modo y
  // (volver a) unirse. Todo lo demás se descarta sin procesarlo.
  if (p.offline) {
    if (
      Array.isArray(m) ||
      !m ||
      typeof m.type !== 'number' ||
      !OFFLINE_ALLOWED.has(m.type)
    ) {
      return;
    }
  }

  // Estado del jugador en formato compacto.
  if (Array.isArray(m)) {
    try {
      applyStateFrame(p, m);
    } catch (e) {
      log('Error en estado', e);
    }

    return;
  }

  if (!m || typeof m !== 'object' || typeof m.type !== 'number') {
    return;
  }

  const h = handlers[m.type];

  if (h) {
    try {
      h(p, m);
    } catch (e) {
      log('Error en handler', m.type, e);
    }
  }
}

// ───────────────────────── Servidor HTTP ─────────────────────────

// ───────────────────────── /info (panel legible en español) ─────────────────────────

const iniciadoEn = Date.now();

// CPU del proceso: se muestrea cada 5 s (100% = un núcleo completo).
const cpuMuestra = { t: process.hrtime.bigint(), u: process.cpuUsage(), pct: 0 };

setInterval(() => {
  const t = process.hrtime.bigint();
  const u = process.cpuUsage();
  const dt = Number(t - cpuMuestra.t) / 1000; // µs
  const dc = (u.user - cpuMuestra.u.user) + (u.system - cpuMuestra.u.system);

  cpuMuestra.pct = dt > 0 ? (dc / dt) * 100 : 0;
  cpuMuestra.t = t;
  cpuMuestra.u = u;
}, 5000).unref();

const mb = v => +(v / 1048576).toFixed(1);

// Comparación de contraseña sin filtrar información por tiempo.
function claveValida(dada) {
  const esperada = CFG.infoPassword;

  if (!esperada || typeof dada !== 'string') return false;

  const a = crypto.createHash('sha256').update(dada).digest();
  const b = crypto.createHash('sha256').update(esperada).digest();

  return crypto.timingSafeEqual(a, b);
}

// Límite de intentos fallidos por IP cada minuto (CFG.infoMaxIntentos).
const intentosInfo = new Map(); // ip -> { n, desde }

function ipDe(req) {
  return (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '')
    .toString().split(',')[0].trim();
}

function bloqueadoInfo(ip) {
  const r = intentosInfo.get(ip);

  if (!r) return false;

  if (Date.now() - r.desde > 60000) {
    intentosInfo.delete(ip);
    return false;
  }

  return r.n >= CFG.infoMaxIntentos;
}

function falloInfo(ip) {
  const r = intentosInfo.get(ip);

  if (!r || Date.now() - r.desde > 60000) {
    intentosInfo.set(ip, { n: 1, desde: Date.now() });
  } else {
    r.n++;
  }
}

const ESTADO_SALA = {
  lobby: 'esperando',
  playing: 'jugando',
  ending: 'terminando'
};

function tiempo(seg) {
  seg = Math.floor(seg);
  const h = Math.floor(seg / 3600);
  const m = Math.floor((seg % 3600) / 60);
  const s = seg % 60;
  return `${h}h ${m}m ${s}s`;
}

async function mapasInfo() {
  const pares = [['correr', 'race'], ['pvp', 'pvp']];

  const res = await Promise.all(pares.map(async ([clave, modo]) => {
    try {
      const lista = await getMapList(modo);
      return [clave, { total: lista.length, lista }];
    } catch (e) {
      return [clave, { total: 0, lista: [], error: e.message }];
    }
  }));

  return Object.fromEntries(res);
}

async function construirInfo() {
  const ahora = Date.now();

  const conteo = {
    menu_principal: 0,
    creando_nivel_offline: 0,
    en_lobby: { correr: 0, invasion: 0, pvp: 0 },
    en_partida: { correr: 0, invasion: 0, pvp: 0 }
  };

  const jugadores = [];

  for (const p of players) {
    let donde;

    if (p.offline) {
      conteo.creando_nivel_offline++;
      donde = 'offline / crear nivel';
    } else if (!p.room) {
      conteo.menu_principal++;
      donde = 'menú principal';
    } else {
      const r = p.room;
      const rol = r.mode === 'pvp' ? 'pvp' : (p.invader ? 'invasion' : 'correr');
      const enPartida = r.status === 'playing' || r.status === 'ending';

      conteo[enPartida ? 'en_partida' : 'en_lobby'][rol]++;
      donde = `${enPartida ? 'partida' : 'lobby'} de ${rol}`;
    }

    jugadores.push({
      id: p.id,
      nombre: p.nickname,
      ubicacion: donde,
      sala: p.room ? p.room.id : null,
      vivo: p.room && p.room.status !== 'lobby' ? !p.dead : null
    });
  }

  const salas = [];

  for (const r of rooms) {
    let corredores = 0;
    let invasores = 0;

    for (const m of r.members) {
      if (m.invader) invasores++; else corredores++;
    }

    salas.push({
      id: r.id,
      modo: r.mode === 'pvp' ? 'pvp' : (r.mode === 'hell' ? 'infierno' : 'correr'),
      estado: ESTADO_SALA[r.status] || r.status,
      mapa: r.map,
      jugadores: r.mode === 'pvp' ? r.members.size : corredores,
      invasores,
      nombres: [...r.members].map(m => m.nickname + (m.invader ? ' (invasor)' : '')),
      segundos_para_iniciar: r.lobbyDeadline
        ? Math.max(0, Math.ceil((r.lobbyDeadline - ahora) / 1000))
        : null,
      segundos_de_partida: r.startedAt
        ? Math.floor((ahora - r.startedAt) / 1000)
        : null
    });
  }

  const mem = process.memoryUsage();
  const total = os.totalmem();
  const libre = os.freemem();

  return {
    servidor: {
      activo_desde: tiempo((ahora - iniciadoEn) / 1000),
      puerto: CFG.port,
      node: process.version
    },
    jugadores: {
      conectados: players.size,
      ...conteo,
      lista: jugadores
    },
    salas: {
      activas: salas.length,
      lista: salas
    },
    mapas: await mapasInfo(),
    recursos: {
      cpu: {
        servidor_pct: +cpuMuestra.pct.toFixed(1),
        nota: '100% = un núcleo completo',
        nucleos: os.cpus().length,
        carga_sistema_1m: +os.loadavg()[0].toFixed(2)
      },
      ram: {
        servidor_mb: mb(mem.rss),
        heap_usado_mb: mb(mem.heapUsed),
        sistema_total_mb: mb(total),
        sistema_libre_mb: mb(libre),
        sistema_usado_pct: +(((total - libre) / total) * 100).toFixed(1)
      }
    },
    trafico: {
      recibido_mb: mb(traffic.bytesIn),
      enviado_mb: mb(traffic.bytesOut),
      mensajes_recibidos: traffic.msgsIn,
      mensajes_enviados: traffic.msgsOut
    }
  };
}

const server = http.createServer((req, res) => {
  const ruta = (req.url || '').split('?')[0];

  if (ruta === '/info') {
    const ip = ipDe(req);
    const json = { 'Content-Type': 'application/json; charset=utf-8' };

    if (bloqueadoInfo(ip)) {
      res.writeHead(429, json);
      return res.end(JSON.stringify({ error: 'demasiados intentos, espera un minuto' }));
    }

    // La contraseña va en ?clave=... o en la cabecera x-info-clave.
    let dada = req.headers['x-info-clave'];

    if (typeof dada !== 'string') {
      try {
        dada = new URL(req.url, 'http://x').searchParams.get('clave') || '';
      } catch {
        dada = '';
      }
    }

    if (!claveValida(dada)) {
      falloInfo(ip);
      res.writeHead(403, json);
      return res.end(JSON.stringify({ error: 'acceso denegado' }));
    }

    construirInfo()
      .then((d) => {
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify(d, null, 2));
      })
      .catch((e) => {
        res.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ error: e.message }));
      });
    return;
  }

  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, {
      'Content-Type': 'application/json'
    });

    let offlineCount = 0;

    for (const pl of players) {
      if (pl.offline) offlineCount++;
    }

    return res.end(JSON.stringify({
      ok: true,
      players: players.size,
      offline: offlineCount,
      rooms: rooms.size,
      traffic: {
        mbIn: +(traffic.bytesIn / 1048576).toFixed(3),
        mbOut: +(traffic.bytesOut / 1048576).toFixed(3),
        msgsIn: traffic.msgsIn,
        msgsOut: traffic.msgsOut
      }
    }));
  }

  res.writeHead(404);
  res.end();
});

// ───────────────────────── WebSocket ─────────────────────────

const wss = new WebSocketServer({
  server,
  maxPayload: 64 * 1024,
  perMessageDeflate: false,

  verifyClient: ({ origin }) =>
    CFG.allowedOrigins.length === 0 ||
    CFG.allowedOrigins.includes(origin)
});

wss.on('connection', (ws, req) => {
  const ip = (
    req.headers['x-forwarded-for'] ||
    req.socket.remoteAddress ||
    ''
  ).toString().split(',')[0].trim();

  const p = new Player(ws, ip);

  players.add(p);

  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (data, isBinary) => {
    onMessage(p, data, isBinary);
  });

  ws.on('close', (code, reason) => {
    log(
      `Cierre de socket #${p.id}: código ${code}` +
      (
        reason && reason.length
          ? `, motivo ${reason.toString()}`
          : ''
      )
    );

    players.delete(p);
    vaciarEstadisticas(p);

    if (p.room) {
      p.room.remove(p);
    }

    scheduleCounters();
  });

  ws.on('error', (err) => {
    log(
      `Error de socket #${p.id}: ` +
      `${err && err.message ? err.message : err}`
    );
  });

  log(`Conexión #${p.id} (${ip}) — total ${players.size}`);

  scheduleCounters();
});

// ───────────────────────── Contadores (type 3) ─────────────────────────
//
// Antes se enviaban a TODOS cada segundo (~170 bytes cada vez). Ahora solo se
// envían a quien vea un valor distinto, más un latido cada 10 s.

let countersTimer = null;

function scheduleCounters() {
  if (countersTimer) return;

  countersTimer = setTimeout(() => {
    countersTimer = null;
    pushCounters();
  }, 120);
}

function pushCounters() {
  let race = 0;
  let fight = 0;

  for (const r of rooms) {
    // Totales globales: únicamente jugadores que esperan en lobbies.
    if (r.status === 'lobby') {
      if (r.mode === 'pvp') {
        fight += r.members.size;
      } else {
        race += r.racers();
      }
    }

    // Vivos en partida (se calcula una vez por sala, no por jugador).
    if (r.status === 'playing' || r.status === 'ending') {
      let alive = 0;

      for (const m of r.members) {
        if (!m.dead && !m.invader) alive++;
      }

      r.aliveCount = alive;
    }
  }

  const now = Date.now();
  const total = players.size;

  for (const p of players) {
    // En modo offline / crear nivel no se le manda nada (ni contadores).
    if (p.offline) continue;

    const r = p.room;

    let lobbySize = 0;
    let matchPlayerCount = 0;

    if (r && r.status === 'lobby') {
      // En el lobby, mostrar cuántos jugadores están esperando en su sala.
      lobbySize = r.members.size;
      matchPlayerCount = r.members.size;
    } else if (
      r &&
      (r.status === 'playing' || r.status === 'ending')
    ) {
      // En partida, mostrar solo los participantes que siguen vivos.
      matchPlayerCount = r.aliveCount;
    }

    const key = `${total}|${race}|${fight}|${lobbySize}|${matchPlayerCount}`;

    if (
      key === p.lastCountersKey &&
      now - p.lastCountersAt < CFG.countersKeepaliveMs
    ) {
      continue;
    }

    const msg = {
      type: 3,
      totalPlayerCount: total,
      totalRacePlayerCount: race,
      totalFightPlayerCount: fight,
      lobbySize,
      matchPlayerCount
    };

    // globalVersion solo al conectar y de vez en cuando.
    if (now - p.versionSentAt >= CFG.versionRepeatMs) {
      msg.globalVersion = CFG.globalVersion;
      p.versionSentAt = now;
    }

    p.lastCountersKey = key;
    p.lastCountersAt = now;

    send(p.ws, msg);
  }
}

setInterval(() => {
  for (const r of rooms) {
    r.tryStart();

    // Red de seguridad: revisa si ESTA sala ya se quedó sin nadie con vida.
    if (r.status === 'playing' && r.startedAt) {
      try {
        r.checkEnd();
      } catch (e) {
        log('Error en checkEnd', e);
      }
    }
  }

  pushCounters();
}, 1000);

// ───────────────────────── Tick de estados ─────────────────────────

setInterval(() => {
  for (const r of rooms) {
    if (r.status === 'ended') continue;

    try {
      r.flushStates();
    } catch (e) {
      log('Error en lote de estados', e);
    }
  }
}, CFG.stateTickMs);

// ───────────────────────── Latidos ─────────────────────────

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }

    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

// ───────────────────────── Registro de tráfico ─────────────────────────

if (CFG.bandwidthLogMs > 0) {
  let last = { in: 0, out: 0, t: Date.now() };

  setInterval(() => {
    const now = Date.now();
    const secs = Math.max(1, (now - last.t) / 1000);
    const dIn = traffic.bytesIn - last.in;
    const dOut = traffic.bytesOut - last.out;

    log(
      `[TRÁFICO] jugadores=${players.size} salas=${rooms.size} ` +
      `entrada=${(dIn / 1024).toFixed(1)}KB salida=${(dOut / 1024).toFixed(1)}KB ` +
      `(${((dIn + dOut) / secs / 1024).toFixed(2)} KB/s) ` +
      `acumulado: ${(traffic.bytesIn / 1048576).toFixed(2)}MB in / ` +
      `${(traffic.bytesOut / 1048576).toFixed(2)}MB out`
    );

    last = { in: traffic.bytesIn, out: traffic.bytesOut, t: now };
  }, CFG.bandwidthLogMs);
}

// ───────────────────────── Inicio ─────────────────────────

server.listen(CFG.port, () => {
  log(`Servidor Mario Royale escuchando en el puerto ${CFG.port}`);
  log(`Mapas externos: ${CFG.maps.baseUrl} (activarAES = ${activarAES})`);
  log(`API de cuentas: ${CFG.api.baseUrl} ` + (CFG.api.key ? '(con API_KEY)' : '(SIN API_KEY: no se guardan estadísticas)'));
});

process.on('SIGTERM', () => {
  wss.close();
  server.close(() => process.exit(0));
});
