'use strict';

/**
 * Morpion online server.
 *
 * Implements the binding contract in ../PROTOCOL.md:
 *  - HTTP: GET /health, POST /entitlement, GET /device/:deviceId,
 *          POST /test/set-pair (only when MORPION_TEST=1).
 *  - WebSocket: hello/welcome, create_room, join_room (with reconnect
 *    resync), move validation, win/draw detection, game_over pair
 *    counting, rematch flow with the Pro gate, WebRTC signal relay,
 *    leave/partner_left, and room cleanup (both leave, or 60 s grace
 *    after a disconnect).
 *
 * Persistence: devices, pairs and entitlements live in SQLite
 * (node:sqlite) so pair/device state survives restarts. Rooms are
 * ephemeral and live in memory only.
 */

const fs = require('fs');
const http = require('http');
const path = require('path');
const { DatabaseSync } = require('node:sqlite');

const express = require('express');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT || '8080', 10);
const GRACE_MS = process.env.MORPION_GRACE_MS
  ? parseInt(process.env.MORPION_GRACE_MS, 10)
  : 60_000;
const TEST_MODE = process.env.MORPION_TEST === '1';
const BOARD_SIZE = 15; // intersections 0..14 on each axis
const FREE_GAMES = 50;
const PRO_PRODUCT_ID = 'morpion_pro';

// ---------------------------------------------------------------------------
// Database
// ---------------------------------------------------------------------------

const dbPath = process.env.MORPION_DB
  ? path.resolve(__dirname, process.env.MORPION_DB)
  : path.resolve(__dirname, 'data', 'morpion.db');
fs.mkdirSync(path.dirname(dbPath), { recursive: true });

const db = new DatabaseSync(dbPath);
db.exec(`
  CREATE TABLE IF NOT EXISTS devices (
    deviceId TEXT PRIMARY KEY,
    pro INTEGER NOT NULL DEFAULT 0,
    createdAt INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS pairs (
    pairKey TEXT PRIMARY KEY,
    deviceA TEXT NOT NULL,
    deviceB TEXT NOT NULL,
    gamesFinished INTEGER NOT NULL DEFAULT 0,
    legacyPro INTEGER NOT NULL DEFAULT 0
  );
  CREATE TABLE IF NOT EXISTS entitlements (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    deviceId TEXT NOT NULL,
    productId TEXT NOT NULL,
    ts INTEGER NOT NULL,
    receipt TEXT
  );
`);

const stmtInsertDevice = db.prepare(
  'INSERT OR IGNORE INTO devices (deviceId, pro, createdAt) VALUES (?, 0, ?)'
);
const stmtGetDevice = db.prepare(
  'SELECT deviceId, pro, createdAt FROM devices WHERE deviceId = ?'
);
const stmtSetDevicePro = db.prepare(
  'UPDATE devices SET pro = 1 WHERE deviceId = ?'
);
const stmtGetPair = db.prepare(
  'SELECT pairKey, deviceA, deviceB, gamesFinished, legacyPro FROM pairs WHERE pairKey = ?'
);
const stmtInsertPair = db.prepare(
  'INSERT OR IGNORE INTO pairs (pairKey, deviceA, deviceB, gamesFinished, legacyPro) VALUES (?, ?, ?, 0, 0)'
);
const stmtIncrementPair = db.prepare(
  'UPDATE pairs SET gamesFinished = gamesFinished + 1 WHERE pairKey = ?'
);
const stmtUpdatePair = db.prepare(
  'UPDATE pairs SET gamesFinished = ?, legacyPro = ? WHERE pairKey = ?'
);
const stmtInsertEntitlement = db.prepare(
  'INSERT INTO entitlements (deviceId, productId, ts, receipt) VALUES (?, ?, ?, ?)'
);

function ensureDevice(deviceId) {
  stmtInsertDevice.run(deviceId, Date.now());
  return stmtGetDevice.get(deviceId);
}

function getDevicePro(deviceId) {
  const row = stmtGetDevice.get(deviceId);
  return row ? row.pro === 1 : false;
}

function pairKeyFor(deviceA, deviceB) {
  return [deviceA, deviceB].sort().join(':');
}

function getOrCreatePair(deviceA, deviceB) {
  const [a, b] = [deviceA, deviceB].sort();
  const key = `${a}:${b}`;
  stmtInsertPair.run(key, a, b);
  return stmtGetPair.get(key);
}

/**
 * Pair view for one recipient: proYou/proPartner are relative to
 * `forDeviceId`, per PROTOCOL.md.
 */
function pairInfoFor(pairRow, forDeviceId) {
  const gamesFinished = pairRow.gamesFinished;
  const gamesLeft = Math.max(0, FREE_GAMES - gamesFinished);
  const proA = getDevicePro(pairRow.deviceA);
  const proB = getDevicePro(pairRow.deviceB);
  const legacyPro = pairRow.legacyPro === 1;
  const canPlay = gamesLeft > 0 || (proA && proB) || legacyPro;
  const proYou = forDeviceId === pairRow.deviceA ? proA : proB;
  const proPartner = forDeviceId === pairRow.deviceA ? proB : proA;
  return { gamesFinished, gamesLeft, proYou, proPartner, legacyPro, canPlay };
}

// ---------------------------------------------------------------------------
// HTTP API
// ---------------------------------------------------------------------------

const app = express();
app.disable('x-powered-by');

// CORS: Capacitor / Ionic webviews plus a permissive fallback for this API.
const ALLOWED_ORIGINS = new Set([
  'capacitor://localhost',
  'http://localhost',
  'https://localhost',
  'ionic://localhost',
]);
app.use((req, res, next) => {
  const origin = req.headers.origin;
  res.setHeader(
    'Access-Control-Allow-Origin',
    origin && ALLOWED_ORIGINS.has(origin) ? origin : '*'
  );
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  res.setHeader('Vary', 'Origin');
  if (req.method === 'OPTIONS') {
    res.status(204).end();
    return;
  }
  next();
});

app.use(express.json({ limit: '64kb' }));

app.get('/health', (req, res) => {
  res.json({ ok: true });
});

app.post('/entitlement', (req, res) => {
  const { deviceId, productId, receipt } = req.body || {};
  if (typeof deviceId !== 'string' || deviceId.length === 0 ||
      typeof productId !== 'string' || productId.length === 0) {
    res.status(400).json({ ok: false, error: 'deviceId and productId are required' });
    return;
  }

  // NOTE (production step): before granting an entitlement in production,
  // validate the store receipt server-side — App Store Server API /
  // Google Play Developer API — and confirm it matches this device/account
  // and product. This packaging-phase server records the purchase claim
  // (deviceId + productId + timestamp) as received.
  ensureDevice(deviceId);
  const receiptText = receipt == null
    ? null
    : (typeof receipt === 'string' ? receipt : JSON.stringify(receipt));
  stmtInsertEntitlement.run(deviceId, productId, Date.now(), receiptText);

  if (productId === PRO_PRODUCT_ID) {
    stmtSetDevicePro.run(deviceId);
  }
  res.json({ ok: true, pro: getDevicePro(deviceId) });
});

app.get('/device/:deviceId', (req, res) => {
  const deviceId = req.params.deviceId;
  ensureDevice(deviceId);
  res.json({ deviceId, pro: getDevicePro(deviceId) });
});

// Test seeding endpoint — completely disabled unless MORPION_TEST=1.
app.post('/test/set-pair', (req, res) => {
  if (!TEST_MODE) {
    res.status(404).json({ ok: false, error: 'not found' });
    return;
  }
  const { deviceA, deviceB, gamesFinished, legacyPro } = req.body || {};
  if (typeof deviceA !== 'string' || deviceA.length === 0 ||
      typeof deviceB !== 'string' || deviceB.length === 0 || deviceA === deviceB) {
    res.status(400).json({ ok: false, error: 'deviceA and deviceB are required and must differ' });
    return;
  }
  ensureDevice(deviceA);
  ensureDevice(deviceB);
  const pair = getOrCreatePair(deviceA, deviceB);
  const nextGamesFinished = gamesFinished === undefined
    ? pair.gamesFinished
    : Math.max(0, Math.floor(Number(gamesFinished)) || 0);
  const nextLegacyPro = legacyPro === undefined
    ? pair.legacyPro
    : (legacyPro === true || legacyPro === 1 || legacyPro === '1' ? 1 : 0);
  stmtUpdatePair.run(nextGamesFinished, nextLegacyPro, pair.pairKey);
  const updated = stmtGetPair.get(pair.pairKey);
  res.json({ ok: true, pair: pairInfoFor(updated, deviceA) });
});

app.use((req, res) => {
  res.status(404).json({ ok: false, error: 'not found' });
});

// Malformed JSON bodies and other express errors.
app.use((err, req, res, next) => {
  if (err && err.type === 'entity.parse.failed') {
    res.status(400).json({ ok: false, error: 'invalid JSON' });
    return;
  }
  next(err);
});

// ---------------------------------------------------------------------------
// Rooms (in memory; ephemeral by design)
// ---------------------------------------------------------------------------

/** @type {Map<string, object>} code -> room */
const rooms = new Map();

const CODE_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ';

function generateRoomCode() {
  for (let attempt = 0; attempt < 1000; attempt++) {
    let code = '';
    for (let i = 0; i < 4; i++) {
      code += CODE_ALPHABET[Math.floor(Math.random() * CODE_ALPHABET.length)];
    }
    if (!rooms.has(code)) return code;
  }
  throw new Error('could not allocate a unique room code');
}

function createRoom(blueDeviceId, blueWs) {
  const code = generateRoomCode();
  const room = {
    code,
    blueDeviceId,
    redDeviceId: null,
    blueWs: blueWs || null,
    redWs: null,
    board: new Map(), // "x,y" -> "blue" | "red"
    marks: [], // [{x, y, color}]
    turn: 'blue',
    active: false, // a game is in progress
    finished: false, // a game ended (win/draw) and its result is stored
    gated: false, // the last start attempt was stopped by the Pro gate
    lastWinnerColor: undefined,
    lastLine: undefined,
    pairKey: null,
    rematchRequestedBy: null,
    graceTimers: { blue: null, red: null },
  };
  rooms.set(code, room);
  return room;
}

function colorOf(room, deviceId) {
  if (room.blueDeviceId === deviceId) return 'blue';
  if (room.redDeviceId === deviceId) return 'red';
  return null;
}

function wsForColor(room, color) {
  return color === 'blue' ? room.blueWs : room.redWs;
}

function setWsForColor(room, color, ws) {
  if (color === 'blue') room.blueWs = ws;
  else room.redWs = ws;
}

function partnerColor(color) {
  return color === 'blue' ? 'red' : 'blue';
}

function send(ws, message) {
  if (ws && ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify(message));
  }
}

function sendError(ws, errorCode, message, code) {
  const payload = { type: 'error', errorCode, message };
  if (code !== undefined) payload.code = code;
  send(ws, payload);
}

function sendToColor(room, color, message) {
  send(wsForColor(room, color), message);
}

function currentPair(room) {
  if (!room.blueDeviceId || !room.redDeviceId) return null;
  return getOrCreatePair(room.blueDeviceId, room.redDeviceId);
}

function boardArray(room) {
  return room.marks.map((m) => ({ x: m.x, y: m.y, color: m.color }));
}

function sendGameStart(room, color) {
  const pair = currentPair(room);
  const deviceId = color === 'blue' ? room.blueDeviceId : room.redDeviceId;
  sendToColor(room, color, {
    type: 'game_start',
    code: room.code,
    yourColor: color,
    turn: room.turn,
    board: boardArray(room),
    pair: pairInfoFor(pair, deviceId),
  });
}

function sendProGate(room, color) {
  const pair = currentPair(room);
  const deviceId = color === 'blue' ? room.blueDeviceId : room.redDeviceId;
  sendToColor(room, color, {
    type: 'pro_gate',
    code: room.code,
    pair: pairInfoFor(pair, deviceId),
  });
}

function sendGameOver(room, color) {
  const pair = currentPair(room);
  const deviceId = color === 'blue' ? room.blueDeviceId : room.redDeviceId;
  sendToColor(room, color, {
    type: 'game_over',
    code: room.code,
    winnerColor: room.lastWinnerColor,
    line: room.lastLine,
    pair: pairInfoFor(pair, deviceId),
  });
}

/**
 * Try to (re)start a game in a room that has both players.
 * Checks the Pro gate first: when the pair cannot play, both players
 * receive pro_gate instead of game_start.
 */
function tryStartGame(room) {
  const pair = currentPair(room);
  room.rematchRequestedBy = null;
  if (!pairInfoFor(pair, room.blueDeviceId).canPlay) {
    room.active = false;
    room.gated = true; // a rematch attempt may retry the start
    sendProGate(room, 'blue');
    sendProGate(room, 'red');
    return false;
  }
  room.board = new Map();
  room.marks = [];
  room.turn = 'blue';
  room.active = true;
  room.finished = false;
  room.gated = false;
  room.lastWinnerColor = undefined;
  room.lastLine = undefined;
  room.pairKey = pair.pairKey;
  sendGameStart(room, 'blue');
  sendGameStart(room, 'red');
  return true;
}

function clearGraceTimer(room, color) {
  if (room.graceTimers[color]) {
    clearTimeout(room.graceTimers[color]);
    room.graceTimers[color] = null;
  }
}

function deleteRoom(room) {
  clearGraceTimer(room, 'blue');
  clearGraceTimer(room, 'red');
  rooms.delete(room.code);
}

/**
 * Remove a player from a room (explicit leave, or grace expiry after a
 * disconnect). Notifies the partner, abandons any game in progress
 * (not counted as finished), and deletes the room when both are gone.
 */
function removePlayer(room, color) {
  clearGraceTimer(room, color);
  setWsForColor(room, color, null);
  if (color === 'blue') room.blueDeviceId = null;
  else room.redDeviceId = null;

  room.active = false;
  room.finished = false;
  room.gated = false;
  room.board = new Map();
  room.marks = [];
  room.turn = 'blue';
  room.lastWinnerColor = undefined;
  room.lastLine = undefined;
  room.rematchRequestedBy = null;
  room.pairKey = null;

  const partner = partnerColor(color);
  const partnerDeviceId = partner === 'blue' ? room.blueDeviceId : room.redDeviceId;
  if (!partnerDeviceId) {
    deleteRoom(room);
    return;
  }
  sendToColor(room, partner, { type: 'partner_left', code: room.code });
}

function startGraceTimer(room, color) {
  clearGraceTimer(room, color);
  room.graceTimers[color] = setTimeout(() => {
    room.graceTimers[color] = null;
    // Still disconnected after the grace period: treat as having left.
    if (!wsForColor(room, color)) {
      removePlayer(room, color);
    }
  }, GRACE_MS);
  if (typeof room.graceTimers[color].unref === 'function') {
    room.graceTimers[color].unref();
  }
}

// ---------------------------------------------------------------------------
// Win detection
// ---------------------------------------------------------------------------

const DIRECTIONS = [
  [1, 0], // horizontal
  [0, 1], // vertical
  [1, 1], // diagonal down-right
  [1, -1], // diagonal up-right
];

function cellKey(x, y) {
  return `${x},${y}`;
}

/**
 * If the mark just placed at (x, y) completes 5 in a row, return the 5
 * winning coordinates (ordered along the line); otherwise null.
 */
function findWinningLine(room, x, y, color) {
  for (const [dx, dy] of DIRECTIONS) {
    const cells = [{ x, y }];
    for (let step = 1; step < BOARD_SIZE; step++) {
      const nx = x + dx * step;
      const ny = y + dy * step;
      if (room.board.get(cellKey(nx, ny)) === color) cells.push({ x: nx, y: ny });
      else break;
    }
    for (let step = 1; step < BOARD_SIZE; step++) {
      const nx = x - dx * step;
      const ny = y - dy * step;
      if (room.board.get(cellKey(nx, ny)) === color) cells.unshift({ x: nx, y: ny });
      else break;
    }
    if (cells.length >= 5) {
      // Report exactly 5 consecutive cells that include the placed mark.
      const idx = cells.findIndex((c) => c.x === x && c.y === y);
      const start = Math.min(Math.max(idx - 4, 0), cells.length - 5);
      return cells.slice(start, start + 5);
    }
  }
  return null;
}

// ---------------------------------------------------------------------------
// WebSocket handling
// ---------------------------------------------------------------------------

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  ws.deviceId = null;

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      sendError(ws, 'BAD_MESSAGE', 'message is not valid JSON');
      return;
    }
    if (!msg || typeof msg.type !== 'string') {
      sendError(ws, 'BAD_MESSAGE', 'message must be an object with a type');
      return;
    }

    try {
      handleMessage(ws, msg);
    } catch (err) {
      console.error('error handling message', msg.type, err);
      sendError(ws, 'BAD_MESSAGE', 'could not process message', msg.code);
    }
  });

  ws.on('close', () => {
    // A disconnect is not a leave: keep the seat reserved for the grace
    // period so a reconnect can resync. Only the socket currently
    // registered for a seat starts a grace timer.
    for (const room of rooms.values()) {
      if (room.blueWs === ws) {
        room.blueWs = null;
        startGraceTimer(room, 'blue');
      }
      if (room.redWs === ws) {
        room.redWs = null;
        startGraceTimer(room, 'red');
      }
    }
  });

  ws.on('error', () => {
    // Socket errors are followed by close; nothing extra to do.
  });
});

function handleMessage(ws, msg) {
  switch (msg.type) {
    case 'hello': return onHello(ws, msg);
    case 'create_room': return onCreateRoom(ws, msg);
    case 'join_room': return onJoinRoom(ws, msg);
    case 'move': return onMove(ws, msg);
    case 'rematch_request': return onRematchRequest(ws, msg);
    case 'rematch_accept': return onRematchAccept(ws, msg);
    case 'rematch_decline': return onRematchDecline(ws, msg);
    case 'signal': return onSignal(ws, msg);
    case 'leave': return onLeave(ws, msg);
    default:
      sendError(ws, 'BAD_MESSAGE', `unknown message type: ${msg.type}`, msg.code);
  }
}

function requireHello(ws, msg) {
  if (!ws.deviceId) {
    sendError(ws, 'BAD_MESSAGE', 'send hello with a deviceId first', msg.code);
    return false;
  }
  return true;
}

function onHello(ws, msg) {
  if (typeof msg.deviceId !== 'string' || msg.deviceId.length === 0) {
    sendError(ws, 'BAD_MESSAGE', 'hello requires a deviceId');
    return;
  }
  ws.deviceId = msg.deviceId;
  ensureDevice(ws.deviceId);
  send(ws, { type: 'welcome', deviceId: ws.deviceId, pro: getDevicePro(ws.deviceId) });
}

function onCreateRoom(ws, msg) {
  if (!requireHello(ws, msg)) return;
  const room = createRoom(ws.deviceId, ws);
  send(ws, { type: 'room_created', code: room.code, color: 'blue' });
}

function onJoinRoom(ws, msg) {
  if (!requireHello(ws, msg)) return;
  if (typeof msg.code !== 'string' || msg.code.length === 0) {
    sendError(ws, 'BAD_MESSAGE', 'join_room requires a code');
    return;
  }
  const code = msg.code.toUpperCase();
  const room = rooms.get(code);
  if (!room) {
    sendError(ws, 'ROOM_NOT_FOUND', 'no room with that code', code);
    return;
  }

  const existingColor = colorOf(room, ws.deviceId);
  if (existingColor) {
    // Reconnect resync: rebind the socket and resend current state.
    setWsForColor(room, existingColor, ws);
    clearGraceTimer(room, existingColor);
    if (!room.blueDeviceId || !room.redDeviceId) {
      // Still waiting for a partner.
      send(ws, { type: 'room_created', code: room.code, color: existingColor });
    } else if (room.gated) {
      sendProGate(room, existingColor);
    } else if (room.active) {
      sendGameStart(room, existingColor);
    } else if (room.finished) {
      sendGameOver(room, existingColor);
    } else {
      sendGameStart(room, existingColor);
    }
    return;
  }

  let joinColor = null;
  if (!room.blueDeviceId) joinColor = 'blue';
  else if (!room.redDeviceId) joinColor = 'red';
  if (!joinColor) {
    sendError(ws, 'ROOM_FULL', 'that room already has two players', code);
    return;
  }

  if (joinColor === 'blue') room.blueDeviceId = ws.deviceId;
  else room.redDeviceId = ws.deviceId;
  setWsForColor(room, joinColor, ws);
  clearGraceTimer(room, joinColor);

  const partner = partnerColor(joinColor);
  sendToColor(room, partner, { type: 'partner_joined', code: room.code });
  tryStartGame(room);
}

function roomForPlayer(ws, msg) {
  if (typeof msg.code !== 'string' || msg.code.length === 0) {
    sendError(ws, 'BAD_MESSAGE', `${msg.type} requires a code`);
    return null;
  }
  const room = rooms.get(msg.code.toUpperCase());
  if (!room) {
    sendError(ws, 'ROOM_NOT_FOUND', 'no room with that code', msg.code.toUpperCase());
    return null;
  }
  const color = colorOf(room, ws.deviceId);
  if (!color) {
    sendError(ws, 'GAME_NOT_ACTIVE', 'you are not a player in that room', room.code);
    return null;
  }
  return { room, color };
}

function onMove(ws, msg) {
  if (!requireHello(ws, msg)) return;
  const found = roomForPlayer(ws, msg);
  if (!found) return;
  const { room, color } = found;

  if (!Number.isInteger(msg.x) || !Number.isInteger(msg.y)) {
    sendError(ws, 'BAD_MESSAGE', 'move requires integer x and y', room.code);
    return;
  }
  const { x, y } = msg;

  if (!room.active) {
    sendError(ws, 'GAME_NOT_ACTIVE', 'no game is in progress in that room', room.code);
    return;
  }
  if (x < 0 || x >= BOARD_SIZE || y < 0 || y >= BOARD_SIZE) {
    sendError(ws, 'OUT_OF_BOUNDS', 'x and y must be between 0 and 14', room.code);
    return;
  }
  if (room.turn !== color) {
    sendError(ws, 'NOT_YOUR_TURN', 'it is not your turn', room.code);
    return;
  }
  if (room.board.has(cellKey(x, y))) {
    sendError(ws, 'CELL_TAKEN', 'that intersection is already taken', room.code);
    return;
  }

  room.board.set(cellKey(x, y), color);
  room.marks.push({ x, y, color });
  const nextTurn = partnerColor(color);
  room.turn = nextTurn;

  const moveMade = { type: 'move_made', code: room.code, x, y, color, turn: nextTurn };
  sendToColor(room, 'blue', moveMade);
  sendToColor(room, 'red', moveMade);

  const line = findWinningLine(room, x, y, color);
  const boardFull = room.marks.length >= BOARD_SIZE * BOARD_SIZE;
  if (line || boardFull) {
    room.active = false;
    room.finished = true;
    room.gated = false;
    room.lastWinnerColor = line ? color : null;
    room.lastLine = line || null;
    // The pair's finished-game count increments at game_over.
    const pair = currentPair(room);
    stmtIncrementPair.run(pair.pairKey);
    sendGameOver(room, 'blue');
    sendGameOver(room, 'red');
  }
}

function onRematchRequest(ws, msg) {
  if (!requireHello(ws, msg)) return;
  const found = roomForPlayer(ws, msg);
  if (!found) return;
  const { room, color } = found;

  if (room.active || !room.blueDeviceId || !room.redDeviceId) {
    sendError(ws, 'GAME_NOT_ACTIVE', 'a rematch can only be requested after a game ends', room.code);
    return;
  }
  room.rematchRequestedBy = ws.deviceId;
  sendToColor(room, partnerColor(color), { type: 'rematch_requested', code: room.code });
}

function onRematchAccept(ws, msg) {
  if (!requireHello(ws, msg)) return;
  const found = roomForPlayer(ws, msg);
  if (!found) return;
  const { room } = found;

  if (room.active || !room.blueDeviceId || !room.redDeviceId) {
    sendError(ws, 'GAME_NOT_ACTIVE', 'no finished game to rematch', room.code);
    return;
  }
  if (!room.rematchRequestedBy || room.rematchRequestedBy === ws.deviceId) {
    sendError(ws, 'GAME_NOT_ACTIVE', 'there is no rematch request from your partner to accept', room.code);
    return;
  }
  // Pro gate is checked inside tryStartGame before any game_start.
  tryStartGame(room);
}

function onRematchDecline(ws, msg) {
  if (!requireHello(ws, msg)) return;
  const found = roomForPlayer(ws, msg);
  if (!found) return;
  const { room, color } = found;

  const requester = room.rematchRequestedBy;
  room.rematchRequestedBy = null;
  if (requester && requester !== ws.deviceId) {
    sendToColor(room, partnerColor(color), { type: 'rematch_declined', code: room.code });
  }
}

function onSignal(ws, msg) {
  if (!requireHello(ws, msg)) return;
  const found = roomForPlayer(ws, msg);
  if (!found) return;
  const { room, color } = found;
  // Relayed verbatim to the partner.
  sendToColor(room, partnerColor(color), { type: 'signal', code: room.code, data: msg.data });
}

function onLeave(ws, msg) {
  if (!requireHello(ws, msg)) return;
  const found = roomForPlayer(ws, msg);
  if (!found) return;
  const { room, color } = found;
  removePlayer(room, color);
}

// ---------------------------------------------------------------------------
// Boot
// ---------------------------------------------------------------------------

server.listen(PORT, () => {
  console.log(`morpion-server listening on port ${PORT} (db: ${dbPath}, test mode: ${TEST_MODE ? 'on' : 'off'})`);
});

function shutdown() {
  for (const room of rooms.values()) {
    clearGraceTimer(room, 'blue');
    clearGraceTimer(room, 'red');
  }
  wss.close();
  server.close(() => {
    try { db.close(); } catch { /* already closed */ }
    process.exit(0);
  });
  setTimeout(() => process.exit(0), 2000).unref();
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
