// server.js (v2) — stable WebRTC signaling with reconnection-aware rooms
// Run: node server.js
// Env: PORT=8080, PEER_LEFT_GRACE_MS=5000
// WS path: /ws?room=<roomId>&clientId=<stableId>

import http from "http";
import { WebSocketServer } from "ws";
import crypto from "crypto";

const PORT = parseInt(process.env.PORT || "8080", 10);
const PEER_LEFT_GRACE_MS = parseInt(process.env.PEER_LEFT_GRACE_MS || "5000", 10);

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "text/plain" });
    res.end("ok");
    return;
  }
  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ server, path: "/ws" });

/**
 * rooms: Map<roomId, Room>
 * Room = {
 *   sockets: Map<clientId, ws>,
 *   graceTimers: Map<clientId, Timeout>,
 * }
 */
const rooms = new Map();

function now() { return Date.now(); }

function safeSend(ws, obj) {
  try {
    if (ws && ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
  } catch {}
}

function broadcast(room, exceptClientId, msg) {
  for (const [cid, ws] of room.sockets.entries()) {
    if (cid !== exceptClientId) safeSend(ws, msg);
  }
}

function roomSize(room) {
  // count only OPEN sockets
  let n = 0;
  for (const ws of room.sockets.values()) if (ws.readyState === ws.OPEN) n++;
  return n;
}

function getOrCreateRoom(roomId) {
  let room = rooms.get(roomId);
  if (!room) {
    room = { sockets: new Map(), graceTimers: new Map() };
    rooms.set(roomId, room);
  }
  return room;
}

function cleanupRoomIfEmpty(roomId) {
  const room = rooms.get(roomId);
  if (!room) return;
  if (room.sockets.size === 0) rooms.delete(roomId);
}

function schedulePeerLeft(roomId, clientId) {
  const room = rooms.get(roomId);
  if (!room) return;

  // If already scheduled, do nothing
  if (room.graceTimers.has(clientId)) return;

  const t = setTimeout(() => {
    // On expiry, if still not connected, remove & notify others
    const r = rooms.get(roomId);
    if (!r) return;

    // If client reconnected, it would have cleared timer
    r.graceTimers.delete(clientId);

    // Ensure it's actually gone
    const ws = r.sockets.get(clientId);
    if (ws && ws.readyState === ws.OPEN) return;

    r.sockets.delete(clientId);
    broadcast(r, clientId, { type: "peer_left", clientId });
    cleanupRoomIfEmpty(roomId);
  }, PEER_LEFT_GRACE_MS);

  room.graceTimers.set(clientId, t);
}

function cancelPeerLeft(roomId, clientId) {
  const room = rooms.get(roomId);
  if (!room) return;
  const t = room.graceTimers.get(clientId);
  if (t) clearTimeout(t);
  room.graceTimers.delete(clientId);
}

function parseClientId(raw) {
  if (!raw) return "";
  const s = String(raw);
  if (s.length < 8 || s.length > 64) return "";
  // allow only safe charset
  if (!/^[a-zA-Z0-9_-]+$/.test(s)) return "";
  return s;
}

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, "http://localhost");
  const roomId = (url.searchParams.get("room") || "").trim();
  const clientId = parseClientId(url.searchParams.get("clientId"));

  if (!roomId || roomId.length > 128) {
    ws.close(1008, "room required");
    return;
  }
  if (!clientId) {
    ws.close(1008, "clientId required");
    return;
  }

  const room = getOrCreateRoom(roomId);

  // room capacity: 2 unique clientIds
  const isNewClient = !room.sockets.has(clientId);
  const uniqueClients = room.sockets.size + (isNewClient ? 1 : 0);
  if (uniqueClients > 2) {
    safeSend(ws, { type: "room_full" });
    ws.close(1008, "room full");
    return;
  }

  // Replace old socket for this clientId (reconnect)
  const old = room.sockets.get(clientId);
  if (old && old.readyState === old.OPEN) {
    try { old.close(1001, "replaced"); } catch {}
  }

  room.sockets.set(clientId, ws);
  cancelPeerLeft(roomId, clientId);

  ws._meta = {
    roomId,
    clientId,
    connectedAt: now(),
    sessionId: crypto.randomBytes(6).toString("hex"),
  };

  // Tell client its id + how many peers currently present
  safeSend(ws, {
    type: "hello",
    roomId,
    clientId,
    peers: Math.max(0, roomSize(room) - 1),
  });

  // Notify other peer(s) that this client is present (or reconnected)
  broadcast(room, clientId, { type: "peer_joined", clientId });

  ws.on("message", (buf) => {
    let msg;
    try { msg = JSON.parse(buf.toString("utf8")); } catch { return; }
    if (!msg || typeof msg.type !== "string") return;

    // Whitelist message types
    const allowed = new Set(["sdp", "ice", "restart_ice", "hangup", "ping"]);
    if (!allowed.has(msg.type)) return;

    // Attach sender id (server-authoritative)
    msg.from = clientId;

    // Relay to other peer(s)
    broadcast(room, clientId, msg);
  });

  ws.on("close", () => {
    // Don't immediately remove; allow grace reconnection
    const meta = ws._meta;
    if (!meta) return;

    const r = rooms.get(meta.roomId);
    if (!r) return;

    // Only schedule removal if the stored socket is this one
    if (r.sockets.get(meta.clientId) === ws) {
      schedulePeerLeft(meta.roomId, meta.clientId);
    }
  });

  // Keepalive (optional)
  ws.isAlive = true;
  ws.on("pong", () => (ws.isAlive = true));
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      try { ws.terminate(); } catch {}
      continue;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  }
}, 30000);

server.listen(PORT, "0.0.0.0", () => {
  console.log(`signaling ws listening on :${PORT} at /ws`);
});
