// server.js
// Minimal WebSocket signaling server: rooms in memory, no persistence.
// Run: node server.js
// Env: PORT=8080

import http from "http";
import { WebSocketServer } from "ws";
import crypto from "crypto";

const PORT = parseInt(process.env.PORT || "8080", 10);

const server = http.createServer((req, res) => {
  // health check
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "text/plain" });
    res.end("ok");
    return;
  }
  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ server, path: "/ws" });

// roomId -> Set<ws>
const rooms = new Map();

function safeSend(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

function cleanupRoom(roomId) {
  const set = rooms.get(roomId);
  if (!set || set.size === 0) rooms.delete(roomId);
}

wss.on("connection", (ws, req) => {
  // Parse ?room=
  const url = new URL(req.url, "http://localhost");
  const roomId = url.searchParams.get("room") || "";
  if (!roomId || roomId.length > 128) {
    ws.close(1008, "room required");
    return;
  }

  // ephemeral client id
  const clientId = crypto.randomBytes(8).toString("hex");

  let set = rooms.get(roomId);
  if (!set) {
    set = new Set();
    rooms.set(roomId, set);
  }

  // optional: cap room size to 2
  if (set.size >= 2) {
    safeSend(ws, { type: "room_full" });
    ws.close(1008, "room full");
    return;
  }

  set.add(ws);

  // notify this client
  safeSend(ws, { type: "hello", clientId, roomId, peers: set.size - 1 });

  // notify others that someone joined
  for (const peer of set) {
    if (peer !== ws) safeSend(peer, { type: "peer_joined" });
  }

  ws.on("message", (buf) => {
    let msg;
    try {
      msg = JSON.parse(buf.toString("utf8"));
    } catch {
      return;
    }

    // Relay only whitelisted message types
    const allowed = new Set([
      "sdp",
      "ice",
      "restart_ice",
      "hangup",
      "ping",
    ]);
    if (!msg || typeof msg.type !== "string" || !allowed.has(msg.type)) return;

    // Broadcast to other peer(s) in the same room
    const peers = rooms.get(roomId);
    if (!peers) return;

    for (const peer of peers) {
      if (peer !== ws) safeSend(peer, msg);
    }
  });

  ws.on("close", () => {
    const peers = rooms.get(roomId);
    if (peers) {
      peers.delete(ws);
      // notify remaining peer
      for (const peer of peers) safeSend(peer, { type: "peer_left" });
      cleanupRoom(roomId);
    }
  });

  // keepalive (optional)
  ws.isAlive = true;
  ws.on("pong", () => (ws.isAlive = true));
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, "0.0.0.0", () => {
  console.log(`signaling ws listening on :${PORT} at /ws`);
});
