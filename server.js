const http = require("http");
const crypto = require("crypto");
const { WebSocketServer, WebSocket } = require("ws");

const HOST = process.env.HOST || "0.0.0.0";
const PORT = Number(process.env.PORT || 8080);
const MAX_PEERS_PER_ROOM = Number(process.env.MAX_PEERS_PER_ROOM || 2);
const MAX_ROOM_ID_LEN = 64;
const RATE_LIMIT_WINDOW_MS = 5000;
const RATE_LIMIT_MAX_MSGS = 120;

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    res.end(
      JSON.stringify({
        status: "ok",
        rooms: rooms.size,
        clients: wss.clients.size,
        uptimeSec: Math.floor(process.uptime()),
      })
    );
    return;
  }

  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Razan signaling server is running\n");
});

const wss = new WebSocketServer({
  server,
  maxPayload: 256 * 1024,
});

// roomId -> Set<WebSocket>
const rooms = new Map();

function getClientIp(req) {
  const xff = req?.headers?.["x-forwarded-for"];
  if (typeof xff === "string" && xff.trim()) {
    return xff.split(",")[0].trim();
  }
  return req?.socket?.remoteAddress || "unknown";
}

function safeSend(ws, payloadObjOrText) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  try {
    const text =
      typeof payloadObjOrText === "string"
        ? payloadObjOrText
        : JSON.stringify(payloadObjOrText);
    ws.send(text);
  } catch (err) {
    console.warn(`[ws:${ws.clientId || "?"}] send error:`, err.message);
  }
}

function sanitizeRoomId(raw) {
  if (typeof raw !== "string") return "";
  const trimmed = raw.trim();
  if (!trimmed || trimmed.length > MAX_ROOM_ID_LEN) return "";
  return trimmed;
}

function leaveRoom(ws) {
  const roomId = ws.roomId;
  if (!roomId) return;

  const peers = rooms.get(roomId);
  if (peers) {
    peers.delete(ws);
    for (const peer of peers) {
      safeSend(peer, {
        type: "peer-left",
        room: roomId,
        peerId: ws.clientId,
      });
    }
    if (peers.size === 0) {
      rooms.delete(roomId);
    }
    console.log(
      `[room:${roomId}] peer ${ws.clientId} left (remaining: ${peers.size})`
    );
  }
  ws.roomId = null;
}

function isValidSignalPayload(msgType, msg) {
  if (msgType === "offer" || msgType === "answer") {
    return typeof msg.sdp === "string" && msg.sdp.length > 0 && msg.sdp.length < 120 * 1024;
  }
  if (msgType === "ice" || msgType === "candidate") {
    const hasNested =
      msg.candidate &&
      typeof msg.candidate === "object" &&
      typeof msg.candidate.candidate === "string";
    const hasFlat = typeof msg.candidate === "string" && msg.candidate.length > 0;
    return hasNested || hasFlat;
  }
  return false;
}

function relayToRoom(sender, roomId, rawText, msgType, msg) {
  if (!isValidSignalPayload(msgType, msg)) {
    safeSend(sender, { type: "error", code: "invalid_payload", msgType });
    return;
  }

  const peers = rooms.get(roomId);
  if (!peers) return;

  for (const peer of peers) {
    if (peer !== sender && peer.readyState === WebSocket.OPEN) {
      safeSend(peer, rawText);
    }
  }
}

function checkRateLimit(ws) {
  const now = Date.now();
  if (now - ws.rateWindowStart > RATE_LIMIT_WINDOW_MS) {
    ws.rateWindowStart = now;
    ws.rateCount = 0;
  }
  ws.rateCount += 1;
  return ws.rateCount <= RATE_LIMIT_MAX_MSGS;
}

wss.on("connection", (ws, req) => {
  ws.clientId = crypto.randomBytes(4).toString("hex");
  ws.clientIp = getClientIp(req);
  ws.isAlive = true;
  ws.roomId = null;
  ws.rateWindowStart = Date.now();
  ws.rateCount = 0;

  console.log(`[ws] connected id=${ws.clientId} ip=${ws.clientIp}`);

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (data) => {
    if (!checkRateLimit(ws)) {
      safeSend(ws, { type: "error", code: "rate_limited" });
      ws.close(1008, "Rate limit exceeded");
      return;
    }

    const text = data.toString();
    let msg;
    try {
      msg = JSON.parse(text);
    } catch {
      safeSend(ws, { type: "error", code: "invalid_json" });
      return;
    }

    if (!msg || typeof msg.type !== "string") return;

    if (msg.type === "join") {
      const roomId = sanitizeRoomId(msg.room);
      if (!roomId) {
        safeSend(ws, { type: "error", code: "invalid_room" });
        return;
      }

      if (ws.roomId !== roomId) {
        leaveRoom(ws);
      }

      let peers = rooms.get(roomId);
      if (!peers) {
        peers = new Set();
        rooms.set(roomId, peers);
      }

      // منع إعادة الانضمام المزدوج لنفس العميل
      if (peers.has(ws)) {
        safeSend(ws, { type: "joined", room: roomId, peers: peers.size });
        return;
      }

      if (peers.size >= MAX_PEERS_PER_ROOM) {
        safeSend(ws, { type: "error", code: "room_full", room: roomId });
        return;
      }

      const existingPeers = Array.from(peers);
      ws.roomId = roomId;
      peers.add(ws);

      safeSend(ws, {
        type: "joined",
        room: roomId,
        clientId: ws.clientId,
        peers: peers.size,
      });

      // إشعار الأعضاء الحاليين بوجود نظير جديد
      for (const peer of existingPeers) {
        safeSend(peer, {
          type: "peer-joined",
          room: roomId,
          peerId: ws.clientId,
        });
      }

      // إشعار الداخل إذا كانت الغرفة تحتوي مسبقاً على نظير (لبدء التفاوض عند الحاجة)
      if (existingPeers.length > 0) {
        safeSend(ws, {
          type: "peer-joined",
          room: roomId,
          peerId: existingPeers[0].clientId,
        });
      }

      console.log(
        `[room:${roomId}] peer ${ws.clientId} joined (total: ${peers.size})`
      );
      return;
    }

    const roomId = sanitizeRoomId(msg.room || ws.roomId || "");
    if (!roomId || ws.roomId !== roomId) {
      safeSend(ws, { type: "error", code: "not_in_room" });
      return;
    }

    if (
      msg.type === "offer" ||
      msg.type === "answer" ||
      msg.type === "ice" ||
      msg.type === "candidate"
    ) {
      relayToRoom(ws, roomId, text, msg.type, msg);
    }
  });

  ws.on("close", (code, reason) => {
    leaveRoom(ws);
    console.log(
      `[ws] closed id=${ws.clientId} code=${code} reason=${reason.toString() || "none"}`
    );
  });

  ws.on("error", (err) => {
    console.warn(`[ws] error id=${ws.clientId}:`, err.message);
    leaveRoom(ws);
  });
});

// تنظيف الاتصالات الميتة خلف NAT/الراوتر
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      leaveRoom(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

function shutdown(signal) {
  console.log(`\n[server] received ${signal}, shutting down...`);
  clearInterval(heartbeat);

  for (const ws of wss.clients) {
    try {
      ws.close(1001, "Server restarting");
    } catch {
      ws.terminate();
    }
  }

  wss.close(() => {
    server.close(() => {
      rooms.clear();
      process.exit(0);
    });
  });

  setTimeout(() => process.exit(1), 5000).unref();
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

server.listen(PORT, HOST, () => {
  console.log(
    `Razan signaling server listening on ws://${HOST}:${PORT} (maxPeers=${MAX_PEERS_PER_ROOM})`
  );
});
