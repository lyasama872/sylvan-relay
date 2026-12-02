const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = parseInt(process.env.PORT || "8080", 10);
const MAX_PLAYERS = 4;
const CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

// code -> { nextId: number, peers: Map<number, WebSocket> }
const rooms = new Map();

function generateCode() {
  for (let attempt = 0; attempt < 100; attempt++) {
    let code = "";
    for (let i = 0; i < 4; i++) {
      code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    }
    if (!rooms.has(code)) return code;
  }
  return String(Math.floor(1000 + Math.random() * 9000));
}

function sendJson(ws, obj) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(obj));
  }
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end(`Sylvan Vanguard Relay OK | Active Rooms: ${rooms.size}\n`);
});

const wss = new WebSocketServer({ server, maxPayload: 512 * 1024 });

wss.on("connection", (ws) => {
  ws.roomCode = null;
  ws.peerId = 0;

  ws.on("message", (data, isBinary) => {
    if (!isBinary) {
      let msg;
      try {
        msg = JSON.parse(data.toString("utf8"));
      } catch {
        return;
      }

      if (msg.op === "ping") {
        sendJson(ws, { op: "pong" });
        return;
      }

      if (msg.op === "create") {
        leaveCurrentRoom(ws);
        const code = generateCode();
        const peers = new Map();
        peers.set(1, ws);
        rooms.set(code, { nextId: 2, peers });
        ws.roomCode = code;
        ws.peerId = 1;
        sendJson(ws, { op: "created", code, peer_id: 1 });
        return;
      }

      if (msg.op === "join") {
        leaveCurrentRoom(ws);
        const code = String(msg.code || "").trim().toUpperCase();
        const room = rooms.get(code);
        if (!room) {
          sendJson(ws, { op: "error", msg: `Oda bulunamadı: ${code}` });
          return;
        }
        if (room.peers.size >= MAX_PLAYERS) {
          sendJson(ws, { op: "error", msg: `Oda dolu (${MAX_PLAYERS}/${MAX_PLAYERS}).` });
          return;
        }

        const pid = room.nextId++;
        const existingIds = Array.from(room.peers.keys());
        for (const [, otherWs] of room.peers) {
          sendJson(otherWs, { op: "peer_joined", peer_id: pid });
        }
        room.peers.set(pid, ws);
        ws.roomCode = code;
        ws.peerId = pid;
        sendJson(ws, { op: "joined", code, peer_id: pid, peers: existingIds });
        return;
      }
      return;
    }

    // Binary Godot MultiplayerPeer packet: [4-byte int32 LE target] + [payload]
    if (!ws.roomCode || !ws.peerId) return;
    const room = rooms.get(ws.roomCode);
    if (!room) return;

    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (buf.length < 5) return;

    const target = buf.readInt32LE(0);
    const outBuf = Buffer.allocUnsafe(buf.length);
    outBuf.writeInt32LE(ws.peerId, 0);
    buf.copy(outBuf, 4, 4);

    if (target === 0) {
      for (const [pid, otherWs] of room.peers) {
        if (pid !== ws.peerId && otherWs.readyState === 1) {
          otherWs.send(outBuf, { binary: true });
        }
      }
    } else if (target > 0) {
      const dest = room.peers.get(target);
      if (dest && dest.readyState === 1) {
        dest.send(outBuf, { binary: true });
      }
    } else {
      const exclude = -target;
      for (const [pid, otherWs] of room.peers) {
        if (pid !== ws.peerId && pid !== exclude && otherWs.readyState === 1) {
          otherWs.send(outBuf, { binary: true });
        }
      }
    }
  });

  ws.on("close", () => leaveCurrentRoom(ws));
  ws.on("error", () => leaveCurrentRoom(ws));
});

function leaveCurrentRoom(ws) {
  if (!ws.roomCode) return;
  const code = ws.roomCode;
  const pid = ws.peerId;
  ws.roomCode = null;
  ws.peerId = 0;

  const room = rooms.get(code);
  if (!room) return;
  room.peers.delete(pid);

  if (pid === 1) {
    for (const [, otherWs] of room.peers) {
      sendJson(otherWs, { op: "host_left" });
      otherWs.roomCode = null;
      otherWs.peerId = 0;
    }
    rooms.delete(code);
  } else if (room.peers.size === 0) {
    rooms.delete(code);
  } else {
    for (const [, otherWs] of room.peers) {
      sendJson(otherWs, { op: "peer_left", peer_id: pid });
    }
  }
}

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Sylvan Vanguard WebSocket Relay listening on port ${PORT}`);
});
