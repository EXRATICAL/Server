const http = require("http");
const crypto = require("crypto");
const WebSocket = require("ws");

const rooms = new Map();
const peers = new Map();

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("Ghost game lobby service is running.");
    return;
  }

  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Ghost game lobby service");
});

const wss = new WebSocket.Server({ server });

function send(socket, data) {
  if (socket.readyState === WebSocket.OPEN) {
    socket.send(JSON.stringify(data));
  }
}

function broadcast(room, data) {
  for (const peerId of room.players) {
    const socket = peers.get(peerId);
    if (socket) send(socket, data);
  }
}

function removePeer(socket) {
  const peerId = socket.peerId;
  if (!peerId) return;

  peers.delete(peerId);

  const code = socket.roomCode;
  if (!code) return;

  const room = rooms.get(code);
  if (!room) return;

  room.players.delete(peerId);

  if (room.hostId === peerId) {
    // This first version closes the lobby if its host leaves.
    for (const remainingId of room.players) {
      const remainingSocket = peers.get(remainingId);
      if (remainingSocket) {
        send(remainingSocket, { type: "room_closed" });
        remainingSocket.roomCode = null;
      }
    }
    rooms.delete(code);
    return;
  }

  if (room.players.size === 0) {
    rooms.delete(code);
  } else {
    broadcast(room, {
      type: "player_count",
      playerCount: room.players.size
    });
  }
}

wss.on("connection", (socket) => {
  socket.peerId = crypto.randomUUID();
  socket.roomCode = null;
  peers.set(socket.peerId, socket);

  socket.on("message", (raw) => {
    let message;
    try {
      message = JSON.parse(raw.toString());
    } catch {
      send(socket, { type: "error", message: "Invalid JSON message." });
      return;
    }

    if (message.type === "heartbeat") return;

    if (message.type === "join") {
      if (socket.roomCode) {
        send(socket, { type: "error", message: "This connection already joined a lobby." });
        return;
      }

      const code = String(message.code || "").trim().toUpperCase();

      if (!/^[A-Z0-9]{4,12}$/.test(code)) {
        send(socket, { type: "error", message: "Room code must be 4–12 letters/numbers." });
        return;
      }

      let room = rooms.get(code);
      let role = "client";

      if (!room) {
        room = {
          hostId: socket.peerId,
          players: new Set()
        };
        rooms.set(code, room);
        role = "host";
      }

      room.players.add(socket.peerId);
      socket.roomCode = code;

      send(socket, {
        type: "joined",
        role,
        code,
        playerId: socket.peerId,
        playerCount: room.players.size
      });

      broadcast(room, {
        type: "player_count",
        playerCount: room.players.size
      });
      return;
    }

    send(socket, { type: "error", message: "Unknown message type." });
  });

  socket.on("close", () => removePeer(socket));
  socket.on("error", () => removePeer(socket));
});

const port = process.env.PORT || 3000;
server.listen(port, "0.0.0.0", () => {
  console.log(`Lobby service listening on port ${port}`);
});