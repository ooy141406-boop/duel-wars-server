const http = require("http");
const WebSocket = require("ws");
const { randomUUID } = require("crypto");

const PORT = process.env.PORT || 10000;
const queue = [];
const matches = new Map();

const server = http.createServer((req, res) => {
  const body = JSON.stringify({
    status: "ok",
    game: "Duel Wars",
    waiting: queue.length,
    activeMatches: new Set([...matches.values()].map(m => m.matchId)).size
  });
  res.writeHead(200, {
    "Content-Type": "application/json; charset=utf-8",
    "Access-Control-Allow-Origin": "*"
  });
  res.end(body);
});

const wss = new WebSocket.Server({ server, maxPayload: 256 * 1024 });

function send(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function removeFromQueue(ws) {
  const i = queue.indexOf(ws);
  if (i !== -1) queue.splice(i, 1);
}

function leaveMatch(ws, reason = "opponent_left") {
  const match = matches.get(ws);
  if (!match) return;
  matches.delete(ws);
  matches.delete(match.opponent);
  send(match.opponent, { type: reason, matchId: match.matchId });
}

function joinQueue(ws) {
  if (matches.has(ws) || queue.includes(ws)) return;

  // Remove stale sockets and choose a random waiting opponent.
  for (let i = queue.length - 1; i >= 0; i--) {
    if (queue[i].readyState !== WebSocket.OPEN) queue.splice(i, 1);
  }

  if (queue.length === 0) {
    queue.push(ws);
    send(ws, { type: "waiting", message: "در جستجوی حریف..." });
    return;
  }

  const index = Math.floor(Math.random() * queue.length);
  const opponent = queue.splice(index, 1)[0];
  const matchId = randomUUID();

  matches.set(ws, { matchId, opponent, player: 1 });
  matches.set(opponent, { matchId, opponent: ws, player: 2 });

  send(ws, { type: "match_found", matchId, player: 1 });
  send(opponent, { type: "match_found", matchId, player: 2 });
  console.log("Match created:", matchId);
}

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });
  send(ws, { type: "connected" });

  ws.on("message", (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return send(ws, { type: "error", message: "Invalid JSON" });
    }

    if (!data || typeof data.type !== "string") return;

    if (data.type === "join_queue") {
      joinQueue(ws);
      return;
    }

    if (data.type === "leave_queue") {
      removeFromQueue(ws);
      leaveMatch(ws, "opponent_left");
      send(ws, { type: "queue_left" });
      return;
    }

    // Relay game events only to the opponent in this player's match.
    const match = matches.get(ws);
    if (!match) {
      return send(ws, { type: "error", message: "Not in a match" });
    }

    const allowed = new Set([
      "ready",
      "draft_pick",
      "placement",
      "battle_start",
      "game_action",
      "game_state",
      "battle_result",
      "rematch"
    ]);

    if (!allowed.has(data.type)) return;

    send(match.opponent, {
      ...data,
      matchId: match.matchId,
      fromPlayer: match.player
    });
  });

  ws.on("close", () => {
    removeFromQueue(ws);
    leaveMatch(ws);
  });

  ws.on("error", () => {
    removeFromQueue(ws);
    leaveMatch(ws);
  });
});

// Keep connections alive; Render may otherwise close idle WebSockets.
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on("close", () => clearInterval(heartbeat));

server.listen(PORT, "0.0.0.0", () => {
  console.log("Duel Wars server listening on", PORT);
});
