
const http = require("http");
const WebSocket = require("ws");
const { randomUUID } = require("crypto");

const PORT = process.env.PORT || 3000;
let queue = [];
const matches = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "application/json"
  });
  res.end(JSON.stringify({
    status: "ok",
    game: "Duel Wars",
    waiting: queue.length
  }));
});

const wss = new WebSocket.Server({ server });

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function removeQueue(ws) {
  queue = queue.filter(p => p !== ws);
}

function joinQueue(ws) {
  if (matches.has(ws) || queue.includes(ws)) return;

  const candidates = queue.filter(
    p => p.readyState === WebSocket.OPEN
  );

  if (!candidates.length) {
    queue.push(ws);
    send(ws, { type: "waiting" });
    return;
  }

  const index = Math.floor(Math.random() * candidates.length);
  const opponent = candidates[index];

  removeQueue(opponent);

  const matchId = randomUUID();

  matches.set(ws, { matchId, opponent });
  matches.set(opponent, { matchId, opponent: ws });

  send(ws, { type: "match_found", matchId, player: 1 });
  send(opponent, { type: "match_found", matchId, player: 2 });
}

function disconnect(ws) {
  removeQueue(ws);

  const match = matches.get(ws);
  if (!match) return;

  matches.delete(ws);
  matches.delete(match.opponent);

  send(match.opponent, { type: "opponent_left" });
}

wss.on("connection", ws => {
  send(ws, { type: "connected" });

  ws.on("message", raw => {
    try {
      const data = JSON.parse(raw);

      if (data.type === "join_queue") joinQueue(ws);
      if (data.type === "leave_queue") removeQueue(ws);
    } catch {}
  });

  ws.on("close", () => disconnect(ws));
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("Duel Wars server started:", PORT);
});
