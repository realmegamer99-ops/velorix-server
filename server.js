// VELORIX matchmaking + relay server
// Players connect with a WebSocket, press FIND MATCH, and get grouped into rooms of up to 6.
// The server only passes messages between the riders of one room (each phone simulates its own bike).

const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const ROOM_SIZE = 6;                                       // riders per ranked match
const MIN_PLAYERS = 2;                                     // a match can start with this many...
const FILL_WAIT_MS = Number(process.env.FILL_WAIT_MS || 20000); // ...after waiting this long for more
const MAX_MSG = 4096;

const queue = [];          // sockets that are searching
const rooms = new Map();   // room id -> { id, members: [ws] }
let readySince = 0;        // when the queue first had MIN_PLAYERS
let nextRoomId = 1;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end(
    "VELORIX server is running\n" +
    "players connected: " + wss.clients.size + "\n" +
    "searching: " + queue.length + "\n" +
    "matches running: " + rooms.size + "\n"
  );
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function clean(v, max, fallback) {
  const s = String(v === undefined || v === null ? "" : v).replace(/[^\w .\-]/g, "").trim().slice(0, max);
  return s === "" ? fallback : s;
}

function removeFromQueue(ws) {
  const i = queue.indexOf(ws);
  if (i !== -1) queue.splice(i, 1);
  if (queue.length < MIN_PLAYERS) readySince = 0;
}

function sendQueue() {
  const now = Date.now();
  let left = -1;
  if (readySince) left = Math.max(0, Math.ceil((FILL_WAIT_MS - (now - readySince)) / 1000));
  for (const ws of queue) send(ws, { t: "queue", n: queue.length, need: ROOM_SIZE, left });
}

function startRoom(list) {
  const room = { id: nextRoomId++, members: list };
  rooms.set(room.id, room);
  const players = {};
  list.forEach((ws, i) => {
    ws.pid = i + 1;
    ws.room = room;
    ws.state = "room";
    players[ws.pid] = { name: ws.info.name, skin: ws.info.skin, tier: ws.info.tier };
  });
  const seed = Math.floor(Math.random() * 1000000);
  for (const ws of list) send(ws, { t: "start", you: ws.pid, players, room: room.id, seed });
  console.log("match " + room.id + " started with " + list.length + " riders");
}

function tryStart() {
  while (queue.length >= ROOM_SIZE) startRoom(queue.splice(0, ROOM_SIZE));
  if (queue.length >= MIN_PLAYERS) {
    if (!readySince) readySince = Date.now();
  } else {
    readySince = 0;
  }
  sendQueue();
}

function leaveRoom(ws) {
  const room = ws.room;
  if (!room) return;
  room.members = room.members.filter((m) => m !== ws);
  for (const m of room.members) send(m, { t: "left", id: ws.pid });
  if (room.members.length === 0) {
    rooms.delete(room.id);
    console.log("match " + room.id + " ended");
  }
  ws.room = null;
  ws.pid = 0;
  ws.state = "idle";
}

wss.on("connection", (ws) => {
  ws.alive = true;
  ws.state = "idle";
  ws.room = null;
  ws.pid = 0;
  ws.info = null;

  ws.on("pong", () => { ws.alive = true; });
  ws.on("error", () => {});
  ws.on("close", () => {
    removeFromQueue(ws);
    leaveRoom(ws);
    sendQueue();
  });

  ws.on("message", (data) => {
    let m;
    try { m = JSON.parse(data.toString()); } catch (e) { return; }
    if (!m || typeof m !== "object") return;

    if (m.t === "find") {
      if (ws.state !== "idle") return;
      const tier = Math.max(0, Math.min(6, parseInt(m.tier) || 0));
      ws.info = { name: clean(m.name, 14, "Rider"), skin: clean(m.skin, 20, "classic"), tier };
      ws.state = "queue";
      queue.push(ws);
      tryStart();
    } else if (m.t === "cancel") {
      if (ws.state === "queue") {
        removeFromQueue(ws);
        ws.state = "idle";
        sendQueue();
      }
    } else if (m.t === "leave") {
      removeFromQueue(ws);
      leaveRoom(ws);
      ws.state = "idle";
      sendQueue();
    } else if (m.t === "msg") {
      if (ws.state !== "room" || !ws.room) return;
      if (!Array.isArray(m.d) || m.d.length > 8) return;
      const out = JSON.stringify({ t: "msg", from: ws.pid, k: String(m.k).slice(0, 12), d: m.d });
      for (const other of ws.room.members) {
        if (other !== ws && other.readyState === 1) other.send(out);
      }
    }
  });
});

// start a match when enough riders waited long enough
setInterval(() => {
  if (queue.length >= MIN_PLAYERS && readySince && Date.now() - readySince >= FILL_WAIT_MS) {
    startRoom(queue.splice(0, ROOM_SIZE));
    readySince = queue.length >= MIN_PLAYERS ? Date.now() : 0;
  }
  sendQueue();
}, 1000);

// drop connections that went silent
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 25000);

server.listen(PORT, () => console.log("VELORIX server listening on port " + PORT));
