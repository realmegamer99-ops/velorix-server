// VELORIX server v2
// - matchmaking by rating (close riders are grouped first; the range widens while you wait)
// - relay of the match messages (each phone simulates its own bike)
// - reconnect: a rider who loses signal keeps the seat for 20 seconds
// - leaderboards: global, weekly, clans
// - friends: friend codes, online status, invites
// Old game versions keep working (the new fields are optional).

const http = require("http");
const fs = require("fs");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const ROOM_SIZE = 6;
const MIN_PLAYERS = 2;
const FILL_WAIT_MS = Number(process.env.FILL_WAIT_MS || 20000);
const MAX_MSG = 4096;
const GRACE_MS = 20000;                  // how long a lost rider keeps the seat
const RATING_START = 300;                // starting allowed rating difference
const RATING_PER_SEC = 25;               // the allowed difference grows this much per second of waiting
const DATA_FILE = process.env.DATA_FILE || "./velorix-data.json";
const MAX_KNOWN = 5000;
// ---- anti-cheat limits ----
const RATE_MAX = 90;                     // match messages per second one rider may send (a real phone sends about 30)
const MAX_SPEED = 100;                   // metres per second a bike can move (real top speed with boosts is about 55)
const ARENA_LIMIT = 260;                 // nobody can be farther from the middle than this
const STRIKES_KICK = 12;                 // this many broken rules within 10 seconds = removed from the server
const KINDS = { state: 1, crash: 1, ability: 1, emote: 1 };

const queue = [];
const rooms = new Map();
const ghosts = new Map();                // token -> { room, pid, timer, name }
const online = new Map();                // uid -> Set of sockets
let nextRoomId = 1;

// ---------- saved player data (leaderboards) ----------
let db = { week: 0, players: {} };
let dirty = false;
try { db = JSON.parse(fs.readFileSync(DATA_FILE, "utf8")); } catch (e) {}
if (!db.players) db.players = {};

function weekKey() { return Math.floor((Date.now() - 4 * 86400000) / (7 * 86400000)); }   // changes every Monday (UTC)
function checkWeek() {
  const w = weekKey();
  if (db.week !== w) {
    db.week = w;
    for (const u in db.players) db.players[u].weekRp = 0;
    dirty = true;
  }
}
checkWeek();
function saveData() {
  if (!dirty) return;
  dirty = false;
  fs.writeFile(DATA_FILE, JSON.stringify(db), () => {});
}
setInterval(() => { checkWeek(); saveData(); }, 30000);
process.on("SIGTERM", () => { try { fs.writeFileSync(DATA_FILE, JSON.stringify(db)); } catch (e) {} process.exit(0); });

function validUid(u) { return typeof u === "string" && /^[a-f0-9]{16}$/.test(u); }
function codeOf(uid) { return uid.slice(0, 8).toUpperCase(); }
function cleanTag(t) { return String(t || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 4); }

function touchPlayer(uid, info) {
  if (!validUid(uid)) return null;
  checkWeek();
  let p = db.players[uid];
  if (!p) {
    p = db.players[uid] = { name: "Rider", tag: "", rp: 0, tier: 0, weekRp: 0, seen: 0 };
    const keys = Object.keys(db.players);
    if (keys.length > MAX_KNOWN) {                 // forget the player who was seen longest ago
      keys.sort((a, b) => db.players[a].seen - db.players[b].seen);
      delete db.players[keys[0]];
    }
  }
  if (info.name !== undefined) p.name = clean(info.name, 22, p.name);
  if (info.tag !== undefined) p.tag = cleanTag(info.tag);
  if (info.tier !== undefined) p.tier = Math.max(0, Math.min(6, parseInt(info.tier) || 0));
  if (info.rp !== undefined) {
    const rp = Math.max(0, Math.min(100000, parseInt(info.rp) || 0));
    const diff = rp - p.rp;
    if (p.known && diff > 0 && diff <= 300) p.weekRp += diff;       // weekly board = rank points won this week
    p.known = true;
    p.rp = rp;
  }
  p.seen = Date.now();
  dirty = true;
  return p;
}

function statusOf(uid) {
  const set = online.get(uid);
  if (!set || set.size === 0) return "offline";
  let st = "online";
  for (const w of set) {
    if (w.state === "room") return "match";
    if (w.state === "queue") st = "search";
  }
  return st;
}

function addOnline(ws, uid) {
  if (!validUid(uid)) return;
  ws.uid = uid;
  if (!online.has(uid)) online.set(uid, new Set());
  online.get(uid).add(ws);
}
function dropOnline(ws) {
  if (ws.uid && online.has(ws.uid)) {
    online.get(ws.uid).delete(ws);
    if (online.get(ws.uid).size === 0) online.delete(ws.uid);
  }
}

// ---------- anti-cheat ----------
function strike(ws, why) {
  const now = Date.now();
  ws.strikes = (ws.strikes || []).filter((t) => now - t < 10000);
  ws.strikes.push(now);
  if (ws.strikes.length >= STRIKES_KICK) {
    console.log("kicked a rider: " + why);
    send(ws, { t: "kicked", why });
    ws.terminate();
  }
}

// returns true when the message is fine to pass on
function checkMsg(ws, m) {
  const now = Date.now();
  // 1) not too many messages per second
  if (now - (ws.rateT || 0) >= 1000) { ws.rateT = now; ws.rateN = 0; }
  ws.rateN = (ws.rateN || 0) + 1;
  if (ws.rateN > RATE_MAX) { strike(ws, "flood"); return false; }
  // 2) only known message kinds, with numbers inside
  const k = String(m.k);
  if (!KINDS[k]) { strike(ws, "kind"); return false; }
  for (const v of m.d) if (typeof v !== "number" || !isFinite(v)) { strike(ws, "number"); return false; }
  if (k === "ability" && (m.d.length < 1 || m.d[0] < 0 || m.d[0] > 5000)) { strike(ws, "ability"); return false; }
  if (k === "emote" && (m.d.length < 1 || m.d[0] < 0 || m.d[0] > 12)) { strike(ws, "emote"); return false; }
  if (k === "crash" && m.d.length < 1) return false;
  if (k === "state") {
    if (m.d.length < 5) { strike(ws, "state"); return false; }
    const x = m.d[0], y = m.d[1], z = m.d[2];
    // 3) inside the arena
    if (Math.abs(x) > ARENA_LIMIT || Math.abs(z) > ARENA_LIMIT || y < -10 || y > 80) { strike(ws, "outside"); return false; }
    // 4) not faster than a bike can go (teleport / speed hack)
    if (ws.lastPos) {
      const dt = Math.max(0.02, (now - ws.lastPos.t) / 1000);
      const dist = Math.hypot(x - ws.lastPos.x, z - ws.lastPos.z);
      if (dist > MAX_SPEED * dt + 10) { strike(ws, "speed"); ws.lastPos = { x: ws.lastPos.x, z: ws.lastPos.z, t: ws.lastPos.t }; return false; }
    }
    ws.lastPos = { x, z, t: now };
  }
  return true;
}

// ---------- http ----------
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end(
    "VELORIX server v2 is running\n" +
    "players connected: " + wss.clients.size + "\n" +
    "searching: " + queue.length + "\n" +
    "matches running: " + rooms.size + "\n" +
    "known riders: " + Object.keys(db.players).length + "\n"
  );
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function clean(v, max, fallback) {
  const s = String(v === undefined || v === null ? "" : v).replace(/[^\w .\-\[\]]/g, "").trim().slice(0, max);
  return s === "" ? fallback : s;
}

// ---------- matchmaking ----------
function removeFromQueue(ws) {
  const i = queue.indexOf(ws);
  if (i !== -1) queue.splice(i, 1);
}

// the riders that fit the longest waiting rider (closest rating first)
function groupFor(anchor, now) {
  const spread = RATING_START + ((now - anchor.queuedAt) / 1000) * RATING_PER_SEC;
  return queue
    .filter((w) => Math.abs(w.info.rp - anchor.info.rp) <= spread)
    .sort((a, b) => Math.abs(a.info.rp - anchor.info.rp) - Math.abs(b.info.rp - anchor.info.rp))
    .slice(0, ROOM_SIZE);
}

function startRoom(list) {
  const room = { id: nextRoomId++, members: list, ghosts: 0 };
  rooms.set(room.id, room);
  const players = {};
  list.forEach((ws, i) => {
    removeFromQueue(ws);
    ws.pid = i + 1;
    ws.room = room;
    ws.state = "room";
    ws.token = crypto.randomBytes(8).toString("hex");
    players[ws.pid] = { name: ws.info.name, skin: ws.info.skin, tier: ws.info.tier };
  });
  const seed = Math.floor(Math.random() * 1000000);
  for (const ws of list) send(ws, { t: "start", you: ws.pid, players, room: room.id, seed, token: ws.token });
  console.log("match " + room.id + " started with " + list.length + " riders");
}

function tryStart() {
  const now = Date.now();
  let guard = 20;
  while (queue.length >= MIN_PLAYERS && guard-- > 0) {
    const anchor = queue[0];
    const g = groupFor(anchor, now);
    const waited = now - anchor.queuedAt;
    if (g.length >= ROOM_SIZE || (g.length >= MIN_PLAYERS && waited >= FILL_WAIT_MS)) startRoom(g);
    else break;
  }
  sendQueue();
}

function sendQueue() {
  const now = Date.now();
  let left = -1;
  if (queue.length >= MIN_PLAYERS) {
    const anchor = queue[0];
    if (groupFor(anchor, now).length >= MIN_PLAYERS) left = Math.max(0, Math.ceil((FILL_WAIT_MS - (now - anchor.queuedAt)) / 1000));
  }
  for (const ws of queue) send(ws, { t: "queue", n: queue.length, need: ROOM_SIZE, left });
}

// ---------- rooms, leaving and reconnecting ----------
function endRoomIfEmpty(room) {
  if (room.members.length === 0 && room.ghosts === 0) {
    rooms.delete(room.id);
    console.log("match " + room.id + " ended");
  }
}

function leaveRoom(ws, keepSeat) {
  const room = ws.room;
  ws.lastPos = null;
  if (!room) return;
  room.members = room.members.filter((m) => m !== ws);
  const pid = ws.pid;
  const token = ws.token;
  ws.room = null;
  ws.pid = 0;
  ws.state = "idle";
  ws.token = null;
  if (keepSeat && token && room.members.length > 0) {
    room.ghosts++;
    const g = { room, pid, token };
    g.timer = setTimeout(() => {
      ghosts.delete(token);
      room.ghosts--;
      for (const m of room.members) send(m, { t: "left", id: pid });
      endRoomIfEmpty(room);
    }, GRACE_MS);
    ghosts.set(token, g);
  } else {
    for (const m of room.members) send(m, { t: "left", id: pid });
    endRoomIfEmpty(room);
  }
}

function resume(ws, token) {
  const g = ghosts.get(String(token));
  if (!g || g.room.members.length === 0) { send(ws, { t: "resume_fail" }); return; }
  clearTimeout(g.timer);
  ghosts.delete(g.token);
  g.room.ghosts--;
  ws.room = g.room;
  ws.pid = g.pid;
  ws.token = g.token;
  ws.state = "room";
  g.room.members.push(ws);
  send(ws, { t: "resumed", you: g.pid });
  console.log("rider " + g.pid + " came back to match " + g.room.id);
}

// ---------- leaderboards and friends ----------
function boardRows(kind) {
  const list = Object.values(db.players);
  if (kind === "week") {
    return list.filter((p) => p.weekRp > 0).sort((a, b) => b.weekRp - a.weekRp).slice(0, 50)
      .map((p) => ({ n: p.name, g: p.tag, t: p.tier, s: p.weekRp }));
  }
  if (kind === "clan") {
    const clans = {};
    for (const p of list) {
      if (!p.tag || p.rp <= 0) continue;
      (clans[p.tag] = clans[p.tag] || []).push(p.rp);
    }
    return Object.keys(clans).map((tag) => {
      const arr = clans[tag].sort((a, b) => b - a);
      return { n: tag, g: tag, t: 0, s: arr.slice(0, 10).reduce((a, b) => a + b, 0), m: arr.length };
    }).sort((a, b) => b.s - a.s).slice(0, 30);
  }
  return list.filter((p) => p.rp > 0).sort((a, b) => b.rp - a.rp).slice(0, 50)
    .map((p) => ({ n: p.name, g: p.tag, t: p.tier, s: p.rp }));
}

function findByCode(code) {
  code = String(code || "").toLowerCase();
  if (!/^[a-f0-9]{8}$/.test(code)) return null;
  for (const uid in db.players) if (uid.startsWith(code)) return uid;
  return null;
}

wss.on("connection", (ws) => {
  ws.alive = true;
  ws.state = "idle";
  ws.room = null;
  ws.pid = 0;
  ws.info = null;
  ws.uid = null;
  ws.token = null;
  ws.msgs = 0;
  ws.lastPos = null;

  ws.on("pong", () => { ws.alive = true; });
  ws.on("error", () => {});
  ws.on("close", () => {
    removeFromQueue(ws);
    leaveRoom(ws, true);          // keeps the seat for a short time in case it was only lost signal
    dropOnline(ws);
    sendQueue();
  });

  ws.on("message", (data) => {
    let m;
    try { m = JSON.parse(data.toString()); } catch (e) { return; }
    if (!m || typeof m !== "object") return;

    if (m.t === "msg") {          // the fast path: match messages
      if (ws.state !== "room" || !ws.room) return;
      if (!Array.isArray(m.d) || m.d.length > 8) return;
      if (!checkMsg(ws, m)) return;
      const out = JSON.stringify({ t: "msg", from: ws.pid, k: String(m.k).slice(0, 12), d: m.d });
      for (const other of ws.room.members) {
        if (other !== ws && other.readyState === 1) other.send(out);
      }
    } else if (m.t === "find") {
      if (ws.state !== "idle") return;
      const tier = Math.max(0, Math.min(6, parseInt(m.tier) || 0));
      const rp = Math.max(0, Math.min(100000, parseInt(m.rp) || 0));
      ws.info = { name: clean(m.name, 22, "Rider"), skin: clean(m.skin, 20, "classic"), tier, rp };
      if (validUid(m.uid)) { addOnline(ws, m.uid); touchPlayer(m.uid, { name: ws.info.name, tag: m.tag, tier, rp: m.rp }); }
      ws.state = "queue";
      ws.queuedAt = Date.now();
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
      leaveRoom(ws, false);
      ws.state = "idle";
      sendQueue();
    } else if (m.t === "resume") {
      resume(ws, m.token);
    } else if (m.t === "hello") {                    // the app is open: lets friends see you online
      if (!validUid(m.uid)) return;
      dropOnline(ws);
      addOnline(ws, m.uid);
      touchPlayer(m.uid, { name: m.name, tag: m.tag, tier: m.tier });
    } else if (m.t === "lb") {
      checkWeek();
      const kind = m.kind === "week" || m.kind === "clan" ? m.kind : "global";
      const rows = boardRows(kind);
      let me = null;
      if (validUid(m.uid) && db.players[m.uid]) {
        const p = db.players[m.uid];
        const all = kind === "clan" ? boardRows("clan") : null;
        let pos = -1;
        if (kind === "clan") {
          pos = all.findIndex((r) => r.g === p.tag) + 1 || -1;
        } else {
          const key = kind === "week" ? "weekRp" : "rp";
          if (p[key] > 0) pos = Object.values(db.players).filter((q) => q[key] > p[key]).length + 1;
        }
        me = { pos, s: kind === "week" ? p.weekRp : p.rp, g: p.tag };
      }
      send(ws, { t: "lb", kind, rows, me, week_left: Math.max(0, Math.ceil(((db.week + 1) * 7 * 86400000 + 4 * 86400000 - Date.now()) / 3600000)) });
    } else if (m.t === "fr_find") {
      const uid = findByCode(m.code);
      if (!uid) { send(ws, { t: "fr_found", ok: false, code: String(m.code || "").slice(0, 8) }); return; }
      const p = db.players[uid];
      send(ws, { t: "fr_found", ok: true, code: codeOf(uid), name: p.name, tag: p.tag, rp: p.rp, tier: p.tier });
    } else if (m.t === "fr_status") {
      if (!Array.isArray(m.codes)) return;
      const list = [];
      for (const c of m.codes.slice(0, 50)) {
        const uid = findByCode(c);
        if (!uid) { list.push({ code: String(c).slice(0, 8), st: "offline" }); continue; }
        const p = db.players[uid];
        list.push({ code: codeOf(uid), name: p.name, tag: p.tag, rp: p.rp, tier: p.tier, st: statusOf(uid) });
      }
      send(ws, { t: "fr_status", list });
    } else if (m.t === "fr_invite") {
      if (!ws.uid) return;
      const uid = findByCode(m.code);
      if (!uid || !online.has(uid)) return;
      const from = db.players[ws.uid] ? db.players[ws.uid].name : "A friend";
      const ip = String(m.ip || "").replace(/[^0-9.]/g, "").slice(0, 15);
      for (const s of online.get(uid)) send(s, { t: "invite", from, ip, code: codeOf(ws.uid) });
    }
  });
});

// riders who waited long enough start together; the lobby counter refreshes
setInterval(() => { tryStart(); }, 1000);

// drop connections that went silent
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 25000);

server.listen(PORT, () => console.log("VELORIX server v2 listening on port " + PORT));
