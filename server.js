// VELORIX server v4 (v3 + FRIENDS ROOMS with a 5-letter code that works anywhere in the world)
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
const MAX_SAVE = 70000;                  // a cloud save may be this big (only the "acct_save" message)
const GOOGLE_CLIENT_ID = process.env.GOOGLE_CLIENT_ID || "";   // optional: only accept Google tokens made for your app
const KV_URL = process.env.UPSTASH_REDIS_REST_URL || "";        // optional free database so clans and saves survive restarts
const KV_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || "";
const CLAN_MAX = 30;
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

const LOBBY_MAX = 8;                     // riders in one friends room
const CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";     // no 0/O/1/I: easy to read out loud
const lobbies = new Map();               // room code -> { code, host, members, nextPid }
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
process.on("SIGTERM", () => { try { db.clans = clans; fs.writeFileSync(DATA_FILE, JSON.stringify(db)); } catch (e) {} process.exit(0); });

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
  if (info.tag !== undefined && !p.clanId) p.tag = cleanTag(info.tag);       // a real clan member's tag comes from the clan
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
    "VELORIX server v4 is running\n" +
    "players connected: " + wss.clients.size + "\n" +
    "searching: " + queue.length + "\n" +
    "matches running: " + rooms.size + "\n" +
    "friends rooms waiting: " + lobbies.size + "\n" +
    "known riders: " + Object.keys(db.players).length + "\n"
  );
});

const wss = new WebSocketServer({ server, maxPayload: MAX_SAVE + 2000 });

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

function startRoom(list, opts) {
  const room = { id: nextRoomId++, members: list, ghosts: 0, rules: (opts && opts.rules) ? opts.rules : null, votes: new Set() };
  rooms.set(room.id, room);
  const players = {};
  list.forEach((ws, i) => {
    removeFromQueue(ws);
    ws.pid = i + 1;
    ws.room = room;
    ws.state = "room";
    ws.token = crypto.randomBytes(8).toString("hex");
    ws.lobby = null;
    players[ws.pid] = { name: ws.info.name, skin: ws.info.skin, tier: ws.info.tier };
  });
  const seed = Math.floor(Math.random() * 1000000);
  for (const ws of list) {
    const msg = { t: "start", you: ws.pid, players, room: room.id, seed, token: ws.token };
    if (opts && opts.rules) { msg.cfg = opts.rules; msg.friends = true; }
    send(ws, msg);
  }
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

// ---------- friends rooms (join with a code, from anywhere) ----------
function newCode() {
  for (let tries = 0; tries < 50; tries++) {
    let c = "";
    for (let i = 0; i < 5; i++) c += CODE_CHARS[crypto.randomInt(CODE_CHARS.length)];
    if (!lobbies.has(c)) return c;
  }
  return null;
}
function infoFrom(m) {
  return { name: clean(m.name, 22, "Rider"), skin: clean(m.skin, 20, "classic"), tier: Math.max(0, Math.min(6, parseInt(m.tier) || 0)), rp: Math.max(0, Math.min(100000, parseInt(m.rp) || 0)) };
}
function sendLobby(l) {
  const players = {};
  for (const m of l.members) players[m.lpid] = { name: m.info.name, skin: m.info.skin, tier: m.info.tier };
  for (const m of l.members) send(m, { t: "lobby", code: l.code, you: m.lpid, host: l.host.lpid, players });
}
function leaveLobby(ws) {
  const l = ws.lobby;
  if (!l) return;
  ws.lobby = null;
  if (ws.state === "lobby") ws.state = "idle";
  l.members = l.members.filter((m) => m !== ws);
  if (l.host === ws) {                       // the host left: the room closes
    for (const m of l.members) { m.lobby = null; if (m.state === "lobby") m.state = "idle"; send(m, { t: "room_closed" }); }
    lobbies.delete(l.code);
  } else if (l.members.length === 0) lobbies.delete(l.code);
  else sendLobby(l);
}
function cleanRules(r) {
  const out = {};
  if (!r || typeof r !== "object") return out;
  for (const k of Object.keys(r).slice(0, 30)) {
    if (!/^[a-z_0-9]{1,24}$/.test(k)) continue;
    const v = r[k];
    if (typeof v === "number" && isFinite(v)) out[k] = v;
    else if (typeof v === "boolean") out[k] = v;
    else if (typeof v === "string") out[k] = v.slice(0, 24);
  }
  return out;
}
function registerRider(ws, m) {
  if (validUid(m.uid)) { addOnline(ws, m.uid); touchPlayer(m.uid, { name: ws.info.name, tag: m.tag, tier: ws.info.tier, rp: m.rp }); }
}

// friends rooms: when every rider still in the room votes REMATCH, the same room plays again (new map seed)
function checkRematch(room) {
  if (!room.rules) return;
  const ids = [...room.votes];
  for (const m of room.members) send(m, { t: "rvote", ids });
  if (room.members.length < 2 || room.votes.size === 0) return;
  for (const m of room.members) if (!room.votes.has(m.pid)) return;
  room.votes = new Set();
  const players = {};
  for (const m of room.members) players[m.pid] = { name: m.info.name, skin: m.info.skin, tier: m.info.tier };
  const seed = Math.floor(Math.random() * 1000000);
  for (const m of room.members) {
    m.lastPos = null;
    send(m, { t: "start", you: m.pid, players, room: room.id, seed, token: m.token, cfg: room.rules, friends: true });
  }
  console.log("rematch in room " + room.id);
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
  if (room.votes) room.votes.delete(pid);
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
  if (room.rules && room.members.length > 0) checkRematch(room);      // the others may all have voted already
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
    return Object.values(clans).map((c) => ({ n: c.name, g: c.tag, t: 0, s: clanScore(c), m: Object.keys(c.members).length }))
      .filter((r) => r.s > 0).sort((a, b) => b.s - a.s).slice(0, 30);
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


// ======================================================================
//  CLANS and ACCOUNTS
// ======================================================================
const clans = {};                          // id -> clan
let acctCache = {};                        // account id -> { data, ts, email }

async function kv(cmd) {
  if (!KV_URL || !KV_TOKEN) return null;
  try {
    const r = await fetch(KV_URL, { method: "POST", headers: { Authorization: "Bearer " + KV_TOKEN, "Content-Type": "application/json" }, body: JSON.stringify(cmd) });
    const j = await r.json();
    return j.result === undefined ? null : j.result;
  } catch (e) { console.log("kv error: " + e); return null; }
}

function saveClan(c) {
  dirty = true;
  if (KV_URL) { kv(["SET", "clan:" + c.id, JSON.stringify(c)]); kv(["SADD", "clans", c.id]); }
}
function dropClan(c) {
  delete clans[c.id];
  dirty = true;
  if (KV_URL) { kv(["DEL", "clan:" + c.id]); kv(["SREM", "clans", c.id]); }
}

async function loadClans() {
  if (KV_URL) {
    const ids = await kv(["SMEMBERS", "clans"]);
    if (Array.isArray(ids)) for (const id of ids) {
      const raw = await kv(["GET", "clan:" + id]);
      try { const c = JSON.parse(raw); if (c && c.id) clans[c.id] = c; } catch (e) {}
    }
    console.log("clans loaded from the database: " + Object.keys(clans).length);
  } else {
    for (const c of Object.values(db.clans || {})) clans[c.id] = c;
  }
  // make sure every member points at their clan
  for (const c of Object.values(clans)) for (const uid in c.members) {
    const p = db.players[uid];
    if (p) { p.clanId = c.id; p.tag = c.tag; }
  }
}
// without the external database the clans live in the data file
const _saveData = saveData;
saveData = function () { db.clans = clans; _saveData(); };

function clanScore(c) {
  const arr = Object.keys(c.members).map((u) => (db.players[u] ? db.players[u].rp : 0)).sort((a, b) => b - a);
  return arr.slice(0, 10).reduce((a, b) => a + b, 0);
}
function clanRow(c) {
  return { id: c.id, name: c.name, tag: c.tag, desc: c.desc, open: c.open, members: Object.keys(c.members).length, max: CLAN_MAX, score: clanScore(c), emblem: c.emblem };
}
const ROLE_RANK = { leader: 3, officer: 2, member: 1 };
function clanOf(uid) {
  const p = db.players[uid];
  if (!p || !p.clanId) return null;
  const c = clans[p.clanId];
  if (!c || !c.members[uid]) { p.clanId = ""; return null; }
  return c;
}
function clanFull(c, uid) {
  const me = c.members[uid];
  const members = Object.keys(c.members).map((u) => {
    const p = db.players[u] || { name: "Rider", rp: 0, tier: 0 };
    return { code: codeOf(u), name: p.name, rp: p.rp, tier: p.tier, role: c.members[u].role, st: statusOf(u) };
  }).sort((a, b) => (ROLE_RANK[b.role] - ROLE_RANK[a.role]) || (b.rp - a.rp));
  const out = Object.assign(clanRow(c), { role: me ? me.role : "member", members, chat: c.chat.slice(-30) });
  if (me && ROLE_RANK[me.role] >= 2) {
    out.pending = c.pending.map((u) => { const p = db.players[u] || { name: "Rider", rp: 0, tier: 0 }; return { code: codeOf(u), name: p.name, rp: p.rp, tier: p.tier }; });
  }
  return out;
}
function uidByCodeIn(c, code) {
  code = String(code || "").toLowerCase();
  for (const u in c.members) if (u.startsWith(code)) return u;
  for (const u of c.pending) if (u.startsWith(code)) return u;
  return null;
}
function setMember(uid, c) {
  const p = db.players[uid];
  if (!p) return;
  p.clanId = c ? c.id : "";
  p.tag = c ? c.tag : "";
  dirty = true;
}
function pushClan(c, except) {
  for (const u in c.members) {
    const set = online.get(u);
    if (!set) continue;
    for (const s of set) if (s !== except) send(s, { t: "clan", clan: clanFull(c, u) });
  }
}
function cleanText(v, max) { return String(v || "").replace(/[^\w .!?,'\-]/g, "").trim().slice(0, max); }

async function verifyGoogle(idToken) {
  const r = await fetch("https://oauth2.googleapis.com/tokeninfo?id_token=" + encodeURIComponent(idToken));
  if (!r.ok) return null;
  const j = await r.json();
  if (!j.sub || (j.exp && Number(j.exp) * 1000 < Date.now() - 60000)) return null;
  if (GOOGLE_CLIENT_ID && j.aud !== GOOGLE_CLIENT_ID) return null;
  return { id: crypto.createHash("sha256").update("velorix|" + j.sub).digest("hex").slice(0, 24), email: String(j.email || ""), name: String(j.name || "") };
}

async function handleExtra(ws, m) {
  const t = m.t;
  // ----- accounts -----
  if (t === "acct_login") {
    if (typeof m.id_token !== "string" || m.id_token.length > 4000) return;
    const who = await verifyGoogle(m.id_token);
    if (!who) { send(ws, { t: "acct_err", why: "Google sign-in could not be checked" }); return; }
    ws.acct = who.id;
    ws.acctEmail = who.email;
    let rec = acctCache[who.id];
    if (!rec && KV_URL) { try { rec = JSON.parse(await kv(["GET", "acct:" + who.id])); } catch (e) { rec = null; } if (rec) acctCache[who.id] = rec; }
    send(ws, { t: "acct_ok", email: who.email, name: who.name, has_save: !!rec, ts: rec ? rec.ts : 0, persistent: !!KV_URL });
    return;
  }
  if (t === "acct_save") {
    if (!ws.acct) { send(ws, { t: "acct_err", why: "not signed in" }); return; }
    if (typeof m.data !== "string" || m.data.length > MAX_SAVE) { send(ws, { t: "acct_err", why: "save too big" }); return; }
    const rec = { data: m.data, ts: Date.now(), email: ws.acctEmail };
    acctCache[ws.acct] = rec;
    if (KV_URL) await kv(["SET", "acct:" + ws.acct, JSON.stringify(rec)]);
    else { db.accts = db.accts || {}; db.accts[ws.acct] = rec; dirty = true; }
    send(ws, { t: "acct_saved", ts: rec.ts });
    return;
  }
  if (t === "acct_load") {
    if (!ws.acct) { send(ws, { t: "acct_err", why: "not signed in" }); return; }
    let rec = acctCache[ws.acct] || (db.accts && db.accts[ws.acct]);
    if (!rec && KV_URL) { try { rec = JSON.parse(await kv(["GET", "acct:" + ws.acct])); } catch (e) { rec = null; } }
    send(ws, { t: "acct_data", data: rec ? rec.data : "", ts: rec ? rec.ts : 0 });
    return;
  }
  // ----- clans -----
  const uid = m.uid;
  if (!validUid(uid)) return;
  if (!ws.uid) addOnline(ws, uid);
  touchPlayer(uid, { name: m.pname });
  const err = (why) => send(ws, { t: "clan_err", why });
  const mine = clanOf(uid);

  if (t === "clan_info") {
    send(ws, { t: "clan", clan: mine ? clanFull(mine, uid) : null });
  } else if (t === "clan_search") {
    const q = cleanText(m.q, 16).toLowerCase();
    let list = Object.values(clans);
    if (q) list = list.filter((c) => c.name.toLowerCase().includes(q) || c.tag.toLowerCase() === q);
    list = list.map(clanRow).sort((a, b) => b.score - a.score).slice(0, 25);
    send(ws, { t: "clan_list", rows: list, q });
  } else if (t === "clan_create") {
    if (mine) return err("You are already in a clan. Leave it first.");
    const name = cleanText(m.name, 16);
    const tag = cleanTag(m.tag);
    if (name.length < 3) return err("The clan name needs at least 3 letters.");
    if (tag.length < 2) return err("The tag needs 2 to 4 letters or numbers.");
    for (const c of Object.values(clans)) {
      if (c.tag === tag) return err("That tag is taken.");
      if (c.name.toLowerCase() === name.toLowerCase()) return err("That name is taken.");
    }
    const id = crypto.randomBytes(5).toString("hex");
    const c = { id, name, tag, desc: cleanText(m.desc, 60), open: m.open !== false, emblem: Math.max(0, Math.min(7, parseInt(m.emblem) || 0)),
      created: Date.now(), members: {}, pending: [], chat: [] };
    c.members[uid] = { role: "leader", joined: Date.now() };
    clans[id] = c;
    setMember(uid, c);
    saveClan(c);
    send(ws, { t: "clan", clan: clanFull(c, uid), created: true });
  } else if (t === "clan_join") {
    if (mine) return err("You are already in a clan.");
    const c = clans[String(m.id)];
    if (!c) return err("That clan no longer exists.");
    if (Object.keys(c.members).length >= CLAN_MAX) return err("That clan is full.");
    if (c.open) {
      c.members[uid] = { role: "member", joined: Date.now() };
      c.chat.push({ n: "", t: (db.players[uid] ? db.players[uid].name : "A rider") + " joined the clan", ts: Date.now(), sys: true });
      setMember(uid, c);
      saveClan(c);
      send(ws, { t: "clan", clan: clanFull(c, uid), joined: true });
      pushClan(c, ws);
    } else {
      if (!c.pending.includes(uid)) c.pending.push(uid);
      if (c.pending.length > 40) c.pending.shift();
      saveClan(c);
      send(ws, { t: "clan_pending", name: c.name });
      pushClan(c, null);
    }
  } else if (t === "clan_leave") {
    if (!mine) return send(ws, { t: "clan", clan: null });
    delete mine.members[uid];
    setMember(uid, null);
    const left = Object.keys(mine.members);
    if (left.length === 0) { dropClan(mine); }
    else {
      if (!left.some((u) => mine.members[u].role === "leader")) {
        left.sort((a, b) => (ROLE_RANK[mine.members[b].role] - ROLE_RANK[mine.members[a].role]) || (mine.members[a].joined - mine.members[b].joined));
        mine.members[left[0]].role = "leader";
      }
      mine.chat.push({ n: "", t: (db.players[uid] ? db.players[uid].name : "A rider") + " left the clan", ts: Date.now(), sys: true });
      saveClan(mine);
      pushClan(mine, null);
    }
    send(ws, { t: "clan", clan: null, left: true });
  } else if (t === "clan_kick" || t === "clan_role" || t === "clan_accept" || t === "clan_deny") {
    if (!mine) return err("You are not in a clan.");
    const my = mine.members[uid].role;
    if (ROLE_RANK[my] < 2) return err("Only leaders and officers can do that.");
    const target = uidByCodeIn(mine, m.code);
    if (!target) return err("That rider was not found.");
    if (t === "clan_accept" || t === "clan_deny") {
      mine.pending = mine.pending.filter((u) => u !== target);
      if (t === "clan_accept") {
        const tp = db.players[target];
        if (tp && !clanOf(target) && Object.keys(mine.members).length < CLAN_MAX) {
          mine.members[target] = { role: "member", joined: Date.now() };
          setMember(target, mine);
          mine.chat.push({ n: "", t: tp.name + " joined the clan", ts: Date.now(), sys: true });
        }
      }
    } else if (t === "clan_kick") {
      if (!mine.members[target] || target === uid) return err("You cannot do that.");
      if (ROLE_RANK[mine.members[target].role] >= ROLE_RANK[my]) return err("You cannot remove someone of your rank or higher.");
      delete mine.members[target];
      setMember(target, null);
      mine.chat.push({ n: "", t: (db.players[target] ? db.players[target].name : "A rider") + " was removed", ts: Date.now(), sys: true });
      const set = online.get(target);
      if (set) for (const s of set) send(s, { t: "clan", clan: null, kicked: true });
    } else if (t === "clan_role") {
      if (my !== "leader") return err("Only the leader can change roles.");
      if (!mine.members[target] || target === uid) return err("You cannot do that.");
      const role = m.role === "officer" ? "officer" : (m.role === "leader" ? "leader" : "member");
      if (role === "leader") { mine.members[uid].role = "officer"; }
      mine.members[target].role = role;
    }
    saveClan(mine);
    send(ws, { t: "clan", clan: clanFull(mine, uid) });
    pushClan(mine, ws);
  } else if (t === "clan_edit") {
    if (!mine) return err("You are not in a clan.");
    if (mine.members[uid].role !== "leader") return err("Only the leader can edit the clan.");
    if (m.desc !== undefined) mine.desc = cleanText(m.desc, 60);
    if (m.open !== undefined) mine.open = !!m.open;
    if (m.emblem !== undefined) mine.emblem = Math.max(0, Math.min(7, parseInt(m.emblem) || 0));
    saveClan(mine);
    send(ws, { t: "clan", clan: clanFull(mine, uid) });
    pushClan(mine, ws);
  } else if (t === "clan_chat") {
    if (!mine) return err("You are not in a clan.");
    const text = cleanText(m.text, 80);
    if (!text) return;
    const now = Date.now();
    if (now - (ws.lastChat || 0) < 700) return;
    ws.lastChat = now;
    const p = db.players[uid];
    mine.chat.push({ n: p ? p.name : "Rider", t: text, ts: now });
    if (mine.chat.length > 40) mine.chat.shift();
    saveClan(mine);
    send(ws, { t: "clan", clan: clanFull(mine, uid) });
    pushClan(mine, ws);
  }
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
    leaveLobby(ws);
    leaveRoom(ws, true);          // keeps the seat for a short time in case it was only lost signal
    dropOnline(ws);
    sendQueue();
  });

  ws.on("message", (data) => {
    let m;
    if (data.length > MAX_MSG && !(data.length <= MAX_SAVE + 2000 && data.toString().indexOf('"acct_save"') > -1)) return;
    try { m = JSON.parse(data.toString()); } catch (e) { return; }
    if (!m || typeof m !== "object") return;

    if (typeof m.t === "string" && (m.t.startsWith("clan_") || m.t.startsWith("acct_"))) {
      handleExtra(ws, m).catch((e) => console.log("extra error: " + e));
      return;
    }

    if (m.t === "ping") {         // lets the game show your ping
      try { ws.send(JSON.stringify({ t: "pong", c: m.c })); } catch (e) {}
      return;
    }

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
    } else if (m.t === "room_create") {
      if (ws.state !== "idle") return;
      const code = newCode();
      if (!code) { send(ws, { t: "room_err", why: "The server is busy. Try again." }); return; }
      ws.info = infoFrom(m);
      registerRider(ws, m);
      const l = { code, host: ws, members: [ws], nextPid: 2 };
      ws.lpid = 1;
      ws.lobby = l;
      ws.state = "lobby";
      lobbies.set(code, l);
      sendLobby(l);
    } else if (m.t === "room_join") {
      if (ws.state !== "idle") return;
      const code = String(m.code || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 5);
      const l = lobbies.get(code);
      if (!l) { send(ws, { t: "room_err", why: "No room with the code " + code + ".\nCheck the letters, or ask your friend to create the room again." }); return; }
      if (l.members.length >= LOBBY_MAX) { send(ws, { t: "room_err", why: "That room is full." }); return; }
      ws.info = infoFrom(m);
      registerRider(ws, m);
      ws.lpid = l.nextPid++;
      ws.lobby = l;
      ws.state = "lobby";
      l.members.push(ws);
      sendLobby(l);
    } else if (m.t === "room_start") {
      const l = ws.lobby;
      if (!l || l.host !== ws) return;
      if (l.members.length < MIN_PLAYERS) { send(ws, { t: "room_note", why: "You need at least 2 players to start." }); return; }
      lobbies.delete(l.code);
      startRoom(l.members.slice(), { rules: cleanRules(m.rules) });
    } else if (m.t === "rematch") {
      const r = ws.room;
      if (!r || !r.rules || ws.state !== "room") return;
      r.votes.add(ws.pid);
      checkRematch(r);
    } else if (m.t === "cancel") {
      if (ws.state === "queue") {
        removeFromQueue(ws);
        ws.state = "idle";
        sendQueue();
      }
    } else if (m.t === "leave") {
      removeFromQueue(ws);
      leaveLobby(ws);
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
      const room = String(m.room || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 5);
      for (const s of online.get(uid)) send(s, { t: "invite", from, ip, room, code: codeOf(ws.uid) });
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

loadClans().then(() => server.listen(PORT, () => console.log("VELORIX server v4 listening on port " + PORT)));
