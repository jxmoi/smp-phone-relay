// SMP Phone relay server (v2).
//
// Every player's game connects here instead of to the Minecraft server, which is why the
// phone and voice chat work on ANY server (PvP HQ, mcpvp.club, Hypixel, singleplayer...).
//
// It stores nothing on disk: contacts and chat history live on each player's PC.
// Messages to offline players wait in memory until they log in.
//
// Run:  npm install && npm start
// Env:  PORT=8080        port to listen on (hosts like Render set this for you)
//       ALLOW_OFFLINE=1  skip the Mojang account check (testing only!)

const http = require("http");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT || 8080);
const ALLOW_OFFLINE = process.env.ALLOW_OFFLINE === "1";
const MAX_MSG_LEN = 256;
const MAX_QUEUED = 50;
const RING_TIMEOUT_MS = 30_000;
const NO_GROUP = new Set(["", "In menus", "Singleplayer"]);

// Audio frame kinds (first byte of binary frames)
const KIND_CALL = 1;
const KIND_PROXIMITY = 2;
const KIND_VIDEO = 3; // FaceTime frames (small JPEGs)

const byName = new Map();    // lowercase name -> ws
const byUuid = new Map();    // uuid -> ws
const queued = new Map();    // lowercase name -> [{from, text, ts}]
const calls = new Map();     // uuid -> { peer, state, timer }
const groups = new Map();    // where (server address) -> Set<ws>
// Blockgram photo posts (kept in memory; authors re-upload their own posts when they reconnect)
const posts = new Map();     // id -> { id, author, caption, ts, img: Buffer, likes: Set<lowercase name> }
const MAX_POSTS = 200;
const MAX_IMG = 160 * 1024;

const lc = (s) => String(s || "").toLowerCase();
function send(ws, obj) { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)); }

// ---------------------------------------------------------------- status

function statusOf(name) {
  const ws = byName.get(lc(name));
  return {
    name: ws ? ws.name : name,
    online: !!ws,
    where: ws && ws.shareWhere ? ws.where : "",
    inCall: !!(ws && calls.has(ws.uuid)),
  };
}
function pushStatus(ws) {
  if (!ws.watch) return;
  send(ws, { t: "status", list: [...ws.watch.values()].map(statusOf) });
}
// Everyone watching `name` gets a fresh status list.
function statusChanged(name) {
  const key = lc(name);
  for (const ws of byName.values()) if (ws.watch && ws.watch.has(key)) pushStatus(ws);
}

// ---------------------------------------------------------------- server groups (proximity voice)

function leaveGroup(ws) {
  const g = ws.group && groups.get(ws.group);
  if (g) {
    g.delete(ws);
    if (g.size === 0) groups.delete(ws.group);
    else pushNearby(ws.group);
  }
  ws.group = null;
}
function joinGroup(ws, where) {
  const key = NO_GROUP.has(where) ? null : lc(where);
  if (ws.group === key) return pushNearby(key);
  leaveGroup(ws);
  ws.group = key;
  if (!key) return send(ws, { t: "nearby", list: [] });
  if (!groups.has(key)) groups.set(key, new Set());
  groups.get(key).add(ws);
  pushNearby(key);
}
// Tells everyone on the same server which other players have the mod (and who has their phone out).
function pushNearby(key) {
  const g = key && groups.get(key);
  if (!g) return;
  for (const ws of g) {
    send(ws, {
      t: "nearby",
      list: [...g].filter((o) => o !== ws).map((o) => ({ uuid: o.uuid, name: o.name, phoneOut: !!o.phoneOut })),
    });
  }
}

// ---------------------------------------------------------------- Blockgram

function postMeta(p, viewer) {
  return { id: p.id, author: p.author, caption: p.caption, ts: p.ts, likes: p.likes.size, liked: p.likes.has(lc(viewer)) };
}
// You see your own posts and posts from people in your contacts.
function canSee(viewerWs, author) {
  return lc(viewerWs.name) === lc(author) || (viewerWs.watch && viewerWs.watch.has(lc(author)));
}
function broadcastPost(p, type) {
  for (const ws of byName.values()) if (canSee(ws, p.author)) send(ws, { t: type, post: postMeta(p, ws.name) });
}

// ---------------------------------------------------------------- calls

function endCall(uuid, reason, notifySelf = true) {
  const c = calls.get(uuid);
  if (!c) return;
  clearTimeout(c.timer);
  calls.delete(uuid);
  calls.delete(c.peer);
  const me = byUuid.get(uuid), peer = byUuid.get(c.peer);
  if (notifySelf) send(me, { t: "ended", reason });
  send(peer, { t: "ended", reason });
  if (me) statusChanged(me.name);
  if (peer) statusChanged(peer.name);
}

// ---------------------------------------------------------------- Mojang login check

async function verifyWithMojang(name, serverId) {
  const url = `https://sessionserver.mojang.com/session/minecraft/hasJoined?username=${encodeURIComponent(name)}&serverId=${encodeURIComponent(serverId)}`;
  const res = await fetch(url);
  if (res.status !== 200) return null;
  const body = await res.json();
  const id = body.id.replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, "$1-$2-$3-$4-$5");
  return { uuid: id.toLowerCase(), name: body.name };
}

// ---------------------------------------------------------------- server

const httpServer = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "text/plain" });
  res.end(`SMP Phone relay is running. ${byUuid.size} online.\n`);
});
const wss = new WebSocketServer({ server: httpServer, maxPayload: 128 * 1024 });

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.on("pong", () => (ws.isAlive = true));

  ws.on("message", async (data, isBinary) => {
    if (isBinary) return relayAudio(ws, data);
    let m;
    try { m = JSON.parse(data.toString()); } catch { return; }

    // ---- login ----
    if (!ws.uuid) {
      if (m.t === "hello" && typeof m.name === "string") {
        ws.pendingName = m.name.slice(0, 16);
        ws.pendingUuid = lc(m.uuid);
        ws.challenge = crypto.randomBytes(16).toString("hex");
        send(ws, { t: "challenge", serverId: ws.challenge });
      } else if (m.t === "auth" && ws.challenge) {
        let who = null;
        try { who = await verifyWithMojang(ws.pendingName, ws.challenge); } catch { /* network */ }
        if (!who && ALLOW_OFFLINE && ws.pendingUuid) who = { uuid: ws.pendingUuid, name: ws.pendingName };
        if (!who) {
          send(ws, { t: "error", msg: "Couldn't verify your Minecraft account. Restart the game and try again." });
          return ws.close();
        }
        const old = byUuid.get(who.uuid);
        if (old && old !== ws) old.close(4000, "Logged in somewhere else");
        ws.uuid = who.uuid;
        ws.name = who.name;
        ws.where = "";
        ws.shareWhere = false;
        ws.watch = new Map();
        ws.uuidBytes = Buffer.from(who.uuid.replace(/-/g, ""), "hex");
        byUuid.set(ws.uuid, ws);
        byName.set(lc(ws.name), ws);
        send(ws, { t: "welcome", name: ws.name, uuid: ws.uuid });
        const waiting = queued.get(lc(ws.name)) || [];
        queued.delete(lc(ws.name));
        for (const q of waiting) send(ws, { t: "msg", ...q });
        statusChanged(ws.name);
      }
      return;
    }

    switch (m.t) {
      case "watch": {
        ws.watch = new Map((Array.isArray(m.names) ? m.names : []).slice(0, 200).map((n) => [lc(n), String(n).slice(0, 16)]));
        pushStatus(ws);
        break;
      }
      case "presence": {
        ws.where = String(m.where || "").slice(0, 80);
        ws.shareWhere = !!m.share;
        const wasOut = ws.phoneOut;
        ws.phoneOut = !!m.phoneOut;
        joinGroup(ws, ws.where);
        if (wasOut !== ws.phoneOut && ws.group) pushNearby(ws.group);
        statusChanged(ws.name);
        break;
      }
      case "msg": {
        const text = String(m.text || "").replace(/[\u0000-\u001f§]/g, "").slice(0, MAX_MSG_LEN).trim();
        const to = String(m.to || "").slice(0, 16);
        if (!text || !to) return;
        const entry = { from: ws.name, text, ts: Date.now() };
        const target = byName.get(lc(to));
        if (target) {
          send(target, { t: "msg", ...entry });
          send(ws, { t: "sent", to, queued: false });
        } else {
          const list = queued.get(lc(to)) || [];
          list.push(entry);
          if (list.length > MAX_QUEUED) list.shift();
          queued.set(lc(to), list);
          send(ws, { t: "sent", to, queued: true });
        }
        break;
      }
      case "call": {
        const target = byName.get(lc(m.to));
        if (!target) return send(ws, { t: "ended", reason: "They're offline." });
        if (target === ws) return;
        if (calls.has(ws.uuid)) return send(ws, { t: "error", msg: "You're already on a call." });
        if (calls.has(target.uuid)) return send(ws, { t: "ended", reason: "They're on another call." });
        const timer = setTimeout(() => endCall(ws.uuid, "No answer."), RING_TIMEOUT_MS);
        const video = !!m.video;
        calls.set(ws.uuid, { peer: target.uuid, state: "ringing-out", timer, video });
        calls.set(target.uuid, { peer: ws.uuid, state: "ringing-in", timer, video });
        send(ws, { t: "ringing", to: target.name, video });
        send(target, { t: "incoming", from: ws.name, video });
        break;
      }
      case "accept": {
        const c = calls.get(ws.uuid);
        if (!c || c.state !== "ringing-in") return;
        clearTimeout(c.timer);
        c.state = "connected";
        calls.get(c.peer).state = "connected";
        const peer = byUuid.get(c.peer);
        send(ws, { t: "connected", with: peer.name, video: c.video });
        send(peer, { t: "connected", with: ws.name, video: c.video });
        statusChanged(ws.name);
        statusChanged(peer.name);
        break;
      }
      case "post": {
        const id = String(m.id || "").slice(0, 40);
        if (!id || posts.has(id)) break; // already have it (authors re-send their posts on reconnect)
        let img;
        try { img = Buffer.from(String(m.img || ""), "base64"); } catch { break; }
        if (img.length < 100 || img.length > MAX_IMG) return send(ws, { t: "error", msg: "That photo is too big to post." });
        const p = { id, author: ws.name, caption: String(m.caption || "").replace(/[\u0000-\u001f\u00a7]/g, "").slice(0, 200),
          ts: Math.min(Number(m.ts) || Date.now(), Date.now()), img, likes: new Set((m.likes || []).map(lc).slice(0, 500)) };
        posts.set(id, p);
        if (posts.size > MAX_POSTS) {
          const oldest = [...posts.values()].sort((a, b) => a.ts - b.ts)[0];
          posts.delete(oldest.id);
        }
        broadcastPost(p, "post");
        break;
      }
      case "feed": {
        const list = [...posts.values()].filter((p) => canSee(ws, p.author)).sort((a, b) => b.ts - a.ts).slice(0, 100);
        send(ws, { t: "feed", posts: list.map((p) => postMeta(p, ws.name)) });
        break;
      }
      case "img": {
        const p = posts.get(String(m.id || ""));
        if (p && canSee(ws, p.author)) send(ws, { t: "img", id: p.id, data: p.img.toString("base64") });
        break;
      }
      case "like": {
        const p = posts.get(String(m.id || ""));
        if (!p || !canSee(ws, p.author)) break;
        const me = lc(ws.name);
        if (p.likes.has(me)) p.likes.delete(me); else p.likes.add(me);
        broadcastPost(p, "postupdate");
        break;
      }
      case "delpost": {
        const p = posts.get(String(m.id || ""));
        if (!p || lc(p.author) !== lc(ws.name)) break;
        posts.delete(p.id);
        for (const o of byName.values()) if (canSee(o, p.author)) send(o, { t: "postgone", id: p.id });
        break;
      }
      case "decline": endCall(ws.uuid, "Call declined."); break;
      case "hangup": endCall(ws.uuid, "Call ended."); break;
    }
  });

  ws.on("close", () => {
    if (!ws.uuid || byUuid.get(ws.uuid) !== ws) return;
    byUuid.delete(ws.uuid);
    byName.delete(lc(ws.name));
    endCall(ws.uuid, "Call dropped.", false);
    leaveGroup(ws);
    statusChanged(ws.name);
  });
});

// Binary frame from client: [kind][pcm...]. Forwarded as [kind][16-byte uuid][pcm...].
function relayAudio(ws, data) {
  const kind = data[0];
  if (!ws.uuid || data.length < 2 || data.length > (kind === KIND_VIDEO ? 120000 : 4096)) return;
  const out = Buffer.concat([Buffer.from([kind]), ws.uuidBytes, data.subarray(1)]);
  const deliver = (o) => { if (o && o.readyState === 1 && o.bufferedAmount < 256 * 1024) o.send(out, { binary: true }); };
  if (kind === KIND_CALL || kind === KIND_VIDEO) {
    const c = calls.get(ws.uuid);
    if (c && c.state === "connected") deliver(byUuid.get(c.peer));
  } else if (kind === KIND_PROXIMITY) {
    const g = ws.group && groups.get(ws.group);
    if (g) for (const o of g) if (o !== ws) deliver(o);
  }
}

// Drop dead connections so online status stays accurate.
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30_000);

httpServer.listen(PORT, () => {
  console.log(`SMP Phone relay listening on port ${PORT}${ALLOW_OFFLINE ? " (OFFLINE MODE - testing only)" : ""}`);
});
