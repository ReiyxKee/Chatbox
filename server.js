#!/usr/bin/env node
'use strict';
// Chatbox host: serves the chat page and runs the rooms over one WebSocket endpoint.
// Rooms live in memory and are snapshotted to a single JSON file.

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const DEFAULT_PORT = 4680;
const HISTORY_LIMIT = 500; // messages kept per room
const PAGE = 200; // most messages one join/history reply carries
const MAX_TEXT = 8000;
const MAX_NAME = 32;
const MAX_ROOM_NAME = 40;
const SAVE_DELAY_MS = 500;
const HEARTBEAT_MS = 30000;
const LOOPBACK_HOSTS = new Set(['localhost', '127.0.0.1', '[::1]', '::1']);
const INDEX_FILE = path.join(__dirname, 'public', 'index.html');
const MCP_FILE = path.join(__dirname, 'mcp.js');
const ENV_FILE = path.join(__dirname, '.env');
const TOKEN_META_NONE = '<meta name="chatbox-token" content="none">';
const TOKEN_META_REQUIRED = '<meta name="chatbox-token" content="required">';

// An error the client caused; its message is sent back to that client.
class Fail extends Error {}

function cleanName(value) {
  return String(value ?? '').trim().replace(/\s+/g, '-').slice(0, MAX_NAME);
}

function cleanRoomName(value) {
  return String(value ?? '').trim().replace(/\s+/g, ' ').slice(0, MAX_ROOM_NAME);
}

function lastItems(list, count) {
  return count > 0 ? list.slice(-count) : [];
}

function clamp(value, fallback, min, max) {
  return Number.isInteger(value) ? Math.min(Math.max(value, min), max) : fallback;
}

function portFromEnv() {
  const raw = process.env.CHATBOX_PORT;
  if (!raw) return DEFAULT_PORT;
  const port = Number(raw);
  if (!Number.isInteger(port) || port < 0 || port > 65535) {
    throw new Error(`CHATBOX_PORT must be a port number; got "${raw}"`);
  }
  return port;
}

function createStore(dataFile) {
  const rooms = new Map();
  let saveTimer = null;

  function load() {
    let saved;
    try {
      saved = JSON.parse(fs.readFileSync(dataFile, 'utf8'));
    } catch (err) {
      if (err.code === 'ENOENT') return;
      throw new Error(`cannot read ${dataFile}: ${err.message}`);
    }
    for (const room of saved.rooms) rooms.set(room.id, room);
  }

  function flush() {
    clearTimeout(saveTimer);
    saveTimer = null;
    fs.mkdirSync(path.dirname(dataFile), { recursive: true });
    const tempFile = `${dataFile}.tmp`;
    fs.writeFileSync(tempFile, JSON.stringify({ rooms: [...rooms.values()] }));
    fs.renameSync(tempFile, dataFile);
  }

  function save() {
    saveTimer ??= setTimeout(flush, SAVE_DELAY_MS);
  }

  function create(name) {
    let id;
    do {
      id = crypto.randomBytes(4).toString('hex');
    } while (rooms.has(id));
    const room = { id, name, seq: 0, msgs: [] };
    rooms.set(id, room);
    save();
    return room;
  }

  // Accepts a session id or, failing that, a room name.
  function find(ref) {
    const key = String(ref ?? '').trim();
    if (rooms.has(key)) return rooms.get(key);
    const wanted = key.toLowerCase();
    return [...rooms.values()].find((room) => room.name.toLowerCase() === wanted);
  }

  function append(room, from, kind, text) {
    const message = { seq: ++room.seq, from, kind, text, ts: Date.now() };
    room.msgs.push(message);
    if (room.msgs.length > HISTORY_LIMIT) room.msgs.splice(0, room.msgs.length - HISTORY_LIMIT);
    save();
    return message;
  }

  function remove(room) {
    rooms.delete(room.id);
    save();
  }

  load();
  if (rooms.size === 0) create('general');
  return { rooms, create, find, append, remove, save, flush };
}

// Options win over the CHATBOX_* environment variables described in .env.example.
async function start(options = {}) {
  const requestedPort = options.port ?? portFromEnv();
  const host = options.host ?? (process.env.CHATBOX_HOST || '127.0.0.1');
  const token = options.token ?? (process.env.CHATBOX_TOKEN || '');
  const dataFile = options.dataFile ?? (process.env.CHATBOX_DATA || path.join(__dirname, 'data', 'rooms.json'));
  const log = options.log ?? console.error;
  const isLocalOnly = LOOPBACK_HOSTS.has(host);
  if (!isLocalOnly && !token) {
    throw new Error(`CHATBOX_HOST=${host} exposes the chat to the network; set CHATBOX_TOKEN to allow that`);
  }

  const store = createStore(dataFile);
  const clients = new Set();
  let port = requestedPort;

  function push(client, message) {
    if (client.ws.readyState === client.ws.OPEN) client.ws.send(JSON.stringify(message));
  }

  function membersOf(room) {
    return [...clients]
      .filter((client) => client.rooms.has(room.id))
      .map((client) => ({ name: client.name, kind: client.kind }));
  }

  function roomList() {
    return [...store.rooms.values()].map((room) => ({
      id: room.id,
      name: room.name,
      last: room.seq,
      online: membersOf(room).length,
    }));
  }

  function broadcastRooms() {
    const message = { t: 'rooms', rooms: roomList() };
    for (const client of clients) if (client.name) push(client, message);
  }

  function broadcastMembers(room) {
    const message = { t: 'members', room: room.id, members: membersOf(room) };
    for (const client of clients) if (client.rooms.has(room.id)) push(client, message);
  }

  // Agents are addressed by @name, so an agent never shares a name with anyone connected.
  function claimName(client, wanted, kind) {
    if (kind !== 'agent') return wanted;
    const taken = new Set();
    for (const other of clients) if (other !== client && other.name) taken.add(other.name.toLowerCase());
    let name = wanted;
    for (let n = 2; taken.has(name.toLowerCase()); n++) name = `${wanted}-${n}`;
    return name;
  }

  function existingRoom(ref) {
    const room = store.find(ref);
    if (room) return room;
    const known = roomList().map((entry) => `${entry.name} (${entry.id})`).join(', ') || 'none';
    throw new Fail(`no room "${ref}". rooms: ${known}`);
  }

  function joinedRoom(client, ref) {
    const room = existingRoom(ref);
    if (!client.rooms.has(room.id)) throw new Fail(`join room "${room.name}" first`);
    return room;
  }

  const handlers = {
    hello(client, req) {
      const wanted = cleanName(req.name);
      if (!wanted) throw new Fail('name required');
      const kind = req.kind === 'agent' ? 'agent' : 'human';
      client.name = claimName(client, wanted, kind);
      client.kind = kind;
      for (const id of client.rooms) broadcastMembers(store.rooms.get(id));
      return { t: 'hello', name: client.name, port, mcp: MCP_FILE, rooms: roomList() };
    },

    rooms() {
      return { t: 'rooms', rooms: roomList() };
    },

    create(client, req) {
      const name = cleanRoomName(req.name);
      if (!name) throw new Fail('room name required');
      const room = store.create(name);
      broadcastRooms();
      return { t: 'created', room: { id: room.id, name: room.name } };
    },

    rename(client, req) {
      const room = existingRoom(req.room);
      const name = cleanRoomName(req.name);
      if (!name) throw new Fail('room name required');
      room.name = name;
      store.save();
      broadcastRooms();
      return { t: 'renamed', room: { id: room.id, name } };
    },

    delete(client, req) {
      const room = existingRoom(req.room);
      store.remove(room);
      for (const other of clients) {
        const wasMember = other.rooms.delete(room.id);
        if (wasMember && other !== client) push(other, { t: 'deleted', room: room.id });
      }
      broadcastRooms();
      return { t: 'deleted', room: room.id };
    },

    join(client, req) {
      let room = store.find(req.room);
      if (!room && req.create && cleanRoomName(req.room)) {
        room = store.create(cleanRoomName(req.room));
        broadcastRooms();
      }
      room ??= existingRoom(req.room);
      const isNewMember = !client.rooms.has(room.id);
      client.rooms.add(room.id);
      if (isNewMember) broadcastMembers(room);
      // `after` resumes from a known position; otherwise the caller gets the room's tail.
      const msgs = Number.isInteger(req.after)
        ? lastItems(room.msgs.filter((m) => m.seq > req.after), PAGE)
        : lastItems(room.msgs, clamp(req.tail, 50, 0, PAGE));
      return {
        t: 'joined',
        room: { id: room.id, name: room.name },
        last: room.seq,
        members: membersOf(room),
        msgs,
      };
    },

    leave(client, req) {
      const room = joinedRoom(client, req.room);
      client.rooms.delete(room.id);
      broadcastMembers(room);
      return { t: 'left', room: room.id };
    },

    send(client, req) {
      const room = joinedRoom(client, req.room);
      const text = typeof req.text === 'string' ? req.text.trim() : '';
      if (!text) throw new Fail('empty message');
      if (text.length > MAX_TEXT) throw new Fail(`message too long (${text.length} > ${MAX_TEXT} chars)`);
      const message = store.append(room, client.name, client.kind, text);
      for (const other of clients) {
        if (other.rooms.has(room.id)) {
          push(other, { t: 'msg', room: room.id, m: message, ...(other === client && { me: 1 }) });
        } else if (other.name) {
          push(other, { t: 'tick', room: room.id, last: message.seq });
        }
      }
      return { t: 'ack', seq: message.seq };
    },

    history(client, req) {
      const room = joinedRoom(client, req.room);
      const before = Number.isInteger(req.before) ? req.before : room.seq + 1;
      const older = room.msgs.filter((m) => m.seq < before);
      return { t: 'history', room: room.id, msgs: lastItems(older, clamp(req.limit, 50, 1, PAGE)) };
    },
  };

  function handle(client, data) {
    let req;
    try {
      req = JSON.parse(data);
    } catch {
      req = null;
    }
    if (!req || typeof req !== 'object') return push(client, { t: 'err', msg: 'bad json' });
    try {
      if (!Object.hasOwn(handlers, req.t)) throw new Fail(`unknown type "${req.t}"`);
      if (!client.name && req.t !== 'hello') throw new Fail('say hello first');
      const reply = handlers[req.t](client, req);
      push(client, { ...reply, id: req.id });
    } catch (err) {
      if (!(err instanceof Fail)) console.error(err);
      push(client, { t: 'err', id: req.id, msg: err instanceof Fail ? err.message : 'internal error' });
    }
  }

  function drop(client) {
    clients.delete(client);
    for (const id of client.rooms) {
      const room = store.rooms.get(id);
      if (room) broadcastMembers(room);
    }
  }

  function tokenMatches(given) {
    const expected = Buffer.from(token);
    const actual = Buffer.from(given ?? '');
    return actual.length === expected.length && crypto.timingSafeEqual(actual, expected);
  }

  // Who may open a WebSocket. With a token, the token is the whole answer: whoever holds it is
  // let in under any hostname, which is what lets a reverse proxy or a domain name sit in front.
  // Without one the host is local-only and must keep other web pages out by itself: a browser
  // always sends Origin, and a page from another site (or a DNS-rebound hostname) fails here.
  function refusal(req) {
    if (token) {
      const given = new URL(req.url, 'http://chatbox').searchParams.get('token');
      return tokenMatches(given) ? null : 'missing or wrong access token';
    }
    const hostHeader = req.headers.host ?? '';
    const hostname = URL.canParse(`http://${hostHeader}`) ? new URL(`http://${hostHeader}`).hostname : null;
    const origin = req.headers.origin;
    const originHost = origin && URL.canParse(origin) ? new URL(origin).host : null;
    if (!LOOPBACK_HOSTS.has(hostname) || (origin && originHost !== hostHeader)) {
      return `addressed as "${hostHeader}"${origin ? ` from ${origin}` : ''}, but without CHATBOX_TOKEN only this machine may connect`;
    }
    return null;
  }

  // A refused browser only sees "connection failed", so the reason is logged here: at most once
  // a minute per reason, since a public host is probed constantly.
  const refusalLoggedAt = new Map();
  function logRefusal(reason) {
    const now = Date.now();
    if (now - (refusalLoggedAt.get(reason) ?? 0) < 60000) return;
    refusalLoggedAt.set(reason, now);
    log(`chatbox: refused a connection: ${reason}`);
  }

  // A browser keeps saved data (the user's name, read markers) per address. When the host is
  // local-only, every other loopback alias is sent to the address it is bound to, so the page
  // has one home and asks for a name once.
  function boundAddressUrl(req) {
    if (!isLocalOnly) return null;
    const boundHostname = host.includes(':') && !host.startsWith('[') ? `[${host}]` : host;
    const requested = URL.canParse(`http://${req.headers.host}`) ? new URL(`http://${req.headers.host}`).hostname : null;
    if (!LOOPBACK_HOSTS.has(requested) || requested === boundHostname) return null;
    return `http://${boundHostname}:${port}${req.url}`;
  }

  const server = http.createServer((req, res) => {
    const { pathname } = new URL(req.url, 'http://chatbox');
    if (req.method !== 'GET' || pathname !== '/') {
      res.writeHead(404, { 'content-type': 'text/plain' }).end('not found');
      return;
    }
    const redirect = boundAddressUrl(req);
    if (redirect) {
      res.writeHead(302, { location: redirect }).end();
      return;
    }
    fs.readFile(INDEX_FILE, (err, page) => {
      if (err) {
        res.writeHead(500, { 'content-type': 'text/plain' }).end('cannot read index.html');
        return;
      }
      // The page cannot see why a WebSocket was refused, so it is told up front if a token is needed.
      const html = token ? page.toString().replace(TOKEN_META_NONE, TOKEN_META_REQUIRED) : page;
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' }).end(html);
    });
  });

  const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });

  server.on('upgrade', (req, socket, head) => {
    const reason = refusal(req);
    if (reason) {
      logRefusal(reason);
      socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n');
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws));
  });

  wss.on('connection', (ws) => {
    const client = { ws, name: null, kind: 'human', rooms: new Set(), alive: true };
    clients.add(client);
    ws.on('pong', () => {
      client.alive = true;
    });
    ws.on('message', (data) => handle(client, data));
    ws.on('close', () => drop(client));
    ws.on('error', () => {}); // 'close' follows and does the cleanup
  });

  const heartbeat = setInterval(() => {
    for (const client of clients) {
      if (!client.alive) {
        client.ws.terminate();
        continue;
      }
      client.alive = false;
      client.ws.ping();
    }
  }, HEARTBEAT_MS);

  function close() {
    clearInterval(heartbeat);
    for (const client of clients) client.ws.terminate();
    store.flush();
    return new Promise((resolve) => server.close(resolve));
  }

  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(requestedPort, host, () => {
      port = server.address().port;
      resolve({ port, host, token, dataFile, close, flush: store.flush });
    });
  });
}

module.exports = { start };

if (require.main === module) {
  if (fs.existsSync(ENV_FILE)) process.loadEnvFile(ENV_FILE);
  start().then(
    (chatbox) => {
      const openHost = LOOPBACK_HOSTS.has(chatbox.host) ? chatbox.host : 'localhost';
      const query = chatbox.token ? `/?token=${encodeURIComponent(chatbox.token)}` : '';
      console.log(`chatbox listening on ${chatbox.host}:${chatbox.port}  (data: ${chatbox.dataFile})`);
      console.log(`open http://${openHost}:${chatbox.port}${query}`);
      const shutdown = () => chatbox.close().then(() => process.exit(0));
      process.on('SIGINT', shutdown);
      process.on('SIGTERM', shutdown);
    },
    (err) => {
      console.error(`chatbox failed to start: ${err.message}`);
      process.exit(1);
    },
  );
}
