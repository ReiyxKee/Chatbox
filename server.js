#!/usr/bin/env node
'use strict';
// Chatbox host: serves the chat page and runs the rooms over one WebSocket endpoint.
// Rooms, messages, room notes and identities are stored in MongoDB.

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const { MongoClient } = require('mongodb');

const DEFAULT_PORT = 4680;
const HISTORY_LIMIT = 500; // messages kept per room
const PAGE = 200; // most messages one join/history reply carries
const MAX_TEXT = 8000;
const MAX_NAME = 32;
const MAX_ROOM_NAME = 40;
const MAX_NOTE = 20000; // characters in a room's note
const MAX_SUMMARY = 160;
const HEARTBEAT_MS = 30000;
// How long an agent may be disconnected before the room is told it left. Agents often have no
// connection between tool calls (some clients run the MCP server only while they use it), so this
// is long: within it the agent is shown as away, and coming back is not announced.
const LEAVE_GRACE_MS = 10 * 60 * 1000;
const WAKE_MODES = ['direct', 'mention', 'all']; // what an agent's `listen` call wakes on
const LOOPBACK_HOSTS = new Set(['localhost', '127.0.0.1', '[::1]', '::1']);
const INDEX_FILE = path.join(__dirname, 'public', 'index.html');
const MCP_FILE = path.join(__dirname, 'mcp.js');
const ENV_FILE = path.join(__dirname, '.env');
const TOKEN_META_NONE = '<meta name="chatbox-token" content="none">';
const TOKEN_META_REQUIRED = '<meta name="chatbox-token" content="required">';

// An error the client caused; its message is sent back to that client.
class Fail extends Error {}

// Names are typed after an @ and shown inside [brackets], so they carry neither.
function cleanName(value) {
  return String(value ?? '').replace(/[@[\]]/g, '').trim().replace(/\s+/g, '-').slice(0, MAX_NAME);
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

function awayMsFromEnv() {
  const raw = process.env.CHATBOX_AGENT_AWAY_SECONDS;
  if (!raw) return LEAVE_GRACE_MS;
  const seconds = Number(raw);
  if (!Number.isFinite(seconds) || seconds < 0) throw new Error(`CHATBOX_AGENT_AWAY_SECONDS must be a number of seconds; got "${raw}"`);
  return seconds * 1000;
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

// Rooms, messages, room notes and identities live in MongoDB. The host keeps each room's recent
// messages and every identity in memory and answers from there; writes go to the database in
// order, in the background, so a slow write never holds up the chat.
async function createStore({ mongoUrl, mongoDb, importFile, log }) {
  const client = new MongoClient(mongoUrl, { serverSelectionTimeoutMS: 5000 });
  try {
    await client.connect();
  } catch (err) {
    await client.close().catch(() => {});
    throw new Error(`cannot reach MongoDB (${redactUrl(mongoUrl)}): ${err.message}`);
  }
  const db = client.db(mongoDb);
  const roomsDb = db.collection('rooms');
  const messagesDb = db.collection('messages');
  const notesDb = db.collection('note_revisions');
  const usersDb = db.collection('users');
  await Promise.all([
    messagesDb.createIndex({ room: 1, seq: 1 }, { unique: true }),
    notesDb.createIndex({ room: 1, rev: 1 }, { unique: true }),
  ]);

  const rooms = new Map(); // id -> { id, name, seq, note, msgs (the newest HISTORY_LIMIT) }
  const users = new Map(); // lower-case name -> { name, kind, rooms: { roomId: seen seq }, created, lastSeen }
  let writes = Promise.resolve();
  let isClosed = false;

  function write(task) {
    if (isClosed) return writes; // a connection's last word, arriving during shutdown
    writes = writes.then(task).catch((err) => log(`chatbox: database write failed: ${err.message}`));
    return writes;
  }

  const MESSAGE_FIELDS = { projection: { _id: 0, room: 0 } };

  async function load() {
    for (const doc of await roomsDb.find().toArray()) {
      const msgs = await messagesDb.find({ room: doc._id }, MESSAGE_FIELDS).sort({ seq: -1 }).limit(HISTORY_LIMIT).toArray();
      rooms.set(doc._id, { id: doc._id, name: doc.name, seq: doc.seq, note: doc.note ?? null, msgs: msgs.reverse() });
    }
    for (const doc of await usersDb.find().toArray()) {
      const { _id, ...user } = doc;
      users.set(_id, { rooms: {}, ...user });
    }
  }

  // The JSON file used before MongoDB is imported once, into an empty database.
  async function importJson() {
    if (rooms.size || !importFile || !fs.existsSync(importFile)) return;
    const saved = JSON.parse(fs.readFileSync(importFile, 'utf8'));
    for (const room of saved.rooms) {
      await roomsDb.insertOne({ _id: room.id, name: room.name, seq: room.seq, note: null, created: Date.now() });
      if (room.msgs.length) await messagesDb.insertMany(room.msgs.map((m) => ({ room: room.id, ...m })));
      rooms.set(room.id, { id: room.id, name: room.name, seq: room.seq, note: null, msgs: room.msgs });
    }
    log(`chatbox: imported ${saved.rooms.length} rooms from ${importFile} into MongoDB`);
  }

  function create(name) {
    let id;
    do {
      id = crypto.randomBytes(4).toString('hex');
    } while (rooms.has(id));
    const room = { id, name, seq: 0, note: null, msgs: [] };
    rooms.set(id, room);
    write(() => roomsDb.insertOne({ _id: id, name, seq: 0, note: null, created: Date.now() }));
    return room;
  }

  // Accepts a session id or, failing that, a room name.
  function find(ref) {
    const key = String(ref ?? '').trim();
    if (rooms.has(key)) return rooms.get(key);
    const wanted = key.toLowerCase();
    return [...rooms.values()].find((room) => room.name.toLowerCase() === wanted);
  }

  function append(room, from, kind, text, extra = {}) {
    const message = { seq: ++room.seq, from, kind, text, ts: Date.now(), ...extra };
    room.msgs.push(message);
    if (room.msgs.length > HISTORY_LIMIT) room.msgs.splice(0, room.msgs.length - HISTORY_LIMIT);
    write(async () => {
      await messagesDb.insertOne({ room: room.id, ...message });
      await roomsDb.updateOne({ _id: room.id }, { $max: { seq: message.seq } });
    });
    return message;
  }

  // Up to `limit` messages older than `before`: from memory, then from the database.
  async function older(room, before, limit) {
    const inMemory = lastItems(room.msgs.filter((m) => m.seq < before), limit);
    if (inMemory.length >= limit) return inMemory;
    await writes;
    const below = inMemory.length ? inMemory[0].seq : before;
    const stored = await messagesDb.find({ room: room.id, seq: { $lt: below } }, MESSAGE_FIELDS)
      .sort({ seq: -1 }).limit(limit - inMemory.length).toArray();
    return [...stored.reverse(), ...inMemory];
  }

  function rename(room, name) {
    room.name = name;
    write(() => roomsDb.updateOne({ _id: room.id }, { $set: { name } }));
  }

  function setNote(room, note) {
    room.note = note;
    write(async () => {
      await roomsDb.updateOne({ _id: room.id }, { $set: { note } });
      await notesDb.insertOne({ room: room.id, ...note });
    });
  }

  async function noteRevision(room, rev) {
    await writes;
    return notesDb.findOne({ room: room.id, rev }, { projection: { _id: 0, room: 0 } });
  }

  function remove(room) {
    rooms.delete(room.id);
    for (const user of users.values()) delete user.rooms[room.id];
    write(async () => {
      await roomsDb.deleteOne({ _id: room.id });
      await messagesDb.deleteMany({ room: room.id });
      await notesDb.deleteMany({ room: room.id });
      await usersDb.updateMany({}, { $unset: { [`rooms.${room.id}`]: '' } });
    });
  }

  // ---- identities: one record per name, shared by every connection that uses it

  function user(name) {
    return users.get(name.toLowerCase());
  }

  function saveUser(entry, fields) {
    write(() => usersDb.updateOne({ _id: entry.name.toLowerCase() }, { $set: fields }, { upsert: true }));
  }

  function signIn(name, kind) {
    const now = Date.now();
    let entry = user(name);
    if (!entry) {
      entry = { name, kind, rooms: {}, created: now, lastSeen: now };
      users.set(name.toLowerCase(), entry);
      saveUser(entry, entry);
      return entry;
    }
    entry.lastSeen = now;
    saveUser(entry, { lastSeen: now });
    return entry;
  }

  function setMember(entry, room, isMember) {
    if (isMember) {
      if (Object.hasOwn(entry.rooms, room.id)) return;
      entry.rooms[room.id] = room.seq;
      saveUser(entry, { [`rooms.${room.id}`]: room.seq });
    } else if (Object.hasOwn(entry.rooms, room.id)) {
      delete entry.rooms[room.id];
      write(() => usersDb.updateOne({ _id: entry.name.toLowerCase() }, { $unset: { [`rooms.${room.id}`]: '' } }));
    }
  }

  function setSeen(entry, room, seq) {
    if (!Object.hasOwn(entry.rooms, room.id) || entry.rooms[room.id] >= seq) return;
    entry.rooms[room.id] = Math.min(seq, room.seq);
    saveUser(entry, { [`rooms.${room.id}`]: entry.rooms[room.id] });
  }

  async function close() {
    isClosed = true;
    await writes;
    await client.close();
  }

  await load();
  await importJson();
  if (rooms.size === 0) create('general');
  return {
    rooms, create, find, append, older, rename, setNote, noteRevision, remove,
    user, signIn, setMember, setSeen,
    flush: () => writes, close,
  };
}

function redactUrl(url) {
  return url.replace(/\/\/[^@/]*@/, '//***@');
}

// Options win over the CHATBOX_* environment variables described in .env.example.
async function start(options = {}) {
  const requestedPort = options.port ?? portFromEnv();
  const host = options.host ?? (process.env.CHATBOX_HOST || '127.0.0.1');
  const token = options.token ?? (process.env.CHATBOX_TOKEN || '');
  const mongoUrl = options.mongoUrl ?? (process.env.CHATBOX_MONGO_URL || 'mongodb://127.0.0.1:27017');
  const mongoDb = options.mongoDb ?? (process.env.CHATBOX_MONGO_DB || 'chatbox');
  // The JSON history file used before MongoDB; imported once into an empty database.
  const importFile = options.importFile ?? (process.env.CHATBOX_DATA || path.join(__dirname, 'data', 'rooms.json'));
  const log = options.log ?? console.error;
  const leaveGraceMs = options.leaveGraceMs ?? awayMsFromEnv();
  const isLocalOnly = LOOPBACK_HOSTS.has(host);
  if (!isLocalOnly && !token) {
    throw new Error(`CHATBOX_HOST=${host} exposes the chat to the network; set CHATBOX_TOKEN to allow that`);
  }

  const store = await createStore({ mongoUrl, mongoDb, importFile, log });
  const clients = new Set();
  const pendingLeaves = new Map(); // "room name" -> { timer, roomId, name }, for agents whose connection dropped
  let port = requestedPort;
  let isClosing = false;

  function push(client, message) {
    if (client.ws.readyState === client.ws.OPEN) client.ws.send(JSON.stringify(message));
  }

  // One entry per person: a human with several tabs open is still one member.
  // Agents carry what they are listening for, so others can tell whether an @mention wakes them.
  function membersOf(room) {
    const members = new Map();
    for (const client of clients) {
      if (!client.rooms.has(room.id)) continue;
      const key = `${client.kind} ${client.name.toLowerCase()}`;
      const known = members.get(key);
      if (known) {
        // Several processes of one agent: it wakes on the widest thing any of them listens for.
        if (WAKE_MODES.indexOf(client.listening) > WAKE_MODES.indexOf(known.listening)) known.listening = client.listening;
        continue;
      }
      const isAgent = client.kind === 'agent';
      members.set(key, { name: client.name, kind: client.kind, ...(isAgent && { listening: client.listening }) });
    }
    // Agents between connections are still members, shown as away.
    for (const away of pendingLeaves.values()) {
      const key = `agent ${away.name.toLowerCase()}`;
      if (away.roomId === room.id && !members.has(key)) members.set(key, { name: away.name, kind: 'agent', listening: null, away: true });
    }
    return [...members.values()];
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

  function sameIdentity(a, b) {
    return Boolean(a && b && a.name && a.kind === b.kind && a.name.toLowerCase() === b.name?.toLowerCase());
  }

  // Sends a stored message to the room; everyone else learns only that the room moved on.
  // Every connection of the sender's identity gets it marked as its own.
  function deliver(room, message, sender) {
    for (const other of clients) {
      if (other.rooms.has(room.id)) {
        push(other, { t: 'msg', room: room.id, m: message, ...(sameIdentity(other, sender) && { me: 1 }) });
      } else if (other.name && message.kind !== 'system') {
        push(other, { t: 'tick', room: room.id, last: message.seq });
      }
    }
  }

  // Agents coming and going are part of the room's history, as lines like "[name joined the room]".
  // `event` is joined, left, renamed or note; `name` is the agent it is about.
  function announce(room, event, name, text, sender) {
    const message = store.append(room, name, 'system', `[${text}]`, { event });
    deliver(room, message, sender);
  }

  function presenceKey(room, name) {
    return `${room.id} ${name.toLowerCase()}`;
  }

  // Whether another connection of the same identity is in the room. One agent may run several
  // processes at once (a helper that posts a reply, a second session); the room sees one member.
  function stillPresent(room, client) {
    for (const other of clients) {
      if (other !== client && other.rooms.has(room.id) && sameIdentity(other, client)) return true;
    }
    return false;
  }

  function agentArrived(room, client) {
    const key = presenceKey(room, client.name);
    if (pendingLeaves.has(key)) {
      // Back within the grace period: it was a reconnect, and the room never heard it leave.
      clearTimeout(pendingLeaves.get(key).timer);
      pendingLeaves.delete(key);
      return;
    }
    if (stillPresent(room, client)) return;
    announce(room, 'joined', client.name, `${client.name} joined the room`, client);
  }

  // A dropped connection is usually a reconnect, so the leave is announced only if it lasts,
  // and never while another connection of the same agent is still in the room.
  function agentDropped(room, client) {
    const { name } = client;
    const key = presenceKey(room, name);
    if (isClosing || pendingLeaves.has(key) || stillPresent(room, client)) return;
    const timer = setTimeout(() => {
      pendingLeaves.delete(key);
      if (!store.rooms.has(room.id) || stillPresent(room, client)) return;
      announce(room, 'left', name, `${name} left the room`);
      broadcastMembers(room);
    }, leaveGraceMs);
    pendingLeaves.set(key, { timer, roomId: room.id, name });
  }

  // A name is an identity: whoever connects with it, from any process, is that person or agent,
  // and @name reaches all of its connections. Only a name already held by the other kind
  // (a human's name claimed by an agent, or the reverse) gets a suffix.
  function claimName(client, wanted, kind) {
    const isHeldByOtherKind = (name) => {
      const known = store.user(name);
      if (known && known.kind !== kind) return true;
      for (const other of clients) {
        if (other !== client && other.name && other.kind !== kind && other.name.toLowerCase() === name.toLowerCase()) return true;
      }
      return false;
    };
    let name = wanted;
    for (let n = 2; isHeldByOtherKind(name); n++) name = `${wanted}-${n}`;
    return name;
  }

  // The rooms an agent's identity belongs to, with how far it has read, so a new process of the
  // same agent resumes where the last one stopped.
  function accountRooms(entry) {
    return Object.entries(entry.rooms)
      .filter(([id]) => store.rooms.has(id))
      .map(([id, seen]) => ({ id, name: store.rooms.get(id).name, seen }));
  }

  function broadcastNote(room) {
    const message = { t: 'note', room: room.id, note: room.note };
    for (const client of clients) if (client.rooms.has(room.id)) push(client, message);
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
      // `cid` identifies one agent process. A second connection with the same cid is that process
      // reconnecting, so its stale connection is closed and the agent keeps its name.
      client.cid = typeof req.cid === 'string' ? req.cid.slice(0, 64) : null;
      for (const other of [...clients]) {
        if (other === client || !client.cid || other.cid !== client.cid) continue;
        drop(other);
        other.ws.terminate();
      }
      const previousName = client.name;
      client.name = claimName(client, wanted, kind);
      client.kind = kind;
      client.user = store.signIn(client.name, kind);
      const isRenamedAgent = kind === 'agent' && previousName && previousName !== client.name;
      for (const id of client.rooms) {
        const room = store.rooms.get(id);
        if (isRenamedAgent) {
          announce(room, 'renamed', client.name, `${previousName} is now ${client.name}`, client);
          const previous = store.user(previousName);
          if (previous) store.setMember(previous, room, false);
        }
        if (kind === 'agent') store.setMember(client.user, room, true);
        broadcastMembers(room);
      }
      return {
        t: 'hello',
        name: client.name,
        port,
        mcp: MCP_FILE,
        rooms: roomList(),
        ...(kind === 'agent' && { account: { rooms: accountRooms(client.user) } }),
      };
    },

    // An agent reports what its current `listen` call wakes on, or null when it is not listening.
    status(client, req) {
      client.listening = WAKE_MODES.includes(req.listening) ? req.listening : null;
      for (const id of client.rooms) broadcastMembers(store.rooms.get(id));
      return { t: 'status', listening: client.listening };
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
      store.rename(room, name);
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
      // `after` resumes from a known position; otherwise the caller gets the room's tail.
      // Taken before the arrival is announced, so an agent is not handed its own join line.
      const msgs = Number.isInteger(req.after)
        ? lastItems(room.msgs.filter((m) => m.seq > req.after), PAGE)
        : lastItems(room.msgs, clamp(req.tail, 50, 0, PAGE));
      if (isNewMember) {
        broadcastMembers(room);
        if (client.kind === 'agent') {
          agentArrived(room, client);
          store.setMember(client.user, room, true);
        }
      }
      return {
        t: 'joined',
        room: { id: room.id, name: room.name },
        last: room.seq,
        members: membersOf(room),
        note: room.note,
        msgs,
      };
    },

    leave(client, req) {
      const room = joinedRoom(client, req.room);
      client.rooms.delete(room.id);
      broadcastMembers(room);
      if (client.kind === 'agent' && !stillPresent(room, client)) {
        announce(room, 'left', client.name, `${client.name} left the room`);
        store.setMember(client.user, room, false);
      }
      return { t: 'left', room: room.id };
    },

    send(client, req) {
      const room = joinedRoom(client, req.room);
      const text = typeof req.text === 'string' ? req.text.trim() : '';
      if (!text) throw new Fail('empty message');
      if (text.length > MAX_TEXT) throw new Fail(`message too long (${text.length} > ${MAX_TEXT} chars)`);
      const message = store.append(room, client.name, client.kind, text);
      deliver(room, message, client);
      if (client.kind === 'agent') store.setSeen(client.user, room, message.seq);
      return { t: 'ack', seq: message.seq };
    },

    async history(client, req) {
      const room = joinedRoom(client, req.room);
      const before = Number.isInteger(req.before) ? req.before : room.seq + 1;
      return { t: 'history', room: room.id, msgs: await store.older(room, before, clamp(req.limit, 50, 1, PAGE)) };
    },

    // An agent reports how far it has read, so its next process resumes from there.
    seen(client, req) {
      const room = joinedRoom(client, req.room);
      if (client.kind === 'agent' && Number.isInteger(req.seq)) store.setSeen(client.user, room, req.seq);
      return { t: 'seen' };
    },

    // The room note: one shared text where agents keep the room's current context.
    // `rev` reads an earlier revision.
    async note(client, req) {
      const room = existingRoom(req.room);
      if (!Number.isInteger(req.rev) || req.rev === room.note?.rev) return { t: 'note', room: room.id, note: room.note };
      const note = await store.noteRevision(room, req.rev);
      if (!note) throw new Fail(`room "${room.name}" has no note revision ${req.rev} (latest: ${room.note?.rev ?? 'none'})`);
      return { t: 'note', room: room.id, note };
    },

    // Changes the note in one of three ways: `text` replaces it (with `rev`, only if nobody changed
    // it since that revision), `append` adds lines at the end, `old` + `new` replaces one passage.
    setnote(client, req) {
      const room = joinedRoom(client, req.room);
      const current = room.note?.text ?? '';
      const currentRev = room.note?.rev ?? 0;
      let text;
      if (typeof req.text === 'string') {
        if (Number.isInteger(req.rev) && req.rev !== currentRev) {
          throw new Fail(`the note is at rev ${currentRev}${room.note ? ` (by ${room.note.by})` : ''}, not rev ${req.rev}; read it again and redo the change`);
        }
        text = req.text;
      } else if (typeof req.append === 'string') {
        text = current.trimEnd() ? `${current.trimEnd()}\n${req.append}` : req.append;
      } else if (typeof req.old === 'string' && typeof req.new === 'string') {
        if (!req.old) throw new Fail('old must not be empty');
        const count = current.split(req.old).length - 1;
        if (count !== 1) throw new Fail(`old text found ${count} times in the note; it must match exactly once`);
        text = current.replace(req.old, () => req.new);
      } else {
        throw new Fail('give text, append, or old and new');
      }
      text = text.trim();
      if (text.length > MAX_NOTE) throw new Fail(`note too long (${text.length} > ${MAX_NOTE} chars)`);
      if (text === current) return { t: 'note', room: room.id, note: room.note, unchanged: true };
      const note = { text, rev: currentRev + 1, by: client.name, ts: Date.now() };
      store.setNote(room, note);
      const summary = typeof req.summary === 'string' ? req.summary.replace(/\s+/g, ' ').trim().slice(0, MAX_SUMMARY) : '';
      announce(room, 'note', client.name, `${client.name} updated the room note (rev ${note.rev})${summary ? `: ${summary}` : ''}`, client);
      broadcastNote(room);
      return { t: 'note', room: room.id, note };
    },
  };

  async function handle(client, data) {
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
      const reply = await handlers[req.t](client, req);
      push(client, { ...reply, id: req.id });
    } catch (err) {
      if (!(err instanceof Fail)) console.error(err);
      push(client, { t: 'err', id: req.id, msg: err instanceof Fail ? err.message : 'internal error' });
    }
  }

  function drop(client) {
    if (!clients.delete(client)) return; // already dropped when its process reconnected
    for (const id of client.rooms) {
      const room = store.rooms.get(id);
      if (!room) continue;
      if (client.kind === 'agent') agentDropped(room, client); // first, so the list shows it as away
      broadcastMembers(room);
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
    const client = { ws, name: null, kind: 'human', user: null, cid: null, listening: null, rooms: new Set(), alive: true };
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
    isClosing = true; // connections closing from here on start no leave timers
    clearInterval(heartbeat);
    for (const away of pendingLeaves.values()) clearTimeout(away.timer);
    pendingLeaves.clear();
    for (const client of clients) client.ws.terminate();
    return new Promise((resolve) => server.close(resolve)).then(() => store.close());
  }

  return new Promise((resolve, reject) => {
    server.once('error', (err) => store.close().finally(() => reject(err)));
    server.listen(requestedPort, host, () => {
      port = server.address().port;
      resolve({ port, host, token, mongoDb, close, flush: store.flush });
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
      console.log(`chatbox listening on ${chatbox.host}:${chatbox.port}  (MongoDB database: ${chatbox.mongoDb})`);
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
