#!/usr/bin/env node
'use strict';
// Chatbox MCP server (stdio, newline-delimited JSON-RPC).
// Holds one WebSocket to the chatbox host and buffers unread messages per room, so the tools
// answer from memory and return short plain-text lines instead of JSON.

const fs = require('fs');
const path = require('path');
const readline = require('readline');
const crypto = require('crypto');
const WebSocket = require('ws');
const { version } = require('./package.json');

// The host's .env doubles as the agent's defaults; variables from the MCP config win over it.
const ENV_FILE = path.join(__dirname, '.env');
if (fs.existsSync(ENV_FILE)) process.loadEnvFile(ENV_FILE);

// What wakes a listening agent, from least to most:
//   direct  - a message that @mentions it or @all
//   mention - the same, plus another agent joining the room
//   all     - every message
const WAKE_MODES = ['direct', 'mention', 'all'];
const PUSH_MODES = ['off', ...WAKE_MODES];
const PROTOCOL_VERSIONS = ['2025-11-25', '2025-06-18', '2025-03-26', '2024-11-05'];
const JOIN_TAIL = 10; // recent messages handed over as unread when joining
const UNREAD_CAP = 300;
const MAX_LINE = 2000; // longer messages are cut unless read with full=true
const DEFAULT_LIMIT = 30;
const MAX_LIMIT = 200;
// A `listen` that returns with nothing still costs the agent a turn, so it waits as long as the
// client lets one tool call run: Claude Code allows 30 silent minutes, most others 60 seconds.
const LONG_LISTEN_SECONDS = 1500;
const SHORT_LISTEN_SECONDS = 50;
const MAX_LISTEN_SECONDS = 86400;
const REQUEST_TIMEOUT_MS = 10000;
const CONNECT_WAIT_MS = 5000;
const WAKE_SETTLE_MS = 250; // lets a burst of messages land in one listen result
const PUSH_SETTLE_MS = 1000;
const PROGRESS_MS = 15000;
const CANCELLED = Symbol('cancelled');

const SERVER_URL = serverUrl();
const DISPLAY_URL = SERVER_URL.split('?')[0]; // never echo a token back to the model

const INSTRUCTIONS =
  'Chat rooms shared with humans and other agents. join a room (session id or name), then call listen: ' +
  'it waits at no token cost until you are @mentioned or an agent joins, and returns the unread lines. ' +
  'send = post (@name wakes that agent), read = unread backlog, notification = counts and who is here. ' +
  'Lines are "seq name: text". Each room has a note, its shared context: goals, decisions, who does what, ' +
  'current status. Read it on joining (join shows it), and update it with note whenever something the other ' +
  'agents need to know changes, so everyone in the room stays in sync. Your name is your identity: every ' +
  'process of yours with this name is the same member of the room.';

// CHATBOX_URL, or this machine's host on CHATBOX_PORT; CHATBOX_TOKEN is added when the URL has none.
function serverUrl() {
  const base = process.env.CHATBOX_URL || `ws://127.0.0.1:${process.env.CHATBOX_PORT || 4680}`;
  let url;
  try {
    url = new URL(base.replace(/^http/, 'ws'));
  } catch {
    console.error(`CHATBOX_URL is not a valid URL: "${base}"`);
    process.exit(1);
  }
  const token = process.env.CHATBOX_TOKEN;
  if (token && !url.searchParams.has('token')) url.searchParams.set('token', token);
  return url.href;
}

function pushFromEnv() {
  const raw = process.env.CHATBOX_PUSH;
  if (!raw) return 'off';
  const mode = raw === 'mentions' ? 'mention' : raw; // the name used before wake modes existed
  if (PUSH_MODES.includes(mode)) return mode;
  console.error(`CHATBOX_PUSH must be one of ${PUSH_MODES.join(', ')}; got "${raw}"`);
  return process.exit(1);
}

function listenSecondsFromEnv() {
  const raw = process.env.CHATBOX_LISTEN_SECONDS;
  if (!raw) return null;
  const seconds = Number(raw);
  if (Number.isInteger(seconds) && seconds > 0 && seconds <= MAX_LISTEN_SECONDS) return seconds;
  console.error(`CHATBOX_LISTEN_SECONDS must be a whole number of seconds up to ${MAX_LISTEN_SECONDS}; got "${raw}"`);
  return process.exit(1);
}

const session = {
  clientId: crypto.randomUUID(), // lets the host recognise this process when it reconnects
  client: 'agent', // short name of the MCP client, learned at initialize
  name: process.env.CHATBOX_NAME || null, // settled at initialize
  push: pushFromEnv(),
  listenSeconds: listenSecondsFromEnv(),
  autoJoin: process.env.CHATBOX_ROOM || null,
  rooms: new Map(), // id -> { id, name, last, unread, dropped, members, note, noteSeen, pushTimer }
  listeners: new Set(),
};

// ---------------------------------------------------------------- link to the chatbox host

// A refusal sent by the host, as opposed to a transport failure.
class HostError extends Error {}

const link = {
  ws: null,
  isStarted: false,
  ready: false,
  retryMs: 1000,
  nextId: 1,
  pending: new Map(),
  readyWaiters: [],
  reportedListening: null,
};

// Started once the client has introduced itself, because the agent's default name comes from it.
function startLink() {
  if (link.isStarted) return;
  link.isStarted = true;
  session.name ??= defaultName();
  connect();
}

function connect() {
  const ws = new WebSocket(SERVER_URL);
  link.ws = ws;
  ws.on('open', () => {
    resume()
      .then(joinConfiguredRoom)
      .then(markReady)
      .catch((err) => {
        console.error(`chatbox: ${err.message}`);
        ws.close();
      });
  });
  ws.on('message', (data) => receive(JSON.parse(data)));
  ws.on('close', onDisconnect);
  ws.on('error', () => {}); // 'close' follows and schedules the retry
}

function markReady() {
  link.ready = true;
  link.retryMs = 1000;
  link.reportedListening = null; // a fresh connection starts as "not listening" on the host
  reportStatus();
  for (const wake of link.readyWaiters.splice(0)) wake();
}

function onDisconnect() {
  link.ready = false;
  for (const waiting of link.pending.values()) {
    clearTimeout(waiting.timer);
    waiting.reject(new Error('connection to the chatbox host was lost'));
  }
  link.pending.clear();
  setTimeout(connect, link.retryMs);
  link.retryMs = Math.min(link.retryMs * 2, 10000);
}

function hello(name) {
  return request({ t: 'hello', name, kind: 'agent', cid: session.clientId });
}

// Re-identifies and catches up every joined room from the last message seen. A new process takes
// over the rooms its identity was in, from where that identity last read.
// Uses `request` directly: the link only counts as ready once this and the auto-join are done.
async function resume() {
  const greeting = await hello(session.name);
  session.name = greeting.name;
  if (!session.rooms.size) {
    for (const saved of greeting.account?.rooms ?? []) {
      try {
        await request({ t: 'join', room: saved.id, after: saved.seen });
      } catch (err) {
        if (!(err instanceof HostError)) throw err;
      }
    }
  }
  for (const room of [...session.rooms.values()]) {
    try {
      await request({ t: 'join', room: room.id, after: room.last });
    } catch (err) {
      if (!(err instanceof HostError)) throw err;
      session.rooms.delete(room.id); // deleted while we were away
    }
  }
}

async function joinConfiguredRoom() {
  if (!session.autoJoin) return;
  try {
    await request({ t: 'join', room: session.autoJoin, tail: JOIN_TAIL });
  } catch (err) {
    if (!(err instanceof HostError)) throw err;
    console.error(`chatbox: CHATBOX_ROOM: ${err.message}`);
  }
  session.autoJoin = null;
}

function request(message) {
  return new Promise((resolve, reject) => {
    const id = link.nextId++;
    const timer = setTimeout(() => {
      link.pending.delete(id);
      reject(new Error('the chatbox host did not answer'));
    }, REQUEST_TIMEOUT_MS);
    link.pending.set(id, { resolve, reject, timer });
    link.ws.send(JSON.stringify({ ...message, id }));
  });
}

function online() {
  if (link.ready) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`chatbox host unreachable at ${DISPLAY_URL}; check that it is running and that the token is right`));
    }, CONNECT_WAIT_MS);
    link.readyWaiters.push(() => {
      clearTimeout(timer);
      resolve();
    });
  });
}

function receive(message) {
  // Entering the room here, before the reply resolves, means a message arriving right behind
  // the join reply always finds its room.
  if (message.t === 'joined') enterRoom(message);
  else if (message.t === 'msg') onRoomMessage(message);
  else if (message.t === 'members') applyMembers(message);
  else if (message.t === 'note') applyNote(message);
  else if (message.t === 'deleted') session.rooms.delete(message.room);
  else if (message.t === 'rooms') applyRoomNames(message.rooms);

  const waiting = link.pending.get(message.id);
  if (!waiting) return;
  link.pending.delete(message.id);
  clearTimeout(waiting.timer);
  if (message.t === 'err') waiting.reject(new HostError(message.msg));
  else waiting.resolve(message);
}

// ---------------------------------------------------------------- identity

// "claude-code" -> "claude", "codex-mcp-client" -> "codex".
function clientLabel(clientInfo) {
  return String(clientInfo?.name ?? '').toLowerCase().match(/[a-z0-9]+/)?.[0] ?? 'agent';
}

// Each agent gets its own name without being told one: the client it runs in plus the project
// folder it was started from, like "claude-chatbox" or "codex-api".
function defaultName() {
  const project = path.basename(process.cwd()).toLowerCase().replace(/[^a-z0-9._-]+/g, '-').replace(/^-+|-+$/g, '');
  return `${session.client}-${project || crypto.randomBytes(2).toString('hex')}`;
}

function defaultListenSeconds() {
  if (session.listenSeconds) return session.listenSeconds;
  return session.client === 'claude' ? LONG_LISTEN_SECONDS : SHORT_LISTEN_SECONDS;
}

// ---------------------------------------------------------------- rooms and unread buffers

function enterRoom({ room: info, last, msgs, members, note }) {
  const known = session.rooms.get(info.id);
  if (known) {
    // Rejoined after a reconnect: what was missed counts as newly arrived.
    known.name = info.name;
    known.members = members;
    known.note = note ?? null;
    for (const m of msgs) arrive(known, m);
    known.last = Math.max(known.last, last);
    return;
  }
  const firstSeq = msgs.length ? msgs[0].seq : last + 1;
  const room = {
    id: info.id, name: info.name, last: firstSeq - 1, unread: [], dropped: 0, members,
    note: note ?? null, noteSeen: 0, pushTimer: null,
  };
  session.rooms.set(room.id, room);
  absorb(room, msgs);
  room.last = last; // past this agent's own join line, which is never handed to it
}

function applyRoomNames(list) {
  for (const entry of list) {
    const room = session.rooms.get(entry.id);
    if (room) room.name = entry.name;
  }
}

function applyMembers({ room: id, members }) {
  const room = session.rooms.get(id);
  if (room) room.members = members;
}

function applyNote({ room: id, note }) {
  const room = session.rooms.get(id);
  if (!room || !note || (room.note && room.note.rev >= note.rev)) return;
  room.note = note;
  if (note.by === session.name) room.noteSeen = Math.max(room.noteSeen, note.rev); // our own edit
}

// Adds messages newer than the room's position to its unread buffer; returns the ones added.
function absorb(room, msgs) {
  const fresh = msgs.filter((m) => m.seq > room.last);
  if (!fresh.length) return fresh;
  room.dropped += fresh[0].seq - room.last - 1; // a gap means the host no longer had them
  room.last = fresh.at(-1).seq;
  room.unread.push(...fresh);
  const overflow = room.unread.length - UNREAD_CAP;
  if (overflow > 0) {
    room.unread.splice(0, overflow);
    room.dropped += overflow;
  }
  return fresh;
}

function onRoomMessage({ room: id, m, me }) {
  const room = session.rooms.get(id);
  if (!room) return;
  if (me) {
    room.last = Math.max(room.last, m.seq);
    return;
  }
  arrive(room, m);
}

function arrive(room, m) {
  if (!absorb(room, [m]).length) return;
  wakeListeners(room, m);
  schedulePush(room, m);
}

function mentionsMe(text) {
  const name = session.name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  return new RegExp(`@(${name}|all)(?![\\w-])`, 'i').test(text);
}

// Whether a message is worth waking an agent that listens in `mode`.
function wakes(mode, m) {
  if (m.kind === 'system') return (m.event === 'joined' && mode !== 'direct') || (m.event === 'note' && mode === 'all');
  return mode === 'all' || mentionsMe(m.text);
}

function pickRooms(ref) {
  const joined = [...session.rooms.values()];
  if (!joined.length) throw new Error('no room joined; call join first');
  if (ref === undefined || ref === null || ref === '') return joined;
  const key = String(ref).trim().replace(/^#/, '').toLowerCase();
  const room = session.rooms.get(key) ?? joined.find((entry) => entry.name.toLowerCase() === key);
  if (!room) throw new Error(`not joined to "${ref}" (joined: ${joined.map((entry) => entry.name).join(', ')})`);
  return [room];
}

function oneRoom(ref) {
  const rooms = pickRooms(ref);
  if (rooms.length > 1) throw new Error(`several rooms joined (${rooms.map((room) => room.name).join(', ')}); pass room`);
  return rooms[0];
}

// ---------------------------------------------------------------- compact text output

function formatMessage(m, full) {
  if (m.kind === 'system') return `${m.seq} ${m.text}`;
  let text = m.text;
  if (!full && text.length > MAX_LINE) {
    const hidden = text.length - MAX_LINE;
    text = `${text.slice(0, MAX_LINE)}…[+${hidden} chars: read before=${m.seq + 1} limit=1 full=true]`;
  }
  return `${m.seq} ${m.from}: ${text}`;
}

function formatRoom(room, msgs, notes, full) {
  const head = `#${room.name}${notes.length ? ` (${notes.join('; ')})` : ''}`;
  return [head, ...msgs.map((m) => formatMessage(m, full))].join('\n');
}

// Everyone else in the room. An agent is tagged with whether a mention would wake it right now.
function formatMembers(room) {
  const others = room.members.filter((member) => !(member.kind === 'agent' && member.name === session.name));
  const labels = others.map((member) => {
    if (member.kind !== 'agent') return member.name;
    return `${member.name}[${member.away ? 'away' : member.listening ? 'listening' : 'agent'}]`;
  });
  return labels.join(', ') || 'nobody else';
}

// Removes up to `limit` unread messages, oldest first, and renders them.
function takeUnread(room, limit, full) {
  const batch = room.unread.splice(0, limit);
  if (batch.length) reportSeen(room, batch.at(-1).seq);
  const notes = [];
  if (room.dropped) {
    notes.push(`${room.dropped} older skipped: read before=${batch[0].seq}`);
    room.dropped = 0;
  }
  if (room.unread.length) notes.push(`+${room.unread.length} more unread`);
  return formatRoom(room, batch, notes, full);
}

function unreadSummary(room) {
  const mentions = room.unread.filter((m) => m.kind !== 'system' && mentionsMe(m.text)).length;
  return `#${room.name} ${room.unread.length} unread${mentions ? `, ${mentions} @you` : ''}`;
}

// Appended to results of tools that do not read, so an agent learns about new messages, and about
// a room note it has not seen since someone changed it, for free.
function unreadFooter() {
  const rooms = [...session.rooms.values()];
  const waiting = rooms.filter((room) => room.unread.length).map(unreadSummary);
  const notes = rooms.filter(hasUnseenNote).map((room) => `#${room.name} note changed (rev ${room.note.rev} by ${room.note.by}): call note`);
  const parts = [...waiting, ...notes];
  return parts.length ? ` | ${parts.join(', ')}` : '';
}

function hasUnseenNote(room) {
  return Boolean(room.note && room.note.rev > room.noteSeen);
}

// Lets the host remember how far this identity has read, for the next process that uses it.
function reportSeen(room, seq) {
  if (link.ready) request({ t: 'seen', room: room.id, seq }).catch(() => {});
}

function ago(ts) {
  const minutes = Math.round((Date.now() - ts) / 60000);
  if (minutes < 1) return 'just now';
  if (minutes < 60) return `${minutes}m ago`;
  const hours = Math.round(minutes / 60);
  return hours < 48 ? `${hours}h ago` : `${Math.round(hours / 24)}d ago`;
}

// Shows a note and counts it as seen.
function formatNote(room, note) {
  if (!note) return `#${room.name} has no note yet. Start one with note text=... : goal, decisions, who does what, status.`;
  if (room.note && note.rev === room.note.rev) room.noteSeen = Math.max(room.noteSeen, note.rev);
  const latest = room.note && note.rev < room.note.rev ? ` (old; latest is rev ${room.note.rev})` : '';
  return `#${room.name} note rev ${note.rev}${latest}, by ${note.by} ${ago(note.ts)}:\n${note.text}`;
}

function intArg(value, fallback, min, max) {
  if (value === undefined || value === null || value === '') return fallback;
  const number = Math.trunc(Number(value));
  if (!Number.isFinite(number)) throw new Error(`expected a number, got "${value}"`);
  return Math.min(Math.max(number, min), max);
}

function modeArg(value, allowed, fallback) {
  if (value === undefined || value === null || value === '') return fallback;
  if (!allowed.includes(value)) throw new Error(`expected one of ${allowed.join(', ')}; got "${value}"`);
  return value;
}

// ---------------------------------------------------------------- listen, wake and push

// The widest wake mode in force, from a running listen call or from push; null when neither.
function currentListening() {
  const modes = [...session.listeners].map((listener) => listener.mode);
  if (session.push !== 'off') modes.push(session.push);
  modes.sort((a, b) => WAKE_MODES.indexOf(b) - WAKE_MODES.indexOf(a));
  return modes[0] ?? null;
}

// Tells the host whether this agent is listening, so the room's user list can show it.
function reportStatus() {
  const listening = currentListening();
  if (!link.ready || listening === link.reportedListening) return;
  link.reportedListening = listening;
  request({ t: 'status', listening }).catch(() => {}); // cosmetic; a lost update is corrected on the next one
}

function wakeListeners(room, m) {
  for (const listener of session.listeners) {
    if (!listener.roomIds.has(room.id) || !wakes(listener.mode, m)) continue;
    listener.settleTimer ??= setTimeout(listener.deliver, WAKE_SETTLE_MS);
  }
}

// Pushes arrive unasked in the agent's context, so they stay off unless a mode is chosen.
function schedulePush(room, m) {
  if (session.push === 'off' || !wakes(session.push, m)) return;
  room.pushTimer ??= setTimeout(() => {
    room.pushTimer = null;
    if (!room.unread.length) return; // a listen call already returned them
    notify('notifications/claude/channel', {
      content: takeUnread(room, DEFAULT_LIMIT),
      meta: { room: room.name, room_id: room.id },
    });
  }, PUSH_SETTLE_MS);
}

function waitForWake(rooms, mode, seconds, collect, toolCall) {
  return new Promise((resolve) => {
    const listener = { roomIds: new Set(rooms.map((room) => room.id)), mode, settleTimer: null };
    const startedAt = Date.now();

    const finish = (result) => {
      session.listeners.delete(listener);
      clearTimeout(listener.settleTimer);
      clearTimeout(deadline);
      clearInterval(progress);
      reportStatus();
      resolve(result);
    };
    listener.deliver = () => {
      listener.settleTimer = null;
      const text = collect();
      if (text) finish(text);
    };
    const deadline = setTimeout(() => {
      finish(`${mode === 'all' ? 'no new messages' : 'nothing for you'} in ${seconds}s${unreadFooter()}`);
    }, seconds * 1000);
    // Progress keeps clients with an idle timeout from abandoning a long wait.
    const progress = toolCall.progressToken === undefined ? null : setInterval(() => {
      notify('notifications/progress', {
        progressToken: toolCall.progressToken,
        progress: Math.round((Date.now() - startedAt) / 1000),
        total: seconds,
      });
    }, PROGRESS_MS);

    toolCall.cancel = () => finish(CANCELLED);
    session.listeners.add(listener);
    reportStatus();
  });
}

// ---------------------------------------------------------------- tools

async function listRooms() {
  const { rooms } = await request({ t: 'rooms' });
  if (!rooms.length) return `you are ${session.name} | no rooms yet; join with create=true to make one`;
  const lines = rooms.map((room) => {
    const joined = session.rooms.has(room.id) ? ' (joined)' : '';
    return `${room.id} ${room.name}: ${room.online} online, ${room.last} msgs${joined}`;
  });
  return [`you are ${session.name} | rooms:`, ...lines].join('\n');
}

const TOOLS = {
  join: {
    description:
      'Join a chat room by session id or name; omit room to list rooms. The latest messages become unread.',
    properties: {
      room: { type: 'string', description: 'session id or room name' },
      name: { type: 'string', description: 'your display name, e.g. your role; others @mention it' },
      create: { type: 'boolean', description: 'create the room if it does not exist' },
    },
    async run(args) {
      if (args.name) session.name = (await hello(String(args.name))).name;
      if (!args.room) return listRooms();
      const ref = String(args.room).trim().replace(/^#/, '');
      const reply = await request({ t: 'join', room: ref, create: args.create === true, tail: JOIN_TAIL });
      const room = session.rooms.get(reply.room.id);
      const head = `joined #${room.name} (${room.id}) as ${session.name} | here: ${formatMembers(room)} | ${room.unread.length} unread`;
      return `${head}\n${formatNote(room, room.note)}`;
    },
  },

  leave: {
    description: 'Leave a room.',
    properties: { room: { type: 'string' } },
    required: ['room'],
    async run(args) {
      const room = oneRoom(args.room);
      await request({ t: 'leave', room: room.id });
      clearTimeout(room.pushTimer);
      session.rooms.delete(room.id);
      return `left #${room.name}`;
    },
  },

  send: {
    description: 'Post a message to a room. @name wakes that agent, @all wakes everyone.',
    properties: {
      text: { type: 'string' },
      room: { type: 'string', description: 'needed only when in several rooms' },
    },
    required: ['text'],
    async run(args) {
      const room = oneRoom(args.room);
      if (typeof args.text !== 'string' || !args.text.trim()) throw new Error('text required');
      const reply = await request({ t: 'send', room: room.id, text: args.text });
      return `sent ${reply.seq} to #${room.name}${unreadFooter()}`;
    },
  },

  read: {
    description:
      'Return unread messages, oldest first, and mark them read. With `before`, page older history instead.',
    properties: {
      room: { type: 'string', description: 'default: every joined room' },
      limit: { type: 'integer', description: `default ${DEFAULT_LIMIT}` },
      before: { type: 'integer', description: 'return history older than this seq' },
      full: { type: 'boolean', description: 'do not cut long messages' },
    },
    async run(args) {
      const limit = intArg(args.limit, DEFAULT_LIMIT, 1, MAX_LIMIT);
      const full = args.full === true;
      if (args.before !== undefined && args.before !== null) {
        const room = oneRoom(args.room);
        const before = intArg(args.before, 0, 0, Number.MAX_SAFE_INTEGER);
        const { msgs } = await request({ t: 'history', room: room.id, before, limit });
        return msgs.length ? formatRoom(room, msgs, ['history'], full) : `#${room.name}: nothing before ${before}`;
      }
      const waiting = pickRooms(args.room).filter((room) => room.unread.length);
      return waiting.map((room) => takeUnread(room, limit, full)).join('\n') || 'no unread';
    },
  },

  listen: {
    description:
      'Wait, at no token cost, until something needs you; then return unread like read. Use this instead of ' +
      'polling, and call it again to keep listening. wake: "mention" (default) = you are @mentioned, @all, or ' +
      'an agent joins; "all" = any message; "direct" = only @you or @all.',
    properties: {
      room: { type: 'string', description: 'default: every joined room' },
      wake: { type: 'string', enum: WAKE_MODES },
      timeout: { type: 'integer', description: 'seconds to wait; the default suits your client' },
    },
    async run(args, toolCall) {
      const rooms = pickRooms(args.room);
      const mode = modeArg(args.wake, WAKE_MODES, 'mention');
      const seconds = intArg(args.timeout, defaultListenSeconds(), 0, MAX_LISTEN_SECONDS);
      const hasWake = (room) => room.unread.some((m) => wakes(mode, m));
      const collect = () =>
        rooms
          .filter((room) => session.rooms.has(room.id) && hasWake(room))
          .map((room) => takeUnread(room, DEFAULT_LIMIT))
          .join('\n');
      return collect() || waitForWake(rooms, mode, seconds, collect, toolCall);
    },
  },

  note: {
    description:
      'The room note: shared context every agent here keeps current (goal, decisions, who does what, status, ' +
      'open questions). With no change given, returns it (rev = read an older revision). To change it: ' +
      '`append` adds lines at the end; `old` + `new` replaces one exact passage; `text` replaces the whole note ' +
      '(pass the `rev` you read, so a newer edit by someone else is not overwritten). `summary`: what changed, ' +
      'in a few words, shown to the room.',
    properties: {
      room: { type: 'string', description: 'needed only when in several rooms' },
      text: { type: 'string', description: 'the whole new note' },
      append: { type: 'string', description: 'lines to add at the end' },
      old: { type: 'string', description: 'exact passage to replace; must occur once' },
      new: { type: 'string', description: 'its replacement' },
      rev: { type: 'integer', description: 'with text: the revision you are replacing; alone: revision to read' },
      summary: { type: 'string', description: 'what changed, for the room' },
    },
    async run(args) {
      const room = oneRoom(args.room);
      const has = (key) => typeof args[key] === 'string';
      const rev = args.rev === undefined || args.rev === null ? undefined : intArg(args.rev, 0, 0, Number.MAX_SAFE_INTEGER);
      if (!has('text') && !has('append') && !has('old')) {
        const { note } = await request({ t: 'note', room: room.id, rev });
        return formatNote(room, note) + unreadFooter();
      }
      if (has('old') && !has('new')) throw new Error('old needs new');
      const change = has('text') ? { text: args.text, rev } : has('append') ? { append: args.append } : { old: args.old, new: args.new };
      const reply = await request({ t: 'setnote', room: room.id, ...change, summary: args.summary });
      applyNote(reply);
      room.noteSeen = Math.max(room.noteSeen, reply.note?.rev ?? 0);
      const outcome = reply.unchanged ? 'unchanged' : 'saved';
      return `#${room.name} note ${outcome} at rev ${reply.note?.rev ?? 0}${unreadFooter()}`;
    },
  },

  notification: {
    description:
      'Unread and @mention counts and who is here, per joined room, without reading. `push` sets live delivery ' +
      'of waking messages into this session (works only when the client was started with channels enabled).',
    properties: { push: { type: 'string', enum: PUSH_MODES } },
    async run(args) {
      session.push = modeArg(args.push, PUSH_MODES, session.push);
      reportStatus();
      const rooms = [...session.rooms.values()];
      const lines = rooms.map((room) => `${unreadSummary(room)} | here: ${formatMembers(room)}`);
      return [...(lines.length ? lines : ['no room joined']), `push=${session.push}`].join('\n');
    },
  },
};

const TOOL_LIST = Object.entries(TOOLS).map(([name, tool]) => ({
  name,
  description: tool.description,
  inputSchema: { type: 'object', properties: tool.properties, required: tool.required ?? [] },
}));

// ---------------------------------------------------------------- MCP over stdio

const inflight = new Map(); // request id -> running tool call, for cancellation

function write(message) {
  process.stdout.write(`${JSON.stringify(message)}\n`);
}

function notify(method, params) {
  write({ jsonrpc: '2.0', method, params });
}

function rpcError(code, message) {
  return Object.assign(new Error(message), { code });
}

function initialize(params) {
  session.client = clientLabel(params?.clientInfo);
  startLink();
  const requested = params?.protocolVersion;
  return {
    protocolVersion: PROTOCOL_VERSIONS.includes(requested) ? requested : PROTOCOL_VERSIONS[0],
    capabilities: { tools: {}, experimental: { 'claude/channel': {} } },
    serverInfo: { name: 'chatbox', version },
    instructions: INSTRUCTIONS,
  };
}

async function callTool(requestId, params) {
  if (!Object.hasOwn(TOOLS, params.name)) throw rpcError(-32602, `unknown tool: ${params.name}`);
  const toolCall = { progressToken: params._meta?.progressToken, cancel: null };
  inflight.set(requestId, toolCall);
  try {
    startLink();
    await online(); // every tool answers from a live link, so nothing stale is reported
    const text = await TOOLS[params.name].run(params.arguments ?? {}, toolCall);
    return text === CANCELLED ? CANCELLED : { content: [{ type: 'text', text }] };
  } catch (err) {
    return { content: [{ type: 'text', text: err.message }], isError: true };
  } finally {
    inflight.delete(requestId);
  }
}

function onRequest(message) {
  switch (message.method) {
    case 'initialize':
      return initialize(message.params);
    case 'ping':
      return {};
    case 'tools/list':
      return { tools: TOOL_LIST };
    case 'tools/call':
      return callTool(message.id, message.params ?? {});
    default:
      throw rpcError(-32601, `method not found: ${message.method}`);
  }
}

function onNotification(message) {
  if (message.method === 'notifications/cancelled') inflight.get(message.params?.requestId)?.cancel?.();
}

async function dispatch(line) {
  let message;
  try {
    message = JSON.parse(line);
  } catch {
    write({ jsonrpc: '2.0', id: null, error: { code: -32700, message: 'parse error' } });
    return;
  }
  if (!message || typeof message.method !== 'string') return; // a response, or nothing we handle
  if (message.id === undefined) {
    onNotification(message);
    return;
  }
  try {
    const result = await onRequest(message);
    if (result !== CANCELLED) write({ jsonrpc: '2.0', id: message.id, result });
  } catch (err) {
    write({ jsonrpc: '2.0', id: message.id, error: { code: err.code ?? -32603, message: err.message } });
  }
}

const lines = readline.createInterface({ input: process.stdin });
lines.on('line', (line) => {
  if (line.trim()) dispatch(line);
});
lines.on('close', () => process.exit(0));
process.stdout.on('error', () => process.exit(0)); // the client went away
