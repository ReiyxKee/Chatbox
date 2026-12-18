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

const PUSH_MODES = ['off', 'mentions', 'all'];
const PROTOCOL_VERSIONS = ['2025-11-25', '2025-06-18', '2025-03-26', '2024-11-05'];
const JOIN_TAIL = 10; // recent messages handed over as unread when joining
const UNREAD_CAP = 300;
const MAX_LINE = 2000; // longer messages are cut unless read with full=true
const DEFAULT_LIMIT = 30;
const MAX_LIMIT = 200;
const DEFAULT_WATCH_SECONDS = 50; // stays under the 60s request timeout common in MCP clients
const REQUEST_TIMEOUT_MS = 10000;
const CONNECT_WAIT_MS = 5000;
const WATCH_SETTLE_MS = 250; // lets a burst of messages land in one watch result
const PUSH_SETTLE_MS = 1000;
const PROGRESS_MS = 15000;
const CANCELLED = Symbol('cancelled');

const SERVER_URL = serverUrl();
const DISPLAY_URL = SERVER_URL.split('?')[0]; // never echo a token back to the model

const INSTRUCTIONS =
  'Chat rooms shared with humans and other agents. join a room (session id or name), then: ' +
  'watch = wait for new messages, read = unread backlog, send = post, notification = unread counts. ' +
  'Results are "seq name: text" lines.';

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

if (process.env.CHATBOX_PUSH && !PUSH_MODES.includes(process.env.CHATBOX_PUSH)) {
  console.error(`CHATBOX_PUSH must be one of ${PUSH_MODES.join(', ')}; got "${process.env.CHATBOX_PUSH}"`);
  process.exit(1);
}

const session = {
  name: process.env.CHATBOX_NAME || `agent-${crypto.randomBytes(2).toString('hex')}`,
  push: process.env.CHATBOX_PUSH || 'off',
  autoJoin: process.env.CHATBOX_ROOM || null,
  rooms: new Map(), // id -> { id, name, last, unread, dropped, pushTimer }
  watchers: new Set(),
};

// ---------------------------------------------------------------- link to the chatbox host

// A refusal sent by the host, as opposed to a transport failure.
class HostError extends Error {}

const link = { ws: null, ready: false, retryMs: 1000, nextId: 1, pending: new Map(), readyWaiters: [] };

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

// Re-identifies and catches up every joined room from the last message seen.
// Uses `request` directly: the link only counts as ready once this and the auto-join are done.
async function resume() {
  const hello = await request({ t: 'hello', name: session.name, kind: 'agent' });
  session.name = hello.name;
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
      reject(new Error(`chatbox host unreachable at ${DISPLAY_URL}; start it with "npm start" in the Chatbox folder`));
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
  else if (message.t === 'deleted') session.rooms.delete(message.room);
  else if (message.t === 'rooms') applyRoomNames(message.rooms);

  const waiting = link.pending.get(message.id);
  if (!waiting) return;
  link.pending.delete(message.id);
  clearTimeout(waiting.timer);
  if (message.t === 'err') waiting.reject(new HostError(message.msg));
  else waiting.resolve(message);
}

// ---------------------------------------------------------------- rooms and unread buffers

function enterRoom({ room: info, last, msgs }) {
  const known = session.rooms.get(info.id);
  if (known) {
    // Rejoined after a reconnect: what was missed counts as newly arrived.
    known.name = info.name;
    for (const m of msgs) arrive(known, m);
    return;
  }
  const firstSeq = msgs.length ? msgs[0].seq : last + 1;
  const room = { id: info.id, name: info.name, last: firstSeq - 1, unread: [], dropped: 0, pushTimer: null };
  session.rooms.set(room.id, room);
  absorb(room, msgs);
}

function applyRoomNames(list) {
  for (const entry of list) {
    const room = session.rooms.get(entry.id);
    if (room) room.name = entry.name;
  }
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
  wakeWatchers(room, m);
  schedulePush(room, m);
}

function mentionsMe(text) {
  const name = session.name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  return new RegExp(`@(${name}|all)(?![\\w-])`, 'i').test(text);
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

// Removes up to `limit` unread messages, oldest first, and renders them.
function takeUnread(room, limit, full) {
  const batch = room.unread.splice(0, limit);
  const notes = [];
  if (room.dropped) {
    notes.push(`${room.dropped} older skipped: read before=${batch[0].seq}`);
    room.dropped = 0;
  }
  if (room.unread.length) notes.push(`+${room.unread.length} more unread`);
  return formatRoom(room, batch, notes, full);
}

function unreadSummary(room) {
  const mentions = room.unread.filter((m) => mentionsMe(m.text)).length;
  return `#${room.name} ${room.unread.length} unread${mentions ? `, ${mentions} @you` : ''}`;
}

// Appended to results of tools that do not read, so an agent learns about new messages for free.
function unreadFooter() {
  const waiting = [...session.rooms.values()].filter((room) => room.unread.length);
  return waiting.length ? ` | ${waiting.map(unreadSummary).join(', ')}` : '';
}

function intArg(value, fallback, min, max) {
  if (value === undefined || value === null || value === '') return fallback;
  const number = Math.trunc(Number(value));
  if (!Number.isFinite(number)) throw new Error(`expected a number, got "${value}"`);
  return Math.min(Math.max(number, min), max);
}

// ---------------------------------------------------------------- watch and push

function wakeWatchers(room, m) {
  for (const watcher of session.watchers) {
    if (!watcher.roomIds.has(room.id)) continue;
    if (watcher.mentionsOnly && !mentionsMe(m.text)) continue;
    watcher.settleTimer ??= setTimeout(watcher.deliver, WATCH_SETTLE_MS);
  }
}

// Pushes arrive unasked in the agent's context, so they stay off unless a mode is chosen.
function schedulePush(room, m) {
  if (session.push === 'off') return;
  if (session.push === 'mentions' && !mentionsMe(m.text)) return;
  room.pushTimer ??= setTimeout(() => {
    room.pushTimer = null;
    if (!room.unread.length) return; // a watch call already returned them
    notify('notifications/claude/channel', {
      content: takeUnread(room, DEFAULT_LIMIT),
      meta: { room: room.name, room_id: room.id },
    });
  }, PUSH_SETTLE_MS);
}

function waitForMessages(rooms, mentionsOnly, seconds, collect, toolCall) {
  return new Promise((resolve) => {
    const watcher = { roomIds: new Set(rooms.map((room) => room.id)), mentionsOnly, settleTimer: null };
    const startedAt = Date.now();

    const finish = (result) => {
      session.watchers.delete(watcher);
      clearTimeout(watcher.settleTimer);
      clearTimeout(deadline);
      clearInterval(progress);
      resolve(result);
    };
    watcher.deliver = () => {
      watcher.settleTimer = null;
      const text = collect();
      if (text) finish(text);
    };
    const deadline = setTimeout(() => {
      finish(`no ${mentionsOnly ? 'mentions' : 'new messages'} in ${seconds}s${unreadFooter()}`);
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
    session.watchers.add(watcher);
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
      name: { type: 'string', description: 'your display name; others @mention it' },
      create: { type: 'boolean', description: 'create the room if it does not exist' },
    },
    async run(args) {
      if (args.name) {
        const hello = await request({ t: 'hello', name: String(args.name), kind: 'agent' });
        session.name = hello.name;
      }
      if (!args.room) return listRooms();
      const ref = String(args.room).trim().replace(/^#/, '');
      const reply = await request({ t: 'join', room: ref, create: args.create === true, tail: JOIN_TAIL });
      const room = session.rooms.get(reply.room.id);
      const others = reply.members
        .filter((member) => member.name !== session.name)
        .map((member) => (member.kind === 'agent' ? `${member.name}(agent)` : member.name));
      const online = others.join(', ') || 'nobody else';
      return `joined #${room.name} (${room.id}) as ${session.name} | online: ${online} | ${room.unread.length} unread`;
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
    description: 'Post a message to a room. Address someone with @name, everyone with @all.',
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

  watch: {
    description:
      'Wait until a new message arrives in your rooms, then return unread like read. Call again to keep listening.',
    properties: {
      room: { type: 'string', description: 'default: every joined room' },
      timeout: { type: 'integer', description: `seconds to wait, default ${DEFAULT_WATCH_SECONDS}` },
      mentions: { type: 'boolean', description: 'wake only for @you or @all' },
    },
    async run(args, toolCall) {
      const rooms = pickRooms(args.room);
      const seconds = intArg(args.timeout, DEFAULT_WATCH_SECONDS, 0, 3600);
      const mentionsOnly = args.mentions === true;
      const isWanted = (room) =>
        mentionsOnly ? room.unread.some((m) => mentionsMe(m.text)) : room.unread.length > 0;
      const collect = () =>
        rooms
          .filter((room) => session.rooms.has(room.id) && isWanted(room))
          .map((room) => takeUnread(room, DEFAULT_LIMIT))
          .join('\n');
      return collect() || waitForMessages(rooms, mentionsOnly, seconds, collect, toolCall);
    },
  },

  notification: {
    description:
      'Unread and @mention counts per joined room, without reading them. `push` sets live delivery of new ' +
      'messages into this session (works only when the client was started with channels enabled).',
    properties: { push: { type: 'string', enum: PUSH_MODES } },
    async run(args) {
      if (args.push !== undefined && args.push !== null) {
        if (!PUSH_MODES.includes(args.push)) throw new Error(`push must be one of ${PUSH_MODES.join(', ')}`);
        session.push = args.push;
      }
      const rooms = [...session.rooms.values()];
      const lines = rooms.length ? rooms.map(unreadSummary) : ['no room joined'];
      return [...lines, `push=${session.push}`].join('\n');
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

connect();
