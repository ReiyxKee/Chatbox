'use strict';
// End-to-end: a real host, raw WebSocket clients standing in for the browser, and the MCP
// server driven over stdio the way an agent client drives it.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const http = require('http');
const net = require('net');
const os = require('os');
const path = require('path');
const readline = require('readline');
const { spawn } = require('child_process');
const WebSocket = require('ws');
const { start } = require('../server.js');

const MCP_FILE = path.join(__dirname, '..', 'mcp.js');
const WAIT_MS = 5000;

// Each test gets its own database on the MongoDB at CHATBOX_TEST_MONGO_URL, dropped at the end.
const { MongoClient } = require('mongodb');
const TEST_MONGO = process.env.CHATBOX_TEST_MONGO_URL || 'mongodb://127.0.0.1:27017';
const testDatabases = [];
function tempDb() {
  const name = `chatbox_test_${process.pid}_${testDatabases.length}`;
  testDatabases.push(name);
  return name;
}
const noImport = path.join(os.tmpdir(), 'chatbox-no-import.json');
const startHost = (options) => start({ mongoUrl: TEST_MONGO, importFile: noImport, ...options });
test.after(async () => {
  const client = await MongoClient.connect(TEST_MONGO);
  for (const name of testDatabases) await client.db(name).dropDatabase();
  await client.close();
});

function withTimeout(promise, what) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timed out waiting for ${what}`)), WAIT_MS);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

// A browser-like client: every received message is queued until a test asks for its type.
async function human(port, name, { headers, query = '' } = {}) {
  const ws = new WebSocket(`ws://127.0.0.1:${port}/${query}`, { headers });
  const queue = [];
  const waiters = [];
  ws.on('message', (data) => {
    const message = JSON.parse(data);
    const index = waiters.findIndex((waiter) => waiter.type === message.t);
    if (index === -1) queue.push(message);
    else waiters.splice(index, 1)[0].resolve(message);
  });
  await withTimeout(new Promise((resolve, reject) => {
    ws.once('open', resolve);
    ws.once('error', reject);
  }), 'websocket open');

  const client = {
    send: (message) => ws.send(JSON.stringify(message)),
    next(type) {
      const index = queue.findIndex((message) => message.t === type);
      if (index !== -1) return Promise.resolve(queue.splice(index, 1)[0]);
      return withTimeout(new Promise((resolve) => waiters.push({ type, resolve })), `"${type}" message`);
    },
    // Sends a chat message and resolves once the host has stored and broadcast it.
    async say(room, text) {
      client.send({ t: 'send', room, text });
      return (await client.next('ack')).seq;
    },
    // Skips received messages of a type until one satisfies the predicate.
    async until(type, predicate) {
      for (;;) {
        const message = await client.next(type);
        if (predicate(message)) return message;
      }
    },
    message: async (seq) => (await client.until('msg', (event) => event.m.seq === seq)).m,
    listeningModeOf: (name, mode) => client.until('members', (event) =>
      event.members.some((member) => member.name === name && member.listening === mode)),
    close: () => ws.close(),
  };
  client.send({ t: 'hello', name, kind: 'human' });
  client.hello = await client.next('hello');
  return client;
}

async function agent(port, env = {}, { clientName = 'test', cwd } = {}) {
  const child = spawn(process.execPath, [MCP_FILE], {
    cwd,
    // Empty values keep a developer's own .env from leaking into the agent under test.
    env: {
      ...process.env,
      CHATBOX_URL: `ws://127.0.0.1:${port}`,
      CHATBOX_NAME: 'agent',
      CHATBOX_TOKEN: '',
      CHATBOX_ROOM: '',
      CHATBOX_PUSH: '',
      CHATBOX_LISTEN_SECONDS: '',
      ...env,
    },
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const pending = new Map();
  const notifications = [];
  const notificationWaiters = [];
  let nextId = 1;

  readline.createInterface({ input: child.stdout }).on('line', (line) => {
    const message = JSON.parse(line);
    if (message.id !== undefined && pending.has(message.id)) {
      pending.get(message.id)(message);
      pending.delete(message.id);
      return;
    }
    const index = notificationWaiters.findIndex((waiter) => waiter.method === message.method);
    if (index === -1) notifications.push(message);
    else notificationWaiters.splice(index, 1)[0].resolve(message);
  });

  const client = {
    notifications,
    lastId: 0,
    notify: (method, params) => child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method, params })}\n`),
    rpc(method, params) {
      const id = nextId++;
      client.lastId = id;
      child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
      return withTimeout(new Promise((resolve) => pending.set(id, resolve)), `${method} response`);
    },
    async tool(name, args = {}) {
      const reply = await client.rpc('tools/call', { name, arguments: args });
      assert.ok(reply.result, `tool ${name} failed at protocol level: ${JSON.stringify(reply.error)}`);
      return { text: reply.result.content[0].text, isError: reply.result.isError === true };
    },
    nextNotification(method) {
      const index = notifications.findIndex((message) => message.method === method);
      if (index !== -1) return Promise.resolve(notifications.splice(index, 1)[0]);
      return withTimeout(new Promise((resolve) => notificationWaiters.push({ method, resolve })), method);
    },
    // The host acks the sender before the agent process has necessarily read its copy, so
    // non-blocking assertions first wait for the unread counts to reach the expected state.
    async settle(expected) {
      const deadline = Date.now() + WAIT_MS;
      let text;
      do {
        text = (await client.tool('notification')).text;
        if (text === expected) return;
        await new Promise((resolve) => setTimeout(resolve, 20));
      } while (Date.now() < deadline);
      assert.equal(text, expected);
    },
    close: () => child.kill(),
  };
  client.init = await client.rpc('initialize', {
    protocolVersion: '2025-06-18',
    capabilities: {},
    clientInfo: { name: clientName, version: '0' },
  });
  client.notify('notifications/initialized');
  return client;
}

test('humans chat in a room; outsiders only get a tick', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb() });
  t.after(() => host.close());

  const alice = await human(host.port, 'alice');
  const bob = await human(host.port, 'bob');
  const carol = await human(host.port, 'carol');
  t.after(() => [alice, bob, carol].forEach((client) => client.close()));

  const general = alice.hello.rooms[0];
  assert.equal(general.name, 'general');
  assert.equal(alice.hello.port, host.port);

  alice.send({ t: 'join', room: general.id });
  bob.send({ t: 'join', room: 'General' }); // by name, any case
  const joined = await bob.next('joined');
  assert.equal(joined.room.id, general.id);
  assert.deepEqual(joined.members.map((member) => member.name).sort(), ['alice', 'bob']);

  alice.send({ t: 'send', room: general.id, text: '  hello bob  ', id: 7 });
  const forBob = await bob.next('msg');
  assert.deepEqual([forBob.m.seq, forBob.m.from, forBob.m.text, forBob.me], [1, 'alice', 'hello bob', undefined]);
  assert.equal((await alice.next('msg')).me, 1);
  assert.deepEqual(await alice.next('ack'), { t: 'ack', seq: 1, id: 7 });
  assert.deepEqual(await carol.next('tick'), { t: 'tick', room: general.id, last: 1 });

  carol.send({ t: 'send', room: general.id, text: 'not a member' });
  assert.match((await carol.next('err')).msg, /join room "general" first/);
});

test('rooms can be created, renamed and deleted', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb() });
  t.after(() => host.close());
  const alice = await human(host.port, 'alice');
  t.after(() => alice.close());

  alice.send({ t: 'create', name: '  design   review ' });
  const { room } = await alice.next('created');
  assert.equal(room.name, 'design review');
  assert.match(room.id, /^[0-9a-f]{8}$/);

  alice.send({ t: 'join', room: room.id });
  await alice.next('joined');
  alice.send({ t: 'rename', room: room.id, name: 'design' });
  await alice.next('renamed');
  alice.send({ t: 'delete', room: room.id });
  await alice.next('deleted');
  alice.send({ t: 'rooms', id: 99 });
  let list;
  do {
    list = await alice.next('rooms');
  } while (list.id !== 99); // skip the broadcasts the edits above caused
  assert.deepEqual(list.rooms.map((entry) => entry.name), ['general']);
});

function getPage(port) {
  return new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port, path: '/' }, (res) => {
      let body = '';
      res.on('data', (chunk) => { body += chunk; });
      res.on('end', () => resolve(body));
    }).on('error', reject);
  });
}

test('without a token only pages served by this machine may connect', async (t) => {
  const refusals = [];
  const host = await startHost({ port: 0, mongoDb: tempDb(), log: (line) => refusals.push(line) });
  t.after(() => host.close());

  await assert.rejects(human(host.port, 'eve', { headers: { origin: 'http://evil.example' } }), /403/);
  await assert.rejects(human(host.port, 'eve', { headers: { host: 'chat.example' } }), /403/);
  assert.equal(refusals.length, 2);
  assert.match(refusals[1], /refused a connection: addressed as "chat\.example", but without CHATBOX_TOKEN only this machine may connect/);

  const alice = await human(host.port, 'alice', { headers: { origin: `http://127.0.0.1:${host.port}` } });
  t.after(() => alice.close());
  assert.match(await getPage(host.port), /<meta name="chatbox-token" content="none">/);
});

test('with a token, the token alone decides, even behind a proxy under another name', async (t) => {
  const refusals = [];
  const host = await startHost({ port: 0, mongoDb: tempDb(), token: 'secret', log: (line) => refusals.push(line) });
  t.after(() => host.close());

  await assert.rejects(human(host.port, 'eve'), /403/);
  await assert.rejects(human(host.port, 'eve', { query: '?token=wrong' }), /403/);
  assert.deepEqual(refusals, ['chatbox: refused a connection: missing or wrong access token']); // logged once

  // a proxy that keeps the public name as Host, and one that rewrites Host to its upstream
  const viaDomain = { host: 'chat.example', origin: 'http://chat.example' };
  const viaRewritingProxy = { host: `127.0.0.1:${host.port}`, origin: 'https://chat.example' };
  const alice = await human(host.port, 'alice', { query: '?token=secret', headers: viaDomain });
  const bob = await human(host.port, 'bob', { query: '?token=secret', headers: viaRewritingProxy });
  t.after(() => [alice, bob].forEach((client) => client.close()));
  assert.match(await getPage(host.port), /<meta name="chatbox-token" content="required">/);

  // an agent presents the token from its environment
  const bot = await agent(host.port, { CHATBOX_TOKEN: 'secret' });
  t.after(() => bot.close());
  assert.match((await bot.tool('join', { room: 'general' })).text, /^joined #general/);
});

test('every local address of the page leads to the bound one', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb() });
  t.after(() => host.close());
  const get = (hostHeader, pathAndQuery = '/') => new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port: host.port, path: pathAndQuery, headers: { host: hostHeader } }, (res) => {
      res.resume();
      resolve({ status: res.statusCode, location: res.headers.location });
    }).on('error', reject);
  });

  assert.deepEqual(await get(`127.0.0.1:${host.port}`), { status: 200, location: undefined });
  assert.deepEqual(await get(`localhost:${host.port}`, '/?token=abc'), {
    status: 302,
    location: `http://127.0.0.1:${host.port}/?token=abc`,
  });
  assert.equal((await get(`[::1]:${host.port}`)).status, 302);
  assert.equal((await get('chat.example')).status, 200); // not ours to redirect, e.g. a proxy's name
});

test('binding beyond this machine requires a token', async () => {
  await assert.rejects(startHost({ port: 0, host: '0.0.0.0', mongoDb: tempDb(), token: '' }), /set CHATBOX_TOKEN/);
  await assert.rejects(startHost({ port: 0, host: '0.0.0.0', mongoDb: tempDb() }), /set CHATBOX_TOKEN/);
});

test('history survives a restart', async (t) => {
  const mongoDb = tempDb();
  const first = await startHost({ port: 0, mongoDb });
  const alice = await human(first.port, 'alice');
  alice.send({ t: 'join', room: 'general' });
  await alice.next('joined');
  await alice.say('general', 'remember me');
  alice.close();
  await first.close();

  const second = await startHost({ port: 0, mongoDb });
  t.after(() => second.close());
  const bob = await human(second.port, 'bob');
  t.after(() => bob.close());
  bob.send({ t: 'join', room: 'general' });
  const joined = await bob.next('joined');
  assert.deepEqual(joined.msgs.map((m) => m.text), ['remember me']);
});

test('an agent joins, reads, listens and sends through MCP', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb() });
  t.after(() => host.close());
  const alice = await human(host.port, 'alice');
  const bot = await agent(host.port);
  t.after(() => [alice, bot].forEach((client) => client.close()));

  assert.equal(bot.init.result.protocolVersion, '2025-06-18');
  assert.deepEqual(bot.init.result.capabilities.experimental, { 'claude/channel': {} });
  const { tools } = (await bot.rpc('tools/list')).result;
  assert.deepEqual(tools.map((tool) => tool.name), ['join', 'leave', 'send', 'read', 'listen', 'note', 'notification']);

  assert.match((await bot.tool('read')).text, /no room joined/);
  assert.match((await bot.tool('join')).text, /^you are agent \| rooms:\n[0-9a-f]{8} general: 0 online, 0 msgs$/);

  alice.send({ t: 'join', room: 'general' });
  const { room } = await alice.next('joined');
  await alice.say(room.id, 'before the agent arrived');

  const joined = await bot.tool('join', { room: room.id, name: 'builder' });
  assert.equal(joined.text, `joined #general (${room.id}) as builder | here: alice | 1 unread\n#general has no note yet. Start one with note text=... : goal, decisions, who does what, status.`);
  const arrival = await alice.message(2);
  assert.deepEqual([arrival.kind, arrival.event, arrival.from, arrival.text], ['system', 'joined', 'builder', '[builder joined the room]']);
  assert.equal((await bot.tool('notification')).text, '#general 1 unread | here: alice\npush=off');
  assert.equal((await bot.tool('read')).text, '#general\n1 alice: before the agent arrived');
  assert.equal((await bot.tool('read')).text, 'no unread');

  // listen sleeps through chatter and wakes when the agent is addressed; the room sees its status
  const listening = bot.tool('listen', { timeout: 20 });
  await alice.listeningModeOf('builder', 'mention');
  await alice.say(room.id, 'chatter nobody has to act on');
  await alice.say(room.id, '@builder can you take the parser?');
  assert.equal((await listening).text, '#general\n3 alice: chatter nobody has to act on\n4 alice: @builder can you take the parser?');
  await alice.listeningModeOf('builder', null);

  // sending reaches the humans, and the agent does not hear its own message back
  assert.equal((await bot.tool('send', { text: 'on it' })).text, 'sent 5 to #general');
  const fromBot = await alice.message(5);
  assert.deepEqual([fromBot.from, fromBot.kind, fromBot.text], ['builder', 'agent', 'on it']);
  assert.equal((await bot.tool('listen', { timeout: 0 })).text, 'nothing for you in 0s');

  // wake modes: chatter only wakes "all"; @all wakes even "direct"; the footer reports unread for free
  await alice.say(room.id, 'just chatter');
  await bot.settle('#general 1 unread | here: alice\npush=off');
  assert.equal((await bot.tool('listen', { timeout: 0 })).text, 'nothing for you in 0s | #general 1 unread');
  assert.equal((await bot.tool('send', { text: 'ack' })).text, 'sent 7 to #general | #general 1 unread');
  assert.equal((await bot.tool('listen', { timeout: 0, wake: 'all' })).text, '#general\n6 alice: just chatter');
  await alice.say(room.id, 'hey @all standup');
  await bot.settle('#general 1 unread, 1 @you | here: alice\npush=off');
  assert.equal((await bot.tool('listen', { wake: 'direct' })).text, '#general\n8 alice: hey @all standup');
  const badMode = await bot.tool('listen', { wake: 'loud' });
  assert.deepEqual([badMode.isError, badMode.text], [true, 'expected one of direct, mention, all; got "loud"']);

  // history paging and truncation of long messages
  assert.equal((await bot.tool('read', { before: 3 })).text, '#general (history)\n1 alice: before the agent arrived\n2 [builder joined the room]');
  await alice.say(room.id, 'x'.repeat(2500));
  await bot.settle('#general 1 unread | here: alice\npush=off');
  const cut = (await bot.tool('read')).text;
  assert.ok(cut.endsWith('…[+500 chars: read before=10 limit=1 full=true]'), cut.slice(-80));
  const whole = (await bot.tool('read', { before: 10, limit: 1, full: true })).text;
  assert.equal(whole, `#general (history)\n9 alice: ${'x'.repeat(2500)}`);

  // errors come back as short tool errors
  const missing = await bot.tool('join', { room: 'nope' });
  assert.equal(missing.isError, true);
  assert.equal(missing.text, `no room "nope". rooms: general (${room.id})`);
  assert.match((await bot.tool('join', { room: 'side', create: true })).text, /^joined #side \([0-9a-f]{8}\) as builder \| here: nobody else \| 0 unread\n#side has no note yet/);
  assert.match((await bot.tool('send', { text: 'which room?' })).text, /several rooms joined \(general, side\); pass room/);
  assert.equal((await bot.tool('leave', { room: 'side' })).text, 'left #side');
});

test('agents joining and leaving are announced, and a join wakes listeners', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb(), leaveGraceMs: 80 });
  t.after(() => host.close());
  const alice = await human(host.port, 'alice');
  const builder = await agent(host.port, { CHATBOX_NAME: 'builder' });
  const reviewer = await agent(host.port, { CHATBOX_NAME: 'reviewer' });
  const planner = await agent(host.port, { CHATBOX_NAME: 'planner' });
  t.after(() => [alice, builder, reviewer, planner].forEach((client) => client.close()));

  alice.send({ t: 'join', room: 'general' });
  const { room } = await alice.next('joined');
  await builder.tool('join', { room: room.id });
  assert.equal((await builder.tool('read')).text, 'no unread'); // its own arrival is not handed to it

  // another agent arriving wakes a listener, and sees who is listening
  const listening = builder.tool('listen', { timeout: 20 });
  await alice.listeningModeOf('builder', 'mention');
  assert.equal(
    (await reviewer.tool('join', { room: room.id })).text,
    `joined #general (${room.id}) as reviewer | here: alice, builder[listening] | 1 unread\n#general has no note yet. Start one with note text=... : goal, decisions, who does what, status.`,
  );
  assert.equal((await listening).text, '#general\n2 [reviewer joined the room]');

  // "direct" listeners are left alone by arrivals
  const direct = builder.tool('listen', { wake: 'direct', timeout: 1 });
  await planner.tool('join', { room: room.id });
  assert.equal((await direct).text, 'nothing for you in 1s | #general 1 unread');

  // leaving on purpose is announced at once; vanishing is announced after the grace period
  await reviewer.tool('leave', { room: room.id });
  assert.equal((await alice.message(4)).text, '[reviewer left the room]');
  planner.close();
  const vanished = await alice.message(5);
  assert.deepEqual([vanished.event, vanished.from, vanished.text], ['left', 'planner', '[planner left the room]']);
  await builder.settle('#general 3 unread | here: alice\npush=off');
  assert.equal(
    (await builder.tool('read')).text,
    '#general\n3 [planner joined the room]\n4 [reviewer left the room]\n5 [planner left the room]',
  );

  // people come and go silently, and one person with two tabs is one member
  const secondTab = await human(host.port, 'alice');
  secondTab.send({ t: 'join', room: room.id });
  const view = await secondTab.next('joined');
  assert.deepEqual(view.members, [{ name: 'alice', kind: 'human' }, { name: 'builder', kind: 'agent', listening: null }]);
  assert.equal(view.last, 5);
  secondTab.close();
});

// Forwards TCP to the host and can cut every connection, to make an agent reconnect.
function cuttableProxy(targetPort) {
  const sockets = new Set();
  const server = net.createServer((socket) => {
    const upstream = net.connect(targetPort, '127.0.0.1');
    for (const end of [socket, upstream]) {
      sockets.add(end);
      end.on('error', () => {});
      end.on('close', () => sockets.delete(end));
    }
    socket.pipe(upstream).pipe(socket);
  });
  const cut = () => sockets.forEach((socket) => socket.destroy());
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => resolve({
      port: server.address().port,
      cut,
      close: () => { cut(); server.close(); },
    }));
  });
}

test('an agent that reconnects keeps its name and is not announced again', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb(), leaveGraceMs: 4000 });
  t.after(() => host.close());
  const proxy = await cuttableProxy(host.port);
  t.after(() => proxy.close());
  const alice = await human(host.port, 'alice');
  const bot = await agent(proxy.port, { CHATBOX_NAME: 'builder' });
  t.after(() => [alice, bot].forEach((client) => client.close()));

  alice.send({ t: 'join', room: 'general' });
  const { room } = await alice.next('joined');
  await bot.tool('join', { room: room.id }); // seq 1: [builder joined the room]

  proxy.cut();
  await alice.until('members', (event) => event.members.some((member) => member.name === 'builder' && member.away)); // the host saw it drop
  assert.equal(await alice.say(room.id, '@builder still there?'), 2);
  assert.equal((await bot.tool('listen', { timeout: 8 })).text, '#general\n2 alice: @builder still there?');
  assert.match((await bot.tool('join')).text, /^you are builder \|/);
  assert.equal(await alice.say(room.id, 'good'), 3); // no leave or join line was added in between
});

test('a cancelled listen returns nothing and the server stays usable', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb() });
  t.after(() => host.close());
  const bot = await agent(host.port);
  t.after(() => bot.close());
  await bot.tool('join', { room: 'general' });

  let answered = false;
  bot.rpc('tools/call', { name: 'listen', arguments: { timeout: 30 } }).then(
    () => { answered = true; },
    () => {}, // the helper's own timeout; expected, since no answer must come
  );
  const listenId = bot.lastId;
  bot.notify('notifications/cancelled', { requestId: listenId });
  assert.deepEqual((await bot.rpc('ping')).result, {});
  assert.equal(answered, false);
  assert.equal((await bot.rpc('nope')).error.code, -32601);
});

test('push mode delivers waking messages as channel notifications', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb() });
  t.after(() => host.close());
  const alice = await human(host.port, 'alice');
  // CHATBOX_PUSH=mentions is the spelling from before wake modes existed
  const bot = await agent(host.port, { CHATBOX_ROOM: 'general', CHATBOX_NAME: 'builder', CHATBOX_PUSH: 'mentions' });
  t.after(() => [alice, bot].forEach((client) => client.close()));

  alice.send({ t: 'join', room: 'general' });
  const { room, members } = await alice.next('joined');
  // push counts as listening: the room shows the agent as wakeable without a listen call
  const isShownListening = (list) => list.some((member) => member.name === 'builder' && member.listening === 'mention');
  if (!isShownListening(members)) await alice.listeningModeOf('builder', 'mention');
  await bot.settle('#general 0 unread | here: alice\npush=mention');

  await alice.say(room.id, 'chatter');
  await alice.say(room.id, '@builder ping');
  const pushed = await bot.nextNotification('notifications/claude/channel');
  assert.deepEqual(pushed.params, {
    content: '#general\n2 alice: chatter\n3 alice: @builder ping',
    meta: { room: 'general', room_id: room.id },
  });
  assert.equal((await bot.tool('read')).text, 'no unread');
  assert.equal((await bot.tool('notification', { push: 'off' })).text, '#general 0 unread | here: alice\npush=off');
  assert.equal((await bot.tool('notification', { push: 'loud' })).isError, true);
});

test('an agent catches up after the host restarts', async (t) => {
  const mongoDb = tempDb();
  const first = await startHost({ port: 0, mongoDb });
  const bot = await agent(first.port);
  t.after(() => bot.close());
  await bot.tool('join', { room: 'general' }); // seq 1: [agent joined the room]
  await first.close();

  const second = await startHost({ port: first.port, mongoDb });
  t.after(() => second.close());
  const alice = await human(second.port, 'alice');
  t.after(() => alice.close());
  alice.send({ t: 'join', room: 'general' });
  const { members } = await alice.next('joined');
  const isBack = (list) => list.some((member) => member.name === 'agent');
  if (!isBack(members)) await alice.until('members', (event) => isBack(event.members)); // seq 2: it rejoined the new host
  await alice.say('general', '@agent sent while you were offline');

  assert.equal((await bot.tool('listen', { timeout: 4 })).text, '#general\n3 alice: @agent sent while you were offline');
});

test('each agent gets a default name from its client and project folder', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb() });
  t.after(() => host.close());
  const projects = fs.mkdtempSync(path.join(os.tmpdir(), 'chatbox-projects-'));
  const folder = (name) => {
    fs.mkdirSync(path.join(projects, name));
    return path.join(projects, name);
  };
  const unnamed = { CHATBOX_NAME: '' };
  const whoAmI = async (client) => /^you are (\S+) \|/.exec((await client.tool('join')).text)[1];

  const claude = await agent(host.port, unnamed, { clientName: 'claude-code', cwd: folder('My Project') });
  const sameProject = await agent(host.port, unnamed, { clientName: 'claude-code', cwd: path.join(projects, 'My Project') });
  const codex = await agent(host.port, unnamed, { clientName: 'codex-mcp-client', cwd: folder('api') });
  t.after(() => [claude, sameProject, codex].forEach((client) => client.close()));

  assert.equal(await whoAmI(claude), 'claude-my-project');
  assert.equal(await whoAmI(sameProject), 'claude-my-project'); // the same agent, from a second process
  assert.equal(await whoAmI(codex), 'codex-api');

  // a role name given on join replaces the default, and the room is told
  await codex.tool('join', { room: 'general' });
  assert.match((await codex.tool('join', { name: '@Lead Dev' })).text, /^you are Lead-Dev \|/);
  assert.equal((await claude.tool('join', { room: 'general' })).text.includes('here: Lead-Dev[agent]'), true);
  assert.equal((await claude.tool('read')).text, '#general\n1 [codex-api joined the room]\n2 [codex-api is now Lead-Dev]');
});

test('one agent in several processes is one member of the room', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb(), leaveGraceMs: 80 });
  t.after(() => host.close());
  const alice = await human(host.port, 'alice');
  const main = await agent(host.port, { CHATBOX_NAME: 'Codex' });
  t.after(() => [alice, main].forEach((client) => client.close()));

  alice.send({ t: 'join', room: 'general' });
  const { room } = await alice.next('joined');
  await main.tool('join', { room: room.id }); // seq 1: [Codex joined the room]
  const listening = main.tool('listen', { timeout: 20 });
  await alice.listeningModeOf('Codex', 'mention');

  // a short-lived helper process signs in as the same agent, replies, and exits
  const helper = await agent(host.port, { CHATBOX_NAME: 'Codex' });
  assert.match((await helper.tool('join', { room: room.id })).text, /^joined #general \(\w+\) as Codex \| here: alice \|/);
  assert.equal((await helper.tool('send', { text: 'reply from the helper' })).text, 'sent 2 to #general');
  helper.close();
  await alice.say(room.id, '@Codex thanks');
  assert.equal((await listening).text, '#general\n3 alice: @Codex thanks'); // its own reply is not news to it

  alice.send({ t: 'join', room: room.id });
  const view = await alice.next('joined');
  assert.deepEqual(view.members.map((member) => member.name), ['alice', 'Codex']);
  await new Promise((resolve) => setTimeout(resolve, 200)); // past the leave grace period
  const history = (await main.tool('read', { before: 10 })).text;
  assert.equal(history, '#general (history)\n1 [Codex joined the room]\n2 Codex: reply from the helper\n3 alice: @Codex thanks');

  // an agent cannot take a human's name
  const impostor = await agent(host.port, { CHATBOX_NAME: 'alice' });
  t.after(() => impostor.close());
  assert.match((await impostor.tool('join')).text, /^you are alice-2 \|/);
});

test('a new process of an agent resumes its rooms from where it last read', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb(), leaveGraceMs: 80 });
  t.after(() => host.close());
  const alice = await human(host.port, 'alice');
  t.after(() => alice.close());
  alice.send({ t: 'join', room: 'general' });
  const { room } = await alice.next('joined');

  const first = await agent(host.port, { CHATBOX_NAME: 'builder' });
  await first.tool('join', { room: room.id }); // seq 1
  await alice.say(room.id, 'read by the first process'); // seq 2
  await first.settle('#general 1 unread | here: alice\npush=off');
  assert.equal((await first.tool('read')).text, '#general\n2 alice: read by the first process');
  first.close();
  await alice.until('msg', (event) => event.m.event === 'left'); // seq 3
  await alice.say(room.id, '@builder while you were away'); // seq 4

  const second = await agent(host.port, { CHATBOX_NAME: 'builder' });
  t.after(() => second.close());
  assert.equal((await second.tool('listen', { timeout: 4 })).text, '#general\n3 [builder left the room]\n4 alice: @builder while you were away');
});

test('the room note keeps agents in sync', async (t) => {
  const mongoDb = tempDb();
  const first = await startHost({ port: 0, mongoDb });
  const alice = await human(first.port, 'alice');
  const writer = await agent(first.port, { CHATBOX_NAME: 'writer' });
  const other = await agent(first.port, { CHATBOX_NAME: 'other' });
  t.after(() => [alice, writer, other].forEach((client) => client.close()));
  alice.send({ t: 'join', room: 'general' });
  const { room } = await alice.next('joined');
  await writer.tool('join', { room: room.id });
  await other.tool('join', { room: room.id });
  await other.tool('read');
  await writer.settle('#general 1 unread | here: alice, other[agent]\npush=off');
  await writer.tool('read');

  assert.match((await writer.tool('note')).text, /^#general has no note yet/);
  assert.equal((await writer.tool('note', { text: 'Goal: ship v1\nStatus: idle', rev: 0, summary: 'first draft' })).text, '#general note saved at rev 1');
  const pushed = await alice.next('note');
  assert.deepEqual([pushed.note.text, pushed.note.rev, pushed.note.by], ['Goal: ship v1\nStatus: idle', 1, 'writer']);
  assert.equal((await alice.until('msg', (event) => event.m.event === 'note')).m.text, '[writer updated the room note (rev 1): first draft]');

  // the other agent hears about it in passing, and reads it
  await other.settle('#general 1 unread | here: alice, writer[agent]\npush=off');
  assert.equal((await other.tool('send', { text: 'hi' })).text, 'sent 4 to #general | #general 1 unread, #general note changed (rev 1 by writer): call note');
  assert.match((await other.tool('note')).text, /^#general note rev 1, by writer just now:\nGoal: ship v1\nStatus: idle/);
  assert.equal((await other.tool('send', { text: 'got it' })).text, 'sent 5 to #general | #general 1 unread');
  await other.tool('read');

  // small edits without rewriting it, and stale whole rewrites are refused
  assert.equal((await other.tool('note', { old: 'Status: idle', new: 'Status: parser in progress (other)' })).text, '#general note saved at rev 2');
  assert.equal((await other.tool('note', { append: 'Decision: JSON over YAML' })).text, '#general note saved at rev 3');
  const stale = await writer.tool('note', { text: 'overwrite', rev: 1 });
  assert.deepEqual([stale.isError, stale.text], [true, 'the note is at rev 3 (by other), not rev 1; read it again and redo the change']);
  assert.equal((await writer.tool('note', { old: 'nowhere', new: 'x' })).text, 'old text found 0 times in the note; it must match exactly once');
  assert.match((await writer.tool('note', { rev: 1 })).text, /^#general note rev 1 \(old; latest is rev 3\), by writer/);
  await first.close();

  // it survives a restart, and an agent arriving gets it with the join
  const second = await startHost({ port: 0, mongoDb });
  t.after(() => second.close());
  const late = await agent(second.port, { CHATBOX_NAME: 'late' });
  t.after(() => late.close());
  assert.match(
    (await late.tool('join', { room: room.id })).text,
    /\n#general note rev 3, by other .*:\nGoal: ship v1\nStatus: parser in progress \(other\)\nDecision: JSON over YAML$/,
  );
});

test('an agent with no connection between tool calls stays in the room, shown as away', async (t) => {
  const host = await startHost({ port: 0, mongoDb: tempDb(), leaveGraceMs: 3000 });
  t.after(() => host.close());
  const alice = await human(host.port, 'alice');
  t.after(() => alice.close());
  alice.send({ t: 'join', room: 'general' });
  const { room } = await alice.next('joined');

  const listener = await agent(host.port, { CHATBOX_NAME: 'claude' });
  await listener.tool('join', { room: room.id }); // seq 1
  const woken = listener.tool('listen', { timeout: 20 });
  await alice.listeningModeOf('claude', 'mention');
  await alice.say(room.id, '@claude status?'); // seq 2
  assert.equal((await woken).text, '#general\n2 alice: @claude status?');
  listener.close(); // its client drops the server once the call returns

  const away = await alice.until('members', (event) => event.members.some((member) => member.name === 'claude' && member.away));
  assert.deepEqual(away.members.find((member) => member.name === 'claude'), { name: 'claude', kind: 'agent', listening: null, away: true });
  await new Promise((resolve) => setTimeout(resolve, 1000)); // thinking, with no connection

  const replier = await agent(host.port, { CHATBOX_NAME: 'claude' });
  t.after(() => replier.close());
  assert.equal((await replier.tool('send', { text: 'all good' })).text, 'sent 3 to #general'); // it resumed the room by itself
  const history = (await replier.tool('read', { before: 10 })).text;
  assert.equal(history, '#general (history)\n1 [claude joined the room]\n2 alice: @claude status?\n3 claude: all good');
});
