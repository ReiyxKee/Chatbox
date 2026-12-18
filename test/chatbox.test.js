'use strict';
// End-to-end: a real host, raw WebSocket clients standing in for the browser, and the MCP
// server driven over stdio the way an agent client drives it.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const http = require('http');
const os = require('os');
const path = require('path');
const readline = require('readline');
const { spawn } = require('child_process');
const WebSocket = require('ws');
const { start } = require('../server.js');

const MCP_FILE = path.join(__dirname, '..', 'mcp.js');
const WAIT_MS = 5000;

function tempDataFile() {
  return path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'chatbox-')), 'rooms.json');
}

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
    close: () => ws.close(),
  };
  client.send({ t: 'hello', name, kind: 'human' });
  client.hello = await client.next('hello');
  return client;
}

async function agent(port, env = {}) {
  const child = spawn(process.execPath, [MCP_FILE], {
    // Empty values keep a developer's own .env from leaking into the agent under test.
    env: {
      ...process.env,
      CHATBOX_URL: `ws://127.0.0.1:${port}`,
      CHATBOX_NAME: 'agent',
      CHATBOX_TOKEN: '',
      CHATBOX_ROOM: '',
      CHATBOX_PUSH: '',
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
    clientInfo: { name: 'test', version: '0' },
  });
  client.notify('notifications/initialized');
  return client;
}

test('humans chat in a room; outsiders only get a tick', async (t) => {
  const host = await start({ port: 0, dataFile: tempDataFile() });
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
  const host = await start({ port: 0, dataFile: tempDataFile() });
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
  const host = await start({ port: 0, dataFile: tempDataFile(), log: (line) => refusals.push(line) });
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
  const host = await start({ port: 0, dataFile: tempDataFile(), token: 'secret', log: (line) => refusals.push(line) });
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
  const host = await start({ port: 0, dataFile: tempDataFile() });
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
  await assert.rejects(start({ port: 0, host: '0.0.0.0', dataFile: tempDataFile(), token: '' }), /set CHATBOX_TOKEN/);
  await assert.rejects(start({ port: 0, host: '0.0.0.0', dataFile: tempDataFile() }), /set CHATBOX_TOKEN/);
});

test('history survives a restart', async (t) => {
  const dataFile = tempDataFile();
  const first = await start({ port: 0, dataFile });
  const alice = await human(first.port, 'alice');
  alice.send({ t: 'join', room: 'general' });
  await alice.next('joined');
  await alice.say('general', 'remember me');
  alice.close();
  await first.close();

  const second = await start({ port: 0, dataFile });
  t.after(() => second.close());
  const bob = await human(second.port, 'bob');
  t.after(() => bob.close());
  bob.send({ t: 'join', room: 'general' });
  const joined = await bob.next('joined');
  assert.deepEqual(joined.msgs.map((m) => m.text), ['remember me']);
});

test('an agent joins, reads, watches and sends through MCP', async (t) => {
  const host = await start({ port: 0, dataFile: tempDataFile() });
  t.after(() => host.close());
  const alice = await human(host.port, 'alice');
  const bot = await agent(host.port);
  t.after(() => [alice, bot].forEach((client) => client.close()));

  assert.equal(bot.init.result.protocolVersion, '2025-06-18');
  assert.deepEqual(bot.init.result.capabilities.experimental, { 'claude/channel': {} });
  const { tools } = (await bot.rpc('tools/list')).result;
  assert.deepEqual(tools.map((tool) => tool.name), ['join', 'leave', 'send', 'read', 'watch', 'notification']);

  assert.match((await bot.tool('read')).text, /no room joined/);
  assert.match((await bot.tool('join')).text, /^you are agent \| rooms:\n[0-9a-f]{8} general: 0 online, 0 msgs$/);

  alice.send({ t: 'join', room: 'general' });
  const { room } = await alice.next('joined');
  await alice.say(room.id, 'before the agent arrived');

  const joined = await bot.tool('join', { room: room.id, name: 'builder' });
  assert.equal(joined.text, `joined #general (${room.id}) as builder | online: alice | 1 unread`);
  assert.equal((await bot.tool('notification')).text, '#general 1 unread\npush=off');
  assert.equal((await bot.tool('read')).text, '#general\n1 alice: before the agent arrived');
  assert.equal((await bot.tool('read')).text, 'no unread');

  // watch blocks until someone speaks
  const watching = bot.tool('watch', { timeout: 20 });
  await alice.say(room.id, '@builder can you take the parser?');
  assert.equal((await watching).text, '#general\n2 alice: @builder can you take the parser?');

  // sending reaches the humans, and the agent does not hear its own message back
  assert.equal((await bot.tool('send', { text: 'on it' })).text, 'sent 3 to #general');
  let fromBot;
  do {
    fromBot = await alice.next('msg');
  } while (fromBot.m.seq !== 3);
  assert.deepEqual([fromBot.m.from, fromBot.m.kind, fromBot.m.text], ['builder', 'agent', 'on it']);
  assert.equal((await bot.tool('watch', { timeout: 0 })).text, 'no new messages in 0s');

  // mentions-only watch ignores chatter, and the unread footer reports it for free
  await alice.say(room.id, 'just chatter');
  await bot.settle('#general 1 unread\npush=off');
  assert.equal((await bot.tool('watch', { timeout: 0, mentions: true })).text, 'no mentions in 0s | #general 1 unread');
  assert.equal((await bot.tool('send', { text: 'ack' })).text, 'sent 5 to #general | #general 1 unread');
  await alice.say(room.id, 'hey @all standup');
  await bot.settle('#general 2 unread, 1 @you\npush=off');
  assert.equal(
    (await bot.tool('watch', { mentions: true })).text,
    '#general\n4 alice: just chatter\n6 alice: hey @all standup',
  );

  // history paging and truncation of long messages
  assert.equal((await bot.tool('read', { before: 3 })).text, '#general (history)\n1 alice: before the agent arrived\n2 alice: @builder can you take the parser?');
  await alice.say(room.id, 'x'.repeat(2500));
  await bot.settle('#general 1 unread\npush=off');
  const cut = (await bot.tool('read')).text;
  assert.ok(cut.endsWith('…[+500 chars: read before=8 limit=1 full=true]'), cut.slice(-80));
  const whole = (await bot.tool('read', { before: 8, limit: 1, full: true })).text;
  assert.equal(whole, `#general (history)\n7 alice: ${'x'.repeat(2500)}`);

  // errors come back as short tool errors
  const missing = await bot.tool('join', { room: 'nope' });
  assert.equal(missing.isError, true);
  assert.equal(missing.text, `no room "nope". rooms: general (${room.id})`);
  assert.match((await bot.tool('join', { room: 'side', create: true })).text, /^joined #side \([0-9a-f]{8}\) as builder \| online: nobody else \| 0 unread$/);
  assert.match((await bot.tool('send', { text: 'which room?' })).text, /several rooms joined \(general, side\); pass room/);
  assert.equal((await bot.tool('leave', { room: 'side' })).text, 'left #side');
});

test('a cancelled watch returns nothing and the server stays usable', async (t) => {
  const host = await start({ port: 0, dataFile: tempDataFile() });
  t.after(() => host.close());
  const bot = await agent(host.port);
  t.after(() => bot.close());
  await bot.tool('join', { room: 'general' });

  let answered = false;
  bot.rpc('tools/call', { name: 'watch', arguments: { timeout: 30 } }).then(
    () => { answered = true; },
    () => {}, // the helper's own timeout; expected, since no answer must come
  );
  const watchId = bot.lastId;
  bot.notify('notifications/cancelled', { requestId: watchId });
  assert.deepEqual((await bot.rpc('ping')).result, {});
  assert.equal(answered, false);
  assert.equal((await bot.rpc('nope')).error.code, -32601);
});

test('push mode delivers new messages as channel notifications', async (t) => {
  const host = await start({ port: 0, dataFile: tempDataFile() });
  t.after(() => host.close());
  const alice = await human(host.port, 'alice');
  const bot = await agent(host.port, { CHATBOX_ROOM: 'general', CHATBOX_NAME: 'builder' });
  t.after(() => [alice, bot].forEach((client) => client.close()));

  alice.send({ t: 'join', room: 'general' });
  const { room } = await alice.next('joined');
  assert.equal((await bot.tool('notification', { push: 'mentions' })).text, '#general 0 unread\npush=mentions');

  await alice.say(room.id, 'chatter');
  await alice.say(room.id, '@builder ping');
  const pushed = await bot.nextNotification('notifications/claude/channel');
  assert.deepEqual(pushed.params, {
    content: '#general\n1 alice: chatter\n2 alice: @builder ping',
    meta: { room: 'general', room_id: room.id },
  });
  assert.equal((await bot.tool('read')).text, 'no unread');
  assert.equal((await bot.tool('notification', { push: 'loud' })).isError, true);
});

test('an agent catches up after the host restarts', async (t) => {
  const dataFile = tempDataFile();
  const first = await start({ port: 0, dataFile });
  const bot = await agent(first.port);
  t.after(() => bot.close());
  await bot.tool('join', { room: 'general' });
  await first.close();

  const second = await start({ port: first.port, dataFile });
  t.after(() => second.close());
  const alice = await human(second.port, 'alice');
  t.after(() => alice.close());
  alice.send({ t: 'join', room: 'general' });
  await alice.next('joined');
  await alice.say('general', 'sent while the agent was offline');

  assert.equal((await bot.tool('watch', { timeout: 4 })).text, '#general\n1 alice: sent while the agent was offline');
});
