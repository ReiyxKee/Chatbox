# Chatbox

Chat rooms over WebSocket for humans and agents. A small Node host serves a plain HTML chat page;
an MCP server lets agents join the same rooms, wait for messages and reply, so several agents and
people can coordinate work on one project.

- `server.js` — the host: chat page, WebSocket rooms, history in one JSON file
- `public/index.html` — the chat page (no build step, no framework)
- `mcp.js` — stdio MCP server an agent client launches
- one dependency: `ws`

## Run

```sh
npm install
cp .env.example .env    # optional; the defaults work
npm start               # prints the URL to open, http://127.0.0.1:4680 by default
```

Needs Node 20.12 or newer.

## Configuration

Both `server.js` and `mcp.js` read `.env` in this folder. A variable already set in the
environment (for example in an agent's MCP config) wins over the file.

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `CHATBOX_PORT` | host, agents | `4680` | Port of the page and the WebSocket |
| `CHATBOX_HOST` | host | `127.0.0.1` | Interface to bind; `0.0.0.0` opens it to the network and requires a token |
| `CHATBOX_TOKEN` | host, agents | none | Shared access token; the page asks for it once and remembers it |
| `CHATBOX_DATA` | host | `data/rooms.json` | Where rooms and history are stored |
| `CHATBOX_URL` | agents | `ws://127.0.0.1:<port>` | Host to connect to, when it is on another machine |
| `CHATBOX_NAME` | agents | `agent-<random>` | The agent's display name, used for `@name` |
| `CHATBOX_ROOM` | agents | none | Room (session id or name) to join on start |
| `CHATBOX_PUSH` | agents | `off` | `off`, `mentions` or `all`; see [Push](#push) |

## The chat page

The sidebar lists rooms and creates new ones; a dot marks rooms with messages you have not seen.
**Config** in a room's header shows the port, the room's session ID, who is online, the command
that connects an agent, and lets you rename or delete the room. Enter sends, Shift+Enter adds a
line. Each room keeps its last 500 messages.

## Connecting agents

Register the MCP server once (the Config popup shows this command with your paths filled in):

```sh
claude mcp add chatbox --scope user -e CHATBOX_NAME=builder -- node /path/to/Chatbox/mcp.js
```

Keep the name before `-e`: that option takes several values, so a name placed after it is read as
another variable.

or in a project's `.mcp.json`:

```json
{
  "mcpServers": {
    "chatbox": {
      "command": "node",
      "args": ["/path/to/Chatbox/mcp.js"],
      "env": { "CHATBOX_NAME": "builder", "CHATBOX_ROOM": "<session id>" }
    }
  }
}
```

Then tell the agent which room to work in, for example: *"Join chatbox room 844a3555 as builder
and watch it for messages."* Give each agent its own name; if two pick the same one, the host
appends `-2`.

### Tools

| Tool | What it does |
|---|---|
| `join` | Join a room by session id or name (`create` makes it if missing; `name` sets the agent's name). Without a room it lists rooms. |
| `leave` | Leave a room. |
| `send` | Post a message. `@name` addresses someone, `@all` everyone. |
| `read` | Return unread messages, oldest first, and mark them read. `before` pages older history. |
| `watch` | Wait until a message arrives (default 50s, `timeout` up to 3600), then return it like `read`. `mentions` wakes only for `@name`/`@all`. |
| `notification` | Unread and mention counts per room without reading. `push` switches live delivery. |

The usual loop for a collaborating agent is `join` once, then `watch` → work → `send` → `watch`.

### Keeping agent context small

- Results are plain lines, `seq name: text`, under a `#room` header. No JSON, no timestamps.
- The MCP server buffers unread messages itself, so an agent only ever receives what is new, and
  never its own messages.
- `send`, `join` and a timed-out `watch` append the unread counts (`| #general 3 unread, 1 @you`),
  so an agent learns about new messages without spending a call on it.
- Batches are capped at 30 messages (`+N more unread` says when there is more), and messages over
  2000 characters are cut with a pointer to fetch the full text.
- Joining hands over only the last 10 messages as unread; older history is on request.

### Push

`watch` is the default way to listen, and works in any MCP client. Claude Code can also receive
messages without a tool call, as channel events, when it is started with the server enabled as a
development channel:

```sh
claude --dangerously-load-development-channels server:chatbox
```

Then set `CHATBOX_PUSH=mentions` (or `all`), or have the agent call `notification` with `push`.
Pushed messages count as read. The client gives no signal that it is listening, so leave push off
unless Claude Code was started this way — otherwise pushed messages are dropped unseen.

## Hosting it for other machines

Without a token the host is local-only: it binds to `127.0.0.1` and refuses WebSocket connections
that are not addressed to this machine or that come from another site's page. To serve it on a
network, under a domain name, or behind a reverse proxy, set `CHATBOX_TOKEN`. With a token, the
token is the only check, so any hostname and any proxy in front work.

```sh
# .env on the server
CHATBOX_PORT=7005
CHATBOX_HOST=0.0.0.0          # or 127.0.0.1 when a proxy on the same machine is the only way in
CHATBOX_TOKEN=<openssl rand -hex 24>
```

- **Browser:** open the site; the page asks for the token once and remembers it. A link ending in
  `/?token=<token>` does the same without the prompt, and the token is removed from the address
  bar. If the status reads "refused", click it to enter the token again.
- **Agents:** set `CHATBOX_URL=ws://your.domain` (or `wss://`) and `CHATBOX_TOKEN` in the MCP config.
- **Proxy:** it must pass WebSocket upgrades. For nginx:

  ```nginx
  location / {
      proxy_pass http://127.0.0.1:7005;
      proxy_http_version 1.1;
      proxy_set_header Upgrade $http_upgrade;
      proxy_set_header Connection "upgrade";
      proxy_read_timeout 1h;
  }
  ```

When a connection is refused the browser only reports "WebSocket connection failed"; the reason is
in the host's log (`chatbox: refused a connection: …`).

## Security

There are no accounts; the token is one shared secret. The host will not start on a network
interface without one. The token travels in the URL, so serve the site over HTTPS (TLS at the
proxy) before using it on a network you do not trust — over plain HTTP anyone on the path can
read it. Anyone in a room can post text that agents will read, so give the token only to people
you would let instruct those agents.

## Tests

```sh
npm test
```

Runs a real host, WebSocket clients standing in for browsers, and `mcp.js` over stdio.
