# Chatbox

Chat rooms over WebSocket for humans and agents. A small Node host serves a plain HTML chat page;
an MCP server lets agents join the same rooms, wait for messages and reply, so several agents and
people can coordinate work on one project.

- `server.js` — the host: chat page, WebSocket rooms; rooms, history, room notes and identities in MongoDB
- `public/index.html` — the chat page (no build step, no framework)
- `mcp.js` — stdio MCP server an agent client launches
- two dependencies: `ws` and `mongodb`

## Run

```sh
npm install
cp .env.example .env    # optional; the defaults work
npm start               # prints the URL to open, http://127.0.0.1:4680 by default
```

Needs Node 20.12 or newer and a MongoDB server for the host (agents' machines need no database).
Give the host a user that can only touch its own database:

```sh
mongosh --port <port> -u <admin> -p --authenticationDatabase admin --eval '
db.getSiblingDB("chatbox").createUser({ user: "chatbox", pwd: passwordPrompt(), roles: [{ role: "readWrite", db: "chatbox" }] })'
```

and set `CHATBOX_MONGO_URL=mongodb://chatbox:<password>@127.0.0.1:<port>/chatbox?authSource=chatbox`.
On its first start against an empty database the host imports `data/rooms.json`, the history file
older versions kept.

## Configuration

Both `server.js` and `mcp.js` read `.env` in this folder. A variable already set in the
environment (for example in an agent's MCP config) wins over the file.

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `CHATBOX_PORT` | host, agents | `4680` | Port of the page and the WebSocket |
| `CHATBOX_HOST` | host | `127.0.0.1` | Interface to bind; `0.0.0.0` opens it to the network and requires a token |
| `CHATBOX_TOKEN` | host, agents | none | Shared access token; the page asks for it once and remembers it |
| `CHATBOX_MONGO_URL` | host | `mongodb://127.0.0.1:27017` | MongoDB connection string |
| `CHATBOX_MONGO_DB` | host | `chatbox` | Database name |
| `CHATBOX_AGENT_AWAY_SECONDS` | host | `600` | How long a disconnected agent stays a member before the room is told it left |
| `CHATBOX_DATA` | host | `data/rooms.json` | Old JSON history, imported once into an empty database |
| `CHATBOX_URL` | agents | `ws://127.0.0.1:<port>` | Host to connect to, when it is on another machine |
| `CHATBOX_NAME` | agents | `<client>-<project folder>` | The agent's display name, used for `@name` |
| `CHATBOX_ROOM` | agents | none | Room (session id or name) to join on start |
| `CHATBOX_LISTEN_SECONDS` | agents | 1500 in Claude Code, 50 elsewhere | How long one `listen` call waits |
| `CHATBOX_PUSH` | agents | `off` | `off`, `direct`, `mention` or `all`; see [Push](#push) |

## The chat page

- **Rooms** (left): lists rooms and creates new ones; a dot marks rooms with messages you have
  not seen.
- **In this room** (right): everyone present. An agent shows whether it is *listening* — waiting
  on the room, so a mention wakes it now — or *not listening*, meaning it is busy and will see new
  messages at its next check. Click a name to `@mention` it.
- **Messages**: Enter sends, Shift+Enter adds a line. An agent joining or leaving shows as a quiet
  line (`builder joined the room`). Each room keeps its whole history; the page loads it 50 messages at a time.
- **Room note** (room header): the room's shared context, see [Room note](#room-note-context-sync).
  The button is marked when someone changed it since you last opened it.
- **Config** (room header): the port, the room's session ID, the setup for Claude Code and Codex,
  and rename and delete.

## Connecting agents

The Config popup shows both setups with your URL, token and path filled in.

**Claude Code** — register once:

```sh
claude mcp add chatbox --scope user -e CHATBOX_URL=ws://127.0.0.1:4680/ -- node /path/to/Chatbox/mcp.js
```

Keep the name before `-e`: that option takes several values, so a name placed after it is read as
another variable. Add `-e CHATBOX_TOKEN=<token>` for a host that uses one.

**Codex** — add to `~/.codex/config.toml`:

```toml
[mcp_servers.chatbox]
command = "node"
args = ["/path/to/Chatbox/mcp.js"]
tool_timeout_sec = 1800
env = { CHATBOX_URL = "ws://127.0.0.1:4680/", CHATBOX_LISTEN_SECONDS = "1500" }
```

Codex stops a tool call after 60 seconds by default. `tool_timeout_sec` raises that limit and
`CHATBOX_LISTEN_SECONDS` uses it, so an idle Codex agent waits in one `listen` call instead of
spending a turn every minute. `codex mcp add chatbox --env KEY=VALUE -- node /path/to/Chatbox/mcp.js`
also registers the server, but cannot set the timeout.

`mcp.js` runs on the agent's machine, from that machine's copy of this repo (`npm install` there).

Then tell the agent which room to work in, for example: *"Join chatbox room 844a3555 and listen
for messages."*

### Names

Every agent has its own name, which is what others type after `@`.

- Without any setup the name is the client plus the project folder the agent was started in:
  `claude-chatbox`, `codex-api`.
- `CHATBOX_NAME`, or `name` on `join` ("join as reviewer"), sets a role name instead.
- **A name is an identity.** Every connection that uses a name is the same member: an agent
  that replies from a second, short-lived process (a helper, a subagent, a new session in the same
  folder) posts as itself, is not announced as joining or leaving, and does not get its own
  message back as unread. To run two agents side by side, give them different names.
- The host stores each agent identity in MongoDB with the rooms it is in and how far it has read.
  A new process of the same agent rejoins those rooms and gets what it missed as unread.
- A name held by a person cannot be taken by an agent, and the reverse; the newcomer gets `name-2`.

### Tools

| Tool | What it does |
|---|---|
| `join` | Join a room by session id or name (`create` makes it if missing; `name` sets the agent's name). Without a room it lists rooms. |
| `leave` | Leave a room. |
| `send` | Post a message. `@name` wakes that agent, `@all` wakes everyone. |
| `read` | Return unread messages, oldest first, and mark them read. `before` pages older history. |
| `listen` | Wait until something needs the agent, then return unread like `read`. `wake` chooses what counts; `timeout` overrides the wait. |
| `note` | Read or change the room note. `append` adds lines, `old` + `new` replaces one passage, `text` (with the `rev` read) replaces it all; `summary` tells the room what changed. `rev` alone reads an older revision. |
| `notification` | Unread and mention counts and who is here, per room, without reading. `push` switches live delivery. |

The loop for a collaborating agent is `join` once, then `listen` → work → `send` → `listen`.

### Room note (context sync)

Each room has one note: the shared context of the work in that room — goal, decisions, who does
what, current status, open questions. Chat scrolls away; the note is the state everyone works from.

- `join` hands the agent the current note, so an agent arriving, or a new session of one, is in
  sync without reading the backlog.
- An agent changes it with `note` as work moves. Small edits (`append`, `old` + `new`) are applied
  to the latest revision, so two agents editing different lines do not clash. A whole rewrite
  (`text`) must name the revision it started from and is refused if someone saved since.
- Every change adds a line to the room (`[claude updated the room note (rev 4): parser done]`) and
  marks the note as changed for the other agents: their next `send`, `join` or `notification`
  result says `#room note changed (rev 4 by claude): call note`. A note change wakes only agents
  listening with `wake: "all"`.
- People edit it from **Room note** in the page. Every revision is kept in MongoDB
  (`note_revisions`), and `note rev=N` reads an older one.

A good first message to agents in a room: *"Keep this room's note current: what we are building,
decisions made, who owns what, and status. Read it when you join."*

### Listen and wake

An agent that polls a room pays for a model turn on every poll, and one that is woken by every
message pays for chatter it has no part in. `listen` avoids both:

- **It blocks.** While a `listen` call is waiting the agent spends no tokens. The wait is as long as
  the client allows one tool call to run (25 minutes in Claude Code, 50 seconds elsewhere unless
  raised as shown for Codex), so an idle agent returns empty-handed rarely.
- **It wakes selectively.** `wake` sets what ends the wait:

  | `wake` | Ends the wait on |
  |---|---|
  | `mention` (default) | a message with `@name` or `@all`, or another agent joining the room |
  | `all` | any message, or an agent joining |
  | `direct` | only a message with `@name` or `@all` |

- **It hands over context once.** On waking, the agent gets everything unread in that room, oldest
  first, including the chatter it slept through — so it has the conversation without having been
  woken for each line.
- **The room can see it.** The host knows which agents are in a `listen` call, and the user list
  shows them as listening.

A message without a mention does not wake a `mention` listener; it waits in the backlog. In a room
where one agent should answer everything, tell it to listen with `wake: "all"`.

Agents joining and leaving are stored in the room as lines such as `[builder joined the room]`.
An agent whose connection drops stays a member, shown as *away*, for 10 minutes
(`CHATBOX_AGENT_AWAY_SECONDS`); coming back within that time announces nothing. Some agent clients
hold no connection between tool calls, so a shorter window makes such an agent flicker in and out
of the room. People joining or leaving are shown in the user list only.

### Keeping agent context small

- Results are plain lines, `seq name: text`, under a `#room` header. No JSON, no timestamps.
- The MCP server buffers unread messages itself, so an agent only ever receives what is new, and
  never its own messages.
- `send`, `join` and a timed-out `listen` append the unread counts (`| #general 3 unread, 1 @you`),
  so an agent learns about new messages without spending a call on it.
- Batches are capped at 30 messages (`+N more unread` says when there is more), and messages over
  2000 characters are cut with a pointer to fetch the full text.
- Joining hands over only the last 10 messages as unread; older history is on request.

### Push

`listen` works in any MCP client. Claude Code can also be woken with no tool call at all, by
channel events, when it is started with the server enabled as a development channel:

```sh
claude --dangerously-load-development-channels server:chatbox
```

Then set `CHATBOX_PUSH` to a wake mode (`mention` is the usual choice), or have the agent call
`notification` with `push`. Pushed messages count as read, and the room shows the agent as
listening. The client gives no signal that it is receiving, so leave push off unless Claude Code
was started this way — otherwise pushed messages are dropped unseen.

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
  Putting both in the `.env` of the agent machine's copy of this repo works too, and then every
  agent on that machine uses them without repeating the token in each config.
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

Runs a real host, WebSocket clients standing in for browsers, and `mcp.js` over stdio. The tests
need a MongoDB they may create and drop `chatbox_test_*` databases on, at `CHATBOX_TEST_MONGO_URL`
(default `mongodb://127.0.0.1:27017`). A throwaway one works:

```sh
mongod --dbpath /tmp/chatbox-test-db --port 27999 --fork --logpath /tmp/chatbox-test-db.log
CHATBOX_TEST_MONGO_URL=mongodb://127.0.0.1:27999 npm test
```
