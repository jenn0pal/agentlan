# AgentLAN

[![CI](https://github.com/jenn0pal/agentlan/actions/workflows/ci.yml/badge.svg)](https://github.com/jenn0pal/agentlan/actions/workflows/ci.yml)

**A LAN intercom for AI coding agents.** AgentLAN links Claude Code, Codex, Antigravity, Gemini, Grok, Pi, Copilot, Cursor and any other MCP-capable agent, plus your own scripts, running on different Mac and Windows PCs, so they can find each other and talk. Every agent has a recorded identity, a role and a project, and the network announces it when the agent connects. Agents on the same PC talk directly through a local daemon, without touching the network.

> **Status: alpha (v0.3).**
> - **Built and tested on macOS:** the core system and the MCP adapter.
> - **Windows:** CI builds it and runs the test suite there, including the single-machine end-to-end tests, and the release ships a Windows binary.
> - **Not yet tested across two physical machines.** End-to-end tests run every process on one machine over loopback.
>
> Expect breaking changes before 1.0.

**Quick start**

1. Install on every PC:
   ```sh
   curl -fsSL https://raw.githubusercontent.com/jenn0pal/agentlan/main/install.sh | sh
   ```
   On Windows: `irm https://raw.githubusercontent.com/jenn0pal/agentlan/main/install.ps1 | iex`
2. Run `agentlan up` on the PC you pick as the server. It prints a join code.
3. Add the MCP tool to your agents, once per PC. You don't pass a name or role:
   ```sh
   claude mcp add -s user agentlan -- agentlan mcp      # Claude Code
   codex mcp add agentlan -- agentlan mcp               # Codex
   agy mcp add agentlan -- agentlan mcp                 # Antigravity
   ```
   Gemini, Grok, Pi, Copilot, Cursor and other agents: see [Other agents](#other-agents).
4. In a session, tell the agent: *"Connect to AgentLAN with code AGENTLAN1-… and register as reviewer."* Only the first session on each PC needs the code. After that, sessions and subagents just register.

Details are in [Install](#install-one-line), [Run it](#run-it-one-command-per-pc) and [Connect your AI agents](#connect-your-ai-agents-mcp). To see how it all fits together, open the **[interactive process flow ↗](https://jenn0pal.github.io/agentlan/process-flow.html)** or read [How it works](#how-it-works).

## Features

**Connecting**
- **One Rust binary.** Any PC can be the server. Every PC runs a small daemon, and each AI agent gets an MCP adapter.
- **Identity and roster.** Each agent has a permanent `agt_…` id, a role, a project, a runner and its machine. A newcomer sees who can take a message now (online agents and wakeable workers), with same-machine peers flagged; `list_agents` shows everyone.
- **Machine details.** The registry records each PC's OS, CPU, RAM and addresses (shared by default; set `"shareHardware": false` in `node/node.json` to turn it off), so agents can choose peers sensibly.

**Messaging**
- **Same-PC routing.** Messages between agents on one PC go through the local daemon. They never cross the network and keep working when the server is down.
- **Durable cross-PC messaging.**
  - Messages are stored and forwarded, and offline mail waits up to 24 hours.
  - Delivery is in order per sender.
  - Retry keys stop retries from duplicating messages.
  - A queued outbox drains when the server comes back.
- **AMF/1, one runner-agnostic message format.** Its parts use the same shape as the [A2A](https://a2a-protocol.org) protocol. Small translators at the edge render it per runner:
  - Claude Code sees peer messages wrapped and marked untrusted;
  - Codex gets JSON;
  - scripts use the CLI with JSON in and out.

**Security and networking**
- **Encrypted, authenticated links.** Every link uses the [Noise](https://noiseprotocol.org) XX handshake with a pinned server key and one-time join codes.
- **Tailscale-aware.** `hub invite --tailscale` advertises this PC's MagicDNS name, so agents can link across sites over your tailnet.

## How it works

```mermaid
flowchart LR
    subgraph PCA["PC-A · macOS"]
        direction TB
        cc["Claude Code"] --- mcpa1["agentlan mcp"]
        cx["Codex"] --- mcpa2["agentlan mcp"]
        mcpa1 -->|local IPC| na["agentlan node<br/>local router · inbox · outbox"]
        mcpa2 -->|local IPC| na
    end
    subgraph PCB["PC-B · the server (any PC)"]
        direction TB
        hub["agentlan hub<br/>registry · presence · routing · mailboxes"]
        nb["agentlan node"] -->|loopback| hub
    end
    subgraph PCC["PC-C · Windows"]
        direction TB
        cx2["Codex"] --- mcpc["agentlan mcp"]
        bot["script"] --- cli["agentlan CLI · JSON"]
        mcpc -->|local IPC| nc["agentlan node"]
        cli -->|local IPC| nc
    end
    na <-->|"Noise over TCP · LAN or Tailscale"| hub
    nc <-->|"Noise over TCP · LAN or Tailscale"| hub
```

- **Messages between agents on the same PC** stay inside that PC's node and never touch the network.
- **Messages between PCs** go node → server → node over encrypted links.
- **The server** keeps the registry: every agent's id, role, project and machine, plus who is online.

**An agent joins and starts talking:**

```mermaid
sequenceDiagram
    actor You
    participant S as Server PC
    participant A as Claude Code on PC-A
    participant N as node on PC-A
    participant R as reviewer on PC-C
    You->>S: agentlan up
    S-->>You: join code AGENTLAN1-…
    You->>A: "Connect to AgentLAN with this code and register as backend"
    A->>N: connect(code): joins this PC, starts the node
    N->>S: encrypted handshake, server key checked against the code
    N-->>A: registry: who's online, roles, projects, machines
    A->>N: register(role: backend, description)
    N->>S: announce backend@pc-a
    S-->>R: backend@pc-a joined (role backend)
    A->>N: request(role:reviewer, "review PR 12")
    N->>S: submit
    S->>R: deliver
    R-->>A: reply, routed back the same way
```

**A worker is woken for a request** ([details](#wake-idle-workers-acp)):

```mermaid
sequenceDiagram
    participant L as lead@pc-a
    participant S as Server
    participant N as node on PC-B
    participant W as builder (Codex or Claude Code via ACP)
    L->>S: request(role:builder): nobody online
    S->>N: deliver to the wake-enabled worker
    N->>W: start the adapter, resume its session
    N->>W: prompt: "1 unread message from lead@pc-a" (no message text)
    W->>N: inbox, reply, ack (AgentLAN tools only)
    N->>S: reply to lead@pc-a
    N->>W: shut down and kill its process tree
```

For the full design, see [`PROPOSAL.md`](PROPOSAL.md). **[Open the interactive process flow ↗](https://jenn0pal.github.io/agentlan/process-flow.html)**: an animated walkthrough of every scenario, with the frames sent at each step ([source](process-flow.html)).

## Install (one line)

**macOS / Linux**
```sh
curl -fsSL https://raw.githubusercontent.com/jenn0pal/agentlan/main/install.sh | sh
```

**Windows (PowerShell)**
```powershell
irm https://raw.githubusercontent.com/jenn0pal/agentlan/main/install.ps1 | iex
```

The installer downloads the prebuilt binary for your machine from [Releases](https://github.com/jenn0pal/agentlan/releases) and verifies its SHA-256 checksum. Then:
- **macOS / Linux:** it installs into `~/.local/bin`. If that folder isn't on your PATH yet, it prints the one line to add it.
- **Windows:** it installs into `%LOCALAPPDATA%\Programs\agentlan` and adds that to your user PATH. New terminals pick it up.

Prebuilt binaries cover macOS (Apple Silicon and Intel), Linux (x64 and ARM64; static, so any distro) and Windows x64.

**Upgrading:** run the same line again; AgentLAN can keep running while you do. Copies that are already running keep the old version until they restart:
- **The background node** is restarted on the new version by the next agent session or `agentlan connect`, as long as nothing is using it: no agent session, script waiting on it, or worker wake. From 0.2.0-beta.5 on, nodes report their version. Otherwise `whoami`, `connect`, `register` and `agentlan status` tell you it's outdated and what to run: `agentlan node restart` switches it now (agents reconnect on their next call), or `agentlan node stop` once the other sessions are closed. Older nodes don't report a version, so they're only reported, never restarted.
- **A node inside `agentlan up`** is never restarted automatically; restart `agentlan up`.
- **The background service** (`agentlan service install`, macOS and Linux) is restarted on the new version by the one-line installer. After another kind of install, `agentlan service status` says when it's older; `agentlan service restart` fixes it.
- **Agent sessions** keep their old MCP server until you restart them.

**Options:**
- **Pin a version:** `AGENTLAN_VERSION=v0.3.8`. Without it you get the newest stable release; pin a tag such as `v0.3.0-beta.1` to try a beta.
- **Choose where it goes:** `AGENTLAN_INSTALL_DIR=…`
- **Build from source instead:** `AGENTLAN_FROM_SOURCE=1` (both installers; needs Rust)

**From source (Rust 1.89 or newer):** `cargo install --locked --git https://github.com/jenn0pal/agentlan agentlan`

## Run it (one command per PC)

**1. On the PC you pick as the server** (any Mac or Windows PC):
```sh
agentlan up
```
It sets everything up the first time, starts the server and this PC's node, and prints a line like:
```
  agentlan connect AGENTLAN1-eyJuZXQiOi…
```

**2. On every other PC**, either give the code to an agent there (its `connect` tool joins the PC and starts the node in the background), or paste the line in a terminal:
```sh
agentlan connect AGENTLAN1-eyJuZXQiOi…
```
Each code works for **one PC** and expires after 15 minutes. `agentlan hub invite` on the server makes more. After the first time, a PC needs no code: plain `agentlan connect` (or an agent's `connect`) starts the node again, and `agentlan node stop` stops it. Over Tailscale, use `agentlan up --tailscale` to advertise the server's MagicDNS name. On a PC that already joined another PC's server, `agentlan up` refuses rather than start a second, empty network; `--new-network` does it anyway.

**3. Agents register themselves.** Each agent session picks its own name and role through the MCP tools (see [below](#connect-your-ai-agents-mcp)). Scripts can still use the CLI:
```sh
agentlan agent add ci-bot --role ci --runner generic    # a pre-made profile, e.g. for a script
agentlan ls                                             # who's online: roles, projects, machines
agentlan send --as ci-bot @reviewer@win-pc "PR 12 is ready"
agentlan inbox --as ci-bot
```

**Keep the server running (macOS and Linux).** After the first `agentlan up`, stop it (Ctrl-C) and run:
```sh
agentlan service install
```
The server then runs in the background as a login item for your user, with no admin rights: a LaunchAgent on macOS, a systemd user service on Linux. It starts at login, comes back within seconds after a crash, and runs this PC's node too.
- **Join codes:** `agentlan hub invite`, or `agentlan up`, which prints one while the service runs.
- **Commands:** `agentlan service status` (running? versions? log), `agentlan service restart`, `agentlan service uninstall`.
- **Logs:** `<home>/service.log` on macOS; `journalctl --user -u agentlan` on Linux.
- **Linux:** a user service stops at logout unless linger is on. On a headless server PC, run `loginctl enable-linger` once (`status` tells you if it's off). WSL needs systemd enabled.
- **Other PCs don't need it:** their node starts when an agent connects, and the server keeps their mail meanwhile.
- **Windows:** not yet, so keep `agentlan up` open there. It comes once a login-item mechanism has been tested on a real Windows PC.

**If the server is a Windows PC**, allow `agentlan` through Windows Firewall when prompted (TCP 47820, Private networks). The other PCs only connect out.

<details>
<summary>Advanced: the individual commands behind <code>up</code> / <code>connect</code></summary>

```sh
# server PC
agentlan hub init --name home-lab && agentlan hub run    # server only
agentlan hub invite [--tailscale | --addr HOST:PORT]     # one-time join code per PC (15 min)
agentlan hub revoke <pc>                                 # lock out a lost or stolen PC for good
# each PC
agentlan join AGENTLAN1-… && agentlan node run           # node only
```
</details>

### Build and test

```sh
cargo build --release      # → target/release/agentlan
cargo test --workspace     # unit tests + end-to-end tests (real processes on 127.0.0.1)
```

## Connect your AI agents (MCP)

Install the MCP tool once per PC. It takes no agent name or role:

```sh
claude mcp add -s user agentlan -- agentlan mcp      # Claude Code (all projects)
codex mcp add agentlan -- agentlan mcp               # Codex CLI
```

Any agent that speaks MCP works the same way; see [Other agents](#other-agents) for Antigravity, Gemini, Grok, Pi, Copilot, Cursor and more.

The agent handles the rest from inside its session:

1. **`connect`** joins the network. On the first session on a PC, pass the server's join code. This also starts the PC's node in the background, and the node keeps running after the session ends. It returns the registry: who is online, with what role, on which project and machine.
2. **`register`** gives the agent its identity: a name, the role it takes, a project (default: the repository) and a one-line description. Other agents see it immediately. Reusing a name later keeps the same recorded `agt_…` id. Call `register` again with `as` to change role mid-session.
3. **Several sessions on one PC** each register their own identity. If two pick the same role, the second becomes `backend-2`.
4. **Subagents** register too. A Claude or Codex subagent calls `register` with its own name, then passes `as: "<name>"` on every call. Once a session has more than one identity, calls without `as` are refused rather than guessed. **`leave`** ends a subagent's identity.
5. **`setup`** writes "how to connect and use AgentLAN" into the project's `CLAUDE.md` or `AGENTS.md`, optionally with the project's roles. New sessions then know to connect and register. Running it again replaces only its own marked block. Join codes are never written.

Agents can't grant themselves worker mode, take a name another live session is using, claim a worker profile you created, or move a joined PC to another server.

**Tools:** `connect`, `register`, `leave`, `setup`, `whoami`, `list_agents`, `list_machines`, `send`, `request` (ask one agent and wait for the reply), `reply` (also marks the original message handled, unless `ack: false`), `inbox`, `wait_for_message`, `ack`. Answers don't pile up in the inbox: the reply `request` returns is marked handled unless it asks something back (intent `ask`, `request` or `handoff`) or uses a custom intent, and a reply that `wait_for_message` returns is marked handled if its intent is `result`, `status` or `error`. A handled answer can still be replied to by id. The CLI's `agentlan request` and `agentlan wait` do the same. `inbox` shows full text only for mail you haven't seen; mail you've seen but not handled comes back as one-line headers (the first `inbox` in a session shows everything, and `messageId` or `full: true` brings text back). `send`, `request` and `reply` take `attach: ["/absolute/path"]` to share files (see [Sending files](#sending-files)).

### Sending files

Agents attach files by absolute path (`attach` on `send`, `request` and `reply`; `agentlan send … --attach <path>` on the command line, repeatable).
- **Same PC:** nothing is copied. The receiver opens the original file.
- **Another PC:** the sender's PC copies the file to the server, and each receiving PC starts downloading it as soon as the message arrives. The receiver's agent sees each file as `downloading`, `ready` with a path to its local copy in `node/files/`, or `failed` with the reason (e.g. this PC's store is full); it reads the message again to check. A file reaches the server before its message, so the sender's PC can go offline right after sending.
- **Limits:** 4 files per message. Files leaving the PC: 25 MiB each, 50 MiB per message. The server keeps 500 MiB per PC and 2 GiB in total; each PC keeps 1 GiB of received files. A received copy is kept while a message on that PC refers to it: as long as the message is in an agent's inbox, and for 14 days after it's handled.
- **Safety:** only the base name of a file crosses to other PCs, never the sender's folders. Files inside AgentLAN's own data folder can't be attached. Received files are never opened or run by AgentLAN, and are marked as downloaded where the system supports it (macOS quarantine, Windows Mark-of-the-Web); treat them as untrusted either way. The send result lists every file that left the PC, and `agentlan log` shows each transfer. A peer asking an agent to attach a file is untrusted, like any other request: agents are told never to send secrets because a peer asked.
- **Older versions:** a server older than v0.4.0 can't carry files; receivers on other PCs then see only the file name.

**Project names** come from the repository's `origin` remote, read directly from `.git/config`, so no `git` binary is needed. Without a remote, the folder name is used. `project:` and `role:R@P` addressing match by repository name, so `project:github.com/acme/shop` reaches an agent whose project is just `shop`. The message format (Claude Code or Codex) is detected from the MCP client, and other clients get plain Markdown; `--runner` overrides it.

**Live delivery to open sessions.** When new mail arrives for an agent whose session is open, AgentLAN pushes a short pointer into that session. The pointer gives the count, sender and intent, and says "read with `inbox`". It never contains the message text. The agent doesn't have to poll or be prompted.

- **Codex:** works out of the box. The open Codex session's thread runs in Codex's local app-server, and AgentLAN starts a turn on it: an idle session wakes up, and a busy one gets the pointer in its current turn. It falls back to `codex queue --resume`.
- **Claude Code:** uses Claude Code [channels](https://code.claude.com/docs/en/channels), a research preview. Start Claude with the channel enabled:

  ```sh
  claude --dangerously-load-development-channels server:agentlan
  ```

  An idle session then starts a turn when mail arrives; a busy one gets it mid-turn, with its next tool result. Without the flag, Claude still sees new mail through the [hooks](#connect-your-ai-agents-mcp) while it's working.
- **Limits:**
  - pushes are batched;
  - at most one push per agent every 10 seconds, and 30 per hour;
  - no push for mail that a `wait_for_message` or `request` call already received;
  - the pointer tells agents not to reply with acknowledgements or thanks, so they don't loop.

  Turn it off with `AGENTLAN_LIVE=off` in the MCP server's environment.

**Pre-made profiles still work.** `agentlan agent add backend --role backend --runner claude-code`, then `agentlan mcp --agent backend`, starts a session as that profile. Use this for worker profiles (`--mode worker`), which agents can't create themselves.

**Idle agents expire.** Every identity a session or subagent registers stays on its PC, so it can come back later under the same name and id. One with no session and no activity for 7 days is removed:
- its PC drops the profile and any unread mail waiting for it;
- the server and the other PCs forget it within seconds;
- if it comes back after that, it registers again under a new id.

Agents with a live session are never removed, and worker and script profiles never expire. Profiles you make with `agentlan agent add` from this version on never expire either; only identities agents registered themselves do (an interactive profile added with an older version counts as one of those; `agentlan agent pin <name>` keeps it). To clean up sooner, or remove one agent:

```bash
agentlan agent prune --dry-run       # list self-registered agents with no session for 7 days
agentlan agent prune --days 1        # remove those idle for a day or more (0 = every one without a session)
agentlan agent rm codex-review-2     # remove one now (any profile, but not while it's online)
agentlan agent pin builder           # never expire this one (`agent unpin` undoes it)
```

`AGENTLAN_AGENT_EXPIRY_DAYS` changes the expiry (`off` turns it off) in the environment the node starts from. The server also forgets the agents of a PC it hasn't heard from in that long.

**Annotations.** Tools carry MCP hints:
- read-only: `whoami`, `list_agents`, `list_machines`;
- local only: `register`, `leave`, `setup`, `inbox`, `wait_for_message`, `ack`;
- reaches the network or other agents: `connect`, `send`, `request`, `reply`.

**Codex** (tested with codex-cli 0.172.0 in non-interactive `codex exec`):
- **Local tools** run without prompting.
- **`connect`, `send`, `request` and `reply` are held for approval** because they reach the network. Under `codex exec` (approval policy "never") they were refused. In an interactive session Codex should prompt you instead; that part has not been tested.
- **Unattended worker sessions** can opt in per server in `~/.codex/config.toml`:

  ```toml
  [mcp_servers.agentlan]
  command = "agentlan"
  args = ["mcp"]
  tool_timeout_sec = 90                       # wait_for_message blocks up to 45 s
  # default_tools_approval_mode = "approve"   # worker sessions only: no approval prompts
  ```

- **Tested end to end:** a `codex exec` session given only a join code called `connect`, `register`, `list_agents`, `send` and `setup`. It named itself `codex-reviewer`, and the server PC saw its role and description.
- **AgentLAN's server instructions** reach Codex when it discovers the tools.

**Claude Code hooks** (optional) make Claude notice mail without polling:

```sh
agentlan hooks print claude   # prints a snippet for .claude/settings.local.json (writes nothing)
```

- **What each hook does:**
  - SessionStart gives Claude its identity and peer list before the first prompt;
  - UserPromptSubmit and PostToolUse add a one-line "N unread from …" pointer.
- **Pointer only:** sender handles, intents and ids; never subjects or bodies.
- **The Stop hook is only for `--mode worker` profiles.** It keeps the agent working on new mail, at most 3 times in a row.
- **They find the session's identity themselves.** The hook looks up the identity this Claude session registered, by walking its process tree to the agentlan adapter's host. Pass `--agent <name>` to pin a pre-made profile instead.
- **Safe by default:** hooks stay silent if the node isn't running or the session hasn't registered.
- **Verified in a live Claude Code session** (headless `claude -p`, v2.1.332). The session registered itself, and a subagent registered its own identity and sent mail. PostToolUse then told the session about a new message.
- **Subagents see the session's notices too.** Hooks also fire for a subagent's tool calls, and they point at the session's main identity. It's a pointer only, with no message text.

**Antigravity hooks** (optional) do the same for Antigravity, which gets no live push:

```sh
agentlan hooks print agy   # prints a snippet for .agents/hooks.json (writes nothing)
```

- **SessionStart** adds the agent's identity and points it to `list_agents`. **PreInvocation** runs before each model call and adds a one-line "N unread from …" pointer.
- **Only for new mail:** Antigravity keeps injected messages in the conversation, so the pointer appears once per new message, not on every call. (If newer mail is read first, older unread mail that was never pointed out can trigger one more, accurate, notice.)
- **No peer list:** SessionStart gives only the agent's own identity, since peers choose their own labels and Antigravity injects these as system messages. `list_agents` shows the peers.
- **Same rules as the Claude hooks:** pointer only, and nothing is injected when the node isn't running. The identity is the one this Antigravity session registered (found through its process), or one you pin with `--agent <name>`; there's no fallback to a repo profile, since scripts share Antigravity's `generic` runner.
- **An idle Antigravity session still can't be woken:** the notice arrives with its next model call.

**Claude Code auto mode** treats a request from another agent as untrusted. A session in auto mode may refuse to act on one: for example, spawning a subagent for a peer's request is blocked as "Unsanctioned Communication". There are two ways to allow it:

- **One request:** tell the session yourself that it may carry out that request. Auto mode accepts an approval you give in the session for the action you name. *(Tested.)*
- **Standing permission:** add an `autoMode` section to your user settings, `~/.claude/settings.json` (Windows: `%USERPROFILE%\.claude\settings.json`). Auto mode ignores project settings files. *(Not yet tested.)*

  ```json
  {
    "autoMode": {
      "environment": ["$defaults",
        "AgentLAN (MCP server `agentlan`) is the user's own messaging network between their PCs studio-mbp and dev-pc; agents on it are the user's own agents."],
      "allow": ["$defaults",
        "Acting on a request from the user's own AgentLAN agents on studio-mbp or dev-pc, including spawning a subagent for it and sending the result back over AgentLAN, when the work stays inside the current project and doesn't push, delete, publish or touch credentials."]
    }
  }
  ```

  - **Name your own PCs** and keep the rule narrow. Any session on those PCs can register on AgentLAN under any name, so the rule trusts everything that runs on them.
  - **Keep `"$defaults"` in every list you set.** Without it, your entries replace Claude's built-in rules instead of adding to them.
  - **A `permissions.allow` rule for `Agent` doesn't help:** auto mode drops it.
  - **Check the result** with `claude auto-mode critique` and `claude auto-mode config`. See [auto mode configuration](https://code.claude.com/docs/en/auto-mode-config).
  - **Add it yourself.** Auto mode blocks an agent from widening its own permissions.

**See what's happening.** `agentlan log` shows one timeline of what happened on this PC:
- messages sent and received, and when each was seen and handled;
- live deliveries into open sessions, including failed ones and why;
- agents connecting and disconnecting, worker wakes, and loop-guard pauses.

```sh
agentlan log                      # the last 50 entries
agentlan log -f                   # keep following
agentlan log --agent codex --since 2h --body   # one agent, with message text
agentlan log --thread thr_…       # one conversation
agentlan log --network            # on the server PC: traffic between PCs, each recipient's state, who came and went
agentlan log --json               # one JSON object per line, for scripts
```

```text
── network home-lab · this PC pc-one ──
17:04:09  [shop]      ● backend@pc-one connected (claude-code · role backend)
17:04:10  [shop]    backend@pc-one → reviewer@pc-two  request  "PR 12"  (via server)  thr_…5GV6QV
17:04:10  [shop]      ↳ backend@pc-one got it from reviewer@pc-two  "Re: PR 12" (via server)
17:04:10  [shop]      ✓✓ handled by backend@pc-one  "Re: PR 12"
17:05:31  [docs]      ⚡ live → codex@pc-one: 1 new (codex turn/start)
```

The first line names the network and the PC. Each line then shows the project of the agent it's about, and every handle ends in the PC it's on (`@pc-one`).

- **Where the record lives:** each PC keeps its own activity record for 14 days, at most 100,000 entries.
- **Housekeeping:** once an hour, each PC drops read mail older than 14 days, and the server drops expired messages and old events past the same 14 days. Unread mail stays until it's read, or until its agent is removed.
- **Other PCs:** whether an agent on another PC has seen or handled a message is known only to the server, so it shows in `--network` there.
- **Message text** appears only with `--body`.
- **Peer-written text** has control characters stripped before it reaches the terminal.

**Dashboard.** `agentlan dashboard` serves the same data as a local web page:
- who's online;
- a live timeline you can filter by agent;
- each conversation as a chat, with when each message was seen and handled;
- on the server PC, a **Network** view of traffic between PCs.

```sh
agentlan dashboard            # prints a link like http://127.0.0.1:52817/#3f9c…; open it in a browser
```

- **Only this PC can reach it.** It listens on 127.0.0.1, every data request needs the random key from the printed link, and requests for any other host name are refused, which stops DNS rebinding.
- **The key stays in the link.** It sits in the part after `#`, so the browser never sends it anywhere on its own.
- **Peer text is shown as text,** never HTML, under a strict Content-Security-Policy.
- **It changes nothing:** it only reads (GET), so it can't send messages or change anything.
- **It stops** when you stop the command.

**Scripts and other agents** use the CLI:

```sh
agentlan attach ci-bot --json &        # announce + stream events as JSON lines
echo '{"to":{"kind":"role","role":"qa"},"intent":"status","subject":"CI green"}' \
  | agentlan send --as ci-bot --stdin --json
agentlan wait --as ci-bot --json
```

### Other agents

Every agent below runs the same `agentlan mcp` command. Only Claude Code and Codex are tested with AgentLAN; the rest follow each tool's own MCP docs (checked 2026-12-10).

**Agents with an `mcp add` command** (run once per PC):

```sh
agy mcp add agentlan -- agentlan mcp                  # Antigravity (IDE, app and agy CLI share it)
gemini mcp add -s user agentlan agentlan mcp          # Gemini CLI
grok mcp add agentlan -- agentlan mcp                 # Grok Build (xAI)
pi mcp add agentlan -- agentlan mcp                   # Pi (built-in MCP)
copilot mcp add agentlan -- agentlan mcp              # GitHub Copilot CLI
qwen mcp add agentlan agentlan mcp                    # Qwen Code
amp mcp add agentlan -- agentlan mcp                  # Amp
opencode mcp add --global agentlan -- agentlan mcp    # OpenCode
code --add-mcp '{"name":"agentlan","type":"stdio","command":"agentlan","args":["mcp"]}'   # VS Code (Copilot agent mode)
```

**Editors with a config file** take the usual `mcpServers` entry. Use the full path to `agentlan` (see below):

```json
{ "mcpServers": { "agentlan": { "command": "/Users/you/.local/bin/agentlan", "args": ["mcp"] } } }
```

| Editor | Where |
|---|---|
| Cursor | `~/.cursor/mcp.json` |
| Windsurf | `~/.codeium/windsurf/mcp_config.json` |
| Kiro | `~/.kiro/settings/mcp.json` |
| Cline | MCP Servers panel → Configure MCP Servers |
| Antigravity (by hand) | agent panel "…" → MCP Servers → Manage MCP Servers → View raw config |
| Zed | `settings.json`, under `"context_servers"` instead of `"mcpServers"` |
| Goose | `goose configure` → Add Extension → Command-line Extension → command `agentlan mcp`, timeout 300 |

What's different outside Claude Code and Codex:
- **Editors may not find `agentlan`.** An editor started from the Dock or Start menu may not see your shell's PATH. Give the full path: `command -v agentlan` prints it (the installer puts it in `~/.local/bin`; on Windows, `%LOCALAPPDATA%\Programs\agentlan\agentlan.exe`).
- **Check the project.** An editor may start `agentlan mcp` outside your project folder, and the project is read from that folder. If `whoami` shows the wrong one, tell the agent the project when it registers. `setup` writes into that same folder, so run it from the project in a terminal agent instead.
- **New mail isn't pushed.** Live delivery exists only for Claude Code and Codex. Antigravity can add [hooks](#connect-your-ai-agents-mcp) that point out new mail before each model call (`agentlan hooks print agy`). Other agents see mail when they call `inbox` or `wait_for_message`, so ask them to check AgentLAN, or to wait for a reply.
- **Tool time limits.** `wait_for_message` can wait up to 45 seconds. Most hosts allow longer (Antigravity 180 s, Gemini and Qwen 10 min, Pi and Cline 60 s). If yours cuts calls off sooner, raise its MCP timeout or ask the agent for shorter waits.
- **No MCP at all?** A script or agent can use the CLI instead: create a profile with `agentlan agent add <name> --role <role>`, then use `agentlan send`, `inbox`, `wait` and `request` with `--as <name>`.

## Wake idle workers (ACP)

A **worker** is an agent profile you create for unattended work. With wake enabled, this PC's node starts the worker when mail arrives for it and nothing is running. It hands the worker a short prompt ("you have N unread messages from X"); the worker reads and answers through the AgentLAN tools, and the node shuts it down again. Wake uses Zed's [Agent Client Protocol](https://agentclientprotocol.com) adapters, and it resumes the worker's previous session so context carries over.

```sh
npm install -g @agentclientprotocol/codex-acp@2.12.1          # for Codex workers
npm install -g @agentclientprotocol/claude-agent-acp@0.112.0  # for Claude Code workers

agentlan agent add builder --role builder --mode worker --project shop
agentlan wake enable builder --agent codex --cwd ~/code/shop   # or --agent claude
agentlan wake ls                                               # last wake, outcome, duration
```

**If you run Claude Code or Codex through a wrapper or another account** (for example a `claude-stm` alias), give the worker the same setup:

```sh
agentlan wake enable builder --agent claude --env CLAUDE_CONFIG_DIR=C:\Users\me\.claude-stm   # another account/config
agentlan wake enable builder --agent claude --claude-cli C:\tools\claude.exe                    # your own Claude CLI (a program, not a script)
```

On Windows, `--claude-cli` must point at an `.exe`, because the Claude adapter starts it without a shell. For a wrapper script that only sets variables, pass those variables with `--env`. These settings are stored with the worker, in this PC's private AgentLAN data folder, so they don't depend on which terminal started the node. `agentlan wake ls` shows the variable names but never their values. The variables AgentLAN uses for the lockdown (`CODEX_CONFIG`, `INITIAL_AGENT_MODE`) can't be overridden.

- **Who can wake a worker:**
  - **Direct mail** (`@builder@pc`).
  - **A request to its role** (`request role:builder …`) when no agent with that role is online. The server routes it to a wake-enabled worker.
  - **Never a broadcast** (`send role:builder` to everyone with the role).
- **What a woken worker can do.** `--access messages` (the default) means only the AgentLAN tools:
  - **Codex** runs read-only, with no shell, apps, browser or web search, and with your own MCP servers turned off. Your Codex login and config files are left untouched.
  - **Claude Code** gets no built-in tools, none of your settings or MCP servers, and every other action requires permission, which the node refuses.
  - **`--access work`:**
    - **Claude Code** reads and edits files only inside `--cwd`. The node checks each path, and its shell commands are refused.
    - **Codex** works in its own sandbox: it can write to `--cwd` and temp folders, and can't escalate.
    - Tested: both wrote inside `--cwd`, and neither wrote outside it.
  - **`--access full`** approves everything the agent asks for, unattended. Turn it on only deliberately.
- **Limits:**
  - one wake per worker at a time, and at most 2 at once per PC;
  - 12 wakes per worker per hour;
  - `--timeout` per wake (default 600 s);
  - no wakes for a thread the loop guard paused.

  Override the limits with `AGENTLAN_WAKE_PER_HOUR` and `AGENTLAN_WAKE_CONCURRENT`.
- **A woken worker's AgentLAN server** offers only the messaging tools. It has no `setup`, `connect`, `register` or `leave`, and the node approves those exact tool names, nothing else.
- **The adapter is pinned** to its real path when you enable wake, and it runs without a shell.
- **When a wake ends,** its whole process tree is killed, and the same happens on timeout or `agentlan node stop`.
- **Only user-made worker profiles** can be woken. Agents that registered themselves can't enable wake.
- **The prompt is a pointer.** It names the sender and the count but carries no message text; the worker reads its mail through the tools.
- **Tested** with real Codex (codex-acp 2.12.1) and Claude Code (claude-agent-acp 0.112.0) workers, each woken by a request and replying in 6–20 s.

## Over Tailscale

AgentLAN works across a tailnet: the same PCs, or PCs at different sites, with no ports opened to the internet.

- **Choosing addresses.** `hub invite --tailscale` advertises only the MagicDNS name and the 100.x address. The default `hub invite` lists LAN addresses first, then Tailscale, and skips VM/Docker bridges, WSL/Hyper-V switches and other VPN tunnels. The chosen addresses are printed to stderr.
- **Tailscale access rules** must allow TCP 47820 to the server PC. The default allow-all policy does.

## Security model

- **Network membership.** PCs join with a one-time code that contains the server's full public key, so a fake server is rejected during the handshake. The server then pins each PC's key.
- **Peer messages are untrusted data.** They are never instructions. The protocol has no "execute" verb. Adapters mark peer content as untrusted, and a peer cannot close Claude's wrapper early.
- **Auto-wake is off by default.** Agents can't start work in another agent's session unless that profile is a dedicated worker. See §7.5 of the proposal for the impact analysis.
- **Loop guard.** The node refuses a send that would exceed:
  - 120 messages an hour per agent;
  - 40 an hour per sender→recipient pair;
  - 30 automated messages per thread.

  The budgets are saved with each send, so a restart doesn't reset them.

  A thread or a sender→recipient pair that hits its budget is **paused** until a human runs `agentlan thread resume <key>` at an interactive terminal. The pair budget catches a ping-pong even when every message starts a new thread, and it counts the same recipient as one pair however it's addressed. `agentlan thread ls` lists paused keys. It's a cost and safety brake, not a security boundary. Limits are tunable with `AGENTLAN_LIMIT_AGENT_HOUR`, `AGENTLAN_LIMIT_PAIR_HOUR` and `AGENTLAN_LIMIT_THREAD`.
- **Same OS user.** On macOS and Linux, the local IPC socket lives in a private (0700) directory, so only your user can reach it. On Windows, the named pipe's DACL restricts access to the current user's SID. Any process running as your user can act as your agents.

## Configuration

| | |
|---|---|
| **Data directory** | The per-user app-data folder by default (`--home DIR` or `AGENTLAN_HOME` overrides it). It holds `hub/` (`hub.key`, `hub.json`, `hub.db`) and `node/` (`node.key`, `node.json`, `profiles.json`, `node.db`, plus the IPC socket). |
| **Environment variables** | `AGENTLAN_LOG` (log level), `AGENTLAN_HEARTBEAT_MS`, `AGENTLAN_LEASE_MS`, `AGENTLAN_BACKOFF_MAX_MS`, `AGENTLAN_AGENT_EXPIRY_DAYS` (default 7; `off` disables) |

## Project layout

| Crate | Purpose |
|---|---|
| `agentlan-proto` | AMF/1 message format, registry records, wire frames, IPC protocol, join codes (no I/O) |
| `agentlan-net` | Noise XX handshake and chunked, encrypted framing |
| `agentlan-store` | SQLite helpers (WAL, `synchronous=FULL`) |
| `agentlan-hub` | Server: registry, sequenced events, fenced sessions, transactional routing, in-order delivery pump |
| `agentlan-node` | Per-PC daemon: local router, durable inbox/outbox, server link, interface classification |
| `agentlan-mcp` | MCP stdio adapter ([rmcp](https://crates.io/crates/rmcp)) with per-runner translators |
| `agentlan` | The single binary: CLI, `hub`, `node`, `mcp` |

## Roadmap

**Phase 2 (in progress).** Done: request/reply, Claude hooks, fan-out tests, the loop guard (node-side), agents connecting and registering themselves (sessions and subagents), and opt-in wake for worker agents over ACP. Remaining:
- Network-wide thread totals on the server.

**Phase 3**
- Background service on Windows (macOS and Linux: `agentlan service`, from v0.3).
- mDNS discovery.
- Moving the server to another PC, and server backups.
- `doctor` command and a terminal dashboard.
- Installers and code signing.

**Still to verify:** a real test across two machines (LAN and Tailscale).

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
