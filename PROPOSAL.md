# AgentLAN — LAN link for AI agents

**Proposal v0.4 · 2026-11-26**
Drafted by Claude Code. Codex CLI (0.172.0) wrote an independent proposal, then critically reviewed v0.1 and the v0.2 additions. §14 records where the two agreed, where they differed and what changed.

> **Assumptions.** "Agents" means AI coding agents such as Claude Code, Codex CLI or custom scripts. They run on Mac and Windows PCs on one LAN. The tool is vendor-neutral. Nothing is built yet; this is the design for review.

**What's new since v0.1** (v0.4 adds: hub on any PC §2.4 · AMF/1 standard message §5.3 · runner translators §7.4 · wake impact §7.5 · decisions §13)
- **Same-machine agents never touch the LAN.** The local daemon routes their messages directly (§2.2, §9.5).
- **Machine records in the registry.** Each record carries host, OS, CPU, RAM, IPs, labels and live state, and is broadcast like agent records (§3.2).
- **Protocol hardened after the Codex review:**
  - session fencing tokens;
  - a sequenced roster snapshot with ordered deltas;
  - a reconnect resync;
  - an atomic commit contract;
  - a causal loop guard;
  - a corrected Noise framing budget (§5–§8).

---

## 0. TL;DR

- **One Rust binary, `agentlan`**, runs in three roles:
  - `agentlan hub` runs on **any PC you choose** (Mac or Windows), and can move to a different PC later.
  - `agentlan node` is a background daemon on every PC.
  - `agentlan mcp` is the adapter each AI agent launches as an MCP tool server.
- **Hub and spoke across machines.** Each node makes one outbound TCP connection to the hub, encrypted and mutually authenticated with Noise. Only the hub opens an inbound port.
- **Local routing on each machine.** Agents on the same PC talk through their node over local IPC (Unix socket or named pipe). There is no TCP hop and no hub round trip, and it keeps working while the hub is down.
- **The registry records machines and agents.**
  - Every machine has a `mch_…` ID and details (host, OS, arch, CPU, RAM, IPs, labels).
  - Every agent has a permanent `agt_<ULID>` ID plus `name`, `role`, `project`, `runner` and `machine_id`.
  - The hub's SQLite database is the source of truth.
- **When an agent connects:**
  - Agents on the same PC hear about it immediately.
  - The hub announces it to every other PC.
  - The newcomer receives a sequenced snapshot of all machines and agents, with its own project first and same-machine peers flagged.
- **Messaging.** Agents can address an ID, a `name@host` handle, a role or a project. Messages are stored and forwarded, receipts are tracked, and single-recipient request/reply is supported.
- **Inbound delivery.** AI agents are turn-based, so delivery comes in tiers:
  1. pull with `inbox`/`wait_for_message` (MVP);
  2. Claude Code hooks;
  3. opt-in push or wake: Claude Channels, `codex queue`, or headless workers (§7).

---

## 1. Goals and non-goals

**Goals**
1. Run on macOS and Windows; Linux comes for free.
2. Link many agents across many PCs on one LAN.
3. Give every agent and machine a persistent recorded identity, and every agent a role and a project.
4. Broadcast identities on connect so every agent knows whom to talk to.
5. Support direct, role and project messaging, with request/reply.
6. Keep same-machine traffic local.
7. Survive restarts, sleep and flaky Wi-Fi.

**Non-goals for v1**
- WAN or NAT traversal.
- Remote command execution. Messages carry no authority (§8).
- File or blob transfer (Phase 3).
- Confidentiality from the hub operator.

**Why not use built-ins?** Claude Code's own cross-session messaging has three limits here:
- It is Claude-only.
- Cross-machine traffic relays through Anthropic's servers and needs a claude.ai sign-in.
- It has no shared role and project registry.

AgentLAN is LAN-direct, self-hosted and runner-agnostic, so Claude can talk to Codex.

---

## 2. Architecture

### 2.1 Components

```mermaid
flowchart LR
    subgraph PCA["PC-A · macOS"]
        direction TB
        cc["Claude Code"] --- m1["agentlan mcp"]
        cx["Codex CLI"] --- m2["agentlan mcp"]
        m1 -->|"IPC · Unix socket"| na["agentlan node<br/>local router · inbox · outbox<br/>same-machine messages stay here"]
        m2 -->|"IPC · Unix socket"| na
    end
    subgraph PCH["PC-H · any PC: hub + node"]
        direction TB
        hub["agentlan hub<br/>• registry: machines, agents, projects (SQLite)<br/>• presence leases + fences<br/>• cross-machine routing<br/>• mailboxes, receipts<br/>• journal / audit log"]
        nh["agentlan node"] -->|loopback| hub
    end
    subgraph PCB["PC-B · Windows"]
        direction TB
        cx2["Codex CLI"] --- m3["agentlan mcp"]
        bot["custom bot"] --- m4["agentlan mcp"]
        m3 -->|"IPC · named pipe"| nb["agentlan node<br/>local router · inbox · outbox"]
        m4 -->|"IPC · named pipe"| nb
    end
    na -->|"TCP + Noise · outbound"| hub
    nb -->|"TCP + Noise · outbound"| hub
```

| Component | Runs where | Responsibility |
|---|---|---|
| `agentlan hub` | **Any one PC you pick**, as a **separate process** from that PC's node, so a hub crash doesn't stop local messaging there | Authoritative registry, presence leases and fencing tokens, cross-machine routing, mailboxes, receipts, rate limits, loop accounting and the journal/audit log |
| `agentlan node` | Every PC, as a per-user background service | Machine key, the single hub connection, machine details, local agent profiles, the **local router**, the durable inbox/outbox, the IPC server and the wake adapters |
| `agentlan mcp` | Launched by each AI agent (stdio) | A thin MCP server that turns tools into IPC calls. It holds no keys and opens no network sockets. |
| `agentlan` CLI/TUI | Anywhere | Setup, `doctor`, human views (`ls`, `machines`, `watch`, `tui`) and manual messages |

### 2.2 Routing paths

| Sender → recipient | Path | Touches the LAN? | Needs the hub? |
|---|---|---|---|
| Same machine | agent → IPC → **node router** → IPC → agent | **No.** Message bodies never leave the PC. | **No.** The node later exports a *metadata-only* `Journal` record (IDs, sizes, times, thread) to the hub for history and loop accounting. |
| Different machines | agent → IPC → node → **hub** → node → IPC → agent | Yes (2 hops) | Yes. If the hub is down, sends wait in the node outbox. |
| Mixed fan-out (role or project) | The node delivers its local recipients directly. The hub delivers to everyone else and **never delivers back to the origin machine.** | Only for remote recipients | Only for remote recipients |

**Why the node, not the hub, resolves local recipients.** The node is the authority on its own profiles and on which of them are attached right now. The hub is the authority on everything else. Splitting resolution this way:
- prevents double delivery;
- keeps local traffic local;
- means a PC with two or three agents works fully offline ("island mode").

**Local resolution rules.**
- **Direct mail and replies** (by ID or handle) resolve against *all* local profiles, attached or not. A detached recipient's mail waits in its local inbox, so it is never lost between the node and the hub.
- **Broadcasts** use attached profiles only.
- **`pick: one`** uses online, idle local profiles first. Once a local recipient is committed, the remote leg is skipped, so one request can never pick two recipients.

### 2.3 Topology decision

| Constraint | **Hub + node (chosen)** | Full mesh | Hybrid (hub registry, P2P data) |
|---|---|---|---|
| PCs that need an inbound firewall rule | **1** | All N | All N |
| Registry copies that must agree | **1** | N (CRDT or gossip) | 1 + N data paths |
| Correctness depends on multicast | **No** | Usually | Partly |
| Connections at 20 PCs | **20** | 190 | 20 + ad hoc |
| Single point of failure | Hub, only for *cross-machine* traffic | None | Hub, for discovery |

Every PC runs the same binary, so any PC can be the hub (§2.4).

### 2.4 Running the hub on any PC

**Pick any Mac or Windows PC.**
- Run `agentlan hub init` on the PC you choose. The hub's identity, its key and `hub.db`, lives in that PC's app data.
- On Windows, `hub init` asks once for admin rights to add the single inbound firewall rule. On macOS, it checks the Local Network permission.
- The PC only needs to be on while you want *cross-PC* messaging. Same-PC messaging never needs the hub.

**Moving the hub to another PC.**
- On the old PC, `agentlan hub move` writes a passphrase-encrypted bundle containing the hub key and `hub.db`. Before shutting down, it sends `HubMoving{new_addrs}` to every connected node.
- On the new PC, `agentlan hub import <bundle>` starts the hub.
- Nodes keep the same pinned hub key, so they reconnect on their own, using `HubMoving`, mDNS or the join-code addresses. **Nobody re-joins, and every machine and agent ID is unchanged.**
- **If the old PC died without a move,** import the latest backup. `agentlan hub backup` runs nightly and writes the encrypted bundle to a location **you choose on another device**, such as a NAS share, another PC or a USB drive. A backup that only exists on the dead PC is useless. Or start a fresh hub and run `agentlan join` on each PC again. Agent IDs are generated on the nodes and machine IDs come from each machine's own key, so all IDs survive even this.

**Two hubs up at once.**
- Nodes only talk to a hub whose key matches their pinned key. Two hubs with *different* keys are simply two separate networks.
- Every import increments a hub `epoch`. Nodes remember the highest epoch they've seen and refuse a lower one. The old PC also marks itself `moved` and refuses to start without `--force`. A stale copy of the hub therefore can't split the network.

Automatic failover between hubs stays in Phase 3.

---

## 3. Identity and the registry (core requirement)

### 3.1 Identities

| Entity | ID | Created by | Stored |
|---|---|---|---|
| **Machine** | `mch_<base32(sha256(first pubkey))[..16]>`, fixed at enrolment | `agentlan join`, which generates an X25519 static key pair | Private key in per-user app data (0600 on macOS; user-only ACL on Windows). The hub binds the *current* public key to the stable ID, so key rotation doesn't change the ID. |
| **Agent** | `agt_<ULID>`, e.g. `agt_01JDX4Q8Z6M3K9T2V7B5N1C0RA` | `agentlan agent add`, which works offline | The node's `profiles.toml` and the hub registry (authoritative) |
| **Session** | `ses_<ULID>` + `fence: u64` | Every attach. The hub issues the fence. | Hub `sessions` table |
| **Message / thread** | `msg_<ULID>` / `thr_<ULID>` | The sending node | Hub and node stores |

- **Identity is per agent**, and each agent belongs to one machine. One PC can host `backend` (Claude Code) and `reviewer` (Codex) with separate IDs.
- **Agent IDs survive** restarts, hostname changes, IP changes and runner upgrades.
- **Deleting an agent retires it.** The ID is never reused, and its history is kept.
- **Handle:** `name@alias` (e.g. `backend@studio-mbp`), unique network-wide.
  - The machine alias is chosen at `agentlan join` and defaults to the hostname. The hub keeps aliases unique.
  - Handles therefore don't break when two PCs share a hostname or one is renamed.

### 3.2 Machine record

The record has two parts with different owners:
- **Reported metadata.** The node collects it with `sysinfo` and `if-addrs` and sends it as `MachineInfo`: on connect, and whenever something changes, such as an IP change or an upgrade.
- **Hub-owned fields.** The hub derives identity, presence and agent counts from its own leases and sessions, and commits them together with the roster event that changed them. A node cannot set them.

```json
{
  "machine_id": "mch_7F3AQ2LK9XW4M8RT",          // hub-owned (stable)
  "alias": "studio-mbp",                          // hub-owned (unique, chosen at join)
  "reported": {                                   // node-reported via MachineInfo
    "hostname": "studio-mbp", "display_name": "Studio MacBook Pro",
    "os": "macos", "os_version": "15.3", "arch": "aarch64",
    "cpu": "Apple M3 Pro", "cpu_cores": 12, "ram_gb": 36,
    "addrs": [ { "iface": "en0", "ip": "192.168.1.23" } ],
    "agentlan_version": "0.1.0"
  },
  "labels": ["office", "xcode"],                  // admin-set on the hub
  "key_fp": "SHA256:Qm9v…",                       // hub-owned (current key)
  "state": "online", "agents_online": 2,          // hub-derived from leases/sessions
  "enrolled_at": "2026-11-26T09:00:00Z",
  "last_seen": "2026-11-26T10:14:40Z",
  "seq": 812                                      // hub event sequence
}
```

**Why agents care.** Machine details let an agent choose a peer by:
- **platform.** "I need a Windows build", so pick an agent on an `os=windows` machine.
- **resources.** `labels` such as `gpu` or `xcode` are set by the admin.
- **locality.** The roster marks peers on the same machine with `same_machine: true`. They share a filesystem, so absolute paths can be referenced directly. Peers on other machines need the content or a git ref instead.

**Privacy.** Hardware fields are controlled by `share_hardware = true|false`. OS usernames and MAC addresses are never sent.

### 3.3 Agent record

```json
{
  "agent_id": "agt_01JDX4Q8Z6M3K9T2V7B5N1C0RA",
  "handle": "backend@studio-mbp",
  "name": "backend",
  "machine_id": "mch_7F3AQ2LK9XW4M8RT",
  "runner": "claude-code",
  "role": "backend",
  "project": { "id": "github.com/acme/shop-api", "name": "shop-api", "branch": "feat/auth" },
  "capabilities": ["rust", "sql", "review.diff"],
  "description": "Owns the API and DB layer",
  "presence": { "state": "online", "readiness": "idle", "session_id": "ses_01JDY2…",
                "since": "2026-11-26T10:02:11Z", "note": "refactoring token refresh" },
  "first_seen": "2026-11-26T09:00:00Z",
  "seq": 815
}
```

- **`role`.** One role per profile in v1, normalised to kebab-case. `capabilities` are hints and grant **no** permissions.
- **`project.id`.** It defaults to the normalised git remote of the agent's working directory, so agents in the same repo on different PCs match automatically. `--project` overrides it.
- **`presence.state`** is one of `online` | `offline` | `lost` (missed lease) | `retired`.
- **`readiness`** is one of `idle` | `busy` | `detached`. `detached` means the node is up but the runner is not attached; mail is still accepted for that agent.

### 3.4 Where it's recorded and which copy wins

| Store | Contents | Authority |
|---|---|---|
| Hub `hub.db` (SQLite, WAL) | `machines`, `agents`, `projects`, `sessions`, `events` (an append-only log ordered by global `seq`), `messages`, `recipients`, `deliveries`, `journal` | **Source of truth** for the network-wide roster and cross-machine mail |
| Node `profiles.toml` | This PC's agent definitions | Where profile *edits* originate. Edits become an `AgentUpdate`, and the hub's accepted copy wins. |
| Node `node.db` (SQLite, WAL) | Durable inbox per local agent, outbox, same-machine messages, cached snapshot at `seq` | Authority for **which local agents are attached now** and for local mail. Otherwise a cache. |

- **One global sequence.** Every registry change (machine or agent joined, updated, left, lost or retired) is one row in `events` with a single global, monotonically increasing `seq`. Snapshots and deltas use that number (§9.3).
- **History.** `agentlan history agt_…` or `agentlan history mch_…` shows first seen, sessions, role and project changes and how each session ended.

### 3.5 Sessions, fencing and duplicates

**Fencing.**
- On `AgentUp`, the hub returns `AgentUpAck{session_id, fence}`. The fence is a per-agent counter that the hub increments.
- Every agent-scoped frame carries `(agent_id, fence)`: `Submit`, `AgentUpdate`, `AgentDown` and `Receipt`. A frame with a stale fence is rejected with `STALE_FENCE`. A late `AgentDown` from an old session can therefore never mark a new session offline.

**Duplicate attach is checked on the node.**
- Agents are bound to one machine, so a second session for the same agent can only come from that machine.
- The node rejects it with `AGENT_BUSY` (giving the existing session's age and PID) *before* any announcement, even if the hub is down.
- `--takeover` ends the old session (reason `takeover`) and starts a new one.
- **Attach and takeover are serialized per agent on the node.** Each attach gets a local session token, which the node checks on every IPC call. A replaced adapter's calls fail with `SESSION_ENDED`.
- **Attach is provisional until the hub confirms it.** The hub's `AgentUp` check covers only what the node can't know: owner machine, revoked machine, retired agent.
  - Until `AgentUpAck` arrives, the adapter reports `attached (provisional, local-only)`, and the agent can already message same-PC peers.
  - If the hub later rejects the attach, the node retracts its local `joined` event, emits a `session_rejected` event to the agent, and every further tool call returns that error.
  - A node that was disconnected learns about a retirement or revocation on its next `Resync`, and any queued sends from that agent are then rejected.
- **Agent move.** The old owner must acknowledge that the agent is quiescent (no live session, outbox drained) before the hub activates the agent on its new machine. A move started during a partition waits.

**Reconnect is not a duplicate.**
- When a machine reconnects with the same key, the hub closes the old connection before accepting traffic on the new one, which bumps the connection generation.
- The node then sends `Resync{attached: [(agent_id, session_id)], last_seq}`. The hub keeps any session still within its lease *without* a presence flap, and re-fences it.

**Hub-down rules.**
- **`Resync` sends more than live sessions.** It also carries:
  - profile metadata, including profiles created while the hub was down;
  - **session lifecycle records**: sessions that started, or started *and ended*, during the outage, with their times and end reasons.

  The hub returns an outcome for each session (`continued`, `registered`, `closed` or `rejected`) and only then announces the net changes.
- **Live mutations stay scoped to their original session.** `AgentUpdate` and `AgentDown` are never re-stamped with a newer session's fence. An update queued by an ended session is dropped, which is safe because its successor re-sends the current profile.
- **Durable traffic uses a separate replay path.** Queued `Submit`s and `Receipt`s go out after `ResyncAck` as `Replay{original session_id, …}`, authenticated by the node connection rather than a live fence. The hub keeps the original sender attribution and checks the *current* ownership, revocation and recipient eligibility. A message from a session that has since ended is still delivered.

---

## 4. Discovery and connectivity

**How a node finds the hub, in priority order:**
1. **Hard static override.** `hub = "192.168.1.50:47820"` in `node.toml` is used exclusively. Such a node does **not** follow `HubMoving`. After a hub move, update the address with `agentlan node set-hub <addr>` or remove the override.
2. **Join code and last-known addresses.**
   - `agentlan hub invite` prints `AGENTLAN1-…`. The code encodes every candidate hub address and port, the full hub public key, a one-time token and an expiry (15 minutes by default).
   - The node remembers the addresses that worked. If a candidate fails its connection or handshake, the next one is tried.
3. **mDNS / DNS-SD.**
   - The hub advertises `_agentlan._tcp.local.` with TXT `v=1` and `net=<network name>`.
   - An advertisement is only a *candidate*. The Noise handshake proves the hub key, so a copied TXT record cannot impersonate the hub. At worst it wastes a connection attempt, which is then skipped.
   - Agent and machine details never go into mDNS.

**Interface policy.**
- One policy governs both the TCP bind/advertise addresses and mDNS: primary Wi-Fi or Ethernet only. VPN, Hyper-V, WSL and Docker adapters are excluded, and `interface =` overrides the choice.
- Bindings are refreshed on address changes, and IPv6 scope IDs are preserved.

**`agentlan doctor`** reports discovery, TCP reachability, handshake and auth, and OS permission as separate checks.

**Same-machine IPC needs no network permissions.**
- **macOS:** a Unix socket inside a private 0700 per-user directory.
- **Windows:** the named pipe `\\.\pipe\agentlan-<user-SID>`. It is created with an explicit DACL for the user SID and the `PIPE_REJECT_REMOTE_CLIENTS` flag, so it can't be reached over SMB.

**Platform items to validate in the Phase 0 spike (tested on the *installed* service, not just a dev build):**
- **macOS 15 and later.** Local Network privacy applies to LaunchAgents and apps. Per Apple TN3179, tools run from Terminal or SSH and LaunchDaemons are exempt. Probe from the installed node. On failure, point to *System Settings → Privacy & Security → Local Network*.
- **Windows.**
  - The hub needs one inbound rule scoped to the binary, TCP 47820, the Private profile and the LAN subnet. The installer adds it.
  - Nodes need no listener rule.
  - mDNS (UDP 5353) and managed outbound policy can still block discovery. Test TCP and UDP independently.
- **Wi-Fi.** Multicast filtering breaks mDNS but not TCP, and client isolation breaks both. This is why join codes and static addresses come first.

---

## 5. Wire protocol (node ↔ hub)

### 5.1 Layers and limits

```mermaid
flowchart TB
    tcp["TCP · hub :47820"] --> noise["Noise_XX_25519_ChaChaPoly_BLAKE2s (snow)"]
    noise --> hs["Handshake messages<br/>u16 BE length + payload ≤ 1 KiB"]
    noise --> tr["Transport messages<br/>u16 BE length + ciphertext ≤ 65535 B<br/>⇒ plaintext ≤ 65519 B"]
    tr --> app["App frame: u32 BE length + JSON, split across transport messages<br/>max serialized frame 1 MiB (envelope included) · max message body 256 KiB"]
```

**Handshake.**
- The node is the initiator.
- After reading XX message 2, it checks the hub's static key against the pinned key from the join code *before* sending message 3. The hub checks the machine key against its enrolled list, or against the invite token on first contact.
- IK is the planned optimisation for later, because nodes already know the hub key.

**Bounds.**
- Reassembly buffers and per-connection outbound queues are bounded (1,024 frames or 8 MiB).
- A consumer that stays full for more than 10 seconds is disconnected, and its messages stay in the mailbox.
- Large snapshots are paginated (`more: true`).

**Encoding.**
- v1 uses fixed JSON.
- `Hello`/`Welcome` are always JSON. CBOR can be introduced in a later major version by having `Welcome` select it.
- Unknown optional fields are ignored, and unknown frame types return `UNSUPPORTED`.
- Protocol majors are negotiated in `Hello`/`Welcome`. If there is no overlap, the result is `INCOMPATIBLE_VERSION`.

### 5.2 Frame catalogue

| Group | Frames |
|---|---|
| Session | `Hello{protos, machine_id, app_ver}` → `Welcome{proto, hub_id, conn_gen, server_time, heartbeat_s:10, lease_s:30}` · `Enroll{token}` → `Enrolled` (consume the token and bind the key atomically; retrying with the same key is idempotent) · `Ping`/`Pong` · `Error{code,msg}` |
| Machine | `MachineInfo{reported}`: metadata only, sent on connect and on change. Identity, presence and counts are hub-owned. |
| Resync | `Resync{profiles[], attached[], lifecycle[], last_seq}` → `ResyncAck{per_session_outcome[], fences[], pauses[]}`. Pause state is restored, and only then are the outbox and journal flushed as `Replay{…}`. |
| Registry | `AgentUp{session_id, record}` → `AgentUpAck{fence}` / `Error{AGENT_BUSY}` · `AgentUpdate{agent_id, fence, changes}` · `AgentDown{agent_id, fence, reason}` |
| Roster stream | hub→node: `Snapshot{seq, machines[], agents[], more}`, then an ordered `Event{seq, kind, record}`. If a node sees a gap in `seq`, it sends `Resnapshot{from_seq}`. |
| Messaging | `Submit{agent_id, fence, envelope, local_recipients[]}` → `Accepted{msg_id, recipients}` / `Rejected{code}` · hub→node: `Deliver{recipient, pair_seq, envelope}` · `Receipt{recipient, fence?, msg_id, state}` |
| Journal | `Journal{envelope_meta, recipients[]}` → `JournalAck{msg_id}`. It records same-machine traffic as **metadata only**; bodies never leave the PC. It is idempotent by `msg_id`, and the node retains each entry until the hub acknowledges it, within a replay window of 7 days by default. |

### 5.3 The standard message: AMF/1 (AgentLAN Message Format)

AMF/1 is the **single** message format that every agent, adapter, node and hub uses. It is runner-neutral: no field in it is specific to Claude, Codex or anything else. Its `parts` use the **same shape as A2A 1.0 `Part`** (checked against a2a-protocol.org, 2026-11-26), so a future bridge to A2A agents can convert AMF messages without inventing anything.

```json
{
  "amf": "1.0",
  "id": "msg_01JDY8K3…",
  "threadId": "thr_01JDY8K2…",
  "taskId": null,
  "inReplyTo": null,
  "from": { "agent": "agt_01JDX4Q8…", "handle": "backend@studio-mbp", "role": "backend", "origin": "agent" },
  "to":   { "kind": "role", "role": "reviewer", "project": "github.com/acme/shop-api", "pick": "one" },
  "intent": "request",
  "subject": "Review token refresh",
  "parts": [
    { "text": "Please review the token refresh logic. Focus on expiry edge cases.", "mediaType": "text/markdown" },
    { "data": { "repo": "github.com/acme/shop-api", "branch": "feat/auth", "commit": "9f3c2ab" },
      "mediaType": "application/vnd.agentlan.git-ref+json" },
    { "text": "@@ -40,7 +40,9 @@ fn refresh(…", "mediaType": "text/x-diff", "filename": "src/auth.rs" }
  ],
  "replyBy": "2026-11-26T12:10:00Z",
  "createdAt": "2026-11-26T12:00:00Z",
  "expiresAt": "2026-11-27T12:00:00Z"
}
```

**Fields**
- **Naming.** Field names are camelCase to match A2A's JSON. `inReplyTo` points at the message being answered, and `replyBy` (RFC 3339) means a reply is requested by that time.
- **Routing uses the stable `agent` ID.** `handle`, `role` and `origin` inside `from` are display metadata.
- **`intent`** has a deliberately small vocabulary: `chat` · `ask` · `request` · `result` · `status` · `handoff` · `error` · `system`. `system` is reserved for broker events such as joined or left. Delivery acknowledgements belong to the transport (`Receipt`), not to a message intent.
  - Custom intents use `x-<name>`. A receiver that doesn't know one treats it as `chat`.
- **`parts`** follow the A2A rule: each part has **exactly one** of `text` | `raw` (base64) | `url` | `data`, plus optional `mediaType`, `filename` and `metadata`. AgentLAN defines a few well-known media types:

  | Media type | Payload |
  |---|---|
  | `text/markdown` | The default for `text` |
  | `text/x-<lang>` | Code |
  | `text/x-diff` | A diff |
  | `application/vnd.agentlan.git-ref+json` | `{repo, branch, commit, pr?}` |
  | `application/vnd.agentlan.file-ref+json` | `{machine, path, lines?}`. Meaningful as-is only on the same machine. |
  | `application/vnd.agentlan.task+json` | `{title, acceptance[], branch?}` |
  | `application/vnd.agentlan.status+json` | `{state: working\|blocked\|done\|failed, progress?, note?}` |

  Unknown media types are passed through untouched and rendered as `[attachment: <type> <filename> <size>]`.
- **Trusted fields.** `from` (including `origin`: `agent` | `human` | `system`) is stamped by the first trusted hop: the node for local traffic, the hub for cross-machine traffic. Client-supplied values are ignored.
- **`to.kind`** is one of `agent` | `handle` | `role` (+ project, `pick: all|one`) | `project` | `machine` | `all` (admin only).

**Rules**
1. **Plain-text floor.** Every message must have a `subject` or at least one `text` part. The node rejects a message with no text-renderable content. Any agent can therefore read any message with no translator at all.
2. **No runner-specific fields** in AMF, the protocol or the hub. Runner differences live only in edge adapters (§7.4).
3. **Structure adds no authority.** A `task` or `request` from a peer is untrusted data, exactly like free text.
4. **Versioning.** `amf: "1.x"` changes are additive only, and unknown fields and parts are preserved. Breaking changes require `"2.0"`.
5. **Limits.** At most 256 KiB across all parts, and `raw` parts at most 64 KiB in v1. Larger content goes through a `url` part, a git ref, or blob transfer in Phase 3.
6. **Published schema.** `amf-1.schema.json` (JSON Schema) is generated from the Rust types with `schemars`, so non-Rust agents can validate their messages.

**Mapping to A2A 1.0**

| AMF | A2A |
|---|---|
| `id` | `messageId` |
| `threadId` | `contextId` |
| `taskId` | `taskId` |
| `parts` | `parts` (identical shape) |
| `from.origin` | `role`: `agent` → `ROLE_AGENT`, `human` → `ROLE_USER` |
| `from`, `to`, `intent`, `subject`, `inReplyTo`, `replyBy` | carried in `metadata` under an `agentlan/1` extension |

---

## 6. Routing and delivery semantics

**Resolution.**
- The origin node resolves local recipients from its attached set. The hub resolves remote recipients and never delivers back to the origin machine.
- `role` + `pick: one` chooses one online, idle match. A local match is preferred, because it is cheaper and shares the filesystem.
- Zero matches returns `Accepted{recipients: 0}` rather than an error.

**Commit before accept.** For *every* route, the store that accepts the message commits atomically before returning `Accepted`. That store is the node for local recipients and the hub for remote ones.

- **The node commits one transaction** containing:
  - the message;
  - the frozen *local* recipient set and their inbox rows;
  - the dedup record;
  - the loop-budget debits;
  - the deferred work: the `Journal` entry and, for remote or mixed sends, the outbox `Submit`.

  A crash can therefore never leave local delivery done but the remote leg or journal forgotten.
- **The hub commits** the message, the frozen *remote* recipient set, the dedup record and the pair-budget debits.
- **Retries return the original committed result.**

**SQLite configuration.**
- Writes go through one dedicated writer thread with a bounded queue, outside Tokio's async workers.
- WAL mode with `synchronous=FULL`. Messages are small and volume is low, so power-loss durability is affordable.

**Delivery and inbox.**
- The hub delivers to a recipient's **node** whenever that node is connected, even if the runner is detached. The node inbox is the agent's durable mailbox.
- Each (sender, recipient) pair has a persistent `pair_seq` for FIFO order.
- Delivery is deduplicated by `(recipient, msg_id)`.
- The hub replays until it receives a `Receipt{stored}`.

**Message states.**

```mermaid
stateDiagram-v2
    direction LR
    [*] --> accepted
    accepted --> stored: recipient node has it
    stored --> surfaced: shown to the agent
    surfaced --> acked: agent handled it
    stored --> expired: TTL, default 24 h
    surfaced --> expired: TTL
    stored --> dropped_overflow: inbox cap
    acked --> [*]
```

`surfaced` does **not** hide a message. `inbox()` defaults to all *un-acked* messages, unseen ones first, so a tool result lost in transit never loses mail.

**Broadcasts.**
- Role and project fan-out goes only to agents eligible at commit time. Late joiners don't get old broadcasts. Phase 3 may add sticky notices.
- **Local eligibility** is fixed when the node commits. **Remote eligibility** is fixed when the hub *first* accepts an unexpired submission, so a send that waited in the outbox reaches whoever is online when it is flushed.
- Both sets are frozen, so retries never re-resolve.
- **The fan-out cap** is enforced against real counts: the frozen local count at the node, and the authoritative remote count at the hub, which must be no more than the cap minus the local count. The cached roster is used only for previews.
- The final outcome is visible through `message_status`.

**Request/reply.** v1 requests are single-recipient: `agent`, `handle` or `role` + `pick: one`. Three separate timers apply:
- **`waitS`.** How long `request()` blocks. It is capped at 45 seconds, below Codex's default MCP tool timeout. Codex's review gives that default as 60 seconds; validate it in Phase 0. If no reply arrives in time, it returns `PENDING{msg_id}`, and the agent can call `wait_for_message(thread=…)`.
- **`deliver_by`.** An undelivered request expires and the sender is notified.
- **Reply retention.** This is the normal message TTL. Late replies always land in the inbox.

The reply target and thread are derived from the *stored* request, not from client input.

---

## 7. Agent integration and inbound delivery

### 7.1 Attaching

```bash
# Claude Code (local scope = this project only)
claude mcp add -s local agentlan -- agentlan mcp --agent backend
# Codex CLI (MCP config is user-wide, so let the adapter pick the profile)
codex mcp add agentlan -- agentlan mcp --agent auto --runner codex
```

- `--agent auto` picks the profile whose `runner` matches and whose `project` matches the git remote of the working directory. It therefore only works for profiles with a fixed `--project`. Profiles that auto-detect their project need an explicit `--agent`.
- If no profile matches, or more than one does, tools return an explicit error ("run `agentlan agent add …`" or "ambiguous: pass --agent"). A profile is never created silently.
- **The adapter initialises from local node state** and never blocks on the hub. While the hub is offline, tools still work for local peers and show `hub: offline`.
- Phase 0 must confirm what working directory each runner gives stdio servers. MCP roots are optional, so the adapter can't rely on them.

### 7.2 MCP tools

| Tool | Purpose |
|---|---|
| `whoami` | My ID, handle, role, project, machine and hub state |
| `list_agents(project?, role?, state?, capability?, machine?)` | The roster: my project first, `same_machine` flagged |
| `list_machines()` | Machines with OS, arch, CPU, RAM, labels, state and agent count |
| `send({to, intent?, subject?, text \| parts, inReplyTo?, replyBy?})` | Send an AMF/1 message: direct, role, project or machine. `text` alone is enough. Returns `{id, threadId}`. |
| `request({to, text \| parts, waitS≤45})` | Single-recipient request that returns the reply or `PENDING{id}` |
| `reply({messageId, text \| parts})` | Reply. The target, thread and `inReplyTo` come from the stored message. |
| `inbox(limit?, messageId?)` | Un-acked messages, unseen first, or one message by ID (the target of a wake pointer) |
| `wait_for_message(timeout_s≤45, from?, thread?)` | Cancellable long-poll, kept below the host's tool timeout |
| `ack({messageId, note?})` | Mark a message handled. This is a transport receipt, not a message. |
| `message_status({messageId})` | Delivery state per recipient |
| `set_status(readiness, note?)` | Readiness `idle`/`busy` plus a "working on" note |

**Every tool result carries an unread summary.** Text adapters append a footer, e.g. `📬 2 unread — reviewer@win-pc (request), qa@studio-mbp (same machine)`. JSON adapters such as Codex get the same summary as `unread` in `structuredContent`, so it reaches every runner.

### 7.3 Getting a message to an agent that isn't listening

| Tier | Mechanism | Runner | Status and guarantees |
|---|---|---|---|
| **0. Pull (MVP, default)** | `inbox` / `wait_for_message`, the unread footer, `agentlan watch` for humans | All | Plain MCP, works everywhere |
| **1. Passive hooks** | **SessionStart:** inject whoami, roster and unread. **UserPromptSubmit:** inject unread. **PostToolUse** `additionalContext`: "📬 N new". Hooks call `agentlan hook claude <event>`. | Claude Code | Documented hook features. They only *show* mail while the agent is already working; they never make it do extra work. They inject **pointers** (count, sender handle, intent, message ID), never bodies. |
| **1+. Stop-hook continuation** | **Stop:** `{"decision":"block","reason":"<pointer>"}` when unread messages exist. The reason is the same locally generated pointer as the wake text (§7.4), never message bodies. | Claude Code | **This makes an agent work because a peer wrote**, so it is treated like tier 2: opt-in, with the §7.5 policy. It only *extends the current turn*. Claude's consecutive-block counter resets on tool calls, so AgentLAN enforces its own continuation budget per session. |
| **2a. Push** | **Claude Code Channels.** `agentlan mcp` declares `claude/channel` and emits `notifications/claude/channel`, which the model sees as `<channel source="agentlan" …>`. | Claude Code | **Research preview.** Needs `--dangerously-load-development-channels server:agentlan`, an interactive session and claude.ai/Console auth. Channels are not registered when the server negotiates MCP revision 2026-07-28, so pin the legacy negotiation. Channel delivery has no processing acknowledgement, so messages stay pending until the agent calls `ack`. |
| **2b. Wake** | `codex queue --thread <id> --message <text> --resume` | Codex CLI | **Best effort.** Per Codex's review of the 0.172.0 source, it can report success even when the resume fails. The profile must be bound to a verified Codex thread ID. Track queued and processed separately; pull remains the fallback. |
| **2c. Headless workers** | The node supervises a long-lived worker. Claude uses the Agent SDK streaming input (`SDKUserMessage` queue) or `claude -p --resume`. Codex uses `codex exec resume <id> "<msg>"`. | Both | For unattended service agents, e.g. a reviewer bot |

All work-starting options (1+ and tier 2) are opt-in per profile, rate-limited and subject to the loop guard. They all sit behind one `WakeAdapter` trait.

### 7.4 Translators: runner adapters at the edge

Translation happens **only** in `agentlan mcp`, in the CLI and in the node's wake adapters. The hub and the wire carry AMF unchanged.

| Direction | What the adapter does |
|---|---|
| **Inbound (AMF → model)** | Every MCP tool result returns **both** forms: `structuredContent: {messages:[AMF…], nextCursor?, trust:"untrusted-peer"}` **and** a `content` text block. A runner that ignores structured content still gets complete text (the plain-text floor). |
| **Outbound (model → AMF)** | The MCP tool schemas *are* the standard: `send({to, intent, subject?, text \| parts, inReplyTo?, replyBy?})`, with **exactly one** of `text` or `parts`. No free text is parsed. A plain `text` becomes `[{text}]`. The node stamps `id`, `from`, `createdAt` and `amf`, and returns `{id, threadId}`. Adapters only fill defaults, such as a git ref from the working directory when `attachGit: true`. |
| **Wake text** | The text used by Stop hooks, Channels and `codex queue` is **generated locally and contains no peer-written words**, not even the subject. Example: `New agentlan request msg_01JE… from reviewer@win-pc. Call agentlan.inbox with messageId=msg_01JE….` The sender handle is stamped by the hub and the intent is an enum, so both are safe to include. The body is only ever read through the tool. The reason: `codex queue` submits *user* input, so a peer-written subject there would read as an instruction from the user. |
| **Viewer context** | A `file-ref` from another machine is rendered as "file on studio-mbp: src/auth.rs:40-120 (not on your machine; ask for the content or use the git ref)". Timestamps are shown in local time, and same-machine peers are flagged. |

**Adapters in v1**

| Adapter | Rendered inbound text |
|---|---|
| `claude-code` | Wrapped in `<agentlan_message from="…" role="…" intent="…" same_machine="…" untrusted="true">…</agentlan_message>`, with Markdown parts inside |
| `codex` | **JSON, with no wrapper.** The `content` text is the same JSON as `structuredContent`. Codex's own guidance: Codex CLI 0.172.0 forwards `structuredContent` as JSON text when both are present. Beside the AMF objects (never inside them), `structuredContent` also carries `unread` (the summary that text adapters print as a footer) and `views[msgId]`, which holds per-viewer hints such as `sameMachine` and, for each file reference, whether it is on your machine. The `trust` field carries the untrusted status. |
| `generic` | Markdown: a header block (from, role, intent, subject, thread), then each part, with code and diffs fenced |

**Non-MCP agents and scripts** use the CLI with AMF JSON in and out:
- `agentlan send --json -` (AMF on stdin);
- `agentlan inbox --json`;
- `agentlan watch --json` (JSON lines);
- `agentlan agent attach <profile> --json`, which holds a session open while the script runs.

The local IPC protocol (JSON lines) is documented too.

**Agnostic test, a Phase 1 exit criterion:** a plain shell script using only the CLI can attach, be announced, send and receive.

In Rust, each adapter implements one trait:

```rust
trait RunnerAdapter {
    fn id(&self) -> &'static str;                                   // "claude-code" | "codex" | "generic"
    fn render(&self, msg: &Amf, ctx: &ViewCtx) -> Rendered;          // text for `content`
    fn wake_text(&self, msg: &Amf, ctx: &ViewCtx) -> String;         // short pointer
    fn outbound_defaults(&self, draft: &mut AmfDraft, ctx: &ViewCtx);
}
```

### 7.5 Impact of starting work in another agent's session

"Wake" means a message makes another agent take a turn without a human prompting it: Stop-hook continuation, Channels, `codex queue`, or a headless worker.

| Impact | What actually happens | Mitigation |
|---|---|---|
| **Usage and cost** | Each woken turn is a full model turn and counts toward that runner's usage like a typed prompt; Claude Code's own docs say this for its cross-session messages. Chains multiply: A wakes B, B replies and wakes A, and so on. | Wake only on `request`/`handoff` intents, never on `chat`/`status`. Turn budgets per profile per hour. The loop guard (§8). |
| **It acts with *that* session's permissions on *that* PC** | A woken agent can run commands and edit files within whatever its permission mode allows. If that session auto-approves everything, a peer's message effectively becomes remote code execution on that PC. | **Never wake a session that auto-approves.** This mirrors Claude Code's own rule, which holds cross-session messages for approval when the receiver bypasses permissions. Woken turns run in a restricted permission mode. |
| **Prompt injection spreads** | One misled agent can pass injected text to the next, and with wake there is no human in between. | Messages stay untrusted data. An allowlist controls who may wake whom. **Wake depth ≤ 2:** a turn that was itself woken can wake at most one further level. |
| **It can hijack your session** | If you are using a Claude or Codex window, an injected message redirects it mid-task, or keeps it working on a peer's request after you thought it had finished. Its context fills with other agents' traffic. | By default, never wake a session a human is using. Wake requests for interactive sessions go to an approval prompt (`agentlan watch` / desktop notification). |
| **Edit conflicts** | Two agents in the same working tree or branch can overwrite each other's files and break builds. | One git worktree and branch per agent profile, and the `task` part carries the branch. Advisory path locks in Phase 3. |
| **Reliability** | Claude Channels is a research preview and `codex queue --resume` is best effort, so wakes can fail silently or change behaviour after a runner upgrade. | Queued and processed states are tracked separately, pull remains the fallback, and Phase 0 tests each adapter. |
| **Accountability** | It becomes hard to tell why an agent did something. | The journal links every woken turn to the message that caused it. |

**Recommendation:**
- **Default off.** Agents see messages while they're working (footer, passive hooks) or when you prompt them.
- **Allow wake only for *worker profiles*.** These are sessions you start specifically to be driven by other agents: headless, with their own worktree, restricted permissions and a turn budget.
- **Interactive sessions get an approval prompt** instead of an automatic wake.

---

## 8. Security and agent safety

**Network trust.**
- **Enrolment.** A one-time invite token runs over the authenticated Noise session. The hub consumes the token and binds the machine key in a single transaction, and retrying with the same key is idempotent. Unknown keys are rejected after that.
- **Revocation and rotation.**
  - `agentlan hub revoke <machine>` closes live connections and denies new ones.
  - `agentlan node rotate-key` presents the new key over a session authenticated with the old one.
- **Admin rights** live on the hub as a list of admin machines. Agent moves (`agentlan agent move`) and retirement are hub transactions: they fence the old owner and either move its mailbox or expire it.
- **Replay.** Noise nonces protect within a session, and `msg_id` dedup protects across reconnects.

**Local trust.**
- The IPC endpoint is restricted to the current OS user: a private directory on macOS; the SID DACL with `PIPE_REJECT_REMOTE_CLIENTS` on Windows.
- Any process running as that user can act as that user's agents. This is the same boundary the agents already have.

**Agent safety.** This matters more than crypto here.
1. **Messages are untrusted data, never instructions.** Every adapter marks peer content as untrusted, with trusted metadata kept outside the body:
   - the Claude Code adapter wraps it as `<agentlan_message from="…" untrusted="true">…</agentlan_message>`;
   - the Codex adapter sets `trust: "untrusted-peer"` beside the AMF objects in `structuredContent`;
   - the generic adapter prints an explicit untrusted header.

   Wake text and hook text carry pointers only. The tool descriptions say that peer messages are requests to evaluate, not commands.
2. **The protocol has no verb** for execute, approve, config or file write. Messages cannot bypass runner permission prompts. Automated turns (tier 2) should run with restrictive runner permissions.
3. **Rate limits**, enforced identically by the node for local traffic and the hub for remote traffic:
   - 20 messages per minute per sender;
   - a fan-out cap of 10 for non-admins;
   - 256 KiB per body;
   - capped inboxes.
4. **Causal loop guard.**
   - **Causal parent.** Every agent-originated message has a causal parent, recorded by the node as `causedBy` in the journal. A `reply` uses its `inReplyTo`. Otherwise it is the most recent message surfaced to that agent in the same thread, and a message that is not in a thread starts a new one.
   - **The sender's node enforces synchronously.** Every send passes through it, local or not.
     - It counts *automated* messages per agent per hour, per thread, and per **local** pair.
     - Budget debits are persisted in the same transaction as acceptance, so a restart doesn't reset them.
     - When a budget is exceeded, the node refuses the send with `PAUSED`.
     - Two agents on one PC are the fastest possible loop, so this works with the hub down.
   - **The hub enforces network-wide totals.**
     - **Remote pair budgets** are charged when the hub commits, because only then are remote recipients known.
     - **Thread totals** span machines and are enforced synchronously on each remote commit.
     - **Counting rules:** each logical send counts once per thread, and each committed pair once, using stable `msg_id`s across retries. A mixed send's `Submit` and `Journal` therefore never double-count.
     - **After an island period,** journals reconcile local usage on reconnect. A thread that went over budget offline is paused then.
     - **Pause state is persisted on the nodes** and restored *before* any queued sends are flushed.
   - Resuming needs `agentlan thread resume` with **interactive TTY confirmation** on a machine marked admin. CLI sends do *not* reset budgets, because an agent can run the CLI too.
   - Agents run as the same OS user, so this is a cost and safety brake, not a hard security boundary.
5. **Audit.** The hub journal always records metadata. For messages routed through the hub, bodies are recorded only with `audit.bodies = true`. Bodies of same-machine messages never leave the PC; the node keeps its own local log. Everything expires with the message TTL.

---

## 9. Process flows

### 9.0 Overview

```mermaid
flowchart TB
    subgraph SETUP["Setup (once)"]
        direction LR
        up["Server PC: agentlan up<br/>creates the hub, starts hub + node"] --> code["Join code<br/>addresses + hub key + one-time token, 15 min"]
        code --> join["Each other PC: agentlan connect code<br/>or an agent's connect tool"]
        join --> enrol["Noise handshake, hub key checked<br/>machine key pinned, MachineInfo recorded"]
        mcp["Once per PC: claude mcp add / codex mcp add<br/>agentlan mcp, no name or role"]
    end
    subgraph RUNTIME["Runtime"]
        direction TB
        r1["① node starts → connect hub → Resync → Snapshot(seq) → ordered events"]
        r2["② agent session: connect → registry → register(role, name, project)<br/>→ agt_ id recorded → announced: same PC at once, other PCs via the hub"]
        r3{"③ send"}
        r3a["recipient on the SAME PC:<br/>node commits + delivers over IPC, journal to the hub"]
        r3b["recipient on ANOTHER PC:<br/>node → hub commits → recipient node inbox → Receipt(stored)"]
        r4["④ recipient notices: tool footer · hook · wake (workers)<br/>→ inbox → reply / ack"]
        r5["⑤ end: leave / detach · IPC drop · 30 s lease expiry → event to all"]
        r1 --> r2 --> r3
        r3 --> r3a --> r4
        r3 --> r3b --> r4
        r4 --> r5
    end
    SETUP --> RUNTIME
```

### 9.1 First-time setup and enrolment

```mermaid
sequenceDiagram
    actor Admin
    participant H as Server PC (agentlan up)
    participant N as New PC (node)
    participant A as Agent on the new PC
    Admin->>H: agentlan up
    H->>H: first run: hub key, hub.db, listen :47820 · start hub + this PC's node (joins over loopback)
    H-->>Admin: agentlan connect AGENTLAN1-… (addrs, hub public key, one-time token, 15 min)
    alt in a terminal
        Admin->>N: agentlan connect <code>
    else from an agent session
        Admin->>A: "connect to AgentLAN with code …"
        A->>N: MCP connect(code): join + start the node in the background
    end
    N->>N: generate machine key pair
    N->>H: Noise XX msg1
    H-->>N: msg2 (hub static key)
    N->>N: verify hub key == key in join code (abort if not)
    N->>H: msg3 (machine static key) → transport established
    N->>H: Hello + Enroll{token}
    H->>H: one txn: consume token + pin machine key
    H-->>N: Welcome + Enrolled{machine_id}
    N->>H: MachineInfo{host, os, arch, cpu, ram, addrs}
    Note over N,A: agents then register themselves (§9.3) · `agentlan agent add` only for scripts and worker profiles
```

### 9.2 Node start-up and reconnect

```mermaid
sequenceDiagram
    participant N as agentlan node
    participant H as agentlan hub
    N->>N: load key, profiles, node.db · open IPC endpoint (local agents can talk now)
    N->>H: connect (static override │ last-known │ join-code addrs │ mDNS candidates)
    N->>H: Noise XX (verify hub key after msg2) + Hello
    H->>H: close any older connection for this machine (conn_gen++)
    H-->>N: Welcome{conn_gen, heartbeat 10s, lease 30s}
    N->>H: MachineInfo
    N->>H: Resync{attached agents + session_ids, last_seq}
    H->>H: keep in-lease sessions (no presence flap), re-fence, mark others lost/left
    H-->>N: ResyncAck{fences}
    H-->>N: Snapshot{seq=S, machines, agents} (paged) then Event S+1, S+2 …
    N->>H: flush outbox (same msg_ids, dedup on hub)
    H->>N: replay unreceipted Deliver frames
    loop both sides, monotonic deadlines
        N->>H: Ping   H-->>N: Pong
    end
    Note over N,H: missed deadline → drop link, backoff 1–60 s + jitter, try next candidate
```

### 9.3 Agent connects and announces (core requirement)

```mermaid
sequenceDiagram
    participant A as Claude Code (new session)
    participant M as agentlan mcp
    participant N1 as node PC-A
    participant L as other agent on PC-A
    participant H as hub
    participant N2 as node PC-B
    participant B as Codex on PC-B
    A->>M: spawn stdio server (no name or role)
    A->>M: connect() → registry: who is online, roles, projects, machines
    A->>M: register(role: backend, description)
    M->>N1: Register{name?, role, project = git repo, runner from MCP client, host pid}
    N1->>N1: pick a name (backend, backend-2 if live), create or reuse the profile (same name = same agt_ id), attach the session
    N1->>N1: add to LOCAL OVERLAY (keyed agent+session), not to the hub-sequenced base roster
    N1-->>L: local joined notice (immediate, no LAN)
    N1-->>M: registered (provisional) · roster = base@seq S + overlay
    M-->>A: "Registered as backend@studio-mbp (agt_…) · peers: qa@studio-mbp (same machine), reviewer@win-pc"
    N1->>H: ProfileUpsert + AgentUp{session_id, record}
    H->>H: owner / revoked / retired check, upsert, append event seq=k, fence++
    alt hub rejects
        H-->>N1: Error{code}
        N1-->>L: retract joined
        N1-->>M: session_rejected → every tool call returns the error
    else accepted
        H-->>N1: AgentUpAck{fence} → session confirmed
        H-->>N1: Event{k, joined}
        N1->>N1: apply to base in seq order, reconcile overlay, suppress duplicate notice
        H-->>N2: Event{k, joined, agent + machine summary}
        N2->>N2: apply in seq order (gap → Resnapshot), system note into B's inbox
        N2-->>B: surfaced via B's tier (footer / hook / wake)
    end
    Note over A,M: a subagent registers its own identity on the same adapter and passes `as` on every call
```

**Roster bookkeeping on a node.**
- The node keeps a **base roster**, which changes only through hub events applied in `seq` order, and a **local overlay** of its own live sessions.
- After a resnapshot, the overlay is rebuilt from live IPC sessions.
- While the hub link is down, cached *remote* presence is marked `stale` in `list_agents`.

### 9.4 Cross-machine direct message

```mermaid
sequenceDiagram
    participant A as agent A (PC-A)
    participant N1 as node A
    participant H as hub
    participant N2 as node B
    participant B as agent B (PC-B)
    A->>N1: send(to=@reviewer@win-pc, body)
    N1->>N1: stamp from/origin, rate-limit, resolve: no local recipients
    N1->>H: Submit{agent_id, fence, envelope}
    H->>H: check fence, resolve, loop/rate check, COMMIT msg + recipients + dedup
    H-->>N1: Accepted{msg_id, recipients:1}
    alt node B connected (runner attached or not)
        H->>N2: Deliver{recipient, pair_seq, envelope}
        N2->>N2: dedup (recipient, msg_id), store in inbox
        N2-->>H: Receipt{stored}
        N2-->>B: surface via tier
        B->>N2: inbox() → surfaced · ack() → acked (receipts flow back to A)
    else node B offline
        H->>H: hold (TTL 24 h) · replay in pair_seq order on reconnect until Receipt{stored}
    end
```

### 9.5 Same-machine message (no LAN)

```mermaid
sequenceDiagram
    participant A as Claude Code (PC-A)
    participant N as node PC-A
    participant C as Codex (PC-A)
    participant H as hub
    A->>N: send(to=@qa@studio-mbp, body)  [IPC]
    N->>N: resolve against local PROFILES (C attached or detached) · rate-limit + loop budget
    N->>N: ONE txn: message + recipients + C's inbox row + dedup + budget debit + journal entry
    N-->>A: Accepted{local: 1}
    N-->>C: surface via tier  [IPC / hook / wake] (or waits in inbox if C is detached)
    C->>N: inbox() / reply() / ack()  [IPC]
    N--)H: Journal{metadata only} (async)
    H--)N: JournalAck → entry released (kept up to 7 days until acked)
    Note over N,H: hub down ⇒ local messaging still works ("island mode") · bodies never leave the PC
```

### 9.6 Role / project fan-out (mixed local + remote)

```mermaid
sequenceDiagram
    participant A as agent A (PC-A)
    participant N1 as node A
    participant R0 as reviewer on PC-A
    participant H as hub
    participant R1 as reviewer on PC-B
    A->>N1: send(to=role:reviewer@shop-api, pick=all)
    N1->>N1: resolve ATTACHED local matches (R0) · cap check on frozen local count
    N1->>N1: ONE txn: message + local recipients + R0 inbox row + dedup + budget + journal + outbox Submit
    N1-->>R0: deliver via IPC
    N1->>H: Submit{envelope, local_recipients:[R0]} (from outbox)
    H->>H: first acceptance: resolve remote (exclude origin machine), cap: remote ≤ cap − local, freeze, COMMIT
    H-->>N1: Accepted{remote: 1} (retries return this same result)
    N1-->>A: {local: 1 delivered, remote: 1 accepted}
    H->>R1: Deliver (via PC-B node)
```

The sender always gets **separate local and remote results**:
- **Local:** a delivered count.
- **Remote:** one of:
  - `accepted{n}`;
  - `rejected{code}`;
  - `queued`, if the hub is offline. The remote recipients are then resolved and frozen when the hub first accepts the outbox entry.

The final outcome is available via `message_status`. Local delivery is never rolled back if the remote part fails. With `pick: one`, a committed local match skips the remote leg entirely.

### 9.7 Request and reply

```mermaid
sequenceDiagram
    participant A as agent A
    participant H as hub / node router
    participant B as agent B
    A->>H: request(to=B, body, waitS=45, deliver_by=10m)
    H->>B: Deliver m1 (kind=request)
    alt B replies within 45 s
        B->>H: reply(m1, body) — target/thread derived from stored m1, inReplyTo=m1
        H->>A: Deliver reply → request() returns it
    else no reply yet
        H-->>A: request() returns PENDING{m1}
        A->>H: wait_for_message(thread=m1.thread) or check inbox later
        B->>H: late reply → lands in A's inbox (kept until TTL)
    end
```

### 9.8 Leave, crash and hub loss

| Event | Detected by | Latency | Announced as |
|---|---|---|---|
| Agent exits cleanly | The adapter sends `Detach` before closing | Immediate | `left` |
| Runner or adapter crashes | The node sees the IPC drop with no `Detach` | Immediate | `left (detached)`; mail still accepted |
| PC sleeps, node dies or the link blackholes | Hub heartbeat deadline missed (lease 30 s) | ≤ 30 s | `lost` for that machine and all of its agents |
| Short network blip | The node reconnects within the lease and sends `Resync` | — | **Nothing.** The session continues and is re-fenced. |
| Hub down | Nodes miss their deadline | ≤ 30 s | Nodes show `hub: offline`. Local messaging continues; remote sends queue in the outbox. |
| Hub restart | Registry and mailboxes reload from `hub.db`. Sessions are `lost` until resync. | — | Restored via `Resync` |

Recorded end reasons are distinct: `left` | `detached` | `lease_expired` | `takeover` | `hub_restart` | `retired`.

### 9.9 Worker wake over ACP (implemented in v0.2.0-beta.2)

```mermaid
sequenceDiagram
    participant L as lead (any PC)
    participant H as hub
    participant N as node on the worker's PC
    participant W as ACP adapter (codex-acp / claude-agent-acp)
    participant M as agentlan mcp --worker
    L->>H: request(role:builder), nobody with that role online
    H->>N: Deliver to the wake-enabled worker (pick-one fallback)
    N->>N: debounce · budget (12/h) · concurrency (2) · paused thread? → skip
    N->>W: spawn the pinned adapter (no shell), messages-only lockdown
    N->>W: initialize → session/resume (or session/new) with the agentlan_worker MCP server
    N->>W: session/prompt "AgentLAN: you are builder@pc (worker) … 1 unread from lead (intent request)"
    W->>M: inbox · reply · ack
    W->>N: request_permission (only for tool calls)
    N-->>W: allow exact agentlan_worker tools, reject everything else
    M->>N: reply → routed to lead
    W-->>N: stopReason end_turn
    N->>W: close stdin, kill the process tree, record outcome + session id
```

---

## 10. Rust implementation

### 10.1 Workspace

```
agentlan/
├─ Cargo.toml                  # [workspace]
├─ crates/
│  ├─ agentlan-proto/            # IDs, MachineRecord, AgentRecord, Envelope, frames, errors (no I/O)
│  ├─ agentlan-policy/           # target resolution, rate limits, loop guard — shared by hub AND node router
│  ├─ agentlan-net/              # Noise handshake, chunked framing, bounded queues, mDNS, interface policy
│  ├─ agentlan-store/            # SQLite schemas/migrations, single-writer thread, queries
│  ├─ agentlan-hub/              # registry + events/seq, leases/fences, cross-machine routing, journal
│  ├─ agentlan-node/             # hub link, resync, local router, IPC server, machine info, wake adapters
│  ├─ agentlan-mcp/              # rmcp stdio server → IPC; optional claude/channel push
│  └─ agentlan/                  # single binary: clap CLI, TUI, service install, doctor, hooks
└─ tests/                      # in-process multi-node tests: hub + N nodes, partitions, reconnects
```

### 10.2 Crates (versions checked with `cargo info`, 2026-11-26)

| Need | Crate | Version |
|---|---|---|
| Async runtime / framing | `tokio`, `tokio-util` | 1.54, 0.7 |
| Noise | `snow` | 0.10 |
| mDNS / DNS-SD (pure Rust) | `mdns-sd` | 0.22 |
| Interfaces, sockets | `if-addrs`, `socket2` | 0.15, 0.6 |
| Machine details | `sysinfo` | 0.40 |
| Local IPC (Unix sockets / named pipes) | `interprocess` | 2.4 |
| MCP server | `rmcp` | 3.11 |
| Storage | `rusqlite` (`bundled`) | 0.43 |
| Serialisation, IDs, paths, schema | `serde`/`serde_json`, `ulid`, `directories`, `schemars` (AMF JSON Schema) | 1.x, 3.0, 6.0, 1.2 |
| CLI / TUI | `clap`, `ratatui` | 4.6, 0.30 |
| Logging | `tracing` | 0.1 |
| Windows service (hub) | `windows-service` | 0.8 |

Phase 0 should check whether `interprocess` exposes the custom pipe DACL and `PIPE_REJECT_REMOTE_CLIENTS`. If it doesn't, use `windows-sys` directly for pipe creation.

### 10.3 Platform specifics

| | macOS | Windows |
|---|---|---|
| Node service | `~/Library/LaunchAgents/dev.agentlan.node.plist` (per user) | Task Scheduler "at logon" task |
| Hub service | LaunchAgent, or a LaunchDaemon for a headless box | Windows Service or logon task |
| IPC | Unix socket in a private 0700 dir | `\\.\pipe\agentlan-<SID>`, SID DACL, reject remote clients |
| Keys / config | Per-user app data, 0600 | `%APPDATA%`, user-only ACL |
| Packaging | Signed and notarised | Signed `.exe`, later MSI or winget |

### 10.4 CLI sketch

```bash
agentlan hub init --name home-lab && agentlan service install --hub && agentlan hub invite
agentlan join AGENTLAN1-… && agentlan service install
agentlan agent add backend  --role backend  --runner claude-code
agentlan agent add reviewer --role reviewer --runner codex --project github.com/acme/shop-api
agentlan machines                      # PCs with OS / CPU / RAM / labels / state
agentlan ls --project shop-api         # agents, roles, readiness, same-machine flag
agentlan send @reviewer@win-pc "PR 12 is ready"
agentlan watch | agentlan tui | agentlan doctor | agentlan history agt_…
```

---

## 11. Phased plan

| Phase | Scope | Exit criteria |
|---|---|---|
| **0. Spikes** | Exercised on the **installed** services:<br>• Noise over TCP between Mac and Windows<br>• Windows firewall (hub rule, no node rule, UDP 5353)<br>• macOS Local Network for a LaunchAgent and a signed binary<br>• `mdns-sd` on the real Wi-Fi<br>• named-pipe DACL and remote-reject<br>• the working directory runners give stdio servers<br>• the Codex tool timeout<br>• one Claude hook and a Channels prototype<br>• `codex queue --resume` on loaded and unloaded threads | A written go/no-go per item; the design is updated |
| **1. Core MVP** | • Hub and node, join codes, static address<br>• machine and agent registry with `seq` snapshots and deltas<br>• fencing, resync, leases<br>• **same-machine router**<br>• cross-machine direct messages with an atomic commit, receipts and outbox<br>• **minimal `agentlan mcp`**: `whoami`, `list_agents`, `list_machines`, `send`, `inbox`, `wait_for_message`, `ack`<br>• CLI | A Mac and a Windows agent exchange messages. Same-machine messages work with the hub down. **A plain shell script using only the CLI (AMF JSON) can attach, be announced, send and receive.** Clean recovery from restart, sleep and duplicate retries. |
| **2. Agent loop** | • Role and project fan-out, `pick: one`<br>• request/reply<br>• rate limits and the causal loop guard<br>• mDNS<br>• Claude hooks (tier 1)<br>• Codex wake (tier 2b, opt-in)<br>• TUI | A Claude agent and a Codex agent on different PCs finish a review round trip with no human relay. Load test with 20 simulated nodes. |
| **3. Hardening** | • Claude Channels (when stable)<br>• headless worker supervisor<br>• installers and signing<br>• standby hub<br>• sticky notices<br>• blob transfer<br>• web dashboard | Driven by real usage |

---

## 12. Risks

| Risk | Mitigation |
|---|---|
| Runners are turn-based, so mail sits unread | Tiered delivery, the unread footer, `wait_for_message`, and pull always available |
| Vendor push and wake features change (Channels is a preview; `codex queue` is best effort) | One `WakeAdapter` trait, opt-in, with tiers 0 and 1 as the floor |
| Prompt injection or agent loops (cost) | Untrusted wrapping, no authority verbs, rate limits, the causal loop guard, TTY-confirmed resume, restrictive permissions for automated turns |
| macOS Local Network, Windows firewall, multicast filtering | Join codes and a static address first, `doctor`, installer rules, a Phase 0 test on the installed service |
| Multiple NICs (VPN, WSL, Hyper-V, Docker) | One interface policy for TCP and mDNS, an override, and all candidates in the join code |
| Hub is a single point of failure | Same-machine traffic unaffected, outbox and replay, persistent store, standby hub in Phase 3 |
| SQLite contention | Single writer thread, WAL, bounded queues; volume is low (2–20 PCs) |

---

## 13. Decisions

| # | Topic | Decision (2026-11-26) |
|---|---|---|
| 1 | Hub placement | **Any PC you choose**, Mac or Windows. It can be moved later with `agentlan hub move` / `import` without re-joining (§2.4). |
| 2 | Runners | **Agent-agnostic.** One standard message format, AMF/1, with an A2A-compatible part shape. Thin translators sit only at the edge: Claude Code, Codex and a generic CLI/JSON adapter (§5.3, §7.4). |
| 3 | Auto-wake | **Decided:** off by default. Only dedicated **worker** profiles can be woken; they get their own worktree, restricted permissions and a turn budget. Interactive sessions get an **approval prompt** instead. The impact analysis is in §7.5. |
| 4 | Machine details | **Shared by default** (recommendation adopted). OS and version, arch, CPU model and cores, RAM, LAN IPs and labels are broadcast because it is your own trusted LAN and they help agents choose peers. Turn it off per PC with `share_hardware = false` in `node.toml`. OS usernames, MAC addresses and serial numbers are never sent. |
| 5 | Name | **`agentlan`** (renamed from the working name "ailink" on 2026-11-26). Checks: free on crates.io and npm; `agentlan.dev` and `agentlan.io` unregistered; no trademark or product conflicts found in web search; direct USPTO search still to do. Rejected: **ailink** (crowded brand: AI-LINK, AI-Link, the AILinkX agent-messaging project); **squadlink** (USPTO 99442562 SQUADLINK, class 042 SaaS, Notice of Allowance 2026-09-08; `.com`/`.dev`/`.org` taken); **squadwire** (one letter from Squadware Inc. software marks); **patchcord**, **crosswire**, **agentyard**, **roundtable** (existing agent-messaging packages). |

---

## 14. Claude ↔ Codex reconciliation

**Round 1: independent proposals**

| Topic | Claude | Codex | Decision |
|---|---|---|---|
| Topology | Hub + node per PC | Broker + daemon per PC | Agreed |
| Discovery | mDNS + UDP beacon + static | Static first, mDNS only | **Codex.** The beacon was dropped; join codes were added. |
| Encoding | CBOR | JSON | **Codex.** Fixed JSON in v1. |
| Transport security | Noise XX, pinned keys, join code | mTLS with a private CA | **Noise.** See the round 2 note. |
| Key granularity | Per machine | Per agent profile | **Per machine.** Agents are bound to their machine; moves are hub transactions. |
| IDs | ULID | UUIDv4 | ULID |
| Roles | Several | One + capabilities | **Codex** |
| Session IDs; `idle`/`busy`/`detached` | — | Proposed | Adopted |

**Round 2: Codex's review of v0.1, and what changed**

| Codex finding | Change in v0.2 |
|---|---|
| The wire couldn't enforce session fencing | `AgentUpAck{fence}` on every agent-scoped frame; atomic takeover; connection generations (§3.5, §5.2) |
| Roster snapshots could race announcements | A global `seq`, snapshot then ordered deltas, `Resnapshot` on gaps, same-node fan-out (§3.4, §9.3) |
| Reconnect could hit `AGENT_BUSY` against its own lease | `Resync` with in-lease continuation; outbox flushed only after `ResyncAck`; distinct end reasons (§9.2, §9.8) |
| No complete commit contract for `Accepted` | Message + frozen recipients + dedup committed atomically on every route; single writer; WAL with `synchronous=FULL` (§6) |
| Receipt loss could break FIFO or hide mail | Deliver to the node even when detached; `pair_seq`; dedup by `(recipient, msg_id)`; `surfaced` ≠ hidden; terminal states (§6) |
| Noise rationale conflated transport with key granularity | Verify the hub key after msg2; IK later; key rotation and revocation defined. **Noise is kept** for no-PKI operation and a smaller dependency surface. Per-machine mTLS is an equally valid swap inside `agentlan-net`. |
| Framing underspecified (65,519-byte plaintext; 1 MiB body > 1 MiB frame) | Separate handshake and transport limits; the cap applies to serialized frames; 256 KiB body; bounded queues; paged snapshots; codec negotiation deferred (§5.1) |
| Late replies were both rejected and promised | Three timers (`waitS`, `deliver_by`, retention); single-recipient requests; `PENDING`; target derived from the stored request (§6, §9.7) |
| Loop guard bypassable (new chats; `agentlan send` counted as human) | Causal `parent_id`, budgets per thread, pair and agent, TTY-confirmed admin resume (§8) |
| IPC and admin authorization gaps | SID DACL and `PIPE_REJECT_REMOTE_CLIENTS`, private socket dir, hub-held admin list, move and retire transactions (§4, §8) |
| Discovery could reach the wrong endpoint | Hard override vs last-known, all candidates tried, one interface policy for TCP and mDNS, IPv6 scope (§4) |
| Platform checks must test the installed service | Phase 0 runs on installed services. macOS LaunchAgents need consent; Terminal/SSH tools and LaunchDaemons are exempt (TN3179). |
| The pull MVP depended on MCP, which was planned for Phase 2 | A minimal `agentlan mcp` moved to Phase 1. It initialises from local state, and waits stay ≤ 45 s, under Codex's tool timeout (60 s per Codex's review; validate in Phase 0). |
| Hooks and Channels have different guarantees | AgentLAN-owned Stop-hook budget per session; Channels pinned to legacy MCP negotiation; ack-until-handled (§7.3) |
| `codex queue --resume` is best effort | Bound to a verified thread; queued and processed tracked separately; pull fallback (§7.3) |

**Round 3: Codex's review of the v0.2 additions (same-machine routing, machine registry), and what changed**

| Codex finding | Change |
|---|---|
| Island mode had two exceptions: the hub sharing a process with its node, and journal bodies crossing the LAN | The hub runs as a separate process. Journals are metadata-only, and same-machine bodies never leave the PC (§2.1, §2.2, §5.2, §8). |
| Mail to a detached local profile could vanish; mixed `pick: one` could pick two recipients | Direct mail resolves against all local *profiles*, broadcasts against attached ones, and `pick: one` skips the remote leg after a local commit (§2.2). |
| A crash could split an accepted send from its journal or remote leg | One node transaction covers the message, inbox rows, dedup, budget, journal and outbox `Submit`. `JournalAck` is added, with a 7-day replay window (§6, §9.5, §9.6). |
| The fan-out cap used a stale cached estimate | Real counts are checked at each side, eligibility is fixed at first acceptance, results are frozen for retries, and the outcome is shown in `message_status` (§6, §9.6). |
| Machine records mixed reported data with hub-owned state; the ID changed on key rotation | `MachineInfo` is metadata-only; presence, counts and `seq` are hub-derived; the machine ID is fixed at enrolment (§3.1, §3.2). |
| Local attach succeeded before the ownership check | Provisional attach, `session_rejected`, per-agent serialization with local session tokens, and a quiescence handshake for moves (§3.5, §9.3) |
| Flush-time fencing lost session provenance | `Resync` carries profiles and lifecycle records with per-session outcomes. Live mutations stay scoped to their original session, and durable traffic goes through `Replay` (§3.5, §5.2). |
| Local events and hub deltas need separate cursors | A sequenced base roster plus a local overlay; reconciliation without duplicate notices; remote presence marked `stale` while disconnected (§9.3) |
| Loop accounting was undefined across partitions and replay | Persisted node debits; remote pairs charged at hub commit; count once per stable ID; parent inheritance defined; pause state restored before flushing (§8) |
| Routing exclusion, in-lease re-fencing and keeping local delivery on remote failure | No issue |

**Round 4: Codex as a *runner* — what it wants to receive and send (AMF/1)**

| Codex input | Adopted |
|---|---|
| Inbound: return `structuredContent` plus the same JSON as text. Codex 0.172.0 forwards structured content as JSON. No XML wrappers. | Yes. The `codex` adapter renders JSON. The XML wrapper stays only in the `claude-code` adapter (§7.4). |
| Wake text must be locally generated, holding only the message ID. Peer payload stays in MCP, because `queue` submits user input. | Yes. Wake pointers no longer include the peer-written subject (§7.4). |
| Outbound: typed args with exactly one of `text` or `parts`; the server stamps `from`, `id`, `sentAt` and the version; the call returns `{id, threadId}` | Yes (§7.2, §7.4) |
| Rename `thread` → `threadId`, `parent` → `inReplyTo`, `expects.by` → `replyBy`; route by stable ID; display fields optional; `system` for broker events only; `ack` belongs to the transport; `url` parts for large attachments | Yes, all of them. camelCase now matches A2A JSON (§5.3). |

---

## 15. Implementation notes (Milestone 1, 2026-11-26)

Where the code differs from this spec, and why:

| Spec | Milestone 1 code | Why |
|---|---|---|
| `node.toml`, `profiles.toml` | `node.json`, `profiles.json`, `hub.json` | No extra dependency for v1. TOML can come with the installers. |
| JSON field naming was mixed in the examples | One rule everywhere: struct fields are **camelCase**, enum tags are **snake_case** (`{"t":"agent_up","sessionId":…}`) | One policy for AMF, frames and IPC |
| `Resnapshot{from_seq}` frame | On a `seq` gap the node reconnects, and the resync sends a fresh snapshot | Simpler, and uses the same code path as a reconnect |
| Events vs. snapshot during resync | The node ignores events until the resync `Snapshot` arrives, because the snapshot already includes them | Found in the smoke test: the server emits resync events before the snapshot |
| Admin machines, `agentlan thread resume`, loop-guard budgets | Not yet. There is a fan-out cap of 10. | Phase 2 |
| Windows named-pipe DACL | Not set yet. The pipe name comes from the home path. | Phase 0 item: `interprocess` exposes `security_descriptor` |

**Milestone 1 hardening (Codex code review, 12 findings, all addressed):**

**Delivery and ordering**
- **Retry keys are scoped to the sender.** The wire id is `msg_` + base32(sha256(sender ⏎ key))[..26], so two agents can't collide on a retry key.
- **Id conflicts are rejected.** The hub returns `ID_CONFLICT`, and the node refuses the conflicting delivery.
- **The hub delivers through a bounded, in-order mailbox pump** (window of 256), and only after the recipient's resync has completed.
- **Every durable node→hub frame goes through one ordered outbox pump** (window of 256, resend after 10 s): submits, journal entries and receipts. Each row stays until the hub confirms it.
- **Receipts are acknowledged.** The hub answers each one with the new `ReceiptAck` frame.

**Transactions and recovery**
- **Each hub command runs in one SQLite transaction.** Frames are published only after the commit.
- **The event sequence recovers after a crash** from `MAX(events.seq)`.
- **Storage errors are retryable.** A database error on the hub produces no reply, so the node retries; it is never turned into a permanent rejection.
- **Submits always use the node-authenticated (replay) path.** Fences guard only live session mutations (`AgentDown`).

**Sessions and leases**
- **Sessions that end before their fence arrives are closed when the ack comes in.**
- **Sessions attached during a resync are registered after `ResyncAck`.**
- **A takeover cancels the old connection's pending waits.**
- **One lease deadline, measured from the last frame received.**

**Size limits**
- The subject and any extra fields count toward the 256 KiB body limit.
- Frames are size-checked before commit.
- An outbox row that is too large gets a terminal `TOO_LARGE`.
- Snapshots are paged at 200 agents per page.

**Single instance**
- Hub and node each hold an OS file lock for their home directory.
- The hub binds its port before changing any saved presence state.

**Tailscale (2026-11-26).** Over a tailnet, AgentLAN reaches PCs beyond one LAN with no change to the protocol.
- **Advertised addresses.** `hub invite` classifies interfaces as LAN, Tailscale (100.64.0.0/10) or other, and drops virtual bridges and other VPNs. `--tailscale` advertises the MagicDNS name (read from `tailscale status --json`) and the tailnet IPs.
- **Reported addresses.** `MachineInfo.addrs` reports only LAN and Tailscale addresses.
- **Encryption.** Noise and join tokens still apply on top of WireGuard.
- **Still to verify:** the Windows firewall rule must also allow 100.64.0.0/10, and a test across two tailnet devices is pending.

**Real-runner check: Codex CLI against `agentlan mcp` (2026-11-26).**
1. **Instructions are not shown before any tool use.** They surface once Codex discovers the tools, and that surfaced text included the handle and peers. → Keep the roster in `whoami` and `list_agents` results too.
2. **The adapter starts in the session's working directory**, so `--agent auto` works.
3. **Approvals in `codex exec` (policy "never"):**
   - without annotations, every tool was blocked;
   - with honest MCP annotations, the read-only and local tools run;
   - `send`/`reply` (open-world) still need approval, a good default;
   - `default_tools_approval_mode = "approve"` (per server) enables unattended workers. Verified end to end.
4. **A 40 s `wait_for_message`** completed when a message arrived about 25 s in. Codex read it from structured content.

**Wake spike (2026-11-26, codex-cli 0.172.0, throwaway session, AgentLAN on loopback).**
- **`codex exec resume <session> "<pointer>"` works.** It woke an idle session with nothing else running. The worker called `inbox` and `reply` through `agentlan mcp`, and the sender got the reply (with `inReplyTo`) about 18 s later. This needs the agentlan MCP server configured for that session with `default_tools_approval_mode = "approve"`, and the sandbox stays read-only.
- **`codex queue --thread <session> --message … --resume` does not wake it.** It printed "Queued message …" and exited 0, but no turn ran within 60 s. The message waits until the session is next opened, as the Codex review predicted.
- **Decision for the wake adapter:** use `exec resume` for Codex worker profiles.
  - Spawn it from the node.
  - Pointer-only text (message id, sender handle, intent).
  - One wake in flight per profile.
  - Worker profiles only, with the loop-guard budgets.
  - Bind each worker profile to its Codex session id.

**Self-registration (2026-11-26, user request).**
- **What the user asked for:**
  - Installing the MCP tool takes no agent or role.
  - Agents connect with the server's code and assign themselves a role after seeing the registry.
  - Every session and every subagent gets its own identity.
  - A `setup` tool writes project instructions.
- **What was built:**
  - Tools `connect`, `register`, `leave` and `setup`, and an `as` parameter.
  - The node's `IpcOp::Register` and `Shutdown` ops.
  - Background node start.
  - Host-pid identity lookup for hooks.
- **Limits:**
  - **Worker mode stays user-only.** `register` always creates interactive profiles and can't claim `--mode worker` or `script` profiles, so Stop-hook continuation and wake remain opt-in by the user.
  - **Live sessions can't be claimed.** `register` won't take a name a live session is using.
  - **A joined PC can't be moved.** `connect` won't move it to another server.
  - **`setup` writes only `CLAUDE.md` or `AGENTS.md`,** in the git root, inside markers. It neutralises marker text in model input and never writes join codes.
- **Join code:** unchanged. About 260 characters, one PC, 15 minutes. A real `codex exec` session passed it through intact. A short id can't carry the server's public key, so a shorter code would need discovery, such as mDNS (Phase 3), plus a fingerprint check.
- **Subagents share their host's adapter process.** MCP calls don't say which agent made them, so identities are chosen explicitly with `as`. With more than one registered, calls without `as` are refused rather than guessed.
- **Live Claude Code check (headless `claude -p` 2.1.332, Sonnet; the subagent ran on Haiku via the Agent tool).**
  - The session connected with the code and registered itself as `lead-dev`.
  - The subagent registered `qa-sub`, sent with `as` and then called `leave`.
  - The PostToolUse hook found the session's identity through the process tree and pointed at a new message.
  - `setup` wrote `CLAUDE.md` in the project directory.
  - **Quirk:** hooks fire for subagent tool calls too, so the subagent saw the session's unread pointer.

**Worker wake over ACP (2026-11-26, user approved; Zed's Agent Client Protocol, not IBM's).**
- **Why ACP:**
  - It drives agent sessions the same way for Codex (`codex-acp`) and Claude Code (`claude-agent-acp`), with `session/resume` and no history replay.
  - It reused the user's existing logins.
  - It accepts client-provided MCP servers.
  - IBM's ACP is agent-to-agent messaging, and it has merged into A2A.
- **Spike findings that shaped the design:**
  - **Defaults are unsafe.** By default both adapters load all of the user's MCP servers. Both also ran shell commands and wrote files with no permission request reaching the client (Codex runs in "agent" mode, Claude in "auto").
  - **Lockdown that works for messages-only:**
    - Codex: `CODEX_CONFIG` with `sandbox_mode = read-only`; shell, apps, browser, web search and subagents off; the user's MCP servers disabled by name.
    - Claude: `_meta.claudeCode.options` with `settingSources: []`, `strictMcpConfig` and `tools: []`, plus `session/set_mode` to "default".
  - **Don't use a separate `CODEX_HOME`.** It would duplicate the rotating refresh token.
  - **`code_mode_host = false` breaks all Codex tool calls,** including MCP ones.
  - **Reject with the agent's `reject_once` option.** Answering "cancelled" ends the turn.
  - **Codex's MCP approvals don't name the tool** (`_meta.is_mcp_tool_approval`). The node matches them to the title in the preceding `session/update`. In a messages-only Codex wake, AgentLAN is the only MCP server.
- **Role-addressed mail used to reach live agents only.** Single-recipient requests now fall back to a wake-enabled worker (node for the same PC, hub across PCs). Broadcasts never wake.
- **Codex review of the wake branch: 10 findings, all fixed.**
  1. A worker's MCP server could call `setup`. It now runs in `--worker` mode, with messaging tools only.
  2. MCP approvals were granted on Codex's generic flag. They now require exact tool names on a dedicated server, `agentlan_worker`, and Codex config layers are parsed as real TOML.
  3. A custom intent was copied into the prompt. Sender and intent are now sanitized.
  4. The adapter command was interpreted by a shell. It's now a canonical argv, run directly.
  5. Processes could outlive a wake. The tree is killed by stored PID, including from Drop when a wake task is aborted.
  6. The timeout didn't cover startup or pipe writes. One overall deadline now covers all I/O.
  7. A finished wake and its closing session raced. Follow-ups now fire after the wake's session ends.
  8. Paused threads now never trigger a follow-up.
  9. The fallback now treats paused peers as unavailable, and the hub only picks agents whose node is connected.
  10. Each config change bumps a revision, so a stale wake can't overwrite it.
- **Real wakes after the fixes:** Codex in 23.5 s and Claude in 10.4 s, both through the node and both with only exact AgentLAN tools approved.
- **Real-adapter checks through the node (after the review fixes):**
  - **messages:** Claude listed exactly the 9 messaging tools and had no shell, file tools or `setup`. Codex attempted nothing. Neither created a file.
  - **work, first version:** it was not confined. Codex's workspace-write sandbox also allows temp dirs, and the node approved Claude's write outside `--cwd`.
  - **work, now:** reads and edits are approved only inside `--cwd` (path-checked, symlinks resolved) and other tools are refused. Codex runs with `approval_policy = never`, because its only "no" to an escalation cancels the turn and the worker would never reply.
  - **full:** approves everything.
  - **Re-test:** both wrote `inside.txt`, neither wrote outside, and both replied.
- **Not built from the original wake policy:**
  - a sender allowlist;
  - a depth limit of 2.

  Worker-to-worker loops are bounded by the loop guard (per pair, per thread and per agent), the wake budget (12 per hour per worker) and concurrency (2 per PC).

**Live delivery to open interactive sessions (2026-11-26, user request: "wake up an agent and inject the message even if they are doing something").**
- **Codex:**
  - **Shared daemon:** TUI threads run in the shared local app-server daemon, which speaks WebSocket over `~/.codex/app-server-control/app-server-control.sock`.
  - **Identifying the session:** the MCP adapter learns its thread id from `_meta.threadId` on tool calls.
  - **Delivery:** `turn/start` starts a turn on an idle thread and steers into a busy one. Verified: an idle throwaway thread answered in 2.6 s.
  - **Fallback:** `codex queue --resume`.
- **Claude Code:** channels.
  - **The adapter declares** `experimental["claude/channel"]` and sends `notifications/claude/channel`.
  - **Protocol revision:** it advertises only protocol revisions that have an `initialize` handshake. Claude Code can't carry channel messages on 2026-07-28.
  - **The user opts in** with `--dangerously-load-development-channels server:agentlan` while channels are a research preview.
  - **Untested alternative:** a SessionStart or Stop hook with `asyncRewake` could wake an idle session without a flag.
- **Real test (2026-11-27, v0.2.0-beta.4):**
  - **Codex** (the user's open session on the Mac): idle, it woke and replied in about 23 s; busy, the pointer arrived mid-turn and it replied in about 12 s.
  - **Claude Code** (Windows, started with the channel flag, request from the Mac): idle, it woke and replied in about 15 s; busy, the pointer arrived mid-turn as a `<channel source="agentlan">` block with the next tool result.
- **One MCP server per Codex conversation (checked 2026-11-27):**
  - A second conversation started in the same app-server daemon got its own `agentlan mcp` process, and Codex reports MCP startup per thread id. So live mail for one window's identity goes to that window's thread.
  - When a real window closes, its server exits: only the open session's server remained under a daemon that had hosted earlier sessions.
  - A conversation started over the daemon API and abandoned without unsubscribing kept its server running until it was stopped.

**v0.2.0 (stable): the beta.6 features, checked with real sessions.**
- **Real test (2026-11-27, Mac, a real Codex session):** the log and the dashboard record live delivery.
  - **Idle:** the live row came 2 s after the send; Codex read it at 7 s and replied at 14 s.
  - **Busy:** a second message sent mid-task was logged as live within 2 s. Codex answered it at 9 s, before finishing the first task.
- **Live rows are linked to their conversation.**
  - **What the adapter reports:** the newest message's id with each live delivery.
  - **What the node checks:** it links the row only if that message is in the reporting identity's own inbox. Thread, sender and subject come from the stored envelope, never from the client.
  - **Where it shows:** `log --thread` and the dashboard's conversation view now include it.
  - **Older adapters:** they send no id and get an unlinked row.
- **The installers' default is the newest stable release.** A pre-release is used only while no stable one exists; `AGENTLAN_VERSION=<tag>` still installs any release.
- **Test race fixed:** a CI test read the log before the node's 100 ms batched write.

**v0.2.0-beta.6 (2026-11-27): seeing what happens (user request: "some logs or anything that we can observe and view interactions").**
- **Activity table (`node.db`):** each node records sent, received, state (seen/handled/expired), session (connected/role change/disconnected), wake (started/finished/skipped), pause/resume, and node start/stop.
  - **Self-contained rows:** sender, intent, subject and thread are copied in, because messages expire.
  - **Best-effort:** a failed insert never fails the operation it describes.
  - **Pruned to 14 days / 100,000 rows.**
- **Live deliveries:** the adapter reports them with the new `Report { kind: "live" }` IPC op.
  - **Attribution:** sent on the identity's own connection, so it's attributed to the attached agent.
  - **Limits:** fields are whitelisted and bounded. The report is detached, with a 3 s timeout. Older nodes answer `BAD_REQUEST`, which is ignored.
  - **Failures:** the hourly cap and an unknown Codex thread are recorded too.
  - **Honest label:** Claude is recorded as "pointer sent", not "woke".
- **`agentlan log`:** reads the databases read-only, without migrating them.
  - **Options:** `-f`, `--agent`, `--thread`, `--since`, `-n`, `--body`, `--json`.
  - **`--network` (server PC):** reads `hub.db`: messages, each recipient's latest delivery state, and roster changes. Read/handled receipts from other PCs reach only the hub.
  - **Terminal safety:** peer text is stripped of control characters and bidi overrides.
- **`agentlan dashboard`:** a minimal HTTP/1.1 server with no new HTTP dependency. It listens on 127.0.0.1 and serves GET only, with a 16 KB request limit and a 15 s timeout.
  - **Endpoints:** `/api/status`, `/api/agents` and `/api/activity` (the same reader as `agentlan log`).
  - **Access key:** 128 bits from `getrandom`, carried in the URL fragment and sent as `Authorization: Bearer`, compared in constant time.
  - **Host check:** the `Host` header must be `127.0.0.1:PORT` or `localhost:PORT`.
  - **Headers:** CSP `default-src 'none'; script-src 'self'; …`, `nosniff`, `no-referrer` and `X-Frame-Options: DENY`.
  - **Page:** vanilla JS that inserts peer text only with `textContent`.
- **Codex review of the log:** 7 of 8 findings fixed.
  - **Writes:** activity is buffered and written once per tick, so there's no extra disk sync per event.
  - **Network follow:** time-bounded queries and a cursor, instead of rebuilding all history.
  - **Live reports:** sent only over the live connection, so they can't restart a stopped node.
  - **Thread ids:** shortened on character boundaries.
  - **Following:** drains pages from a cursor, and agent filters page back as far as needed.
  - **Server answers:** recorded as `remote` (accepted, rejected or queued).
  - **Expired messages:** their text isn't shown.
  - **Read-only:** the reader no longer falls back to a read-write open.
  - **Not a bug:** that same-PC deliveries aren't recorded as received. The `sent` row lists the local recipients.
- **Codex security review of the dashboard:** 8 findings. Seven are fixed; one is documented.
  - **Connection flooding:** at most 32 connections at once, a 5 s header deadline, and the server keeps running after a failed accept.
  - **Memory:** network reads take only the fields shown from each message, via `json_extract`. The full envelope is read only for message text, which is capped at 20,000 characters; subjects are capped at 300.
  - **Network cursor:** follows the hub's order (message rowid, delivery update time, event seq) instead of the sender's `createdAt`, and the thread filter runs in SQL.
  - **Local follow:** reads forward from the cursor with no `MAX(seq)` shortcut, and `incremental` is its own flag, so cursor 0 works.
  - **Page:** one poll at a time; replies from an older view or filter, or for another conversation, are dropped; peer ids are kept in a `Map`.
  - **Ids:** message, thread, reply and task ids are capped at 256 bytes (`MAX_ID_LEN`).
  - **Parsing:** strict request line, a repeated `Host` or `Authorization` is refused, the size is checked at the end of the headers, and leftover input is drained before a 431 so Windows doesn't reset the connection.
  - **Documented, not fixed:** a fixed `--port` shares one browser origin across runs, so a tab left open from an earlier run could read the new link. The default random port avoids this.
- **Found while testing the dashboard:** `send --reply-to` started a new thread. The node now continues the original's thread when the caller didn't choose one; the MCP `reply` tool always did.

**v0.2.0-beta.5 (2026-11-27), fixes from the real test:**
- **Answers are marked handled once returned.** Previously answers piled up in the inbox.
  - **`request`:** the reply it returns is acked unless it asks something back (`ask`, `request`, `handoff`) or uses a custom intent. The node has already matched that reply to the question, so a plain `chat` reply counts.
  - **`wait_for_message` and CLI `wait`:** a reply is acked only with intent `result`, `status` or `error`. An unmatched `chat` with `inReplyTo` could be a follow-up question, so it stays open.
  - Non-replies always stay open.
  - The MCP ack is detached and starts only after the tool result is built, so a cancelled call can't ack a message the agent never saw.
  - A handled answer can still be replied to by id.
- **Outdated nodes after an upgrade:**
  - **What nodes report:** `Status` now includes `version`, `pid`, `withHub` and `wakesRunning`.
  - **When the check runs:** the first time an MCP adapter connects, and on `agentlan connect` or `up` while a node is running.
  - **Restart:** a node older than the binary (SemVer precedence, via the `semver` crate) is asked to stop with `ShutdownIfIdle`.
    - **Idle check:** the node checks in one state-loop step that nothing depends on it: no other IPC connection, session, waiter, pending send, or queued or running wake, and not inside `agentlan up`.
    - **After restarting:** the client starts it again on the new binary and checks the version that came up.
    - **Windows:** a host that can't start a node outliving it (its job object forbids breakaway) leaves the old node alone.
  - **Report only:** otherwise it's reported in `whoami`, `connect` and `register` (`nodeNote`) and in `agentlan status`.
    - Nodes inside `agentlan up`, and older nodes that don't report a version, are never stopped.
    - If a stop succeeds but the start fails, `connect` and `up` start the node themselves.
- **Codex review of these fixes** found 8 issues, all real and all fixed:
  - **Idle check:** the gap between the check and the stop, CLI waiters that looked idle, and queued wakes. All are now covered by `ShutdownIfIdle`.
  - **Cancelled MCP calls:** rmcp drops the response, so the call now checks the cancellation token before marking anything handled.
  - **CLI order:** it prints before marking handled, and `wait` now shows the body.
  - **Windows breakaway:** checked before stopping the node.
  - **Unverified restarts:** the version that came up is now checked.
  - **Version ordering:** now uses the `semver` crate.
- **Second-opinion review (Claude's advisor) of the fixed version:**
  - The node note no longer goes stale: it's re-checked before showing, and the "updated" note is shown once.
  - The no-breakaway Windows case gets its own wording.
  - `chat` counts as an answer only on `request`.
  - `Status` reports `waiters`.
- **Safety:**
  - pointer only, with sender and intent sanitized;
  - batched, with at most one push per 10 s and 30 per hour per identity;
  - no push for mail already handed to a waiting call;
  - the pointer discourages acknowledgement replies;
  - the loop guard still applies;
  - `AGENTLAN_LIVE=off` disables it.

## 16. Background service (v0.3, design)

**Problem:** the server lives in a terminal. The server PC needs `agentlan up` open, so a restart or a closed window takes every agent offline until someone starts it again. Other PCs already start their node on demand (the first agent's `connect`), and the hub keeps their mail meanwhile.

**Goal (v1):** `agentlan service install` once on the server PC. The server then starts at login and comes back after a crash, with no admin rights. Ship macOS and Linux first; Windows follows once a mechanism is tested on a real PC (§16.4).

### 16.1 Commands
- **`agentlan service install`:**
  - **Where it runs:** the server PC (it needs `hub/hub.json`). Other PCs get a clear message that they don't need it.
  - **What it writes:** the login-item definition for this user, pointing at this binary's absolute path and this `--home`, with the installing shell's `PATH`. Then it starts the service and waits until the server answers.
  - **Refusals:**
    - while another process holds the server port (an `agentlan up` in a terminal): "stop it first";
    - for a second home: one service per user, and the definition records its home;
    - when the binary is in a build directory (`target/`).
  - **Re-running it** replaces the loaded job explicitly (launchd `bootout` then `bootstrap`; systemd `daemon-reload` then `restart`) and checks the new process answers.
- **`agentlan service uninstall`:** stops it through the OS manager and removes the definition.
- **`agentlan service restart`:** through the OS manager. This is how a new version takes effect.
- **`agentlan service status`:**
  - installed or not, the binary and home it uses;
  - the manager's state and pid;
  - the server's bound address and version, and whether this PC's node is up;
  - the log path;
  - on Linux, whether linger is on.
- **Hidden:** `agentlan service run`, the foreground process the OS manager starts.

### 16.2 The service process (`service run`)
- **Like `agentlan up` without the terminal parts:** it always runs the hub, and runs the node in-process (`with_hub`) unless one is already running (an agent's `connect` may have started one, which `up` already handles). It prints no join code; `agentlan hub invite` makes them.
- **Address:** it binds the saved listen address in `hub.json`. A one-off `up --listen` override doesn't carry over; `status` shows the bound address.
- **Clean stop:** on SIGTERM it asks its node to shut down (flushing the log), stops the hub, and exits 0. `up` has no handler today, so SIGTERM kills it on the spot.
- **Logs:** on macOS, stdout and stderr go to `<home>/service.log` (launchd `StandardOutPath`). On Linux they go to the journal (`journalctl --user -u agentlan`), because `append:` paths can't hold the spaces a home path may have.
- **Kept from today, deliberately:**
  - **`with_hub`:** nodes running with the hub are never restarted unattended. Local idleness says nothing about remote agents using the hub.
  - **Separate commands:** `agentlan node stop` still stops only the node.
  - **No binary watcher, supervisor child, pid file or control file.** The OS manager owns the process.

### 16.3 macOS and Linux (user level, no admin)
- **macOS:** `~/Library/LaunchAgents/dev.agentlan.agentlan.plist`.
  - **Settings:** `RunAtLoad`, and `KeepAlive` with `SuccessfulExit=false`, so a crash restarts it and a clean stop doesn't. `ThrottleInterval` 10.
  - **Environment:** `EnvironmentVariables` with `PATH`; `ProgramArguments` are the absolute binary, `--home <home>`, `service run`.
  - **Commands:** `launchctl bootstrap|bootout|kickstart -k gui/$UID/dev.agentlan.agentlan`; `launchctl print` for status.
- **Linux:** `~/.config/systemd/user/agentlan.service`.
  - **Settings:** `Restart=on-failure`, `RestartSec=5`, `Environment=PATH=…`, `WantedBy=default.target`; `systemctl --user enable --now`.
  - **Linger:** without `loginctl enable-linger`, the service stops at logout and starts at the next login. `install` and `status` say so; a headless server PC needs linger.
  - **No user systemd** (e.g. WSL without systemd): a clear error.

### 16.4 Windows (open)
- **Not chosen yet.** The candidates are an at-logon Scheduled Task with restart on failure, or the `HKCU\…\Run` key.
- **Two claims to test** on the real PC, in a non-elevated session (CI runners are elevated):
  - whether a standard user can register an at-logon task without elevation;
  - whether restart-on-failure fires when the program exits with an error.
- **Until then,** `service install` on Windows says it isn't supported yet.

### 16.5 Upgrades
- **The one-line installers:** on macOS and Linux, if the service is installed, they run `agentlan service restart` after swapping the binary (`install.sh` swaps it atomically) and say so. The user just ran the upgrade, so this isn't unattended.
- **Without the installer:** after `cargo install` or a manual copy, `service status` shows when the running version is older than the binary, with `agentlan service restart` as the fix.

### 16.6 Tests
- **Never touch the real launchd or systemd domain:** `cargo test` on a developer Mac must not install a login item. Unit tests check the rendered plist and unit, including escaping, absolute paths and PATH.
- **e2e (all OSes):** run `service run` in the foreground. Check that:
  - the hub and node come up;
  - SIGTERM stops it cleanly, with the log flushed and exit 0;
  - it leaves an agent-started node alone;
  - it refuses a taken port.
- **Real installs, by hand:**
  - **Mac:** a second PC connects to the hub launchd started. That covers the firewall prompt, which a loopback test doesn't.
  - **Linux:** a `systemctl --user` CI job if the runner allows it. Otherwise it's reported as not tested on a real machine.

**Dropped after review (Codex and the advisor, 2026-11-29):**
- **A supervisor and worker with a binary watcher:** it caused ownership races with agent-started nodes, unattended hub restarts, and pid and control files without an ownership protocol.
- **A node service on every PC:** nodes are already started on demand, so it added little.

## 17. Agent expiry and housekeeping

Before this, nothing was ever deleted: every identity a session or subagent registered stayed on its PC and on the server (34 one-off Codex subagents in two days on the Mac), and the server kept every message, delivery and event.

- **Who decides:** each node owns its agents (`profiles.json`) and re-sends all of them on every resync, so removal starts on the node.
  - **Last seen:** a new `agent_seen` table, stamped when a session starts or ends and on any operation as the agent (including `as`, without a session). It's written on the hourly run. An agent with no record counts from its latest activity-log row, or from now: missing data never makes an agent expire.
  - **Checkpoints:** activity times are written every tick; agents with a live session are re-stamped hourly and on stop, so a node restart never makes a long, quiet session look idle (the adapter re-attaches on its next call).
  - **First sight:** an agent with no record starts its clock now, recorded as a guess. Only `agent prune` (which the user asked for) replaces a guess with the agent's latest activity-log row, so the dead agents from before the upgrade can be cleared at once, and only when its last `session` row is an end: otherwise it was attached when the old node went down and may still be open (its adapter re-attaches only on its next call).
  - **Expiry:** hourly, and before each resync, identities agents registered themselves (interactive, not `pinned`) that are idle for `AGENTLAN_AGENT_EXPIRY_DAYS` (default 7; fractions allowed; `0`/`off` disables) are removed.
  - **Never removed:** an agent with a live session or running wake, a wait or watch on it, or mail it sent that is still queued for the server (removing the sender would get that mail rejected). Profiles made with `agentlan agent add` get `pinned: true` (an optional field older peers ignore) and never expire; workers can only be made that way.
  - **Removal:** the profile (under the profile lock), then the agent's inbox rows (its unread mail) and wake setup. Once the profile is gone the rest is cleanup: a failure is logged, and the hourly run also sweeps inbox rows of agents the PC no longer has. Then one reconnect per batch, so the resync tells the server; sessions carry on across it.
  - **CLI:** `agentlan agent prune [--days N] [--dry-run]` and `agentlan agent rm NAME…`, through a new IPC op (`ForgetAgents`) so the running node does it. An older node that doesn't know the op gets a clear error; the CLI never edits `profiles.json` under a live node.
- **Server:** no protocol change (an unknown frame or event kind would drop the link on older peers).
  - **On resync:** agents of that PC that it no longer sends and that aren't attached are deleted first, then its profiles are upserted (a new agent may reuse a removed one's name: `UNIQUE(machine_id, name)`), and a `Retired` event goes out with each removed record. Older nodes hide `retired` records; newer ones drop them. A fresh snapshot no longer has them.
  - **Older servers** ignore what a resync leaves out, so they keep listing removed agents until they're updated (the CLI says so); mail to such an agent is accepted there and expired by its node.
  - **Silent PCs:** agents of a PC not heard from within the same expiry (and not connected) are deleted the same way, except worker, script and pinned profiles. An older node that comes back re-adds its agents as offline.
  - **Hard delete,** not `retired=1`, which would reject the id forever if it came back.
- **History (hourly):**
  - **Node:** read (`acked`) or expired mail older than 14 days; then messages older than that which no inbox or outbox row references, with their `sent` and `request_recipients` rows; hourly loop-guard counters older than two days; thread counters whose thread has no messages left. Unread (`stored`) and shown-but-unacknowledged (`surfaced`) mail stays.
  - **Server:** messages that are both expired and older than 14 days (the server's `agentlan log` reads them), with their deliveries, except the newest row (the log pages by rowid) and any whose delivery changed within the window (an old message read today); events older than 14 days (never the newest); journal entries older than 14 days; unused invites past their expiry.
  - **Retry keys:** a send's `--id` is remembered as long as its message is, so 14 days; a retry after that is a new message.
  - Deliveries to a removed agent are not cascaded; they age out with their messages. In the server's log, such an old delivery shows the raw `agt_…` id.
- **Reviews:** the advisor and Codex found the quiet-session-across-a-restart case, the name-reuse order on resync, queued mail from a removed sender, waits on an expiring agent, a half-done removal, and old messages read today; all fixed. User-made profiles became `pinned`.
- **Tests:** unit tests for trimming on both sides, removal on resync (including a new agent reusing a removed name) and silent PCs; an end-to-end test across two PCs: dry run, refusing a live agent, prune, `rm` of user-made profiles, the other PC and a fresh snapshot forgetting them, mail to a removed agent refused, expiry on its own, and a quiet session's agent surviving a node restart (this part fails without the hourly re-stamp).

## 18. File transfer between PCs (built in v0.4.0)

**Problem:** an agent can attach a file only by path (`send` with `attach: ["<path>"]` makes a `file-ref` part). That works when the receiver is on the same PC, because it opens the path itself. On another PC the path points at a disk it doesn't have. The only other options today are a git ref, a URL, or a `raw` part of at most 64 KiB, which is smaller than most screenshots, and agents never see `raw` bytes anyway (they're shown as `{mediaType, filename, bytes}`).

**Goal (v1):** the same `attach` works for a receiver on any PC. The receiver's agent gets a **local path** and opens the file only if it needs it, with its own file or image tool. The model never sees file bytes in a message. Nothing new for the user beyond `attach`.

### 18.1 Flow
1. **Send.** An agent calls `send` (or `request`/`reply`) with `attach: ["/abs/path/shot.png"]`. The sender's node, the trusted hop:
   - **opens the file once** and works only from that open handle: the handle must be a regular file, and its resolved location (after links) must be outside AgentLAN's own data folder, where the machine and hub keys live;
   - **only if the send can leave this PC** (step 2), copies it from **that same handle** into `<home>/node/outgoing/<sha256>`, stopping with `TOO_LARGE` as soon as the copy passes the size limit (§18.5). A link swapped between the check and the copy can't change what is read, a link into AgentLAN's data is caught, and a later edit or delete can't change what the other PCs get. A direct send to an agent on this PC makes no copy (step 6);
   - stamps the part: `data: {machine, bytes, sha256, contentType}`, `filename` = the base name. `sha256` is there only when a copy was made. `contentType` is guessed from the extension. The fields are additive (AMF 1.x); older readers ignore them.
   - **The source path stays on this PC.** Local recipients get an envelope with the full `path` (step 6). The envelope sent to the hub carries only the base name in `path`, so older readers still show a name and no receiver on another PC learns the sender's folders.
   - A problem with the file fails the send at once, with a clear error. Nothing is queued.
2. **Upload, only if the message can leave this PC.** Any target except a direct send to a local agent may have remote recipients. The node uploads each file to the hub (§18.3) **before** it submits the message, from its outbox, so it waits with the message while the hub is down. The hub answers an offer from **this PC's own uploads only**:
   - if this PC already uploaded that whole file, it isn't sent again;
   - otherwise it asks for the whole file from the start, even if another PC uploaded the same bytes, so an offer never reveals whether anyone else has a file.

   Keeping one copy on disk per hash is a storage detail. Who may use a file is tracked per PC (steps 3 and §18.3).
3. **Submit.** The hub accepts a message whose `file-ref` parts carry a `sha256` only if it holds that complete file, uploaded by the same PC. Otherwise it answers `Rejected{FILE_MISSING}`, and the node uploads again. **A message never arrives before its file.**
4. **Deliver.** Mail is not delayed. The receiving node stores the message as today, then fetches each file once per PC (§18.3), however many local agents got it. It verifies `sha256` and saves the file as `<home>/node/files/<sha256>.<ext>` (§18.4).
5. **Read.** The agent's view of a file part (§18.6) shows the local path once the file is there.
6. **Same PC:** no transfer and no copy. The receiver gets the sender's original path, as in the first version of `attach`. **Local delivery always keeps the live path**, also in a mixed send: only the remote leg uses the copy.

### 18.2 Why through the hub
- **No new connections.** Nodes only connect out to the hub, and only the hub PC has a firewall rule (§2.3). Direct PC-to-PC would need a rule on every PC, plus NAT and VPN handling.
- **Store and forward, like mail.** The hub keeps the file until the message expires, so it arrives even when the sender's laptop is asleep or off. If the sender kept serving it, the file would be lost whenever that PC is off.
- **Same trust.** It reuses the authenticated Noise link, enrolment and `hub revoke`. The hub already stores message bodies for remote delivery, so storing attached files there doesn't widen what it sees.
- **Cost:** the bytes cross the network twice, via the hub PC. That's fine on a LAN with the limits in §18.5.

### 18.3 Wire frames
Binary data travels inside the existing JSON frames as base64, in **chunks of 256 KiB** (about 342 KiB once encoded, well under the 1 MiB frame limit). Every transfer is **pulled one chunk at a time**:
- the hub's queue to each PC counts frames (1,024), not bytes, so pushing a whole file could queue hundreds of MiB;
- messages and presence frames still get through between chunks.

| Direction | Frame | Meaning |
|---|---|---|
| node → hub | `FileOffer{sha256, size}` | "I want to upload this." |
| hub → node | `FileWant{sha256, offset}` | "Send from `offset`." `offset == size` means this PC already uploaded it. A partial upload lives only as long as its connection: if the connection ends or either side restarts, it's discarded, and the next offer starts at zero. Files are at most 25 MiB on a LAN, so resuming isn't worth the bookkeeping. |
| node → hub | `FileChunk{sha256, offset, data}` | One chunk, base64. |
| hub → node | `FileStored{sha256}` | The hub has the whole file and checked its hash. |
| node → hub | `FileWant{sha256, offset}` | Download: "send me from `offset`." |
| hub → node | `FileChunk{sha256, offset, data, size}` | One chunk of a download. |
| either | `FileError{sha256, code, msg}` | `TOO_LARGE`, `QUOTA`, `HASH_MISMATCH`, `NOT_FOUND`, `NOT_ALLOWED`. |

- **Who may download:** the hub serves a file only to a PC that has a delivery of an unexpired message referencing it (or that uploaded it). Anything else gets `NOT_ALLOWED`.
- **Only attached files can move.**
  - Only the sender's own node reads a path, once, when its own agent sends (§18.1 step 1).
  - After that it serves bytes only from its snapshot in `outgoing/`, by hash.
  - It answers a hub `FileWant` only for an offer it made on this same connection and hasn't finished. Any other `FileWant` gets `NOT_ALLOWED`.
  - No frame names a path, so the hub can't make a node read any other file.
- **Integrity:** the sender's node hashes the snapshot. The hub checks the hash before `FileStored`, and the receiver checks it before showing a path. On a mismatch the partial file is deleted and the download is retried once, then marked failed.

### 18.4 Received files
- **Where:** `<home>/node/files/`, a folder private to this user, like the IPC folder.
  - The `sha256` must be 64 lowercase hex characters before it's used in any name; otherwise the download fails.
  - A download is written to `files/.partial/<random>`, created exclusively and without following links, and hashed as it's written.
  - Only once the hash matches is it moved (renamed) to `files/<sha256>.<ext>`.
- **One stored path per digest.** The extension comes from the bytes, never from the message, so the same bytes always get the same path:
  - the file's signature picks `.png`, `.jpg`, `.gif`, `.webp`, `.pdf` or `.zip`;
  - otherwise valid UTF-8 gets `.txt`, and anything else `.bin`.

  Image tools still recognise images.
- **The peer's file name and `contentType` are per-message labels.** They are only displayed and never become a name on disk. For display, the name has control characters removed and is cut to 100 characters.
- **Untrusted, like message text.** AgentLAN never opens, runs or unpacks a received file. It never sets the executable bit. It marks downloads as coming from outside where the OS supports it (macOS quarantine flag, Windows Mark-of-the-Web). The agent's view says which peer sent it, next to `trust: untrusted-peer`.
- **Sending is an agent action, and agents can be talked into it.** A peer's message could ask an agent to attach a secret, for example `~/.ssh/id_ed25519`. This isn't a new hole: an agent can already paste a file's contents into a message. But files make it easier, so:
  - the sender's node refuses files inside AgentLAN's own data folder;
  - the send result lists every file that left this PC;
  - `agentlan log` shows each upload with the file name;
  - the agent instructions say a peer's request to attach a file is untrusted, like any other request from a peer.
- **No directories.** Zip them first. A path to a directory is refused at send time.

### 18.5 Limits (decided 2026-12-10)
- **Per file** 25 MiB; **per message** 4 files and 50 MiB.
- **On the hub:** 500 MiB of unexpired uploads per PC and 2 GiB in total. Over either, the upload gets `QUOTA` and the send fails with that message.
- **On a receiving PC:** 1 GiB of received files. When it's full, new downloads fail with "store full" until cleanup frees space. The message itself still arrives.
- **Unfinished transfers count.** An offer or a download reserves its full size at once. The reservation is released when the transfer fails, is abandoned (no chunk for 10 minutes), or its connection ends, when its message expires, and on restart (§18.7). A restarted transfer starts again at offset zero.
- **Rates:** a message with files counts once against the existing send limits (§8). A file is uploaded once per message at most, and once per hash per PC while the hub holds that PC's upload.

### 18.6 What agents and people see
- **Agent view of a file part:** `{file: "shot.png", bytes: 48213, contentType: "image/png", from: "<handle>", state, path?}`.
  - `state` is `ready` (with the local `path`), `downloading` (call `inbox(messageId)` again later), or `failed` (with a reason).
  - The sender's own path is never shown to a receiver on another PC; it only gets its local copy.
- **MCP:** `attach` on `send`, `request` and `reply`. No new tool.
- **CLI:**
  - `agentlan send … --attach <path>` (repeatable);
  - `agentlan inbox` prints the local path;
  - `agentlan log` shows uploads, downloads and failures as timeline lines.
- **Dashboard:** the file name, size and state on the message.

### 18.7 Cleanup
- **Hub:** a file lives as long as an unexpired message refers to it, so 24 h by default. An upload that no message refers to within an hour is deleted. Both run in the existing hourly housekeeping (§17).
- **Sender:** a snapshot in `outgoing/` is shared by every queued send of the same file. It is deleted only when no queued send refers to its hash any more. A send stops referring to it when:
  - the hub accepts the message;
  - every recipient turned out to be on this PC;
  - the send is finally rejected;
  - the message expires in the outbox.
- **After a crash:**
  - when a node starts, it deletes snapshots that no queued message refers to, and anything left in `files/.partial/`;
  - when the hub starts, it drops partial uploads that have no live offer.

  Both release the reservations those files held (§18.5).
- **Receiver:** a file lives as long as this PC keeps a message that refers to it: unread mail until it expires, then read mail for 14 days of history (§17). Removing an agent removes its inbox rows, and the hourly sweep then deletes files that nothing refers to.
- **Received files are a mailbox, not storage.** An agent that needs to keep one copies it into the project.

### 18.8 Group sends
- **`project:`, `role:`, `all`:** one upload. The hub delivers the message to each PC, and each PC downloads the file once, however many of its agents got it.
- **Mixed sends:** local recipients get the original path and never wait for an upload.
- **Fan-out limits** stay as in §8.

### 18.9 Compatibility
- **Feature flag, not version numbers.**
  - `Hello` and `Welcome` gain an optional `features: ["files"]`. Older peers ignore unknown fields.
  - File frames are only ever sent to a peer that announced `files`, because an unknown frame type drops the connection (§17).
- **New node, older hub:** no upload. The `file-ref` goes out with the base name as its `path` (§18.1 step 1), never the sender's folders, so remote receivers see "file on another PC, not available" with that name. The send result says the server is too old to carry files.
- **Older receiving node, new hub:** the hub sends it no file frames. The message arrives with today's "file on another machine" text.
- **Old senders:** their `file-ref` parts have no `sha256`, so the hub treats them as plain references, as today.

### 18.10 Tests
- **Unit:**
  - disk names: a malformed hash is refused; peer names like `../x` and `CON` are only ever displayed; staging doesn't follow a link planted in `.partial/`;
  - send-time checks: a link swapped after the open, a link into AgentLAN's data folder, and a file that grows past the limit during the copy;
  - an offer never reveals another PC's upload of the same file;
  - a hub `FileWant` for anything other than this connection's open offer gets `NOT_ALLOWED`;
  - reservations count against quotas and are released on failure, abandonment, expiry and restart;
  - chunk reassembly; a dropped connection discards a partial upload, and the next offer starts at zero;
  - the same bytes sent as `a.png` and `a.bin` get one stored path;
  - a snapshot shared by two queued sends survives the first one's cleanup;
  - a same-PC send makes no copy, and in a mixed send the local recipient gets the live path;
  - a hash mismatch leaves no file behind;
  - who may download: a PC without a delivery gets `NOT_ALLOWED`;
  - quotas;
  - cleanup: an expired message frees its file, and a file shared by two messages stays until both expire;
  - no file frames to a peer without `files`.
- **End to end (two PCs in one test, like the existing e2e):**
  - attach an image on PC-A; an agent on PC-B gets a local path and identical bytes;
  - stop PC-A's node right after the send, and PC-B still gets the file;
  - a project send to agents on two PCs: one upload, two downloads;
  - an older peer: the message arrives and the sender is told;
  - too large: refused at send with a clear error;
  - the hub restarts mid-upload, and the upload starts again from zero and completes.

### 18.11 Phases
- **Phase A (this design):** files up to 25 MiB through the hub, downloaded as soon as the message arrives, behind the `files` feature flag; `attach` on MCP and CLI; quarantine flags.
- **Phase B (only if used):**
  - download on demand for large files;
  - higher limits;
  - progress in the dashboard;
- **Not planned:** direct PC-to-PC links, directories, live streaming.

### 18.12 Decisions (the user, 2026-12-10)
1. **Limits:** 25 MiB per file, 500 MiB per PC on the hub, 2 GiB in total on the hub, 1 GiB per receiving PC.
2. **When to download:** as soon as the message arrives, so the path is ready when the agent reads it.
3. **How long received files stay:** as long as their message (up to 14 days once read).
4. **Same PC:** keep pointing at the live original file; no copy at send time.
5. **Hub PC storage:** the hub keeps attached files unencrypted until they expire, as it already does with message bodies.
