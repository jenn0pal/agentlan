//! Local IPC between clients (CLI, MCP adapter, scripts) and the node daemon.
//! Transport: JSON lines over a Unix socket (macOS/Linux) or named pipe (Windows).

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::amf::SendDraft;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct IpcRequest {
    pub id: u64,
    #[serde(flatten)]
    pub op: IpcOp,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum IpcOp {
    /// Bind this connection to an agent session until it closes or detaches.
    Attach {
        agent: String,
        #[serde(default)]
        runner: Option<String>,
        #[serde(default)]
        pid: Option<u32>,
        #[serde(default)]
        takeover: bool,
        /// The process hosting the adapter (e.g. the Claude Code session), so hooks
        /// running in that session can find this identity.
        #[serde(default)]
        host_pid: Option<u32>,
    },
    /// An agent assigns itself an identity: create (or reuse, by name) a local profile
    /// with the role it chose, and attach this connection to it. On an already attached
    /// connection it updates that agent's role/project/description instead. Never grants
    /// worker mode and never takes over a live session or a user-created worker profile.
    Register {
        /// Defaults to the role (with -2, -3… if that name is in use).
        #[serde(default)]
        name: Option<String>,
        role: String,
        #[serde(default)]
        project: Option<String>,
        #[serde(default)]
        description: Option<String>,
        #[serde(default)]
        runner: Option<String>,
        #[serde(default)]
        pid: Option<u32>,
        #[serde(default)]
        host_pid: Option<u32>,
    },
    /// Stop the node daemon (local clients only; the IPC endpoint is private to this user).
    Shutdown,
    /// Stop the node only if nothing depends on it: no other IPC connection, session,
    /// waiter, pending send, or queued or running wake, and not inside `agentlan up`.
    /// Checked and committed in one step (used to replace a node an upgrade left behind;
    /// only sent to nodes that report a version, which all know this op).
    ShutdownIfIdle,
    /// Record something only a client knows in the node's activity log (`agentlan log`),
    /// for the identity attached on this connection. Kinds: `live` (an adapter pointed its
    /// session at new mail, or failed to).
    Report {
        kind: String,
        #[serde(default)]
        data: Value,
    },
    /// Wake a wake-enabled worker now (it must have unread mail and not be running).
    WakeNow { agent: String },
    /// Wake configuration and state of this node's workers.
    WakeStatus,
    /// Remove agents from this PC (never one with a live session): profile, unread mail
    /// and wake setup; the server forgets them on the next resync. With `names`: those
    /// agents (any mode). Otherwise: interactive agents with no activity for `idleDays`
    /// (0 = every one without a session). `dryRun` only reports what would go.
    ForgetAgents {
        #[serde(default)]
        names: Vec<String>,
        #[serde(default)]
        idle_days: Option<f64>,
        #[serde(default)]
        dry_run: bool,
    },
    Detach,
    Whoami,
    Status,
    ListAgents {
        #[serde(default)]
        project: Option<String>,
        #[serde(default)]
        role: Option<String>,
    },
    ListMachines,
    Send {
        /// Sending agent (name or id). Defaults to the attached agent.
        #[serde(default, rename = "as")]
        as_agent: Option<String>,
        draft: SendDraft,
    },
    Inbox {
        #[serde(default)]
        agent: Option<String>,
        #[serde(default)]
        limit: Option<u32>,
        #[serde(default)]
        message_id: Option<String>,
        /// Request pre-read seen flags alongside the envelopes and remaining-page counts.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        include_seen: Option<bool>,
    },
    Ack {
        #[serde(default)]
        agent: Option<String>,
        message_id: String,
    },
    /// Long-poll: resolves with the next unseen message (or times out). With
    /// `inReplyTo`, resolves only with a reply to that message and leaves other mail alone.
    Wait {
        #[serde(default)]
        agent: Option<String>,
        timeout_ms: u64,
        #[serde(default)]
        in_reply_to: Option<String>,
    },
    /// Identity, peers and an unread summary for an agent, without attaching or
    /// surfacing anything (used by hooks).
    /// With `hostPids` instead of `agent`: the identity registered by the nearest of
    /// those processes (the hook's ancestors), i.e. the agent of this host session.
    Peek {
        #[serde(default)]
        agent: Option<String>,
        #[serde(default)]
        host_pids: Vec<u32>,
    },
    /// Lift a loop-guard pause on a thread (the CLI only sends this after a human
    /// confirmed on an interactive terminal).
    ResumeThread { thread_id: String },
    /// Drop a pending wait on this connection (the caller gave up): the one with IPC
    /// request id `reqId`, or all of them if omitted.
    CancelWait {
        #[serde(default)]
        req_id: Option<u64>,
    },
    /// Send and wait for a reply in one step (no gap in which the reply could be
    /// taken by another waiter). Only the actual recipient's reply satisfies it.
    Request {
        #[serde(default, rename = "as")]
        as_agent: Option<String>,
        draft: SendDraft,
        timeout_ms: u64,
    },
    /// Put a message back to "unseen" (a wait result that never reached its caller).
    Unsurface {
        #[serde(default)]
        agent: Option<String>,
        message_id: String,
    },
    /// Subscribe this connection to pushed events (messages + roster changes).
    Watch {
        #[serde(default)]
        agent: Option<String>,
    },
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct IpcError {
    pub code: String,
    pub msg: String,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct IpcResponse {
    pub id: u64,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<IpcError>,
}

/// Unsolicited event pushed to watching / attached connections.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct IpcPush {
    /// "message" | "roster" | "session" | "hub"
    pub event: String,
    pub data: Value,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(untagged)]
pub enum IpcOut {
    Response(IpcResponse),
    Push(IpcPush),
}

/// Result of a send, reported separately for the local and remote legs.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SendResult {
    pub id: String,
    pub thread_id: String,
    pub local: u32,
    pub remote: RemoteResult,
    /// True when this id had already been accepted (idempotent retry).
    #[serde(default)]
    pub duplicate: bool,
    /// The caller's retry key, if one was given (the wire id is derived from it per sender).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    /// Attached files that leave this PC (copied for the server), by name (PROPOSAL §18.4).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "status", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum RemoteResult {
    /// No remote leg was needed.
    None,
    Accepted { count: u32 },
    /// Hub unreachable or slow: committed to the outbox, will be flushed later.
    Queued,
    Rejected { code: String, msg: String },
}
