//! Shared contract for AgentLAN: identifiers, registry records, the AMF/1 message
//! format, node↔hub wire frames and the local IPC protocol.
//!
//! JSON naming policy (one rule for everything): struct fields are camelCase,
//! enum tags / variant names are snake_case.

pub mod amf;
pub mod ids;
pub mod ipc;
pub mod join;
pub mod records;
pub mod wire;

/// Wire protocol major version spoken by this build.
pub const PROTO_VERSION: u32 = 1;
/// AMF version stamped on outgoing messages.
pub const AMF_VERSION: &str = "1.0";
/// Maximum serialized application frame (envelope included).
pub const MAX_FRAME: usize = 1 << 20;
/// Maximum total size of a message's parts.
pub const MAX_BODY: usize = 256 * 1024;
/// Maximum size of a single `raw` part (base64 text) in v1.
pub const MAX_RAW_PART: usize = 64 * 1024;
// File transfer between PCs (PROPOSAL §18). Limits decided by the user on 2026-12-10.
/// Announced in `Hello`/`Welcome` by peers that speak the file frames.
pub const FEATURE_FILES: &str = "files";
/// Bytes per `FileChunk` before base64 (about 342 KiB encoded, well under `MAX_FRAME`).
pub const FILE_CHUNK: usize = 256 * 1024;
/// Largest attached file.
pub const MAX_FILE: u64 = 25 << 20;
/// Most files attached to one message, and their total size.
pub const MAX_FILES_PER_MSG: usize = 4;
pub const MAX_FILES_BYTES_PER_MSG: u64 = 50 << 20;
/// Hub storage: unexpired uploads per PC and in total (unfinished uploads count).
pub const HUB_FILES_PER_PC: u64 = 500 << 20;
pub const HUB_FILES_TOTAL: u64 = 2 << 30;
/// Received files kept on one PC (unfinished downloads count).
pub const NODE_FILES_TOTAL: u64 = 1 << 30;
/// An offer or download with no chunk for this long is abandoned and its reservation released.
pub const FILE_IDLE_SECS: i64 = 600;
/// `FileError` / `Rejected` codes.
pub const FILE_TOO_LARGE: &str = "TOO_LARGE";
pub const FILE_QUOTA: &str = "QUOTA";
pub const FILE_HASH_MISMATCH: &str = "HASH_MISMATCH";
pub const FILE_NOT_FOUND: &str = "NOT_FOUND";
pub const FILE_NOT_ALLOWED: &str = "NOT_ALLOWED";
/// `Rejected` code: a `file-ref` names a file this PC hasn't uploaded completely.
pub const FILE_MISSING: &str = "FILE_MISSING";

/// Default message time-to-live.
pub const DEFAULT_TTL_HOURS: i64 = 24;

pub type Ts = chrono::DateTime<chrono::Utc>;

pub fn now() -> Ts {
    chrono::Utc::now()
}

/// How long history is kept: the activity log, read mail, and the server's message log.
pub const HISTORY_DAYS: i64 = 14;
/// Agents with no session for this long are removed (see [`agent_expiry`]).
pub const AGENT_EXPIRY_DAYS: f64 = 7.0;

/// How long an agent may go without a session before it is removed: a node removes its own
/// idle agents; the server removes the agents of a PC it hasn't heard from in that long.
/// `AGENTLAN_AGENT_EXPIRY_DAYS` overrides the default (fractions allowed); `0` or `off`
/// turns expiry off.
pub fn agent_expiry() -> Option<chrono::Duration> {
    let days = match std::env::var("AGENTLAN_AGENT_EXPIRY_DAYS") {
        Ok(v) if matches!(v.trim(), "off" | "never") => return None,
        Ok(v) => v.trim().parse::<f64>().unwrap_or(AGENT_EXPIRY_DAYS),
        Err(_) => AGENT_EXPIRY_DAYS,
    };
    (days.is_finite() && days > 0.0).then(|| chrono::Duration::milliseconds((days.min(36_500.0) * 86_400_000.0) as i64))
}

/// How often nodes and the server run housekeeping (agent expiry, trimming old history).
/// `AGENTLAN_HOUSEKEEPING_MS` overrides it (tests).
pub fn housekeeping_every() -> std::time::Duration {
    let ms = std::env::var("AGENTLAN_HOUSEKEEPING_MS").ok().and_then(|v| v.parse::<u64>().ok()).filter(|&ms| ms > 0).unwrap_or(3_600_000);
    std::time::Duration::from_millis(ms)
}
