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
