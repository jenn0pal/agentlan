//! `agentlan node`: the per-PC daemon. Holds the machine key and the single hub
//! link, routes same-machine messages locally (no LAN, no hub), keeps durable
//! inboxes/outbox, and serves local clients over IPC.

pub mod activity;
pub mod files;
mod ipc;
mod link;
pub mod netif;
mod state;
pub mod wake;

use std::path::{Path, PathBuf};
use std::time::Duration;

use agentlan_net::keys::{self, StaticKey};
use agentlan_proto::join::JoinCode;
use agentlan_proto::records::{AgentMode, AgentProfile, MachineReported};
use agentlan_proto::wire::{HubToNode, NodeToHub};
use agentlan_proto::PROTO_VERSION;
use anyhow::{Context, Result, bail};
use interprocess::local_socket::Name;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tracing::info;

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct NodeFile {
    pub net: String,
    pub machine_id: String,
    pub alias: String,
    /// Pinned hub static public key (base32).
    pub hub_key: String,
    /// Candidate hub addresses (from the join code, plus last-known).
    pub hub_addrs: Vec<String>,
    /// Hard override: when set, only this address is used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub static_hub: Option<String>,
    #[serde(default = "yes")]
    pub share_hardware: bool,
}

fn yes() -> bool {
    true
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(rename_all = "camelCase")]
pub struct ProfilesFile {
    pub agents: Vec<AgentProfile>,
}

pub fn node_dir(home: &Path) -> PathBuf {
    home.join("node")
}

fn config_path(home: &Path) -> PathBuf {
    node_dir(home).join("node.json")
}

fn profiles_path(home: &Path) -> PathBuf {
    node_dir(home).join("profiles.json")
}

pub fn load_config(home: &Path) -> Result<NodeFile> {
    let p = config_path(home);
    let s = std::fs::read_to_string(&p).with_context(|| format!("this PC has not joined a network ({}); run `agentlan join <code>`", p.display()))?;
    Ok(serde_json::from_str(&s)?)
}

pub fn load_profiles(home: &Path) -> Result<ProfilesFile> {
    let p = profiles_path(home);
    if !p.exists() {
        return Ok(ProfilesFile::default());
    }
    Ok(serde_json::from_str(&std::fs::read_to_string(&p)?)?)
}

fn ensure_private_dir(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Read-modify-write profiles.json under an exclusive lock (the CLI and the running
/// node both write it), replacing the file atomically so pollers never see a partial write.
pub fn update_profiles<T>(home: &Path, f: impl FnOnce(&mut ProfilesFile) -> Result<T>) -> Result<T> {
    ensure_private_dir(&node_dir(home))?;
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(node_dir(home).join("profiles.lock"))?;
    lock.lock()?;
    let mut pf = load_profiles(home)?;
    let out = f(&mut pf)?;
    replace_durably(&profiles_path(home), serde_json::to_string_pretty(&pf)?.as_bytes())?;
    Ok(out)
}

/// Replace a file so a crash or power cut leaves the old or the new one, never an empty
/// file: the node won't start on a broken profiles.json.
fn replace_durably(path: &Path, data: &[u8]) -> Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("json.tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, path)?;
    // The rename is only on disk once the directory is (Windows can't sync a directory).
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Register a new agent profile on this PC (works offline). The permanent id is
/// minted here and recorded by the hub on the next resync or attach.
pub fn add_agent(home: &Path, name: &str, role: &str, project: Option<String>, runner: &str, mode: AgentMode) -> Result<AgentProfile> {
    let name = agentlan_proto::ids::normalize_name(name);
    let role = agentlan_proto::ids::normalize_name(role);
    if name.is_empty() || role.is_empty() {
        bail!("name and role must contain letters or digits");
    }
    update_profiles(home, |pf| {
        if pf.agents.iter().any(|a| a.name == name) {
            bail!("an agent named '{name}' already exists on this PC");
        }
        let prof = AgentProfile {
            agent_id: agentlan_proto::ids::agent_id(),
            name,
            role,
            project,
            runner: runner.to_string(),
            mode,
            capabilities: vec![],
            description: None,
            pinned: true,
        };
        pf.agents.push(prof.clone());
        Ok(prof)
    })
}

/// `agentlan agent pin/unpin`: whether these agents are kept forever. A running node
/// picks the change up from the file and tells the server. All names must exist.
pub fn set_pinned(home: &Path, names: &[String], pinned: bool) -> Result<()> {
    let alias = load_config(home).map(|c| c.alias).ok();
    update_profiles(home, |pf| {
        let mut ids = vec![];
        // Same matching as the node's `find_local` (`agent rm`): a name, an agent id, or a
        // handle for this PC; another PC's handle is never taken for a local namesake.
        for key in names.iter().map(|k| k.trim_start_matches('@')) {
            let name = match agentlan_proto::ids::split_handle(key) {
                Some((n, a)) if alias.as_deref() == Some(a) => n,
                Some((_, a)) => bail!("'{key}' is an agent on {a}, not this PC; pin it there"),
                None => key,
            };
            let Some(p) = pf.agents.iter().find(|p| p.agent_id == key || p.name == name) else {
                bail!("no agent '{key}' on this PC (see `agentlan agent ls`)");
            };
            ids.push(p.agent_id.clone());
        }
        pf.agents.iter_mut().filter(|a| ids.contains(&a.agent_id)).for_each(|a| a.pinned = pinned);
        Ok(())
    })
}

/// Wake settings for worker profiles (`agentlan wake enable`), node-local.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(rename_all = "camelCase")]
pub struct WakeFile {
    #[serde(default)]
    pub workers: std::collections::BTreeMap<String, wake::WakeConfig>,
}

fn wake_path(home: &Path) -> PathBuf {
    node_dir(home).join("wake.json")
}

pub fn load_wake(home: &Path) -> Result<WakeFile> {
    let p = wake_path(home);
    if !p.exists() {
        return Ok(WakeFile::default());
    }
    Ok(serde_json::from_str(&std::fs::read_to_string(&p)?)?)
}

/// Locked read-modify-write of wake.json (the CLI and the node both write it).
pub fn update_wake<T>(home: &Path, f: impl FnOnce(&mut WakeFile) -> Result<T>) -> Result<T> {
    ensure_private_dir(&node_dir(home))?;
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(node_dir(home).join("wake.lock"))?;
    lock.lock()?;
    let mut wf = load_wake(home)?;
    let out = f(&mut wf)?;
    replace_durably(&wake_path(home), serde_json::to_string_pretty(&wf)?.as_bytes())?;
    Ok(out)
}

/// Turn wake on for a worker profile: the node starts this agent through ACP when mail
/// arrives and it isn't running. Marks the profile with the `wake` capability so
/// single-recipient requests to its role can reach it while it's offline.
pub fn enable_wake(home: &Path, name: &str, cfg: wake::WakeConfig) -> Result<AgentProfile> {
    let prof = load_profiles(home)?.agents.into_iter().find(|p| p.name == name).ok_or_else(|| anyhow::anyhow!("no agent profile '{name}' on this PC"))?;
    if prof.mode != AgentMode::Worker {
        bail!("'{name}' is not a worker profile; wake is only for profiles created with `agentlan agent add {name} --mode worker`");
    }
    let id = prof.agent_id.clone();
    update_wake(home, |wf| {
        let mut c = cfg;
        // A new revision: a wake still running for the old settings won't record into it.
        // Keep the session to resume if only limits changed.
        if let Some(old) = wf.workers.get(&id) {
            c.rev = old.rev + 1;
            // A session started with other permissions (e.g. `work`) is never resumed.
            if old.argv == c.argv && old.cwd == c.cwd && old.preset == c.preset && old.access == c.access && old.env == c.env {
                c.session_id = old.session_id.clone();
            }
        }
        c.name = name.to_string();
        wf.workers.insert(id.clone(), c);
        Ok(())
    })?;
    update_profiles(home, |pf| {
        let a = pf.agents.iter_mut().find(|a| a.agent_id == id).ok_or_else(|| anyhow::anyhow!("profile vanished"))?;
        if !a.capabilities.iter().any(|c| c == "wake") {
            a.capabilities.push("wake".into());
        }
        Ok(a.clone())
    })
}

pub fn disable_wake(home: &Path, name: &str) -> Result<()> {
    let prof = load_profiles(home)?.agents.into_iter().find(|p| p.name == name).ok_or_else(|| anyhow::anyhow!("no agent profile '{name}' on this PC"))?;
    let id = prof.agent_id.clone();
    update_wake(home, |wf| {
        wf.workers.remove(&id);
        Ok(())
    })?;
    update_profiles(home, |pf| {
        if let Some(a) = pf.agents.iter_mut().find(|a| a.agent_id == id) {
            a.capabilities.retain(|c| c != "wake");
        }
        Ok(())
    })
}

/// Is a node serving this home's IPC endpoint right now?
pub async fn is_running(home: &Path) -> bool {
    use interprocess::local_socket::tokio::{Stream, prelude::*};
    match ipc_name(home) {
        Ok(n) => Stream::connect(n).await.is_ok(),
        Err(_) => false,
    }
}

/// A log past this size is copied to `<name>.log.1` (replacing the last one) and emptied.
const LOG_MAX: u64 = 5 << 20;

/// Keep this node's log and each woken worker's from growing forever (the background
/// service trims its own the same way).
pub fn trim_logs(home: &Path) {
    let dir = node_dir(home);
    let mut files = vec![dir.join("node.log")];
    if let Ok(rd) = std::fs::read_dir(dir.join("wake")) {
        files.extend(rd.flatten().map(|e| e.path()).filter(|p| p.extension().is_some_and(|x| x == "log")));
    }
    files.iter().for_each(|f| trim_log(f));
}

/// A log past `LOG_MAX`: copy it to `<name>.log.1`, then empty it in place rather than
/// rename it, because its writers keep append-mode handles open.
/// shortcut: lines written between the copy and the emptying are lost; fine for logs.
pub fn trim_log(f: &Path) {
    if std::fs::metadata(f).is_ok_and(|m| m.len() > LOG_MAX) {
        let r = std::fs::copy(f, f.with_extension("log.1")).and_then(|_| std::fs::OpenOptions::new().write(true).open(f)?.set_len(0));
        if let Err(e) = r {
            tracing::warn!("couldn't trim {}: {e}", f.display());
        }
    }
}

/// Start `agentlan node run` for this home as a background process that outlives the
/// caller (e.g. an MCP adapter whose host session ends), logging to node/node.log.
/// Returns once the node answers on IPC (another starter winning the race is fine), with
/// whether it will outlive the caller's host (false only on Windows when the host's job
/// object doesn't allow breakaway: then the node stops when the host exits).
pub async fn ensure_running(home: &Path) -> Result<bool> {
    if is_running(home).await {
        return Ok(true);
    }
    #[allow(unused_mut)]
    let mut persistent = true;
    load_config(home)?; // must have joined first
    let dir = node_dir(home);
    ensure_private_dir(&dir)?;
    let log = std::fs::OpenOptions::new().create(true).append(true).open(dir.join("node.log"))?;
    let exe = std::env::current_exe()?;
    let mut cmd = std::process::Command::new(exe);
    cmd.arg("--home").arg(home).args(["node", "run"]);
    cmd.stdin(std::process::Stdio::null()).stdout(log.try_clone()?).stderr(log);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0); // not killed by signals sent to the host's process group
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x0100_0000;
        // Windows passes every inheritable handle to a child, so the node would keep this
        // process's stdio open, e.g. a pipe capturing `agentlan node restart`'s output,
        // which then never ends. Its own stdio is set above; it needs none of ours.
        {
            use windows_sys::Win32::Foundation::{HANDLE_FLAG_INHERIT, SetHandleInformation};
            use windows_sys::Win32::System::Console::{GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE, STD_OUTPUT_HANDLE};
            for id in [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE] {
                // SAFETY: only clears a flag on this process's own handles; harmless if one is missing.
                unsafe { SetHandleInformation(GetStdHandle(id), HANDLE_FLAG_INHERIT, 0) };
            }
        }
        cmd.creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB);
        if cmd.spawn().is_err() {
            // The host's job object doesn't allow breakaway: the node still runs, but
            // only as long as the host does.
            cmd.creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW);
            cmd.spawn()?;
            persistent = false;
        }
    }
    #[cfg(not(windows))]
    cmd.spawn()?;
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while std::time::Instant::now() < deadline {
        if is_running(home).await {
            return Ok(persistent);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("the agentlan node did not start (see {})", dir.join("node.log").display())
}

/// The version this node reports in `Status`. `AGENTLAN_DEV_NODE_VERSION` overrides it
/// (tests only: lets a test node pose as an older or newer release).
pub fn node_version() -> String {
    std::env::var("AGENTLAN_DEV_NODE_VERSION").ok().filter(|v| !v.is_empty()).unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string())
}

/// Is version `a` older than `b`? SemVer precedence (`0.2.0-beta.4` < `0.2.0-beta.10` <
/// `0.2.0`; build metadata ignored). A leading `v` is allowed. If either doesn't parse,
/// it's never "older": nothing is restarted over a version we can't read.
pub fn version_older(a: &str, b: &str) -> bool {
    let p = |v: &str| semver::Version::parse(v.trim().trim_start_matches('v')).ok();
    match (p(a), p(b)) {
        (Some(a), Some(b)) => a.cmp_precedence(&b) == std::cmp::Ordering::Less,
        _ => false,
    }
}

/// What [`refresh_outdated`] found about the running node.
#[derive(Clone, Debug, PartialEq)]
pub enum NodeCheck {
    /// No node running, or it's this version or newer: nothing to do.
    Current,
    /// It was older and idle, and now runs this version.
    Restarted { from: String },
    /// It's older (`running`: its version, if it reports one) but left alone: in use, or
    /// inside `agentlan up` (`with_hub`), or this session couldn't start a lasting one.
    Outdated { running: Option<String>, with_hub: bool },
    /// It was stopped, but no node of this version is running now.
    Failed { from: String, error: String },
    /// Left alone because a node started from this session wouldn't outlive it (Windows,
    /// a job object that forbids breakaway).
    CantReplace { running: String },
}

impl NodeCheck {
    /// A line for the user, if there's anything to say.
    pub fn note(&self) -> Option<String> {
        let me = env!("CARGO_PKG_VERSION");
        match self {
            NodeCheck::Current => None,
            NodeCheck::Restarted { from } => Some(format!("Updated this PC's AgentLAN node to {me} (it was still running {from} after an upgrade).")),
            NodeCheck::Outdated { running: Some(v), with_hub: true } => Some(format!(
                "This PC's AgentLAN node is still running {v} (this is {me}). It runs inside `agentlan up`, so restart `agentlan up` to update it."
            )),
            NodeCheck::Outdated { running: Some(v), with_hub: false } => Some(format!(
                "This PC's AgentLAN node is still running {v} (this is {me}) and is in use, so it wasn't restarted. Run `agentlan node restart` to switch now (sessions reconnect on their next call), or `agentlan node stop` once other AgentLAN sessions are closed."
            )),
            NodeCheck::Outdated { running: None, .. } => Some(format!(
                "This PC's AgentLAN node is an older version than this {me} (from before nodes reported their version). Once other AgentLAN sessions are closed, run `agentlan node stop` (and restart `agentlan up` if this PC is the server)."
            )),
            NodeCheck::CantReplace { running } => Some(format!(
                "This PC's AgentLAN node is still running {running} (this is {me}). This session can't start a node that outlives it, so it was left running: run `agentlan node stop`, then `agentlan connect` in a terminal."
            )),
            NodeCheck::Failed { from, error } => Some(format!(
                "Stopped this PC's outdated AgentLAN node ({from}) to update it, but couldn't start {me}: {error}. Run `agentlan connect` to start it."
            )),
        }
    }
}

/// Could a node started from here outlive this process? Not on Windows when this process
/// is in a job object that forbids breakaway (then a node it starts stops when its host
/// session ends). Checked with a throwaway `agentlan --version`.
fn can_start_lasting_node() -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x0100_0000;
        let Ok(exe) = std::env::current_exe() else { return false };
        let child = std::process::Command::new(exe)
            .arg("--version")
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB)
            .spawn();
        match child {
            Ok(mut c) => {
                let _ = c.wait();
                true
            }
            Err(_) => false,
        }
    }
    #[cfg(not(windows))]
    true
}

/// After an upgrade, a node that was already running keeps the old version until it
/// restarts. If the running node reports a version older than this binary, ask it to stop
/// if idle (`ShutdownIfIdle`: the node itself checks that nothing depends on it, in one
/// step), then start it again on this binary and check that the version took. Otherwise
/// report it. A node too old to report its version is only reported.
pub async fn refresh_outdated(home: &Path) -> NodeCheck {
    use agentlan_proto::ipc::IpcOp;
    let t = Duration::from_secs(3);
    let me = env!("CARGO_PKG_VERSION");
    let Ok(Ok(Some((st, conn)))) = tokio::time::timeout(t, ipc_ask(home, IpcOp::Status, None)).await else { return NodeCheck::Current };
    let Some(running) = st["version"].as_str().map(String::from) else {
        return NodeCheck::Outdated { running: None, with_hub: false };
    };
    if !version_older(&running, me) {
        return NodeCheck::Current;
    }
    let with_hub = st["withHub"] == true;
    let outdated = NodeCheck::Outdated { running: Some(running.clone()), with_hub };
    if with_hub {
        return outdated;
    }
    if !can_start_lasting_node() {
        return NodeCheck::CantReplace { running };
    }
    let Ok(Ok(Some((r, _)))) = tokio::time::timeout(t, ipc_ask(home, IpcOp::ShutdownIfIdle, Some(conn))).await else { return outdated };
    if r["stopping"] != true {
        return outdated;
    }
    if !wait_stopped(home, Duration::from_secs(5)).await {
        return NodeCheck::Failed { from: running, error: "the old node didn't stop within 5 seconds".into() };
    }
    if let Err(e) = ensure_running(home).await {
        tracing::warn!("node: stopped the outdated node ({running}) but couldn't start it again: {e:#}");
        return NodeCheck::Failed { from: running, error: format!("{e:#}") };
    }
    // Another client may have started a node meanwhile: check which version runs now.
    let now = tokio::time::timeout(t, ipc_ask(home, IpcOp::Status, None)).await.ok().and_then(|r| r.ok()).flatten();
    match now.as_ref().and_then(|(v, _)| v["version"].as_str()) {
        Some(v) if !version_older(v, me) => {
            info!("node: restarted on {v} (was {running})");
            NodeCheck::Restarted { from: running }
        }
        v => NodeCheck::Outdated { running: Some(v.unwrap_or("an older version").to_string()), with_hub: false },
    }
}

/// One IPC request (no attach), on `conn` if given (so a follow-up shares the connection)
/// or a new one. Returns the result and the connection; `None` on an error response.
async fn ipc_ask(
    home: &Path,
    op: agentlan_proto::ipc::IpcOp,
    conn: Option<interprocess::local_socket::tokio::Stream>,
) -> std::io::Result<Option<(serde_json::Value, interprocess::local_socket::tokio::Stream)>> {
    use interprocess::local_socket::tokio::{Stream, prelude::*};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let s = match conn {
        Some(s) => s,
        None => Stream::connect(ipc_name(home)?).await?,
    };
    let mut line = serde_json::to_vec(&agentlan_proto::ipc::IpcRequest { id: 1, op })?;
    line.push(b'\n');
    let mut w = &s;
    w.write_all(&line).await?;
    let mut rd = BufReader::new(&s);
    let mut buf = String::new();
    loop {
        buf.clear();
        if rd.read_line(&mut buf).await? == 0 {
            return Ok(None);
        }
        if let Ok(agentlan_proto::ipc::IpcOut::Response(r)) = serde_json::from_str(buf.trim())
            && r.id == 1
        {
            drop(rd);
            return Ok(r.ok.then(|| (r.result.unwrap_or(serde_json::Value::Null), s)));
        }
    }
}

#[cfg(test)]
mod version_tests {
    use super::*;

    #[test]
    fn pin_and_unpin_named_agents_only() {
        let home = std::env::temp_dir().join(format!("agl-pin-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        update_profiles(&home, |pf| {
            for n in ["old", "other"] {
                pf.agents.push(AgentProfile {
                    agent_id: agentlan_proto::ids::agent_id(),
                    name: n.into(),
                    role: "dev".into(),
                    project: None,
                    runner: "generic".into(),
                    mode: AgentMode::Interactive,
                    capabilities: vec![],
                    description: None,
                    pinned: false,
                });
            }
            Ok(())
        })
        .unwrap();
        let nf = NodeFile {
            net: "n".into(),
            machine_id: "mch_x".into(),
            alias: "pc-one".into(),
            hub_key: String::new(),
            hub_addrs: vec![],
            static_hub: None,
            share_hardware: true,
        };
        std::fs::write(config_path(&home), serde_json::to_string(&nf).unwrap()).unwrap();
        let prof = |n: &str| load_profiles(&home).unwrap().agents.into_iter().find(|a| a.name == n).unwrap();
        let pinned = |n: &str| prof(n).pinned;
        assert!(set_pinned(&home, &["old".into(), "nope".into()], true).is_err(), "unknown name");
        assert!(set_pinned(&home, &["old@pc-two".into()], true).is_err(), "another PC's agent");
        assert!(!pinned("old"), "nothing changed on an error");
        set_pinned(&home, &["@old@pc-one".into()], true).unwrap();
        assert!(pinned("old") && !pinned("other"));
        set_pinned(&home, &[prof("old").agent_id], false).unwrap();
        assert!(!pinned("old"), "by agent id");
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn big_logs_are_kept_once_and_emptied() {
        let home = std::env::temp_dir().join(format!("agl-trim-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        let wake = node_dir(&home).join("wake");
        std::fs::create_dir_all(&wake).unwrap();
        let big = vec![b'x'; (LOG_MAX + 1) as usize];
        for f in [node_dir(&home).join("node.log"), wake.join("w.log")] {
            std::fs::write(&f, &big).unwrap();
        }
        std::fs::write(wake.join("small.log"), "keep").unwrap();
        // A writer's append handle keeps working after the trim.
        let mut held = std::fs::OpenOptions::new().append(true).open(wake.join("w.log")).unwrap();
        trim_logs(&home);
        std::io::Write::write_all(&mut held, b"after").unwrap();
        let f = node_dir(&home).join("node.log");
        assert_eq!(std::fs::metadata(&f).unwrap().len(), 0);
        assert_eq!(std::fs::metadata(f.with_extension("log.1")).unwrap().len(), LOG_MAX + 1);
        assert_eq!(std::fs::read_to_string(wake.join("w.log")).unwrap(), "after");
        assert_eq!(std::fs::read_to_string(wake.join("small.log")).unwrap(), "keep");
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn versions_order_like_semver() {
        assert!(version_older("0.2.0-beta.4", "0.2.0-beta.5"));
        assert!(version_older("0.2.0-beta.9", "0.2.0-beta.10"), "numeric, not lexical");
        assert!(version_older("0.2.0-beta.5", "0.2.0"));
        assert!(version_older("0.1.0", "0.2.0-beta.1"));
        assert!(version_older("v0.2.0-alpha.1", "0.2.0-beta.1"));
        assert!(!version_older("0.2.0", "0.2.0-beta.5"));
        assert!(!version_older("0.2.0-beta.5", "0.2.0-beta.5"));
        assert!(!version_older("0.3.0", "0.2.9"));
        assert!(!version_older("garbage", "0.2.0"), "unparsable: no action");
        assert!(!version_older("0.2.0", "garbage"));
        assert!(!version_older("0.2.0-", "0.2.0"), "malformed: no action");
        assert!(version_older("0.2.0-rc.99999999999999999999", "0.2.0-rc.100000000000000000000"), "big numeric identifiers");
        assert!(!version_older("0.2.0+build.9", "0.2.0+build.10"), "build metadata doesn't order");
    }
}

/// Parent process id of this process (the host that launched it).
pub fn parent_pid() -> Option<u32> {
    ancestor_pids(1).into_iter().next()
}

/// This process's ancestors, nearest first (up to `max`).
pub fn ancestor_pids(max: usize) -> Vec<u32> {
    use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};
    let Ok(mut sys) = System::new() else {
        return vec![];
    };
    sys.refresh_processes_specifics(ProcessesToUpdate::All, true, ProcessRefreshKind::nothing());
    let mut out = vec![];
    let mut cur = Pid::from_u32(std::process::id());
    while out.len() < max {
        let Some(parent) = sys.process(cur).and_then(|p| p.parent()) else {
            break;
        };
        if parent.as_u32() <= 1 {
            break;
        }
        out.push(parent.as_u32());
        cur = parent;
    }
    out
}

/// Local IPC endpoint for this home: a Unix socket file, or a named pipe on Windows.
pub fn ipc_name(home: &Path) -> std::io::Result<Name<'static>> {
    #[cfg(windows)]
    {
        use interprocess::local_socket::{GenericNamespaced, ToNsName};
        let abs = std::fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf());
        let mut h: u64 = 0xcbf29ce484222325;
        for b in abs.to_string_lossy().as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        format!("agentlan-node-{h:016x}").to_ns_name::<GenericNamespaced>().map(|n| n.into_owned())
    }
    #[cfg(not(windows))]
    {
        use interprocess::local_socket::{GenericFilePath, ToFsName};
        node_dir(home).join("node.sock").to_fs_name::<GenericFilePath>().map(|n| n.into_owned())
    }
}

/// `agentlan join <code>`: create this PC's key, enrol with the hub and record it.
pub async fn join(home: &Path, code: &JoinCode, alias: &str) -> Result<(String, String)> {
    let dir = node_dir(home);
    ensure_private_dir(&dir)?;
    // One join at a time per home (two agent sessions may `connect` at once): check and
    // create the key + config under a lock, so the saved config matches the enrolled key.
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(dir.join("join.lock"))?;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while lock.try_lock().is_err() {
        if std::time::Instant::now() > deadline {
            bail!("another join for this PC is still in progress");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if config_path(home).exists() {
        bail!("this PC already joined a network ({}); remove it first to re-join", config_path(home).display());
    }
    let key = StaticKey::load_or_create(&dir.join("node.key"))?;
    let hub_key = keys::from_b32(&code.hub_key)?;
    let mut last_err = None;
    for addr in &code.addrs {
        match try_join(addr, &key, &hub_key, &code.token, alias).await {
            Ok((mid, alias)) => {
                let nf = NodeFile {
                    net: code.net.clone(),
                    machine_id: mid.clone(),
                    alias: alias.clone(),
                    hub_key: code.hub_key.clone(),
                    hub_addrs: code.addrs.clone(),
                    static_hub: None,
                    share_hardware: true,
                };
                keys::write_private(&config_path(home), serde_json::to_string_pretty(&nf)?.as_bytes())?;
                return Ok((mid, alias));
            }
            Err(e) => last_err = Some(e.context(format!("via {addr}"))),
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("join code lists no addresses")))
}

async fn try_join(addr: &str, key: &StaticKey, hub_key: &[u8], token: &str, alias: &str) -> Result<(String, String)> {
    let s = tokio::time::timeout(Duration::from_secs(5), tokio::net::TcpStream::connect(addr)).await.context("connect timed out")??;
    let (mut rd, mut wr, _) = agentlan_net::connect_initiator(s, &key.private, Some(hub_key)).await?;
    wr.send(&NodeToHub::Hello { protos: vec![PROTO_VERSION], app_ver: env!("CARGO_PKG_VERSION").into(), features: vec![] }).await?;
    wr.send(&NodeToHub::Enroll { token: token.to_string(), alias: alias.to_string() }).await?;
    loop {
        match tokio::time::timeout(Duration::from_secs(10), rd.recv::<HubToNode>()).await?? {
            Some(HubToNode::Enrolled { machine_id, alias }) => return Ok((machine_id, alias)),
            // Already enrolled (same key): the hub answers Welcome directly.
            Some(HubToNode::Welcome { machine_id, alias, .. }) => return Ok((machine_id, alias)),
            Some(HubToNode::Error { code, msg }) => bail!("{code}: {msg}"),
            Some(_) => continue,
            None => bail!("hub closed the connection"),
        }
    }
}

/// Collect this machine's reported metadata.
pub fn machine_info(share_hardware: bool) -> MachineReported {
    use sysinfo::{CpuRefreshKind, MemoryRefreshKind, RefreshKind, System};
    let host = System::host_name().unwrap_or_else(|_| "unknown".into());
    let hostname = host.split('.').next().unwrap_or(&host).to_string();
    let mut r = MachineReported {
        hostname,
        os: std::env::consts::OS.to_string(),
        os_version: System::long_os_version().unwrap_or_default(),
        arch: System::cpu_arch(),
        cpu: None,
        cpu_cores: None,
        ram_gb: None,
        // Only addresses peers can use: LAN and Tailscale (virtual bridges / other VPNs excluded).
        addrs: netif::local_addrs().into_iter().filter(|a| a.kind != netif::AddrKind::Other).map(|a| a.ip.to_string()).collect(),
        agentlan_version: env!("CARGO_PKG_VERSION").to_string(),
    };
    if share_hardware {
        if let Ok(sys) = System::new_with_specifics(
            RefreshKind::nothing().with_cpu(CpuRefreshKind::everything()).with_memory(MemoryRefreshKind::everything()),
        ) {
            r.cpu = sys.cpus().first().map(|c| c.brand().trim().to_string()).filter(|s| !s.is_empty());
            r.cpu_cores = Some(sys.cpus().len() as u32);
            r.ram_gb = Some(((sys.total_memory() as f64) / (1u64 << 30) as f64).round() as u32);
        }
    }
    r
}

/// Wait until this home's node has let go of node.lock. It does that only after closing every
/// client connection, so no session is left talking to a node that's going away. Not just
/// "IPC stopped answering": the old process may still be exiting then. False after `within`.
pub async fn wait_stopped(home: &Path, within: Duration) -> bool {
    let deadline = std::time::Instant::now() + within;
    loop {
        if lock_file(&node_dir(home).join("node.lock")).is_ok() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn lock_file(path: &Path) -> Result<std::fs::File> {
    let f = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(path)?;
    f.try_lock().map_err(|e| anyhow::anyhow!("{} is locked: {e}", path.display()))?;
    Ok(f)
}

fn env_ms(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// Run the node daemon until stopped.
pub async fn run(home: &Path) -> Result<()> {
    run_opts(home, RunOpts::default()).await
}

/// How a node runs: on its own (`agentlan node run`, `agentlan connect`) or inside the
/// server process (`agentlan up`).
#[derive(Clone, Copy, Debug, Default)]
pub struct RunOpts {
    pub with_hub: bool,
}

pub async fn run_opts(home: &Path, opts: RunOpts) -> Result<()> {
    let cfg = load_config(home)?;
    let dir = node_dir(home);
    ensure_private_dir(&dir)?;
    let key = StaticKey::load(&dir.join("node.key"))?;
    // One node per home: hold an OS lock for the life of the process (before touching the socket).
    // Retry for a moment: a node that's stopping holds the lock until its clients are gone
    // (up to ~2 s), and `wait_stopped` takes it for an instant to check.
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    let _lock = loop {
        match lock_file(&dir.join("node.lock")) {
            Ok(f) => break f,
            Err(_) if std::time::Instant::now() < deadline => tokio::time::sleep(Duration::from_millis(50)).await,
            Err(e) => return Err(e.context("another `agentlan node run` is already using this directory")),
        }
    };
    let db = agentlan_store::open(&dir.join("node.db"))?;
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<state::NCmd>();
    let (ctl_tx, ctl_rx) = mpsc::unbounded_channel::<link::LinkCtl>();
    let reported = tokio::task::spawn_blocking({
        let share = cfg.share_hardware;
        move || machine_info(share)
    })
    .await?;
    let mut st = state::NodeState::new(home.to_path_buf(), db, cfg.clone(), reported, ctl_tx, cmd_tx.clone(), tokio::runtime::Handle::current())?;
    st.with_hub = opts.with_hub;
    st.activity("node", None, None, serde_json::json!({"status": "started", "version": node_version(), "withHub": opts.with_hub, "pid": std::process::id()}));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    std::thread::Builder::new().name("agentlan-node-state".into()).spawn(move || st.run(cmd_rx, stop_tx))?;

    // Local IPC first: same-machine messaging works even if the hub never answers.
    let listener = ipc::listen(home)?;
    println!("agentlan node '{}' ready (machine {}); IPC up", cfg.alias, cfg.machine_id);
    let ticker = cmd_tx.clone();
    let tick = tokio::spawn(async move {
        let mut iv = tokio::time::interval(Duration::from_millis(100));
        loop {
            iv.tick().await;
            if ticker.send(state::NCmd::Tick).is_err() {
                break;
            }
        }
    });
    let link = tokio::spawn(link::run(cfg, key, cmd_tx.clone(), ctl_rx, env_ms("AGENTLAN_BACKOFF_MAX_MS", 30_000)));
    // `agentlan node stop` ends only the node: when it shares a process with the server
    // (`agentlan up`), the server keeps running.
    let r = ipc::serve(listener, cmd_tx, stop_rx).await;
    info!("node: stopped");
    tick.abort();
    link.abort();
    drop(_lock);
    // Tests: a node whose process is slow to exit after it stopped (the e2e update test).
    if let Some(ms) = std::env::var("AGENTLAN_DEV_EXIT_DELAY_MS").ok().and_then(|v| v.parse().ok()) {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
    r
}
