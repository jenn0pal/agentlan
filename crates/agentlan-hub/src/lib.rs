//! `agentlan hub`: registry, presence and cross-machine routing.

mod state;

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agentlan_net::keys::{self, StaticKey};
use agentlan_proto::join::JoinCode;
use agentlan_proto::wire::{HubToNode, NodeToHub};
use agentlan_proto::{FEATURE_FILES, PROTO_VERSION, now};
use agentlan_store::rusqlite::{OptionalExtension, params};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tracing::{debug, info, warn};

use state::{Cmd, Hub};

pub const DEFAULT_PORT: u16 = 47820;
/// Connections still proving who they are (handshake, hello, enrollment), in total and
/// per source address, so strangers can't use up the slots enrolled PCs reconnect with.
const MAX_PENDING: usize = 64;
const MAX_PENDING_PER_IP: usize = 8;
/// Connections from enrolled PCs.
const MAX_NODES: usize = 1024;
const ACCEPT_BACKOFF: Duration = Duration::from_millis(200);
/// Largest frame from a peer that hasn't proven it's enrolled (hello, enroll: a few hundred bytes).
const PRE_AUTH_FRAME: usize = 64 * 1024;
static GEN: AtomicU64 = AtomicU64::new(1);

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct HubFile {
    pub net: String,
    pub hub_id: String,
    pub epoch: u64,
    pub listen: String,
    pub heartbeat_ms: u64,
    pub lease_ms: u64,
}

pub fn hub_dir(home: &Path) -> PathBuf {
    home.join("hub")
}

fn file(home: &Path) -> PathBuf {
    hub_dir(home).join("hub.json")
}

pub fn load(home: &Path) -> Result<HubFile> {
    let p = file(home);
    let s = std::fs::read_to_string(&p).with_context(|| format!("no hub here ({}); run `agentlan hub init` first", p.display()))?;
    Ok(serde_json::from_str(&s)?)
}

pub struct InitInfo {
    pub fingerprint: String,
    pub listen: String,
}

/// Create the hub identity (key, config, database) on this PC.
pub fn init(home: &Path, net: &str, listen: &str) -> Result<InitInfo> {
    let dir = hub_dir(home);
    if file(home).exists() {
        bail!("a hub already exists in {}", dir.display());
    }
    std::fs::create_dir_all(&dir)?;
    let key = StaticKey::load_or_create(&dir.join("hub.key"))?;
    let hf = HubFile {
        net: agentlan_proto::ids::normalize_name(net),
        hub_id: agentlan_proto::ids::hub_id(),
        epoch: 1,
        listen: listen.to_string(),
        heartbeat_ms: 10_000,
        lease_ms: 30_000,
    };
    keys::write_private(&file(home), serde_json::to_string_pretty(&hf)?.as_bytes())?;
    let db = agentlan_store::open(&dir.join("hub.db"))?;
    agentlan_store::migrate(&db, state::SCHEMA)?;
    Ok(InitInfo { fingerprint: keys::fingerprint(&key.public), listen: hf.listen })
}

/// Create a one-time join code (stored as a hash in the hub database).
pub fn invite(home: &Path, addrs: Vec<String>, ttl: Duration) -> Result<JoinCode> {
    let hf = load(home)?;
    let dir = hub_dir(home);
    let key = StaticKey::load(&dir.join("hub.key"))?;
    let token = data_encoding::BASE32_NOPAD.encode(&rand::random::<[u8; 20]>());
    let expires = now() + chrono::Duration::from_std(ttl)?;
    let db = agentlan_store::open(&dir.join("hub.db"))?;
    agentlan_store::migrate(&db, state::SCHEMA)?;
    db.execute("INSERT INTO invites(token_hash, expires) VALUES(?1,?2)", params![state::token_hash(&token), expires.to_rfc3339()])?;
    Ok(JoinCode { net: hf.net, addrs, hub_key: keys::b32(&key.public), token, expires })
}

/// Lock a PC out of the network: `pc` is its alias or machine id. A running server picks it
/// up within a second (closes its connection, forgets its agents); it can't reconnect.
/// Returns (machine id, alias).
pub fn revoke(home: &Path, pc: &str) -> Result<(String, String)> {
    let db = agentlan_store::open(&hub_dir(home).join("hub.db"))?;
    agentlan_store::migrate(&db, state::SCHEMA)?;
    let row: Option<(String, String)> = db
        .query_row("SELECT machine_id, alias FROM machines WHERE alias=?1 OR machine_id=?1", params![pc], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let Some((mid, alias)) = row else { bail!("no PC '{pc}' on this server (see `agentlan machines`)") };
    db.execute("UPDATE machines SET revoked=1 WHERE machine_id=?1", params![mid])?;
    Ok((mid, alias))
}

/// Has the running server carried out a revoke (agents removed, connection closed)?
pub fn revoke_applied(home: &Path, machine_id: &str) -> Result<bool> {
    let db = agentlan_store::open(&hub_dir(home).join("hub.db"))?;
    Ok(db.query_row("SELECT state FROM machines WHERE machine_id=?1", params![machine_id], |r| r.get::<_, String>(0))? == "revoked")
}

/// Exclusive advisory lock on `path` (released when the process exits).
pub fn lock_file(path: &Path) -> Result<std::fs::File> {
    let f = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(path)?;
    f.try_lock().map_err(|e| anyhow::anyhow!("{} is locked: {e}", path.display()))?;
    Ok(f)
}

fn env_ms(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// Run the hub until the process is stopped.
pub async fn run(home: &Path, listen_override: Option<String>) -> Result<()> {
    run_with_ready(home, listen_override, None).await
}

/// Like [`run`], but reports the address actually bound (so callers such as
/// `agentlan up` don't have to guess by probing a port).
pub async fn run_with_ready(home: &Path, listen_override: Option<String>, ready: Option<oneshot::Sender<std::net::SocketAddr>>) -> Result<()> {
    let hf = load(home)?;
    let dir = hub_dir(home);
    let key = StaticKey::load(&dir.join("hub.key"))?;
    let heartbeat = env_ms("AGENTLAN_HEARTBEAT_MS", hf.heartbeat_ms);
    let lease = env_ms("AGENTLAN_LEASE_MS", hf.lease_ms);
    // One hub per home: hold an OS lock for the life of the process.
    let _lock = lock_file(&dir.join("hub.lock")).context("another `agentlan hub run` is already using this directory")?;
    // Bind before touching persisted presence, so a failed second start changes nothing.
    let addr = listen_override.unwrap_or(hf.listen.clone());
    let listener = TcpListener::bind(&addr).await.with_context(|| format!("binding {addr}"))?;
    if let Some(r) = ready {
        let _ = r.send(listener.local_addr()?);
    }
    let db = agentlan_store::open(&dir.join("hub.db"))?;
    let hub = Hub::new(db, Duration::from_millis(lease), dir.join("files"))?;
    let (tx, rx) = mpsc::unbounded_channel::<Cmd>();
    std::thread::Builder::new().name("agentlan-hub-state".into()).spawn(move || hub.run(rx))?;
    let ticker = tx.clone();
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(Duration::from_millis(250));
        loop {
            iv.tick().await;
            if ticker.send(Cmd::Tick).is_err() {
                break;
            }
        }
    });
    info!("hub '{}' listening on {} (key {})", hf.net, listener.local_addr()?, keys::fingerprint(&key.public));
    println!("agentlan hub listening on {}", listener.local_addr()?);
    let ctx = ConnCtx {
        private: key.private.clone(),
        cmd: tx,
        hub_id: hf.hub_id.clone(),
        epoch: hf.epoch,
        heartbeat,
        lease,
        nodes: Arc::new(Semaphore::new(MAX_NODES)),
    };
    let gate = Gate::new(MAX_PENDING, MAX_PENDING_PER_IP);
    let mut warned_full: Option<std::time::Instant> = None;
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(s) => s,
            Err(e) => {
                warn!("hub: accept failed: {e}");
                tokio::time::sleep(ACCEPT_BACKOFF).await;
                continue;
            }
        };
        // Never wait for a slot: a full gate closes the new connection right away.
        let Some(pending) = gate.admit(peer.ip()) else {
            if warned_full.is_none_or(|t| t.elapsed() > Duration::from_secs(60)) {
                warn!("hub: too many connections still handshaking (from {peer} among others); turning new ones away");
                warned_full = Some(std::time::Instant::now());
            }
            continue;
        };
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let known = Arc::new(AtomicBool::new(false));
            if let Err(e) = handle_conn(stream, ctx, pending, known.clone()).await {
                if known.load(Ordering::Relaxed) {
                    warn!("hub: connection from {peer} ended: {e:#}");
                } else {
                    log_unknown_peer(peer, &e);
                }
            }
        });
    }
}

/// A connection that failed before the PC proved who it is. Anyone on the network can cause
/// these, so at most one warning a minute reaches the log; the rest are debug lines.
fn log_unknown_peer(peer: SocketAddr, e: &anyhow::Error) {
    static LAST: AtomicU64 = AtomicU64::new(0);
    // The error can quote what the peer sent (an unknown frame type): one short, plain line.
    let e: String = format!("{e:#}").chars().filter(|c| !c.is_control()).take(200).collect();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let last = LAST.load(Ordering::Relaxed);
    if now >= last + 60 && LAST.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_ok() {
        warn!("hub: connection from {peer} failed before it identified itself: {e} (more in the next minute are logged at debug level)");
    } else {
        debug!("hub: connection from {peer} failed before it identified itself: {e}");
    }
}

/// Admission for connections that haven't proven who they are yet.
#[derive(Clone)]
struct Gate {
    slots: Arc<Semaphore>,
    per_ip: Arc<Mutex<HashMap<IpAddr, usize>>>,
    per_ip_max: usize,
}

/// A pending connection's place in the [`Gate`], freed on drop.
struct Pending {
    _slot: OwnedSemaphorePermit,
    ip: IpAddr,
    per_ip: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

impl Gate {
    fn new(total: usize, per_ip_max: usize) -> Self {
        Gate { slots: Arc::new(Semaphore::new(total)), per_ip: Arc::default(), per_ip_max }
    }

    fn admit(&self, ip: IpAddr) -> Option<Pending> {
        let mut per_ip = self.per_ip.lock().unwrap_or_else(|e| e.into_inner());
        if per_ip.get(&ip).is_some_and(|n| *n >= self.per_ip_max) {
            return None;
        }
        // Only addresses holding a slot have an entry, so the map stays as small as the pool.
        let slot = self.slots.clone().try_acquire_owned().ok()?;
        *per_ip.entry(ip).or_insert(0) += 1;
        Some(Pending { _slot: slot, ip, per_ip: self.per_ip.clone() })
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        let mut per_ip = self.per_ip.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = per_ip.get_mut(&self.ip) {
            *n -= 1;
            if *n == 0 {
                per_ip.remove(&self.ip);
            }
        }
    }
}

#[derive(Clone)]
struct ConnCtx {
    private: Vec<u8>,
    cmd: mpsc::UnboundedSender<Cmd>,
    hub_id: String,
    epoch: u64,
    heartbeat: u64,
    lease: u64,
    nodes: Arc<Semaphore>,
}

async fn ask<T>(cmd: &mpsc::UnboundedSender<Cmd>, mk: impl FnOnce(oneshot::Sender<T>) -> Cmd) -> Result<T> {
    let (tx, rx) = oneshot::channel();
    cmd.send(mk(tx)).map_err(|_| anyhow::anyhow!("hub state stopped"))?;
    Ok(rx.await?)
}

/// `enrolled` is set once the peer is an enrolled PC, so later failures are logged in full.
async fn handle_conn(stream: TcpStream, ctx: ConnCtx, pending: Pending, enrolled: Arc<AtomicBool>) -> Result<()> {
    let (mut rd, mut wr, remote) = agentlan_net::accept_responder(stream, &ctx.private).await?;
    rd.set_max_frame(PRE_AUTH_FRAME);
    let first = Duration::from_secs(10);
    let hello: NodeToHub = tokio::time::timeout(first, rd.recv()).await??.context("closed before hello")?;
    let files = match hello {
        NodeToHub::Hello { protos, features, .. } if protos.contains(&PROTO_VERSION) => features.iter().any(|f| f == FEATURE_FILES),
        NodeToHub::Hello { protos, .. } => {
            wr.send(&HubToNode::Error { code: "INCOMPATIBLE_VERSION".into(), msg: format!("hub speaks {PROTO_VERSION}, node speaks {protos:?}") }).await?;
            return Ok(());
        }
        _ => bail!("expected hello"),
    };
    let pubkey = keys::b32(&remote);
    let known = ask(&ctx.cmd, |reply| Cmd::Lookup { pubkey: pubkey.clone(), reply }).await?;
    let (mid, alias) = match known {
        Some(m) if m.revoked => {
            wr.send(&HubToNode::Error { code: "REVOKED".into(), msg: "this machine has been revoked".into() }).await?;
            return Ok(());
        }
        Some(m) => (m.machine_id, m.alias),
        None => match tokio::time::timeout(first, rd.recv::<NodeToHub>()).await?? {
            Some(NodeToHub::Enroll { token, alias }) => {
                match ask(&ctx.cmd, |reply| Cmd::Enroll { pubkey: pubkey.clone(), token, alias, reply }).await? {
                    Ok((mid, alias)) => {
                        wr.send(&HubToNode::Enrolled { machine_id: mid.clone(), alias: alias.clone() }).await?;
                        (mid, alias)
                    }
                    Err(e) => {
                        wr.send(&HubToNode::Error { code: "ENROLL_FAILED".into(), msg: e }).await?;
                        return Ok(());
                    }
                }
            }
            _ => {
                wr.send(&HubToNode::Error { code: "NOT_ENROLLED".into(), msg: "unknown machine key; run `agentlan join <code>`".into() }).await?;
                return Ok(());
            }
        },
    };
    // An enrolled PC: move from the pending gate to the enrolled pool.
    drop(pending);
    enrolled.store(true, Ordering::Relaxed);
    rd.set_max_frame(agentlan_proto::MAX_FRAME);
    let Ok(_slot) = ctx.nodes.clone().try_acquire_owned() else {
        wr.send(&HubToNode::Error { code: "SERVER_FULL".into(), msg: format!("the server already has {MAX_NODES} connections") }).await?;
        return Ok(());
    };
    let cgen = GEN.fetch_add(1, Ordering::Relaxed);
    wr.send(&HubToNode::Welcome {
        proto: PROTO_VERSION,
        hub_id: ctx.hub_id.clone(),
        machine_id: mid.clone(),
        alias,
        conn_gen: cgen,
        heartbeat_ms: ctx.heartbeat,
        lease_ms: ctx.lease,
        epoch: ctx.epoch,
        features: vec![FEATURE_FILES.into()],
    })
    .await?;

    let (otx, mut orx) = mpsc::channel::<HubToNode>(1024);
    let (kill_tx, mut kill_rx) = oneshot::channel::<()>();
    ctx.cmd.send(Cmd::Connected { machine_id: mid.clone(), cgen, tx: otx, kill: kill_tx, files }).ok();
    let writer = tokio::spawn(async move {
        while let Some(f) = orx.recv().await {
            if wr.send(&f).await.is_err() {
                break;
            }
        }
        wr.shutdown().await;
    });
    let lease = Duration::from_millis(ctx.lease);
    let result: Result<()> = loop {
        tokio::select! {
            _ = &mut kill_rx => break Ok(()),
            r = tokio::time::timeout(lease, rd.recv::<NodeToHub>()) => match r {
                Err(_) => break Err(anyhow::anyhow!("no traffic within lease")),
                Ok(Ok(Some(frame))) => { ctx.cmd.send(Cmd::Frame { machine_id: mid.clone(), cgen, frame }).ok(); }
                Ok(Ok(None)) => break Ok(()),
                Ok(Err(e)) => break Err(e),
            }
        }
    };
    ctx.cmd.send(Cmd::Disconnected { machine_id: mid, cgen }).ok();
    writer.abort();
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_gate_caps_handshakes_per_address_and_in_total() {
        let gate = Gate::new(3, 2);
        let a: IpAddr = "192.168.1.50".parse().unwrap();
        let b: IpAddr = "192.168.1.51".parse().unwrap();
        let c: IpAddr = "192.168.1.52".parse().unwrap();
        let a1 = gate.admit(a).unwrap();
        let _a2 = gate.admit(a).unwrap();
        assert!(gate.admit(a).is_none(), "a third handshake from one address is turned away");
        let b1 = gate.admit(b).unwrap();
        assert!(gate.admit(c).is_none(), "the total is capped too");
        drop(b1);
        let _c1 = gate.admit(c).expect("a finished handshake frees its slot");
        drop(a1);
        let _b2 = gate.admit(b).expect("and its address's count");
        assert!(gate.admit(a).is_none(), "the total is full again");
        assert_eq!(gate.per_ip.lock().unwrap().get(&a), Some(&1));
        let d: IpAddr = "192.168.1.53".parse().unwrap();
        assert!(gate.admit(d).is_none());
        assert!(!gate.per_ip.lock().unwrap().contains_key(&d), "a turned-away address leaves no entry");
    }
}
