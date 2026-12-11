//! The hub's single-owner state: registry, presence, routing and mailboxes.
//! Runs on one dedicated thread; every database write happens here.
//!
//! Each command runs inside one SQLite transaction. Outgoing frames are buffered
//! and only published after the commit, so peers never see uncommitted state.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use agentlan_proto::amf::{Amf, Origin, Pick, Target, file_hashes, valid_sha256};
use agentlan_proto::records::{AgentMode, AgentProfile, AgentRecord, EndReason, MachineRecord, MachineReported, PresenceState, Readiness};
use agentlan_proto::wire::{DeliveryState, EventKind, HubToNode, NodeToHub, RegistryEvent, SessionOutcome};
use agentlan_proto::{
    FILE_CHUNK, FILE_HASH_MISMATCH, FILE_IDLE_SECS, FILE_MISSING, FILE_NOT_ALLOWED, FILE_NOT_FOUND, FILE_QUOTA, FILE_TOO_LARGE, HISTORY_DAYS, HUB_FILES_PER_PC, HUB_FILES_TOTAL, MAX_FILE, Ts, now,
};
use agentlan_store::rusqlite::{Connection, OptionalExtension, params};
use agentlan_store::{meta_set, meta_u64};
use anyhow::Result;
use serde::Serialize;
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

pub const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS invites(token_hash TEXT PRIMARY KEY, expires TEXT NOT NULL, used_by TEXT);
CREATE TABLE IF NOT EXISTS machines(
  machine_id TEXT PRIMARY KEY, pubkey TEXT NOT NULL UNIQUE, alias TEXT NOT NULL UNIQUE,
  reported TEXT, labels TEXT NOT NULL DEFAULT '[]', state TEXT NOT NULL DEFAULT 'offline',
  enrolled_at TEXT NOT NULL, last_seen TEXT, revoked INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS agents(
  agent_id TEXT PRIMARY KEY, machine_id TEXT NOT NULL REFERENCES machines(machine_id), name TEXT NOT NULL,
  profile TEXT NOT NULL, state TEXT NOT NULL, readiness TEXT NOT NULL, session_id TEXT,
  fence INTEGER NOT NULL DEFAULT 0, since TEXT, end_reason TEXT, retired INTEGER NOT NULL DEFAULT 0,
  UNIQUE(machine_id, name));
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, ts TEXT NOT NULL, body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS messages(
  msg_id TEXT PRIMARY KEY, from_agent TEXT NOT NULL, origin_machine TEXT NOT NULL, envelope TEXT NOT NULL,
  remote_count INTEGER NOT NULL, created_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS deliveries(
  msg_id TEXT NOT NULL, recipient TEXT NOT NULL, machine_id TEXT NOT NULL, pair_seq INTEGER NOT NULL,
  state TEXT NOT NULL, updated TEXT NOT NULL, PRIMARY KEY(msg_id, recipient));
CREATE TABLE IF NOT EXISTS pair_seq(sender TEXT NOT NULL, recipient TEXT NOT NULL, next INTEGER NOT NULL, PRIMARY KEY(sender, recipient));
CREATE TABLE IF NOT EXISTS journal(msg_id TEXT PRIMARY KEY, machine_id TEXT NOT NULL, body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS files(sha256 TEXT PRIMARY KEY, size INTEGER NOT NULL, stored_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS uploads(machine_id TEXT NOT NULL, sha256 TEXT NOT NULL, at TEXT NOT NULL, PRIMARY KEY(machine_id, sha256));
CREATE TABLE IF NOT EXISTS msg_files(msg_id TEXT NOT NULL, sha256 TEXT NOT NULL, PRIMARY KEY(msg_id, sha256));
CREATE INDEX IF NOT EXISTS msg_files_sha ON msg_files(sha256);
"#;

const FANOUT_CAP: usize = 10;
/// Max deliveries in flight (sent, not yet receipted) per connection.
const WINDOW: usize = 256;
const SNAPSHOT_PAGE: usize = 200;

pub fn token_hash(token: &str) -> String {
    data_encoding::HEXLOWER.encode(&Sha256::digest(token.as_bytes()))
}

fn s<T: Serialize>(v: &T) -> String {
    match serde_json::to_value(v).expect("serializable") {
        serde_json::Value::String(s) => s,
        other => other.to_string(),
    }
}

fn p<T: DeserializeOwned>(text: &str) -> T {
    serde_json::from_value(serde_json::Value::String(text.to_string()))
        .or_else(|_| serde_json::from_str(text))
        .expect("valid stored enum")
}

fn ts(t: &str) -> Option<Ts> {
    t.parse().ok()
}

fn state_rank(s: DeliveryState) -> u8 {
    match s {
        DeliveryState::Accepted => 0,
        DeliveryState::Stored => 1,
        DeliveryState::Surfaced => 2,
        DeliveryState::Acked => 3,
        DeliveryState::Expired => 4,
    }
}

pub struct MachineRow {
    pub machine_id: String,
    pub alias: String,
    pub revoked: bool,
}

pub enum Cmd {
    Lookup { pubkey: String, reply: oneshot::Sender<Option<MachineRow>> },
    Enroll { pubkey: String, token: String, alias: String, reply: oneshot::Sender<Result<(String, String), String>> },
    Connected { machine_id: String, cgen: u64, tx: mpsc::Sender<HubToNode>, kill: oneshot::Sender<()>, files: bool },
    Frame { machine_id: String, cgen: u64, frame: NodeToHub },
    Disconnected { machine_id: String, cgen: u64 },
    Tick,
}

struct Conn {
    cgen: u64,
    tx: mpsc::Sender<HubToNode>,
    kill: Option<oneshot::Sender<()>>,
    /// Deliveries only flow after this connection's resync completed (keeps FIFO).
    ready: bool,
    inflight: HashSet<(String, String)>,
    /// The node announced `files`: the only kind of peer that may be sent file frames.
    files: bool,
}

/// An upload in progress: one per (PC, digest), living only as long as its connection.
struct Upload {
    cgen: u64,
    size: u64,
    got: u64,
    hasher: Sha256,
    file: File,
    path: PathBuf,
    last: Instant,
}

/// Terminal rejection (reported to the sender) vs. storage failure (retry later).
enum SubmitErr {
    Reject(&'static str, String),
    Db(anyhow::Error),
}

impl<E: Into<anyhow::Error>> std::convert::From<E> for SubmitErr {
    fn from(e: E) -> Self {
        SubmitErr::Db(e.into())
    }
}

pub struct Hub {
    db: Connection,
    lease: Duration,
    conns: HashMap<String, Conn>,
    deadlines: HashMap<String, Instant>,
    last_frame: HashMap<String, Instant>,
    /// Frames to publish after the current transaction commits.
    outq: Vec<(String, HubToNode)>,
    /// Machines whose delivery pump should run after commit.
    pump_after: HashSet<String>,
    /// Next housekeeping run (agent expiry for silent PCs, trimming old history).
    housekeeping_at: Instant,
    /// Complete files as `<sha256>`, unfinished uploads in `.partial/`.
    files: PathBuf,
    uploads: HashMap<(String, String), Upload>,
}

impl Hub {
    pub fn new(db: Connection, lease: Duration, files: PathBuf) -> Result<Hub> {
        agentlan_store::migrate(&db, SCHEMA)?;
        // Recover the event sequence if a crash left meta behind the event log.
        let max_ev: i64 = db.query_row("SELECT COALESCE(MAX(seq),0) FROM events", [], |r| r.get(0))?;
        if (max_ev as u64) > meta_u64(&db, "seq")? {
            meta_set(&db, "seq", &max_ev.to_string())?;
        }
        // Hub restart: nobody is connected yet. Sessions stay unconfirmed until nodes resync.
        db.execute("UPDATE agents SET state='lost', end_reason='hub_restart', readiness='detached' WHERE state='online'", [])?;
        db.execute("UPDATE machines SET state='lost' WHERE state='online'", [])?;
        let hub = Hub {
            db,
            lease,
            conns: HashMap::new(),
            deadlines: HashMap::new(),
            last_frame: HashMap::new(),
            outq: Vec::new(),
            pump_after: HashSet::new(),
            housekeeping_at: Instant::now() + agentlan_proto::housekeeping_every().min(Duration::from_secs(60)),
            files,
            uploads: HashMap::new(),
        };
        hub.scan_files()?;
        Ok(hub)
    }

    pub fn run(mut self, mut rx: mpsc::UnboundedReceiver<Cmd>) {
        while let Some(cmd) = rx.blocking_recv() {
            self.handle(cmd);
        }
    }

    fn handle(&mut self, cmd: Cmd) {
        match cmd {
            Cmd::Connected { machine_id, cgen, tx, kill, files } => {
                if let Some(mut old) = self.conns.remove(&machine_id) {
                    info!("hub: {machine_id} reconnected (gen {} → {cgen}); closing old link", old.cgen);
                    self.drop_uploads(&machine_id);
                    if let Some(k) = old.kill.take() {
                        let _ = k.send(());
                    }
                }
                // Revoked between its lookup and now: never registered.
                let revoked = self.db.query_row("SELECT revoked FROM machines WHERE machine_id=?1", params![machine_id], |r| r.get::<_, i64>(0)).unwrap_or(0) != 0;
                if revoked {
                    let _ = kill.send(());
                    return;
                }
                self.conns.insert(machine_id, Conn { cgen, tx, kill: Some(kill), ready: false, inflight: HashSet::new(), files });
            }
            Cmd::Disconnected { machine_id, cgen } => {
                if self.conns.get(&machine_id).is_some_and(|c| c.cgen == cgen) {
                    self.conns.remove(&machine_id);
                    self.drop_uploads(&machine_id);
                    self.start_lease(&machine_id);
                    debug!("hub: {machine_id} disconnected; lease running");
                }
            }
            Cmd::Lookup { pubkey, reply } => {
                let row = self
                    .db
                    .query_row("SELECT machine_id, alias, revoked FROM machines WHERE pubkey=?1", params![pubkey], |r| {
                        Ok(MachineRow { machine_id: r.get(0)?, alias: r.get(1)?, revoked: r.get::<_, i64>(2)? != 0 })
                    })
                    .optional()
                    .unwrap_or(None);
                let _ = reply.send(row);
            }
            Cmd::Enroll { pubkey, token, alias, reply } => {
                let r = self.in_txn(|h| h.enroll(&pubkey, &token, &alias));
                let _ = reply.send(r.unwrap_or_else(|e| Err(e.to_string())));
            }
            Cmd::Tick => {
                let now_i = Instant::now();
                // `agentlan hub revoke` writes the database directly, maybe while this runs.
                if let Ok(gone) = self.in_txn(|h| h.sweep_revoked()) {
                    for mid in gone {
                        self.deadlines.remove(&mid);
                        if let Some(k) = self.conns.remove(&mid).and_then(|mut c| c.kill.take()) {
                            let _ = k.send(());
                        }
                    }
                }
                // Uploads of a connection that went away by another path, or gone quiet.
                let stale: Vec<(String, String)> = self
                    .uploads
                    .iter()
                    .filter(|((m, _), u)| !self.conns.get(m).is_some_and(|c| c.cgen == u.cgen) || u.last.elapsed() > Duration::from_secs(FILE_IDLE_SECS as u64))
                    .map(|(k, _)| k.clone())
                    .collect();
                for k in stale {
                    self.drop_upload(&k);
                }
                if now_i >= self.housekeeping_at {
                    self.housekeeping_at = now_i + agentlan_proto::housekeeping_every();
                    let _ = self.in_txn(|h| h.housekeeping(now()));
                }
                let expired: Vec<String> = self.deadlines.iter().filter(|(_, d)| **d <= now_i).map(|(k, _)| k.clone()).collect();
                if !expired.is_empty() && self.in_txn(|h| h.expire_leases(&expired)).is_ok() {
                    // Only forget the deadlines once the expiry is durable.
                    for mid in expired {
                        self.deadlines.remove(&mid);
                        if let Some(mut c) = self.conns.remove(&mid) {
                            if let Some(k) = c.kill.take() {
                                let _ = k.send(());
                            }
                        }
                    }
                }
            }
            Cmd::Frame { machine_id, cgen, frame } => {
                if !self.conns.get(&machine_id).is_some_and(|c| c.cgen == cgen) {
                    return; // frame from a superseded connection
                }
                self.last_frame.insert(machine_id.clone(), Instant::now());
                let _ = self.in_txn(|h| {
                    h.db.execute("UPDATE machines SET last_seen=?1 WHERE machine_id=?2", params![now().to_rfc3339(), machine_id])?;
                    h.on_frame(&machine_id, frame)
                });
            }
        }
    }

    /// Run `f` in one transaction; publish buffered frames only after commit.
    fn in_txn<T>(&mut self, f: impl FnOnce(&mut Hub) -> Result<T>) -> Result<T> {
        self.db.execute_batch("BEGIN IMMEDIATE")?;
        match f(self) {
            Ok(v) => match self.db.execute_batch("COMMIT") {
                Ok(()) => {
                    self.flush();
                    Ok(v)
                }
                Err(e) => {
                    let _ = self.db.execute_batch("ROLLBACK");
                    self.discard();
                    warn!("hub: commit failed: {e}");
                    Err(e.into())
                }
            },
            Err(e) => {
                let _ = self.db.execute_batch("ROLLBACK");
                self.discard();
                warn!("hub: command failed (rolled back): {e:#}");
                Err(e)
            }
        }
    }

    fn discard(&mut self) {
        self.outq.clear();
        self.pump_after.clear();
    }

    fn flush(&mut self) {
        let q = std::mem::take(&mut self.outq);
        for (mid, f) in q {
            self.deliver_now(&mid, f);
        }
        let pumps: Vec<String> = self.pump_after.drain().collect();
        for mid in pumps {
            if let Err(e) = self.pump(&mid) {
                warn!("hub: pump for {mid} failed: {e:#}");
            }
        }
    }

    fn deliver_now(&mut self, mid: &str, f: HubToNode) {
        let failed = match self.conns.get(mid) {
            Some(c) => c.tx.try_send(f).is_err(),
            None => false,
        };
        if failed {
            warn!("hub: outbound queue to {mid} full or closed; dropping link");
            if let Some(mut c) = self.conns.remove(mid) {
                if let Some(k) = c.kill.take() {
                    let _ = k.send(());
                }
            }
            self.start_lease(mid);
        }
    }

    /// One lease deadline measured from the last frame actually received.
    fn start_lease(&mut self, mid: &str) {
        let base = self.last_frame.get(mid).copied().unwrap_or_else(Instant::now);
        self.deadlines.entry(mid.to_string()).or_insert(base + self.lease);
    }

    fn send(&mut self, mid: &str, f: HubToNode) {
        self.outq.push((mid.to_string(), f));
    }

    /// Every file frame goes out here: an unknown frame type drops an older node's connection.
    fn send_file(&mut self, mid: &str, f: HubToNode) {
        if self.conns.get(mid).is_some_and(|c| c.files) {
            self.send(mid, f);
        } else {
            debug!("hub: not sending a file frame to {mid}: it didn't announce `files`");
        }
    }

    fn file_error(&mut self, mid: &str, sha256: &str, code: &str, msg: &str) {
        self.send_file(mid, HubToNode::FileError { sha256: sha256.into(), code: code.into(), msg: msg.into() });
    }

    // ------------------------------------------------------------------ files (PROPOSAL §18)
    // Disk can't roll back with the database, so: write, hash and rename a file before its row
    // exists, delete a row before its file. Whatever a crash leaves is swept at startup.

    fn file_path(&self, sha: &str) -> PathBuf {
        debug_assert!(valid_sha256(sha));
        self.files.join(sha)
    }

    /// At startup: forget unfinished uploads, files without a row and rows without a file.
    fn scan_files(&self) -> Result<()> {
        let partial = self.files.join(".partial");
        let _ = fs::remove_dir_all(&partial);
        fs::create_dir_all(&partial)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt; // owner-only: the data folder may be readable by others
            fs::set_permissions(&self.files, fs::Permissions::from_mode(0o700))?;
        }
        let rows: HashSet<String> = self.db.prepare("SELECT sha256 FROM files")?.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
        for e in fs::read_dir(&self.files)?.flatten() {
            if e.file_type().is_ok_and(|t| t.is_file()) && !e.file_name().to_str().is_some_and(|n| rows.contains(n)) {
                let _ = fs::remove_file(e.path());
            }
        }
        for sha in rows.iter().filter(|h| !valid_sha256(h) || !self.files.join(h).is_file()) {
            self.db.execute("DELETE FROM files WHERE sha256=?1", params![sha])?;
        }
        Ok(())
    }

    fn reserved(&self, mid: Option<&str>) -> u64 {
        self.uploads.iter().filter(|((m, _), _)| mid.is_none_or(|x| x == m)).map(|(_, u)| u.size).sum()
    }

    fn drop_upload(&mut self, key: &(String, String)) {
        if let Some(u) = self.uploads.remove(key) {
            let path = u.path.clone();
            drop(u); // close the handle first (Windows can't delete an open file)
            let _ = fs::remove_file(path);
        }
    }

    fn drop_uploads(&mut self, mid: &str) {
        let keys: Vec<_> = self.uploads.keys().filter(|(m, _)| m == mid).cloned().collect();
        for k in keys {
            self.drop_upload(&k);
        }
    }

    fn file_offer(&mut self, mid: &str, sha: String, size: u64) -> Result<()> {
        if !valid_sha256(&sha) {
            self.file_error(mid, &sha, FILE_NOT_ALLOWED, "not a sha256 digest");
            return Ok(());
        }
        if size > MAX_FILE {
            self.file_error(mid, &sha, FILE_TOO_LARGE, &format!("files are limited to {MAX_FILE} bytes"));
            return Ok(());
        }
        // A repeated offer restarts the upload: the old partial and its reservation go first.
        self.drop_upload(&(mid.to_string(), sha.clone()));
        // Open uploads per PC: as many as its quota holds at full size. Bounds open files, since
        // many tiny offers would stay under the byte quota.
        if self.uploads.keys().filter(|(m, _)| m == mid).count() as u64 >= HUB_FILES_PER_PC / MAX_FILE {
            self.file_error(mid, &sha, FILE_QUOTA, "too many uploads at once from this PC");
            return Ok(());
        }
        // Only this PC's own earlier upload counts: an offer never reveals anyone else's.
        let mine: Option<u64> = self
            .db
            .query_row("SELECT f.size FROM uploads u JOIN files f USING(sha256) WHERE u.machine_id=?1 AND u.sha256=?2", params![mid, sha], |r| r.get::<_, i64>(0).map(|n| n as u64))
            .optional()?;
        // Only a complete copy counts (a power loss can leave one cut short; it's uploaded again).
        if let Some(have) = mine.filter(|&n| n == size && fs::metadata(self.file_path(&sha)).is_ok_and(|m| m.is_file() && m.len() == n)) {
            self.send_file(mid, HubToNode::FileWant { sha256: sha, offset: have });
            return Ok(());
        }
        let per_pc: i64 = self.db.query_row("SELECT COALESCE(SUM(f.size),0) FROM uploads u JOIN files f USING(sha256) WHERE u.machine_id=?1", params![mid], |r| r.get(0))?;
        let total: i64 = self.db.query_row("SELECT COALESCE(SUM(size),0) FROM files", [], |r| r.get(0))?;
        if per_pc as u64 + self.reserved(Some(mid)) + size > HUB_FILES_PER_PC || total as u64 + self.reserved(None) + size > HUB_FILES_TOTAL {
            self.file_error(mid, &sha, FILE_QUOTA, "the server's file storage is full for this PC or in total");
            return Ok(());
        }
        let path = self.files.join(".partial").join(data_encoding::HEXLOWER.encode(&rand::random::<[u8; 16]>()));
        let file = match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(f) => f,
            Err(e) => {
                warn!("hub: can't create a partial upload in {}: {e}", path.display());
                self.file_error(mid, &sha, FILE_NOT_ALLOWED, "the server can't store files right now");
                return Ok(());
            }
        };
        let Some(cgen) = self.conns.get(mid).map(|c| c.cgen) else { return Ok(()) };
        self.uploads.insert((mid.to_string(), sha.clone()), Upload { cgen, size, got: 0, hasher: Sha256::new(), file, path, last: Instant::now() });
        self.send_file(mid, HubToNode::FileWant { sha256: sha, offset: 0 });
        Ok(())
    }

    fn file_chunk(&mut self, mid: &str, sha: String, offset: u64, data: &str) -> Result<()> {
        let key = (mid.to_string(), sha.clone());
        let cgen = self.conns.get(mid).map(|c| c.cgen);
        let bytes = data_encoding::BASE64.decode(data.as_bytes()).ok().filter(|b| b.len() <= FILE_CHUNK);
        let ok = match (self.uploads.get(&key), &bytes) {
            (Some(u), Some(b)) => Some(u.cgen) == cgen && u.got == offset && u.got + b.len() as u64 <= u.size && (!b.is_empty() || u.size == 0),
            _ => false,
        };
        let Some(bytes) = bytes.filter(|_| ok) else {
            self.drop_upload(&key);
            self.file_error(mid, &sha, FILE_NOT_ALLOWED, "no open offer here, or the chunk is not the next one");
            return Ok(());
        };
        let u = self.uploads.get_mut(&key).expect("checked above");
        if let Err(e) = u.file.write_all(&bytes) {
            warn!("hub: writing an upload failed: {e}");
            self.drop_upload(&key);
            self.file_error(mid, &sha, FILE_NOT_ALLOWED, "the server can't store files right now");
            return Ok(());
        }
        u.hasher.update(&bytes);
        u.got += bytes.len() as u64;
        u.last = Instant::now();
        if u.got < u.size {
            let offset = u.got;
            self.send_file(mid, HubToNode::FileWant { sha256: sha, offset });
            return Ok(());
        }
        let u = self.uploads.remove(&key).expect("checked above");
        let matches = data_encoding::HEXLOWER.encode(&u.hasher.finalize()) == sha;
        let (path, size) = (u.path, u.size);
        // On disk before the sender is told it's stored (it then deletes its copy).
        if let Err(e) = u.file.sync_all() {
            warn!("hub: syncing an upload failed: {e}");
            let _ = fs::remove_file(&path);
            self.file_error(mid, &sha, FILE_NOT_ALLOWED, "the server can't store files right now");
            return Ok(());
        }
        drop(u.file);
        if !matches {
            let _ = fs::remove_file(&path);
            self.file_error(mid, &sha, FILE_HASH_MISMATCH, "the bytes don't match the digest");
            return Ok(());
        }
        let dest = self.file_path(&sha);
        // Same digest means same bytes: a complete copy already there makes the partial a
        // duplicate; one cut short (e.g. by a power loss) is replaced by the verified bytes.
        let renamed = !dest.metadata().is_ok_and(|m| m.len() == size);
        if renamed { fs::rename(&path, &dest) } else { fs::remove_file(&path) }?;
        // The rename too, before the sender drops its copy. A filesystem that can't sync folders
        // is fine; a real error fails the upload like any other disk error here (the send is
        // refused with the reason), and a copy that only this upload placed goes.
        #[cfg(unix)]
        if let Err(e) = File::open(&self.files).and_then(|d| d.sync_all())
            && !matches!(e.kind(), std::io::ErrorKind::Unsupported | std::io::ErrorKind::InvalidInput)
        {
            warn!("hub: syncing the files folder failed: {e}");
            let tracked: Option<i64> = self.db.query_row("SELECT 1 FROM files WHERE sha256=?1", params![sha], |r| r.get(0)).optional()?;
            if renamed && tracked.is_none() {
                let _ = fs::remove_file(&dest);
            }
            self.file_error(mid, &sha, FILE_NOT_ALLOWED, "the server can't store files right now");
            return Ok(());
        }
        let t = now().to_rfc3339();
        self.db.execute("INSERT OR IGNORE INTO files(sha256, size, stored_at) VALUES(?1,?2,?3)", params![sha, size as i64, t])?;
        self.db.execute("INSERT OR REPLACE INTO uploads(machine_id, sha256, at) VALUES(?1,?2,?3)", params![mid, sha, t])?;
        self.send_file(mid, HubToNode::FileStored { sha256: sha });
        Ok(())
    }

    /// Download: one chunk per request, only to a PC with a delivery of an unexpired message
    /// that references the file, or that uploaded it.
    fn file_download(&mut self, mid: &str, sha: String, offset: u64) -> Result<()> {
        let allowed = valid_sha256(&sha)
            && self
                .db
                .query_row(
                    "SELECT 1 WHERE EXISTS(SELECT 1 FROM uploads WHERE machine_id=?1 AND sha256=?2)
                        OR EXISTS(SELECT 1 FROM msg_files f JOIN messages m USING(msg_id) JOIN deliveries d USING(msg_id)
                                  WHERE f.sha256=?2 AND d.machine_id=?1 AND m.expires_at > ?3)",
                    params![mid, sha, now().to_rfc3339()],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
        if !allowed {
            self.file_error(mid, &sha, FILE_NOT_ALLOWED, "this PC has no message that carries that file");
            return Ok(());
        }
        let size: Option<i64> = self.db.query_row("SELECT size FROM files WHERE sha256=?1", params![sha], |r| r.get(0)).optional()?;
        let read = size.and_then(|n| {
            let size = n as u64;
            if offset > size || (offset == size && size != 0) {
                return Some(Err(()));
            }
            let mut buf = vec![0u8; (size - offset).min(FILE_CHUNK as u64) as usize];
            let mut f = File::open(self.file_path(&sha)).ok()?;
            f.seek(SeekFrom::Start(offset)).ok()?;
            f.read_exact(&mut buf).ok()?;
            Some(Ok((buf, size)))
        });
        match read {
            None => self.file_error(mid, &sha, FILE_NOT_FOUND, "the server no longer has that file"),
            Some(Err(())) => self.file_error(mid, &sha, FILE_NOT_ALLOWED, "offset is past the end of the file"),
            Some(Ok((buf, size))) => self.send_file(mid, HubToNode::FileChunk { sha256: sha, offset, data: data_encoding::BASE64.encode(&buf), size }),
        }
        Ok(())
    }

    // ------------------------------------------------------------------ delivery pump

    /// Send accepted deliveries for `mid` in commit order, bounded by WINDOW.
    fn pump(&mut self, mid: &str) -> Result<()> {
        let budget = match self.conns.get(mid) {
            Some(c) if c.ready => WINDOW.saturating_sub(c.inflight.len()),
            _ => return Ok(()),
        };
        if budget == 0 {
            return Ok(());
        }
        let mut st = self.db.prepare(
            "SELECT d.msg_id, d.recipient, d.pair_seq, m.envelope FROM deliveries d JOIN messages m USING(msg_id)
             WHERE d.machine_id=?1 AND d.state='accepted' AND m.expires_at > ?2 ORDER BY d.rowid LIMIT ?3",
        )?;
        let limit = (WINDOW * 2) as i64;
        let rows: Vec<(String, String, i64, String)> =
            st.query_map(params![mid, now().to_rfc3339(), limit], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?.collect::<Result<_, _>>()?;
        drop(st);
        let mut sent = 0;
        for (msg_id, recipient, seq, env) in rows {
            if sent >= budget {
                break;
            }
            let key = (msg_id, recipient.clone());
            if self.conns.get(mid).is_some_and(|c| c.inflight.contains(&key)) {
                continue;
            }
            let envelope: Amf = serde_json::from_str(&env)?;
            match self.conns.get_mut(mid) {
                Some(c) => {
                    c.inflight.insert(key);
                }
                None => break, // link dropped: nothing later may overtake this delivery
            }
            self.deliver_now(mid, HubToNode::Deliver { recipient, pair_seq: seq as u64, envelope });
            if !self.conns.contains_key(mid) {
                break;
            }
            sent += 1;
        }
        Ok(())
    }

    // ------------------------------------------------------------------ enrolment

    /// `Ok(Err(reason))`: the join code was refused, nothing written. Anyone on the network
    /// can send one, so it's not logged as a server fault.
    fn enroll(&mut self, pubkey: &str, token: &str, alias: &str) -> Result<Result<(String, String), String>> {
        let pk = agentlan_net::keys::from_b32(pubkey)?;
        let mid = agentlan_net::keys::machine_id(&pk);
        let h = token_hash(token);
        let inv: Option<(String, Option<String>)> = self
            .db
            .query_row("SELECT expires, used_by FROM invites WHERE token_hash=?1", params![h], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        let Some((expires, used_by)) = inv else { return Ok(Err("unknown join token".into())) };
        match &used_by {
            Some(u) if u != &mid => return Ok(Err("join token already used".into())),
            Some(_) => {}
            None if ts(&expires).is_none_or(|e| e < now()) => return Ok(Err("join token expired".into())),
            None => {}
        }
        let existing: Option<String> = self.db.query_row("SELECT alias FROM machines WHERE machine_id=?1", params![mid], |r| r.get(0)).optional()?;
        let alias = match existing {
            Some(a) => a,
            None => {
                let base = agentlan_proto::ids::normalize_name(alias);
                let base = if base.is_empty() { "pc".to_string() } else { base };
                let mut cand = base.clone();
                let mut i = 2;
                while self.db.query_row("SELECT 1 FROM machines WHERE alias=?1", params![cand], |_| Ok(())).optional()?.is_some() {
                    cand = format!("{base}-{i}");
                    i += 1;
                }
                self.db.execute(
                    "INSERT INTO machines(machine_id, pubkey, alias, enrolled_at) VALUES(?1,?2,?3,?4)",
                    params![mid, pubkey, cand, now().to_rfc3339()],
                )?;
                cand
            }
        };
        self.db.execute("UPDATE invites SET used_by=?1 WHERE token_hash=?2", params![mid, h])?;
        info!("hub: enrolled {mid} as '{alias}'");
        Ok(Ok((mid, alias)))
    }

    // ------------------------------------------------------------------ records

    fn agent_records(&self, where_sql: &str, arg: Option<&str>) -> Result<Vec<AgentRecord>> {
        let sql = format!(
            "SELECT a.profile, a.machine_id, m.alias, a.state, a.readiness, a.session_id, a.since, a.end_reason
             FROM agents a JOIN machines m USING(machine_id) {where_sql} ORDER BY a.rowid"
        );
        let mut st = self.db.prepare(&sql)?;
        let map = |r: &agentlan_store::rusqlite::Row| -> agentlan_store::rusqlite::Result<AgentRecord> {
            let profile: AgentProfile = serde_json::from_str(&r.get::<_, String>(0)?).expect("profile json");
            let alias: String = r.get(2)?;
            Ok(AgentRecord {
                handle: agentlan_proto::ids::handle(&profile.name, &alias),
                profile,
                machine_id: r.get(1)?,
                state: p(&r.get::<_, String>(3)?),
                readiness: p(&r.get::<_, String>(4)?),
                session_id: r.get(5)?,
                since: r.get::<_, Option<String>>(6)?.as_deref().and_then(ts),
                end_reason: r.get::<_, Option<String>>(7)?.map(|e| p(&e)),
            })
        };
        let rows = match arg {
            Some(a) => st.query_map(params![a], map)?.collect::<Result<Vec<_>, _>>()?,
            None => st.query_map([], map)?.collect::<Result<Vec<_>, _>>()?,
        };
        Ok(rows)
    }

    fn agent(&self, agent_id: &str) -> Result<Option<AgentRecord>> {
        Ok(self.agent_records("WHERE a.agent_id=?1", Some(agent_id))?.into_iter().next())
    }

    fn machine_records(&self, one: Option<&str>) -> Result<Vec<MachineRecord>> {
        let sql = "SELECT m.machine_id, m.alias, m.reported, m.labels, m.pubkey, m.state, m.enrolled_at, m.last_seen,
                    (SELECT COUNT(*) FROM agents a WHERE a.machine_id=m.machine_id AND a.state='online')
                   FROM machines m WHERE (?1 IS NULL AND m.revoked=0 OR m.machine_id=?1) ORDER BY m.rowid";
        let mut st = self.db.prepare(sql)?;
        let rows = st
            .query_map(params![one], |r| {
                let pk: String = r.get(4)?;
                Ok(MachineRecord {
                    machine_id: r.get(0)?,
                    alias: r.get(1)?,
                    reported: r.get::<_, Option<String>>(2)?.and_then(|j| serde_json::from_str::<MachineReported>(&j).ok()),
                    labels: serde_json::from_str(&r.get::<_, String>(3)?).unwrap_or_default(),
                    key_fp: agentlan_net::keys::from_b32(&pk).map(|k| agentlan_net::keys::fingerprint(&k)).unwrap_or_default(),
                    state: p(&r.get::<_, String>(5)?),
                    enrolled_at: ts(&r.get::<_, String>(6)?).unwrap_or_else(now),
                    last_seen: r.get::<_, Option<String>>(7)?.as_deref().and_then(ts),
                    agents_online: r.get::<_, i64>(8)? as u32,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    // ------------------------------------------------------------------ events

    /// Append a registry event (inside the current transaction) and queue it for all peers.
    fn emit(&mut self, kind: EventKind, agent: Option<AgentRecord>, machine: Option<MachineRecord>) -> Result<()> {
        let seq = meta_u64(&self.db, "seq")? + 1;
        let ev = RegistryEvent { seq, kind, agent, machine };
        self.db.execute("INSERT INTO events(seq, ts, body) VALUES(?1,?2,?3)", params![seq as i64, now().to_rfc3339(), serde_json::to_string(&ev)?])?;
        meta_set(&self.db, "seq", &seq.to_string())?;
        let ids: Vec<String> = self.conns.keys().cloned().collect();
        for id in ids {
            self.send(&id, HubToNode::Event { event: ev.clone() });
        }
        Ok(())
    }

    fn emit_agent(&mut self, kind: EventKind, agent_id: &str) -> Result<()> {
        let rec = self.agent(agent_id)?;
        self.emit(kind, rec, None)
    }

    /// Forget an agent for good (inside the current transaction): tell every node, then
    /// delete its record. Its deliveries stay and age out with their messages.
    fn remove_agent(&mut self, mut rec: AgentRecord) -> Result<()> {
        let id = rec.profile.agent_id.clone();
        info!("hub: forgetting agent {} ({id})", rec.handle);
        rec.state = PresenceState::Retired;
        rec.readiness = Readiness::Detached;
        rec.session_id = None;
        rec.end_reason = Some(EndReason::Retired);
        self.emit(EventKind::Retired, Some(rec), None)?;
        self.db.execute("DELETE FROM agents WHERE agent_id=?1", params![id])?;
        self.db.execute("DELETE FROM pair_seq WHERE sender=?1 OR recipient=?1", params![id])?;
        Ok(())
    }

    /// Hourly (inside one transaction): forget the agents of PCs not heard from within the
    /// agent expiry (their own nodes remove idle agents; these can't), then drop history
    /// past the history window. Messages stay until then even when expired, because the
    /// server's `agentlan log` reads them.
    fn housekeeping(&mut self, at: Ts) -> Result<()> {
        if let Some(idle) = agentlan_proto::agent_expiry() {
            let cutoff = (at - idle).to_rfc3339();
            let silent = self.agent_records("WHERE a.state != 'online' AND COALESCE(m.last_seen, m.enrolled_at) < ?1", Some(&cutoff))?;
            for a in silent {
                // Workers, scripts and profiles made with `agent add` are the user's: they stay.
                if !self.conns.contains_key(&a.machine_id) && a.profile.mode == AgentMode::Interactive && !a.profile.pinned {
                    self.remove_agent(a)?;
                }
            }
        }
        let keep = (at - chrono::Duration::days(HISTORY_DAYS)).to_rfc3339();
        let at = at.to_rfc3339();
        // The newest message always stays (the log's cursor pages by rowid), and so does one
        // whose delivery changed within the window (e.g. an old message read today).
        let old = "SELECT msg_id FROM messages m WHERE created_at < ?1 AND expires_at < ?2 AND rowid < (SELECT MAX(rowid) FROM messages)
                   AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.msg_id = m.msg_id AND d.updated >= ?1)";
        self.db.execute(&format!("DELETE FROM deliveries WHERE msg_id IN ({old})"), params![keep, at])?;
        self.db.execute(&format!("DELETE FROM messages WHERE msg_id IN ({old})"), params![keep, at])?;
        self.db.execute("DELETE FROM events WHERE ts < ?1 AND seq < (SELECT MAX(seq) FROM events)", params![keep])?;
        self.db.execute("DELETE FROM journal WHERE json_extract(body, '$.createdAt') < ?1", params![keep])?;
        self.db.execute("DELETE FROM invites WHERE used_by IS NULL AND expires < ?1", params![at])?;
        // Files live as long as an unexpired message refers to them; an upload nobody refers
        // to goes after an hour. Rows first, then disk.
        let upload_cutoff = (chrono::DateTime::parse_from_rfc3339(&at)?.to_utc() - chrono::Duration::hours(1)).to_rfc3339();
        self.db.execute("DELETE FROM msg_files WHERE msg_id NOT IN (SELECT msg_id FROM messages WHERE expires_at > ?1)", params![at])?;
        self.db.execute("DELETE FROM uploads WHERE at < ?1 AND sha256 NOT IN (SELECT sha256 FROM msg_files)", params![upload_cutoff])?;
        let mut st = self.db.prepare("SELECT sha256 FROM files WHERE sha256 NOT IN (SELECT sha256 FROM uploads) AND sha256 NOT IN (SELECT sha256 FROM msg_files)")?;
        let unused: Vec<String> = st.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
        drop(st);
        for sha in unused {
            self.db.execute("DELETE FROM files WHERE sha256=?1", params![sha])?;
            if valid_sha256(&sha) {
                let _ = fs::remove_file(self.file_path(&sha));
            }
        }
        Ok(())
    }

    /// PCs newly revoked: forget their agents (so nothing routes to or from them), tell the
    /// other PCs they're gone, and return them so their connections are closed. They can't
    /// reconnect: the hub checks `revoked` before accepting a PC.
    fn sweep_revoked(&mut self) -> Result<Vec<String>> {
        let mut st = self.db.prepare("SELECT machine_id FROM machines WHERE revoked=1 AND state != 'revoked'")?;
        let mids: Vec<String> = st.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
        drop(st);
        for mid in &mids {
            warn!("hub: {mid} was revoked; removing its agents and closing its connection");
            for a in self.agent_records("WHERE a.machine_id=?1", Some(mid))? {
                self.remove_agent(a)?;
            }
            self.db.execute("UPDATE machines SET state='lost' WHERE machine_id=?1", params![mid])?;
            let m = self.machine_records(Some(mid))?.into_iter().next();
            self.emit(EventKind::MachineLost, None, m)?;
            self.db.execute("UPDATE machines SET state='revoked' WHERE machine_id=?1", params![mid])?;
        }
        Ok(mids)
    }

    fn expire_leases(&mut self, expired: &[String]) -> Result<()> {
        for mid in expired {
            let mid = mid.clone();
            info!("hub: lease expired for {mid}");
            let online = self.agent_records("WHERE a.machine_id=?1 AND a.state='online'", Some(&mid))?;
            self.db.execute(
                "UPDATE agents SET state='lost', readiness='detached', end_reason='lease_expired' WHERE machine_id=?1 AND state='online'",
                params![mid],
            )?;
            self.db.execute("UPDATE machines SET state='lost' WHERE machine_id=?1", params![mid])?;
            for a in online {
                self.emit_agent(EventKind::Lost, &a.profile.agent_id)?;
            }
            let m = self.machine_records(Some(&mid))?.into_iter().next();
            self.emit(EventKind::MachineLost, None, m)?;
        }
        Ok(())
    }

    // ------------------------------------------------------------------ frames

    fn on_frame(&mut self, mid: &str, frame: NodeToHub) -> Result<()> {
        match frame {
            NodeToHub::Hello { .. } | NodeToHub::Enroll { .. } | NodeToHub::Pong { .. } => {}
            // A connection that didn't announce `files` gets no side effects from file frames.
            NodeToHub::FileOffer { .. } | NodeToHub::FileChunk { .. } | NodeToHub::FileWant { .. } | NodeToHub::FileError { .. }
                if !self.conns.get(mid).is_some_and(|c| c.files) => {}
            NodeToHub::FileOffer { sha256, size } => self.file_offer(mid, sha256, size)?,
            NodeToHub::FileChunk { sha256, offset, data } => self.file_chunk(mid, sha256, offset, &data)?,
            NodeToHub::FileWant { sha256, offset } => self.file_download(mid, sha256, offset)?,
            NodeToHub::FileError { sha256, .. } => self.drop_upload(&(mid.to_string(), sha256)),
            NodeToHub::Ping { n } => self.send(mid, HubToNode::Pong { n }),
            NodeToHub::MachineInfo { reported } => {
                self.db.execute("UPDATE machines SET reported=?1 WHERE machine_id=?2", params![serde_json::to_string(&reported)?, mid])?;
                let m = self.machine_records(Some(mid))?.into_iter().next();
                self.emit(EventKind::MachineUpdated, None, m)?;
            }
            NodeToHub::Resync { profiles, attached, lifecycle, last_seq: _ } => self.resync(mid, profiles, attached, lifecycle)?,
            NodeToHub::ProfileUpsert { profile } => match self.upsert_profile(mid, &profile) {
                Err(e) => self.send(mid, HubToNode::Error { code: "PROFILE_REJECTED".into(), msg: e.to_string() }),
                Ok(true) => self.emit_agent(EventKind::Updated, &profile.agent_id)?,
                Ok(false) => {}
            },
            NodeToHub::AgentUp { session_id, profile } => {
                if let Err(e) = self.upsert_profile(mid, &profile) {
                    self.send(mid, HubToNode::Error { code: "AGENT_REJECTED".into(), msg: format!("{}: {e}", profile.agent_id) });
                    return Ok(());
                }
                let fence: i64 = self.db.query_row("SELECT fence FROM agents WHERE agent_id=?1", params![profile.agent_id], |r| r.get(0))?;
                let fence = fence as u64 + 1;
                self.db.execute(
                    "UPDATE agents SET state='online', readiness='idle', session_id=?1, fence=?2, since=?3, end_reason=NULL WHERE agent_id=?4",
                    params![session_id, fence as i64, now().to_rfc3339(), profile.agent_id],
                )?;
                self.send(mid, HubToNode::AgentUpAck { agent_id: profile.agent_id.clone(), session_id, fence });
                self.emit_agent(EventKind::Joined, &profile.agent_id)?;
            }
            NodeToHub::AgentDown { agent_id, session_id, fence, reason } => {
                let cur: Option<(String, Option<String>, i64)> = self
                    .db
                    .query_row("SELECT machine_id, session_id, fence FROM agents WHERE agent_id=?1", params![agent_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .optional()?;
                let ok = cur.is_some_and(|(m, s, f)| m == mid && s.as_deref() == Some(session_id.as_str()) && f as u64 == fence);
                if !ok {
                    debug!("hub: ignoring stale AgentDown for {agent_id}");
                    return Ok(());
                }
                self.db.execute(
                    "UPDATE agents SET state='offline', readiness='detached', session_id=NULL, end_reason=?1 WHERE agent_id=?2",
                    params![s(&reason), agent_id],
                )?;
                self.emit_agent(EventKind::Left, &agent_id)?;
            }
            NodeToHub::Submit { agent_id, envelope, local_recipients, exclude, .. } => {
                let msg_id = envelope.id.clone();
                match self.submit(mid, &agent_id, envelope, &local_recipients, &exclude) {
                    Ok((count, recipients)) => self.send(mid, HubToNode::Accepted { msg_id, remote: count, recipients }),
                    Err(SubmitErr::Reject(code, msg)) => self.send(mid, HubToNode::Rejected { msg_id, code: code.into(), msg }),
                    // Storage failure: roll back and stay silent; the node keeps the row and retries.
                    Err(SubmitErr::Db(e)) => return Err(e),
                }
            }
            NodeToHub::Receipt { msg_id, recipient, state } => {
                let cur: Option<(String, String)> = self
                    .db
                    .query_row("SELECT machine_id, state FROM deliveries WHERE msg_id=?1 AND recipient=?2", params![msg_id, recipient], |r| Ok((r.get(0)?, r.get(1)?)))
                    .optional()?;
                if let Some((m, st)) = cur {
                    if m == mid {
                        if state_rank(state) > state_rank(p(&st)) {
                            self.db.execute(
                                "UPDATE deliveries SET state=?1, updated=?2 WHERE msg_id=?3 AND recipient=?4",
                                params![s(&state), now().to_rfc3339(), msg_id, recipient],
                            )?;
                        }
                        if state_rank(state) >= state_rank(DeliveryState::Stored) {
                            if let Some(c) = self.conns.get_mut(mid) {
                                c.inflight.remove(&(msg_id.clone(), recipient.clone()));
                            }
                            self.pump_after.insert(mid.to_string());
                        }
                    }
                }
                self.send(mid, HubToNode::ReceiptAck { msg_id, recipient, state });
            }
            NodeToHub::Journal { entry } => {
                self.db.execute(
                    "INSERT OR IGNORE INTO journal(msg_id, machine_id, body) VALUES(?1,?2,?3)",
                    params![entry.msg_id, mid, serde_json::to_string(&entry)?],
                )?;
                self.send(mid, HubToNode::JournalAck { msg_id: entry.msg_id });
            }
        }
        Ok(())
    }

    fn resync(
        &mut self,
        mid: &str,
        profiles: Vec<AgentProfile>,
        attached: Vec<agentlan_proto::wire::AttachedSession>,
        lifecycle: Vec<agentlan_proto::wire::SessionLifecycle>,
    ) -> Result<()> {
        let mut outcomes = Vec::new();
        for l in &lifecycle {
            debug!("hub: offline session {} for {} ({:?})", l.session_id, l.agent_id, l.reason);
        }
        // Agents of this machine that were online/lost but are no longer attached: they left.
        let attached_ids: Vec<&str> = attached.iter().map(|a| a.agent_id.as_str()).collect();
        for a in self.agent_records("WHERE a.machine_id=?1 AND a.state IN ('online','lost')", Some(mid))? {
            if !attached_ids.contains(&a.profile.agent_id.as_str()) {
                self.db.execute(
                    "UPDATE agents SET state='offline', readiness='detached', session_id=NULL, end_reason='left' WHERE agent_id=?1",
                    params![a.profile.agent_id],
                )?;
                self.emit_agent(EventKind::Left, &a.profile.agent_id)?;
            }
        }
        // Agents this PC no longer has (removed or expired there): forget them. The node
        // sends every profile it has, so anything missing is gone for good.
        let have: HashSet<&str> = profiles.iter().map(|p| p.agent_id.as_str()).chain(attached.iter().map(|a| a.agent_id.as_str())).collect();
        for a in self.agent_records("WHERE a.machine_id=?1 AND a.state != 'online'", Some(mid))? {
            if !have.contains(a.profile.agent_id.as_str()) {
                self.remove_agent(a)?;
            }
        }
        // Profiles after removals: a new agent may reuse a removed one's name.
        for prof in &profiles {
            match self.upsert_profile(mid, prof) {
                Ok(true) => self.emit_agent(EventKind::Updated, &prof.agent_id)?,
                Ok(_) => {}
                Err(e) => outcomes.push(SessionOutcome {
                    agent_id: prof.agent_id.clone(),
                    session_id: String::new(),
                    outcome: "rejected".into(),
                    fence: None,
                    reason: Some(e.to_string()),
                }),
            }
        }
        for sess in &attached {
            let row: Option<(String, String, Option<String>, i64, i64)> = self
                .db
                .query_row(
                    "SELECT machine_id, state, session_id, fence, retired FROM agents WHERE agent_id=?1",
                    params![sess.agent_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .optional()?;
            let reject = |why: &str| SessionOutcome {
                agent_id: sess.agent_id.clone(),
                session_id: sess.session_id.clone(),
                outcome: "rejected".into(),
                fence: None,
                reason: Some(why.into()),
            };
            let Some((owner, state, cur_sess, fence, retired)) = row else {
                outcomes.push(reject("unknown agent"));
                continue;
            };
            if owner != mid {
                outcomes.push(reject("not owned by this machine"));
                continue;
            }
            if retired != 0 {
                outcomes.push(reject("retired"));
                continue;
            }
            let fence = fence as u64 + 1;
            let continued = state == "online" && cur_sess.as_deref() == Some(sess.session_id.as_str());
            self.db.execute(
                "UPDATE agents SET state='online', readiness=CASE WHEN readiness='detached' THEN 'idle' ELSE readiness END,
                 session_id=?1, fence=?2, since=COALESCE(CASE WHEN session_id=?1 THEN since END, ?3), end_reason=NULL WHERE agent_id=?4",
                params![sess.session_id, fence as i64, sess.since.to_rfc3339(), sess.agent_id],
            )?;
            if !continued {
                self.emit_agent(EventKind::Joined, &sess.agent_id)?;
            }
            outcomes.push(SessionOutcome {
                agent_id: sess.agent_id.clone(),
                session_id: sess.session_id.clone(),
                outcome: if continued { "continued" } else { "registered" }.into(),
                fence: Some(fence),
                reason: None,
            });
        }
        let was: String = self.db.query_row("SELECT state FROM machines WHERE machine_id=?1", params![mid], |r| r.get(0))?;
        self.db.execute("UPDATE machines SET state='online' WHERE machine_id=?1", params![mid])?;
        if was != "online" {
            let m = self.machine_records(Some(mid))?.into_iter().next();
            self.emit(EventKind::MachineOnline, None, m)?;
        }
        self.deadlines.remove(mid);
        self.send(mid, HubToNode::ResyncAck { outcomes });
        // Snapshot at the current sequence (covers every event emitted above), paged.
        let seq = meta_u64(&self.db, "seq")?;
        let machines = self.machine_records(None)?;
        let agents = self.agent_records("", None)?;
        let pages: Vec<Vec<AgentRecord>> = if agents.is_empty() { vec![vec![]] } else { agents.chunks(SNAPSHOT_PAGE).map(|c| c.to_vec()).collect() };
        let n = pages.len();
        for (i, page) in pages.into_iter().enumerate() {
            let ms = if i == 0 { machines.clone() } else { vec![] };
            self.send(mid, HubToNode::Snapshot { seq, machines: ms, agents: page, more: i + 1 < n });
        }
        // Deliveries flow only now, oldest first.
        if let Some(c) = self.conns.get_mut(mid) {
            c.ready = true;
            c.inflight.clear();
        }
        self.pump_after.insert(mid.to_string());
        Ok(())
    }

    /// Returns true if the stored profile changed.
    fn upsert_profile(&mut self, mid: &str, prof: &AgentProfile) -> Result<bool> {
        let row: Option<(String, i64, String)> = self
            .db
            .query_row("SELECT machine_id, retired, profile FROM agents WHERE agent_id=?1", params![prof.agent_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?;
        let json = serde_json::to_string(prof)?;
        match row {
            Some((owner, _, _)) if owner != mid => anyhow::bail!("agent {} belongs to another machine", prof.agent_id),
            Some((_, retired, _)) if retired != 0 => anyhow::bail!("agent {} is retired", prof.agent_id),
            Some((_, _, cur)) if cur == json => Ok(false),
            Some(_) => {
                self.db.execute("UPDATE agents SET name=?1, profile=?2 WHERE agent_id=?3", params![prof.name, json, prof.agent_id])?;
                Ok(true)
            }
            None => {
                self.db.execute(
                    "INSERT INTO agents(agent_id, machine_id, name, profile, state, readiness) VALUES(?1,?2,?3,?4,'offline','detached')",
                    params![prof.agent_id, mid, prof.name, json],
                )?;
                Ok(true)
            }
        }
    }

    /// Commit a submission (inside the current transaction) and schedule deliveries.
    /// Submits are durable traffic: they use the node-authenticated path; fences guard
    /// live session mutations (AgentDown) instead.
    fn submit(&mut self, mid: &str, agent_id: &str, mut env: Amf, local_recipients: &[String], exclude: &[String]) -> Result<(u32, Vec<String>), SubmitErr> {
        let sender = self.agent(agent_id)?.ok_or_else(|| SubmitErr::Reject("UNKNOWN_SENDER", agent_id.into()))?;
        if sender.machine_id != mid {
            return Err(SubmitErr::Reject("NOT_OWNER", format!("{agent_id} does not belong to this machine")));
        }
        if sender.state == PresenceState::Retired {
            return Err(SubmitErr::Reject("RETIRED", agent_id.into()));
        }
        // Dedup is scoped to the sender: a retry returns the original result; reuse by
        // another sender is a conflict, never a silent success.
        let prev: Option<(String, i64)> =
            self.db.query_row("SELECT from_agent, remote_count FROM messages WHERE msg_id=?1", params![env.id], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
        if let Some((from, count)) = prev {
            if from == agent_id {
                let mut st = self.db.prepare("SELECT recipient FROM deliveries WHERE msg_id=?1 ORDER BY rowid")?;
                let r: Vec<String> = st.query_map(params![env.id], |row| row.get(0))?.collect::<Result<_, _>>()?;
                return Ok((count as u32, r));
            }
            return Err(SubmitErr::Reject("ID_CONFLICT", format!("message id {} was already used by another sender", env.id)));
        }
        env.from.agent = sender.profile.agent_id.clone();
        env.from.handle = Some(sender.handle.clone());
        env.from.role = Some(sender.profile.role.clone());
        env.from.origin = Origin::Agent;
        env.validate().map_err(|e| SubmitErr::Reject("INVALID", e.to_string()))?;
        // The pump never forwards expired mail, so accepting it would report a send that can't happen.
        if env.expires_at <= now() {
            return Err(SubmitErr::Reject("EXPIRED", format!("message {} expired at {} before it reached the server", env.id, env.expires_at)));
        }

        // A message never arrives before its file: this PC must have uploaded every file it names.
        let hashes = file_hashes(&env);
        for h in &hashes {
            let held = valid_sha256(h)
                && self
                    .db
                    .query_row("SELECT 1 FROM uploads u JOIN files USING(sha256) WHERE u.machine_id=?1 AND u.sha256=?2", params![mid, h], |_| Ok(()))
                    .optional()?
                    .is_some();
            if !held {
                return Err(SubmitErr::Reject(FILE_MISSING, format!("file {h} was not uploaded by this PC")));
            }
        }

        let all = self.agent_records("WHERE a.retired=0", None)?;
        let remote = |a: &&AgentRecord| a.machine_id != mid && a.profile.agent_id != agent_id;
        let online = |a: &&AgentRecord| a.state == PresenceState::Online;
        let project_ok = |a: &AgentRecord, pr: &Option<String>| pr.as_ref().is_none_or(|p| agentlan_proto::ids::project_matches(a.profile.project.as_deref(), p));
        let mut recips: Vec<AgentRecord> = match &env.to {
            Target::Agent { agent } => all.iter().filter(remote).filter(|a| &a.profile.agent_id == agent).cloned().collect(),
            Target::Handle { handle } => all.iter().filter(remote).filter(|a| a.handle == handle.trim_start_matches('@')).cloned().collect(),
            Target::Role { role, project, .. } => all.iter().filter(remote).filter(online).filter(|a| &a.profile.role == role && project_ok(a, project)).cloned().collect(),
            Target::Project { project, .. } => {
                all.iter().filter(remote).filter(online).filter(|a| agentlan_proto::ids::project_matches(a.profile.project.as_deref(), project)).cloned().collect()
            }
            Target::Machine { machine } => {
                all.iter().filter(remote).filter(online).filter(|a| &a.machine_id == machine || a.handle.ends_with(&format!("@{machine}"))).cloned().collect()
            }
            Target::All => all.iter().filter(remote).filter(online).cloned().collect(),
        };
        // A qualified project target prefers exact project matches over folder-name fallbacks.
        match &env.to {
            Target::Role { project: Some(pr), .. } | Target::Project { project: pr, .. } => {
                recips = agentlan_proto::ids::prefer_exact_project(recips, pr, |a| a.profile.project.as_deref());
            }
            _ => {}
        }
        // Loop guard: the sender's node has paused these pairs.
        recips.retain(|a| !exclude.contains(&a.profile.agent_id));
        if matches!(&env.to, Target::Role { pick: Pick::One, .. } | Target::Project { pick: Pick::One, .. }) {
            if !local_recipients.is_empty() {
                recips.clear();
            } else if recips.iter().any(|a| self.conns.contains_key(&a.machine_id)) {
                // A live agent whose node is actually connected (not one still in its lease
                // after a disconnect), preferring an idle one.
                recips.retain(|a| self.conns.contains_key(&a.machine_id));
                let i = recips.iter().position(|a| a.readiness == Readiness::Idle).unwrap_or(0);
                recips = vec![recips.swap_remove(i)];
            } else {
                // Nobody live: a wake-enabled worker whose node is connected can take it
                // (its node starts it). Broadcasts never wake anyone.
                let wanted = |a: &AgentRecord| match &env.to {
                    Target::Role { role, project, .. } => &a.profile.role == role && project_ok(a, project),
                    Target::Project { project, .. } => agentlan_proto::ids::project_matches(a.profile.project.as_deref(), project),
                    _ => false,
                };
                let mut cands: Vec<AgentRecord> = all
                    .iter()
                    .filter(remote)
                    .filter(|a| wanted(a) && a.profile.capabilities.iter().any(|c| c == "wake") && !exclude.contains(&a.profile.agent_id) && self.conns.contains_key(&a.machine_id))
                    .cloned()
                    .collect();
                if let Target::Role { project: Some(pr), .. } | Target::Project { project: pr, .. } = &env.to {
                    cands = agentlan_proto::ids::prefer_exact_project(cands, pr, |a| a.profile.project.as_deref());
                }
                cands.truncate(1);
                recips = cands;
            }
        }
        if env.to.is_direct() && recips.is_empty() && local_recipients.is_empty() {
            return Err(SubmitErr::Reject("UNKNOWN_RECIPIENT", format!("no agent matches {:?}", env.to)));
        }
        if !env.to.is_direct() && recips.len() + local_recipients.len() > FANOUT_CAP {
            return Err(SubmitErr::Reject("FANOUT_CAP", format!("{} recipients exceeds the cap of {FANOUT_CAP}", recips.len() + local_recipients.len())));
        }

        self.db.execute(
            "INSERT INTO messages(msg_id, from_agent, origin_machine, envelope, remote_count, created_at, expires_at) VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![env.id, agent_id, mid, serde_json::to_string(&env)?, recips.len() as i64, env.created_at.to_rfc3339(), env.expires_at.to_rfc3339()],
        )?;
        for h in &hashes {
            self.db.execute("INSERT OR IGNORE INTO msg_files(msg_id, sha256) VALUES(?1,?2)", params![env.id, h])?;
        }
        for r in &recips {
            let seq: i64 = self.db.query_row(
                "INSERT INTO pair_seq(sender, recipient, next) VALUES(?1,?2,1)
                 ON CONFLICT(sender, recipient) DO UPDATE SET next=next+1 RETURNING next",
                params![agent_id, r.profile.agent_id],
                |row| row.get(0),
            )?;
            self.db.execute(
                "INSERT INTO deliveries(msg_id, recipient, machine_id, pair_seq, state, updated) VALUES(?1,?2,?3,?4,'accepted',?5)",
                params![env.id, r.profile.agent_id, r.machine_id, seq, now().to_rfc3339()],
            )?;
            self.pump_after.insert(r.machine_id.clone());
        }
        Ok((recips.len() as u32, recips.iter().map(|r| r.profile.agent_id.clone()).collect()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agentlan_proto::wire::AttachedSession;

    fn test_dir() -> PathBuf {
        std::env::temp_dir().join(format!("agentlan-hub-test-{}", data_encoding::HEXLOWER.encode(&rand::random::<[u8; 8]>())))
    }

    fn hub() -> Hub {
        Hub::new(Connection::open_in_memory().unwrap(), Duration::from_secs(10), test_dir()).unwrap()
    }

    fn machine(h: &Hub, mid: &str, last_seen: &str) {
        h.db.execute("INSERT INTO machines(machine_id, pubkey, alias, enrolled_at, last_seen) VALUES(?1,?1,?1,?2,?2)", params![mid, last_seen]).unwrap();
    }

    fn prof(id: &str, mode: AgentMode) -> AgentProfile {
        AgentProfile { agent_id: id.into(), name: id.into(), role: "r".into(), project: None, runner: "t".into(), mode, capabilities: vec![], description: None, pinned: false }
    }

    fn col(h: &Hub, sql: &str) -> Vec<String> {
        let mut st = h.db.prepare(sql).unwrap();
        st.query_map([], |r| r.get::<_, String>(0)).unwrap().map(|x| x.unwrap()).collect()
    }

    fn retired(h: &Hub) -> Vec<String> {
        col(h, "SELECT json_extract(body, '$.agent.agentId') FROM events WHERE json_extract(body, '$.kind') = 'retired' ORDER BY seq")
    }

    #[test]
    fn resync_forgets_agents_the_pc_no_longer_has() {
        let mut h = hub();
        let t = now().to_rfc3339();
        machine(&h, "m1", &t);
        machine(&h, "m2", &t);
        for id in ["a_keep", "a_gone", "a_live"] {
            h.upsert_profile("m1", &prof(id, AgentMode::Interactive)).unwrap();
        }
        h.upsert_profile("m2", &prof("b_other", AgentMode::Interactive)).unwrap();
        let attached = vec![AttachedSession { agent_id: "a_live".into(), session_id: "ses_1".into(), since: now() }];
        h.resync("m1", vec![prof("a_keep", AgentMode::Interactive), prof("a_live", AgentMode::Interactive)], attached, vec![]).unwrap();
        assert_eq!(col(&h, "SELECT agent_id FROM agents ORDER BY agent_id"), ["a_keep", "a_live", "b_other"]);
        assert_eq!(retired(&h), ["a_gone"]);

        // Removed, then a new agent under the same name (new id), already attached: the old
        // record goes first, so the new one is accepted and its session registered.
        let mut fresh = prof("a_new", AgentMode::Interactive);
        fresh.name = "a_keep".into();
        let attached = vec![AttachedSession { agent_id: "a_new".into(), session_id: "ses_2".into(), since: now() }];
        h.resync("m1", vec![fresh, prof("a_live", AgentMode::Interactive)], attached, vec![]).unwrap();
        assert_eq!(col(&h, "SELECT agent_id || '/' || name || '/' || state FROM agents WHERE machine_id='m1' ORDER BY agent_id"), ["a_live/a_live/offline", "a_new/a_keep/online"]);
        assert!(!h.outq.iter().any(|(_, f)| matches!(f, HubToNode::ResyncAck { outcomes } if outcomes.iter().any(|o| o.outcome == "rejected"))));
    }

    #[test]
    fn expired_mail_is_rejected_not_accepted() {
        let mut h = hub();
        let t = now().to_rfc3339();
        machine(&h, "m1", &t);
        machine(&h, "m2", &t);
        h.upsert_profile("m1", &prof("a1", AgentMode::Interactive)).unwrap();
        h.upsert_profile("m2", &prof("b1", AgentMode::Interactive)).unwrap();
        let mail = |id: &str, expires: Ts| -> Amf {
            serde_json::from_value(serde_json::json!({
                "amf": "1.0", "id": id, "threadId": id, "from": {"agent": "a1", "origin": "agent"}, "to": {"kind": "agent", "agent": "b1"},
                "intent": "chat", "subject": "hi", "createdAt": expires - chrono::Duration::hours(24), "expiresAt": expires,
            }))
            .unwrap()
        };
        // Queued while the server was away, so it arrives after its expiry.
        match h.submit("m1", "a1", mail("msg_late", now() - chrono::Duration::hours(6)), &[], &[]) {
            Err(SubmitErr::Reject(code, _)) => assert_eq!(code, "EXPIRED"),
            Err(SubmitErr::Db(e)) => panic!("{e}"),
            Ok(r) => panic!("accepted an expired message: {r:?}"),
        }
        assert!(col(&h, "SELECT msg_id FROM messages").is_empty());
        let ok = h.submit("m1", "a1", mail("msg_fresh", now() + chrono::Duration::hours(1)), &[], &[]).ok().unwrap();
        assert_eq!(ok, (1, vec!["b1".to_string()]));
    }

    #[test]
    fn a_refused_join_code_is_an_answer_not_a_server_fault() {
        let mut h = hub();
        let key = agentlan_net::keys::b32(&[7u8; 32]);
        let r = h.in_txn(|h| h.enroll(&key, "not-a-real-token", "pc")).unwrap();
        assert_eq!(r, Err("unknown join token".to_string()));
        assert!(col(&h, "SELECT machine_id FROM machines").is_empty());
    }

    #[test]
    fn housekeeping_forgets_silent_pcs_and_trims_old_history() {
        let mut h = hub();
        let at: Ts = "2026-06-01T00:00:00Z".parse().unwrap();
        let (long_ago, recent) = ("2026-05-01T00:00:00+00:00", "2026-05-31T00:00:00+00:00");
        machine(&h, "m_silent", long_ago);
        machine(&h, "m_recent", recent);
        h.upsert_profile("m_silent", &prof("s_chat", AgentMode::Interactive)).unwrap();
        h.upsert_profile("m_silent", &prof("s_worker", AgentMode::Worker)).unwrap();
        let mut mine = prof("s_mine", AgentMode::Interactive);
        mine.pinned = true;
        h.upsert_profile("m_silent", &mine).unwrap();
        h.upsert_profile("m_recent", &prof("r_chat", AgentMode::Interactive)).unwrap();
        // Expired and old: goes. Recent: stays. Old and expired but the newest row: stays.
        for (id, created, expires) in [
            ("m_old", long_ago, "2026-05-02T00:00:00+00:00"),
            ("m_read_today", long_ago, "2026-05-02T00:00:00+00:00"),
            ("m_recent", recent, "2026-06-01T00:00:00+00:00"),
            ("m_last", long_ago, long_ago),
        ] {
            h.db.execute(
                "INSERT INTO messages(msg_id, from_agent, origin_machine, envelope, remote_count, created_at, expires_at) VALUES(?1,'r_chat','m_recent','{}',1,?2,?3)",
                params![id, created, expires],
            )
            .unwrap();
            h.db.execute("INSERT INTO deliveries(msg_id, recipient, machine_id, pair_seq, state, updated) VALUES(?1,'s_chat','m_silent',1,'acked',?2)", params![id, created])
                .unwrap();
        }
        h.db.execute("UPDATE deliveries SET updated=?1 WHERE msg_id='m_read_today'", params![recent]).unwrap();
        for (seq, ts) in [(100, long_ago), (101, recent)] {
            h.db.execute("INSERT INTO events(seq, ts, body) VALUES(?1,?2,'{}')", params![seq, ts]).unwrap();
        }
        meta_set(&h.db, "seq", "101").unwrap();
        for (id, created) in [("j_old", "2026-05-01T00:00:00Z"), ("j_new", "2026-05-31T00:00:00Z")] {
            h.db.execute("INSERT INTO journal(msg_id, machine_id, body) VALUES(?1,'m_recent',?2)", params![id, format!(r#"{{"createdAt":"{created}"}}"#)]).unwrap();
        }
        for (hash, expires, used) in [("i_stale", long_ago, None), ("i_used", long_ago, Some("m_recent")), ("i_open", "2026-06-02T00:00:00+00:00", None)] {
            h.db.execute("INSERT INTO invites(token_hash, expires, used_by) VALUES(?1,?2,?3)", params![hash, expires, used]).unwrap();
        }

        h.housekeeping(at).unwrap();

        assert_eq!(col(&h, "SELECT agent_id FROM agents ORDER BY agent_id"), ["r_chat", "s_mine", "s_worker"]);
        assert_eq!(retired(&h), ["s_chat"]);
        assert_eq!(col(&h, "SELECT msg_id FROM messages ORDER BY msg_id"), ["m_last", "m_read_today", "m_recent"]);
        assert_eq!(col(&h, "SELECT msg_id FROM deliveries ORDER BY msg_id"), ["m_last", "m_read_today", "m_recent"]);
        assert_eq!(col(&h, "SELECT CAST(seq AS TEXT) FROM events WHERE seq <= 101 ORDER BY seq"), ["101"]);
        assert_eq!(col(&h, "SELECT msg_id FROM journal"), ["j_new"]);
        assert_eq!(col(&h, "SELECT token_hash FROM invites ORDER BY token_hash"), ["i_open", "i_used"]);
    }

    // ------------------------------------------------------------------ file transfer

    use agentlan_proto::amf::MT_FILE_REF;
    use agentlan_proto::{FILE_CHUNK, HUB_FILES_TOTAL, MAX_FILE};

    fn connect(h: &mut Hub, mid: &str, cgen: u64, files: bool) -> mpsc::Receiver<HubToNode> {
        let (tx, rx) = mpsc::channel(1024);
        let (kill, _) = oneshot::channel();
        h.handle(Cmd::Connected { machine_id: mid.into(), cgen, tx, kill, files });
        rx
    }

    fn send_frame(h: &mut Hub, mid: &str, cgen: u64, frame: NodeToHub) {
        h.handle(Cmd::Frame { machine_id: mid.into(), cgen, frame });
    }

    fn got(rx: &mut mpsc::Receiver<HubToNode>) -> Vec<HubToNode> {
        std::iter::from_fn(|| rx.try_recv().ok()).collect()
    }

    fn sha(b: &[u8]) -> String {
        data_encoding::HEXLOWER.encode(&Sha256::digest(b))
    }

    fn bytes(n: usize) -> Vec<u8> {
        (0..n).map(|i| (i * 7 + 3) as u8).collect()
    }

    /// Offer, then answer every `FileWant` with the next chunk. Returns the last reply.
    fn upload_raw(h: &mut Hub, rx: &mut mpsc::Receiver<HubToNode>, mid: &str, cgen: u64, digest: &str, body: &[u8]) -> HubToNode {
        send_frame(h, mid, cgen, NodeToHub::FileOffer { sha256: digest.into(), size: body.len() as u64 });
        loop {
            let reply = got(rx).pop().expect("a reply");
            let HubToNode::FileWant { offset, .. } = reply else { return reply };
            if offset as usize >= body.len() {
                return reply;
            }
            let end = (offset as usize + FILE_CHUNK).min(body.len());
            let data = data_encoding::BASE64.encode(&body[offset as usize..end]);
            send_frame(h, mid, cgen, NodeToHub::FileChunk { sha256: digest.into(), offset, data });
        }
    }

    fn upload(h: &mut Hub, rx: &mut mpsc::Receiver<HubToNode>, mid: &str, cgen: u64, body: &[u8]) -> String {
        let d = sha(body);
        assert_eq!(upload_raw(h, rx, mid, cgen, &d, body), HubToNode::FileStored { sha256: d.clone() });
        d
    }

    fn code(f: &HubToNode) -> &str {
        match f {
            HubToNode::FileError { code, .. } => code,
            other => panic!("expected a FileError, got {other:?}"),
        }
    }

    fn partials(h: &Hub) -> usize {
        fs::read_dir(h.files.join(".partial")).unwrap().count()
    }

    fn mail_with(id: &str, from: &str, to: &str, digests: &[&str]) -> Amf {
        let parts: Vec<_> = digests.iter().map(|d| serde_json::json!({"mediaType": MT_FILE_REF, "filename": "x.bin", "data": {"path": "x.bin", "sha256": d}})).collect();
        serde_json::from_value(serde_json::json!({
            "amf": "1.0", "id": id, "threadId": id, "from": {"agent": from, "origin": "agent"}, "to": {"kind": "agent", "agent": to},
            "intent": "chat", "subject": "hi", "parts": parts, "createdAt": now(), "expiresAt": now() + chrono::Duration::hours(24),
        }))
        .unwrap()
    }

    fn two_pcs() -> Hub {
        let mut h = hub();
        let t = now().to_rfc3339();
        for (m, a) in [("m1", "a1"), ("m2", "b1")] {
            machine(&h, m, &t);
            h.upsert_profile(m, &prof(a, AgentMode::Interactive)).unwrap();
        }
        h
    }

    #[test]
    fn an_offer_never_reveals_another_pcs_upload() {
        let mut h = two_pcs();
        let (mut r1, mut r2) = (connect(&mut h, "m1", 1, true), connect(&mut h, "m2", 2, true));
        let body = bytes(1000);
        let d = upload(&mut h, &mut r1, "m1", 1, &body);
        send_frame(&mut h, "m2", 2, NodeToHub::FileOffer { sha256: d.clone(), size: 1000 });
        assert_eq!(got(&mut r2), [HubToNode::FileWant { sha256: d.clone(), offset: 0 }], "m2 is asked for the whole file");
        send_frame(&mut h, "m1", 1, NodeToHub::FileOffer { sha256: d.clone(), size: 1000 });
        assert_eq!(got(&mut r1), [HubToNode::FileWant { sha256: d, offset: 1000 }], "m1 already has it stored");
    }

    #[test]
    fn a_chunk_that_is_not_the_next_one_is_refused_and_ends_the_upload() {
        let mut h = two_pcs();
        let mut r1 = connect(&mut h, "m1", 1, true);
        let d = sha(b"x");
        let chunk = |offset| NodeToHub::FileChunk { sha256: d.clone(), offset, data: data_encoding::BASE64.encode(b"x") };
        send_frame(&mut h, "m1", 1, chunk(0));
        assert_eq!(code(&got(&mut r1)[0]), "NOT_ALLOWED", "no offer yet");
        send_frame(&mut h, "m1", 1, NodeToHub::FileOffer { sha256: d.clone(), size: 600_000 });
        got(&mut r1);
        send_frame(&mut h, "m1", 1, chunk(5));
        assert_eq!(code(&got(&mut r1)[0]), "NOT_ALLOWED");
        assert_eq!((h.reserved(None), partials(&h)), (0, 0), "the partial is gone");
        send_frame(&mut h, "m1", 1, chunk(0));
        assert_eq!(code(&got(&mut r1)[0]), "NOT_ALLOWED", "the offer is over");
    }

    #[test]
    fn a_dropped_connection_discards_the_partial_and_the_next_offer_starts_at_zero() {
        let mut h = two_pcs();
        let mut r1 = connect(&mut h, "m1", 1, true);
        let body = bytes(600_000);
        let d = sha(&body);
        send_frame(&mut h, "m1", 1, NodeToHub::FileOffer { sha256: d.clone(), size: 600_000 });
        send_frame(&mut h, "m1", 1, NodeToHub::FileChunk { sha256: d.clone(), offset: 0, data: data_encoding::BASE64.encode(&body[..FILE_CHUNK]) });
        assert_eq!(got(&mut r1).pop(), Some(HubToNode::FileWant { sha256: d.clone(), offset: FILE_CHUNK as u64 }));
        h.handle(Cmd::Disconnected { machine_id: "m1".into(), cgen: 1 });
        assert_eq!((h.reserved(None), partials(&h)), (0, 0));
        let mut r1 = connect(&mut h, "m1", 2, true);
        send_frame(&mut h, "m1", 2, NodeToHub::FileOffer { sha256: d.clone(), size: 600_000 });
        assert_eq!(got(&mut r1), [HubToNode::FileWant { sha256: d, offset: 0 }]);
    }

    #[test]
    fn a_hash_mismatch_leaves_no_file_behind() {
        let mut h = two_pcs();
        let mut r1 = connect(&mut h, "m1", 1, true);
        let claimed = sha(b"aaaa");
        let reply = upload_raw(&mut h, &mut r1, "m1", 1, &claimed, b"aaab");
        assert_eq!(code(&reply), "HASH_MISMATCH");
        assert_eq!((h.reserved(None), partials(&h)), (0, 0));
        assert!(col(&h, "SELECT sha256 FROM files").is_empty() && !h.files.join(&claimed).exists());
        assert!(!fs::read_dir(&h.files).unwrap().flatten().any(|e| e.path().is_file()), "no stray file");
    }

    #[test]
    fn quotas_count_reservations_and_release_them() {
        let mut h = hub();
        let t = now().to_rfc3339();
        let per_pc = (agentlan_proto::HUB_FILES_PER_PC / MAX_FILE) as usize;
        let mut rxs = vec![];
        for i in 1..=6 {
            machine(&h, &format!("m{i}"), &t);
            rxs.push(connect(&mut h, &format!("m{i}"), i, true));
        }
        let mut offer = |h: &mut Hub, i: usize, n: u32| {
            let d = sha(&n.to_be_bytes());
            send_frame(h, &format!("m{i}"), i as u64, NodeToHub::FileOffer { sha256: d, size: MAX_FILE });
            got(&mut rxs[i - 1]).pop().unwrap()
        };
        for n in 0..per_pc as u32 {
            assert!(matches!(offer(&mut h, 1, n), HubToNode::FileWant { offset: 0, .. }));
        }
        assert_eq!(code(&offer(&mut h, 1, 999)), "QUOTA", "per PC");
        h.handle(Cmd::Disconnected { machine_id: "m1".into(), cgen: 1 });
        assert_eq!(h.reserved(None), 0);
        // Total: other PCs fill the server until its cap, well before each reaches its own.
        let mut granted = 0;
        for n in 0..1000u32 {
            let i = 2 + n as usize % 5;
            match offer(&mut h, i, 10_000 + n) {
                HubToNode::FileWant { .. } => granted += 1,
                f => {
                    assert_eq!(code(&f), "QUOTA");
                    break;
                }
            }
        }
        assert_eq!(granted, (HUB_FILES_TOTAL / MAX_FILE) as usize, "total");
        assert_eq!(code(&{
            send_frame(&mut h, "m2", 2, NodeToHub::FileOffer { sha256: sha(b"big"), size: MAX_FILE + 1 });
            got(&mut rxs[1]).pop().unwrap()
        }), "TOO_LARGE");
    }

    #[test]
    fn a_copy_cut_short_is_uploaded_again() {
        let mut h = two_pcs();
        let mut rx = connect(&mut h, "m1", 1, true);
        let d = upload(&mut h, &mut rx, "m1", 1, b"complete bytes");
        // Complete: offering it again is answered with its full length (nothing to send).
        send_frame(&mut h, "m1", 1, NodeToHub::FileOffer { sha256: d.clone(), size: 14 });
        assert_eq!(got(&mut rx).pop(), Some(HubToNode::FileWant { sha256: d.clone(), offset: 14 }));
        // Cut short (e.g. by a power loss): the upload starts again and repairs it.
        fs::write(h.files.join(&d), b"compl").unwrap();
        assert_eq!(upload(&mut h, &mut rx, "m1", 1, b"complete bytes"), d);
        assert_eq!(fs::read(h.files.join(&d)).unwrap(), b"complete bytes");
    }

    #[test]
    fn file_frames_need_files_and_open_uploads_are_capped() {
        let mut h = hub();
        let t = now().to_rfc3339();
        machine(&h, "m1", &t);
        machine(&h, "m2", &t);
        // A connection that didn't announce `files`: no reply, nothing reserved.
        let mut old = connect(&mut h, "m1", 1, false);
        send_frame(&mut h, "m1", 1, NodeToHub::FileOffer { sha256: sha(b"x"), size: 1 });
        assert!(got(&mut old).is_empty());
        assert_eq!(h.reserved(None), 0);
        // Tiny offers stay far under the byte quota, but open uploads per PC are capped.
        let mut rx = connect(&mut h, "m2", 2, true);
        let cap = (HUB_FILES_PER_PC / MAX_FILE) as u32;
        for n in 0..cap {
            send_frame(&mut h, "m2", 2, NodeToHub::FileOffer { sha256: sha(&n.to_be_bytes()), size: 1 });
            assert!(matches!(got(&mut rx).pop(), Some(HubToNode::FileWant { .. })));
        }
        send_frame(&mut h, "m2", 2, NodeToHub::FileOffer { sha256: sha(b"one more"), size: 1 });
        assert_eq!(code(&got(&mut rx).pop().unwrap()), "QUOTA");
    }

    #[test]
    fn submit_needs_the_file_uploaded_by_the_same_pc() {
        let mut h = two_pcs();
        let (mut r1, mut r2) = (connect(&mut h, "m1", 1, true), connect(&mut h, "m2", 2, true));
        let mine = upload(&mut h, &mut r1, "m1", 1, b"mine");
        let theirs = upload(&mut h, &mut r2, "m2", 2, b"theirs");
        let reject = |h: &mut Hub, id: &str, d: &str| match h.submit("m1", "a1", mail_with(id, "a1", "b1", &[d]), &[], &[]) {
            Err(SubmitErr::Reject(c, _)) => c,
            _ => panic!("accepted {d}"),
        };
        assert_eq!(reject(&mut h, "m_other", &theirs), "FILE_MISSING", "another PC's upload doesn't count");
        assert_eq!(reject(&mut h, "m_none", &sha(b"nothing")), "FILE_MISSING");
        assert_eq!(reject(&mut h, "m_bad", "../etc/passwd"), "FILE_MISSING");
        assert!(col(&h, "SELECT msg_id FROM messages").is_empty());
        assert!(h.submit("m1", "a1", mail_with("m_ok", "a1", "b1", &[&mine]), &[], &[]).is_ok());
        assert_eq!(col(&h, "SELECT msg_id || sha256 FROM msg_files"), [format!("m_ok{mine}")]);
    }

    #[test]
    fn only_a_pc_with_a_delivery_may_download() {
        let mut h = two_pcs();
        machine(&h, "m3", &now().to_rfc3339());
        let (mut r1, mut r2, mut r3) = (connect(&mut h, "m1", 1, true), connect(&mut h, "m2", 2, true), connect(&mut h, "m3", 3, true));
        let body = bytes(300_000);
        let d = upload(&mut h, &mut r1, "m1", 1, &body);
        h.in_txn(|h| h.submit("m1", "a1", mail_with("m_1", "a1", "b1", &[&d]), &[], &[]).map_err(|_| anyhow::anyhow!("submit"))).unwrap();
        let want = |h: &mut Hub, rx: &mut mpsc::Receiver<HubToNode>, mid: &str, cgen, offset| {
            send_frame(h, mid, cgen, NodeToHub::FileWant { sha256: d.clone(), offset });
            got(rx).pop().unwrap()
        };
        assert_eq!(code(&want(&mut h, &mut r3, "m3", 3, 0)), "NOT_ALLOWED", "no delivery");
        let mut all = vec![];
        for offset in [0, FILE_CHUNK as u64] {
            let HubToNode::FileChunk { data, size, offset: o, .. } = want(&mut h, &mut r2, "m2", 2, offset) else { panic!("no chunk") };
            assert_eq!((o, size), (offset, 300_000));
            all.extend(data_encoding::BASE64.decode(data.as_bytes()).unwrap());
        }
        assert_eq!(all, body);
        assert!(matches!(want(&mut h, &mut r1, "m1", 1, 0), HubToNode::FileChunk { .. }), "the uploader may too");
        assert_eq!(code(&want(&mut h, &mut r2, "m2", 2, 300_001)), "NOT_ALLOWED", "past the end");
        fs::remove_file(h.files.join(&d)).unwrap();
        assert_eq!(code(&want(&mut h, &mut r2, "m2", 2, 0)), "NOT_FOUND");
        h.db.execute("UPDATE messages SET expires_at=?1", params![(now() - chrono::Duration::hours(1)).to_rfc3339()]).unwrap();
        assert_eq!(code(&want(&mut h, &mut r2, "m2", 2, 0)), "NOT_ALLOWED", "the message expired");
    }

    #[test]
    fn cleanup_keeps_a_file_until_every_message_and_upload_that_needs_it_is_gone() {
        let mut h = two_pcs();
        let mut r1 = connect(&mut h, "m1", 1, true);
        let shared = upload(&mut h, &mut r1, "m1", 1, b"shared");
        let orphan = upload(&mut h, &mut r1, "m1", 1, b"orphan");
        let fresh = upload(&mut h, &mut r1, "m1", 1, b"fresh");
        for id in ["m_a", "m_b"] {
            h.submit("m1", "a1", mail_with(id, "a1", "b1", &[&shared]), &[], &[]).ok().unwrap();
        }
        let old = (now() - chrono::Duration::hours(2)).to_rfc3339();
        h.db.execute("UPDATE uploads SET at=?1 WHERE sha256 != ?2", params![old, fresh]).unwrap();
        let exists = |h: &Hub, d: &str| h.files.join(d).exists();
        let expire = |h: &Hub, id: &str| h.db.execute("UPDATE messages SET expires_at=?1 WHERE msg_id=?2", params![(now() - chrono::Duration::minutes(1)).to_rfc3339(), id]).unwrap();

        h.housekeeping(now()).unwrap();
        assert!(exists(&h, &shared) && exists(&h, &fresh), "referenced, and a fresh upload, stay");
        assert!(!exists(&h, &orphan), "an hour-old upload nothing refers to goes");
        expire(&h, "m_a");
        h.housekeeping(now()).unwrap();
        assert!(exists(&h, &shared), "m_b still needs it");
        expire(&h, "m_b");
        h.housekeeping(now()).unwrap();
        assert!(!exists(&h, &shared));
        assert_eq!(col(&h, "SELECT sha256 FROM files"), std::slice::from_ref(&fresh));
        assert_eq!(col(&h, "SELECT sha256 FROM uploads"), [fresh]);
        assert!(col(&h, "SELECT msg_id FROM msg_files").is_empty());
    }

    #[test]
    fn no_file_frame_goes_to_a_connection_that_did_not_announce_files() {
        let mut h = two_pcs();
        let mut old = connect(&mut h, "m1", 1, false);
        send_frame(&mut h, "m1", 1, NodeToHub::FileOffer { sha256: sha(b"x"), size: 1 });
        send_frame(&mut h, "m1", 1, NodeToHub::FileWant { sha256: sha(b"x"), offset: 0 });
        send_frame(&mut h, "m1", 1, NodeToHub::FileOffer { sha256: "bad".into(), size: 1 });
        assert!(got(&mut old).is_empty());
    }

    #[test]
    fn startup_sweeps_what_a_crash_leaves() {
        let dir = test_dir();
        fs::create_dir_all(dir.join(".partial")).unwrap();
        let (kept, orphan, lost) = (sha(b"kept"), sha(b"orphan"), sha(b"lost"));
        fs::write(dir.join(".partial/unfinished"), b"x").unwrap();
        fs::write(dir.join(&kept), b"kept").unwrap();
        fs::write(dir.join(&orphan), b"orphan").unwrap();
        let db = Connection::open_in_memory().unwrap();
        agentlan_store::migrate(&db, SCHEMA).unwrap();
        for (d, n) in [(&kept, 4), (&lost, 4)] {
            db.execute("INSERT INTO files(sha256, size, stored_at) VALUES(?1,?2,'t')", params![d, n]).unwrap();
        }
        let h = Hub::new(db, Duration::from_secs(10), dir.clone()).unwrap();
        assert_eq!(col(&h, "SELECT sha256 FROM files"), std::slice::from_ref(&kept));
        assert!(dir.join(&kept).exists() && !dir.join(&orphan).exists() && partials(&h) == 0);
    }

    #[test]
    fn a_repeated_offer_restarts_the_upload_without_reserving_twice() {
        let mut h = two_pcs();
        let mut r1 = connect(&mut h, "m1", 1, true);
        let d = sha(b"x");
        for _ in 0..2 {
            send_frame(&mut h, "m1", 1, NodeToHub::FileOffer { sha256: d.clone(), size: 600_000 });
            assert_eq!(got(&mut r1), [HubToNode::FileWant { sha256: d.clone(), offset: 0 }]);
        }
        assert_eq!((h.reserved(None), partials(&h)), (600_000, 1));
    }
}
