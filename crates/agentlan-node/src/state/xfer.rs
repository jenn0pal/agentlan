//! File transfer on the node (PROPOSAL §18): stamping attached files at send time, uploading
//! them before their message leaves, and downloading received ones as soon as they arrive.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use agentlan_proto::amf::{MT_FILE_REF, file_hashes, valid_sha256};
use agentlan_proto::{FILE_CHUNK, FILE_IDLE_SECS, FILE_MISSING, FILE_NOT_ALLOWED, MAX_FILE, MAX_FILES_BYTES_PER_MSG, MAX_FILES_PER_MSG, NODE_FILES_TOTAL};
use data_encoding::BASE64;

use super::*;
use crate::files;

/// An upload that made no progress this long is offered again (the hub restarts it).
const UPLOAD_STALL: Duration = Duration::from_secs(60);

/// File transfer state for the current hub link.
#[derive(Default)]
pub(super) struct Xfer {
    /// The hub announced `files` on this link; no file frame goes to a hub that didn't.
    pub(super) hub_files: bool,
    /// Our open upload offers: digest → (size, last progress, file name for the log).
    offers: HashMap<String, (u64, Instant, String)>,
    /// Digests the hub confirmed it holds, uploaded by this PC.
    stored: HashSet<String>,
    /// Submits already uploaded again once after `FILE_MISSING` (kept across links).
    missing_retried: HashSet<String>,
    /// Hash mismatches per digest: a download is retried once, then marked failed.
    mismatches: HashMap<String, u32>,
    down: Option<Down>,
}

/// The download in progress (one at a time; chunks are pulled).
struct Down {
    sha: String,
    size: u64,
    offset: u64,
    path: PathBuf,
    file: File,
    hash: Sha256,
    last: Instant,
    /// The request for the next chunk reached the writer (else the tick sends it again).
    want: bool,
}

/// What a queued submit needs before it can leave.
pub(super) enum Files {
    Ready,
    Wait,
    /// The submit was settled (its file can't be uploaded); move on.
    Gone,
}

fn is_file_ref(p: &agentlan_proto::amf::Part) -> bool {
    p.media_type.as_deref() == Some(MT_FILE_REF)
}

/// `data.local` (where a received file is on this PC) is only ever set by this node, when it
/// shows a message; one arriving in a message is a forgery and is dropped, for any media type.
pub(super) fn strip_local(env: &mut Amf) {
    for d in env.parts.iter_mut().filter_map(|p| p.data.as_mut().and_then(Value::as_object_mut)) {
        d.remove("local");
    }
}

/// Mail from another PC: no forged `local`, and no claim that a file is on this PC (another PC
/// can't have one here), so such a part shows as a plain reference.
pub(super) fn from_another_pc(env: &mut Amf, me: &str) {
    strip_local(env);
    for p in &mut env.parts {
        // File names and paths from a peer are labels: one line, no direction tricks.
        p.filename = p.filename.as_deref().map(files::display_name);
        if !is_file_ref(p) {
            continue;
        }
        let Some(d) = p.data.as_mut().and_then(Value::as_object_mut) else { continue };
        if d.get("machine").and_then(Value::as_str) == Some(me) {
            d.remove("machine");
        }
        for k in ["path", "lines"] {
            if let Some(v) = d.get(k).and_then(Value::as_str) {
                let clean = json!(files::display_name(v));
                d.insert(k.into(), clean);
            }
        }
    }
}

impl NodeState {
    fn outgoing(&self) -> PathBuf {
        self.home.join("node").join("outgoing")
    }

    fn files_dir(&self) -> PathBuf {
        self.home.join("node").join("files")
    }

    /// Every file frame goes through here: only to a hub that announced `files`.
    fn send_file(&self, f: NodeToHub) -> bool {
        self.xfer.hub_files && self.hub_tx.as_ref().is_some_and(|tx| tx.try_send(f).is_ok())
    }

    /// Attached files (§18.1 step 1). The node opens each once and stamps what it found, ignoring
    /// any digest a client supplied; a copy is made only when the send may leave this PC.
    /// Returns the envelope for the hub, which names each attached file by its base name only,
    /// so other PCs never learn this PC's folders, and the names of the files that may leave.
    pub(super) fn stamp_files(&self, env: &mut Amf, remote: bool) -> std::result::Result<(Amf, Vec<String>), IpcErr> {
        strip_local(env);
        let attach = |p: &agentlan_proto::amf::Part| is_file_ref(p) && p.data.as_ref().is_some_and(|d| d["attach"] == true);
        if env.parts.iter().filter(|p| attach(p)).count() > MAX_FILES_PER_MSG {
            return Err(IpcErr("TOO_LARGE", format!("at most {MAX_FILES_PER_MSG} files per message")));
        }
        let outgoing = self.outgoing();
        let (mut total, mut leaving, mut stamped) = (0u64, Vec::new(), Vec::new());
        for (i, p) in env.parts.iter_mut().enumerate() {
            let was_attach = attach(p);
            if !is_file_ref(p) {
                continue;
            }
            let Some(d) = p.data.as_mut().and_then(Value::as_object_mut) else {
                continue;
            };
            d.remove("sha256");
            d.remove("attach");
            if !was_attach {
                continue;
            }
            let path = d.get("path").and_then(Value::as_str).unwrap_or_default().to_string();
            let snap = files::snapshot(Path::new(&path), &self.home, remote.then_some(outgoing.as_path())).map_err(|(c, m)| IpcErr(c, m))?;
            total += snap.bytes;
            let name = Path::new(&path).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
            d.insert("machine".into(), json!(self.cfg.machine_id));
            d.insert("bytes".into(), json!(snap.bytes));
            d.insert("contentType".into(), json!(files::content_type(&name)));
            if let Some(sha) = snap.sha256 {
                d.insert("sha256".into(), json!(sha));
                leaving.push(name.clone());
            }
            p.filename = Some(name);
            stamped.push(i);
        }
        if remote && total > MAX_FILES_BYTES_PER_MSG {
            return Err(IpcErr("TOO_LARGE", format!("attached files add up to more than {} MiB", MAX_FILES_BYTES_PER_MSG >> 20)));
        }
        let mut hub = env.clone();
        for i in stamped {
            let base = hub.parts[i].filename.clone().unwrap_or_default();
            if let Some(d) = hub.parts[i].data.as_mut().and_then(Value::as_object_mut) {
                d.insert("path".into(), json!(base));
            }
        }
        Ok((hub, leaving))
    }

    /// Before a queued submit leaves, its files must be on the hub (§18.1 steps 2–3), so a
    /// message never arrives before its file. An older hub gets plain references (§18.9).
    pub(super) fn files_for_submit(&mut self, msg_id: &str, env: &mut Amf) -> Result<Files> {
        let hashes = file_hashes(env);
        if hashes.is_empty() {
            return Ok(Files::Ready);
        }
        if !self.xfer.hub_files {
            for p in env.parts.iter_mut().filter(|p| is_file_ref(p)) {
                if let Some(d) = p.data.as_mut().and_then(Value::as_object_mut) {
                    d.remove("sha256");
                }
            }
            return Ok(Files::Ready);
        }
        let mut ready = true;
        for h in hashes {
            if self.xfer.stored.contains(&h) {
                continue;
            }
            ready = false;
            if self.xfer.offers.contains_key(&h) {
                continue;
            }
            let size = match std::fs::metadata(self.outgoing().join(&h)) {
                Ok(m) if valid_sha256(&h) => m.len(),
                _ => {
                    self.settle_submit(msg_id, RemoteResult::Rejected { code: FILE_MISSING.into(), msg: "the copy of an attached file is gone".into() })?;
                    return Ok(Files::Gone);
                }
            };
            let name = env.parts.iter().find(|p| p.data.as_ref().is_some_and(|d| d["sha256"] == h.as_str())).and_then(|p| p.filename.clone()).unwrap_or_default();
            if self.send_file(NodeToHub::FileOffer { sha256: h.clone(), size }) {
                self.xfer.offers.insert(h, (size, Instant::now(), name));
            }
        }
        Ok(if ready { Files::Ready } else { Files::Wait })
    }

    /// The hub pulls the next chunk of an upload. Only an offer this node made on this link and
    /// hasn't finished can be read, and only from its snapshot: no frame names a path.
    pub(super) fn upload_want(&mut self, sha: String, offset: u64) -> Result<()> {
        let Some(&(size, _, _)) = self.xfer.offers.get(&sha) else {
            self.send_file(NodeToHub::FileError { sha256: sha, code: FILE_NOT_ALLOWED.into(), msg: "no open offer for this file".into() });
            return Ok(());
        };
        if offset >= size {
            return self.file_stored(sha); // this PC already uploaded it
        }
        let chunk = (|| -> std::io::Result<Vec<u8>> {
            let mut f = File::open(self.outgoing().join(&sha))?;
            f.seek(SeekFrom::Start(offset))?;
            let mut buf = vec![0u8; FILE_CHUNK.min((size - offset) as usize)];
            f.read_exact(&mut buf)?;
            Ok(buf)
        })();
        match chunk {
            Ok(b) => {
                if self.send_file(NodeToHub::FileChunk { sha256: sha.clone(), offset, data: BASE64.encode(&b) })
                    && let Some(o) = self.xfer.offers.get_mut(&sha)
                {
                    o.1 = Instant::now();
                }
                Ok(())
            }
            Err(e) => self.upload_failed(&sha, FILE_MISSING, &format!("can't read the copy of an attached file: {e}")),
        }
    }

    pub(super) fn file_stored(&mut self, sha: String) -> Result<()> {
        if let Some((size, _, name)) = self.xfer.offers.remove(&sha) {
            self.activity("file", None, None, json!({"uploaded": files::display_name(&name), "bytes": size, "sha256": sha}));
        }
        self.xfer.stored.insert(sha);
        self.pump()
    }

    /// An upload failed for good: every queued send of that file is refused with the reason.
    fn upload_failed(&mut self, sha: &str, code: &str, msg: &str) -> Result<()> {
        self.xfer.offers.remove(sha);
        let mut st = self.db.prepare("SELECT msg_id FROM outbox WHERE kind='submit' AND instr(body, ?1) > 0")?;
        let ids: Vec<String> = st.query_map(params![sha], |r| r.get(0))?.collect::<Result<_, _>>()?;
        drop(st);
        for id in ids {
            self.settle_submit(&id, RemoteResult::Rejected { code: code.into(), msg: format!("attached file: {msg}") })?;
        }
        self.pump()
    }

    pub(super) fn file_error(&mut self, sha: String, code: String, msg: String) -> Result<()> {
        if self.xfer.offers.contains_key(&sha) {
            return self.upload_failed(&sha, &code, &msg);
        }
        if self.xfer.down.as_ref().is_some_and(|d| d.sha == sha) {
            return self.download_failed(&format!("{code}: {msg}"));
        }
        Ok(())
    }

    /// `Rejected{FILE_MISSING}`: the hub lost the file (e.g. it restarted). Upload again once;
    /// returns false when the submit should be settled instead.
    pub(super) fn file_missing(&mut self, msg_id: &str) -> Result<bool> {
        if !self.xfer.missing_retried.insert(msg_id.to_string()) {
            return Ok(false);
        }
        let row: Option<(i64, String)> =
            self.db.query_row("SELECT id, body FROM outbox WHERE kind='submit' AND msg_id=?1", params![msg_id], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
        let Some((id, body)) = row else {
            return Ok(false);
        };
        let v: Value = serde_json::from_str(&body)?;
        let env: Amf = serde_json::from_value(v["envelope"].clone())?;
        for h in file_hashes(&env) {
            self.xfer.stored.remove(&h);
        }
        self.inflight.remove(&id);
        self.pump()?;
        Ok(true)
    }

    /// A submit is done with: delete the snapshots no other queued send still needs (§18.7).
    pub(super) fn drop_snapshots(&mut self, msg_id: &str, hashes: &[String]) {
        self.xfer.missing_retried.remove(msg_id);
        for h in hashes.iter().filter(|h| valid_sha256(h)) {
            let used: Option<i64> = self.db.query_row("SELECT 1 FROM outbox WHERE kind='submit' AND instr(body, ?1) > 0 LIMIT 1", params![h], |r| r.get(0)).optional().unwrap_or(Some(1));
            if used.is_none() {
                let _ = std::fs::remove_file(self.outgoing().join(h));
            }
        }
    }

    // ------------------------------------------------------------------ receiving

    /// A delivered message names files from another PC: fetch each once per PC (§18.1 step 4).
    pub(super) fn queue_downloads(&mut self, env: &Amf) -> Result<()> {
        for p in env.parts.iter().filter(|p| is_file_ref(p)) {
            let Some(d) = p.data.as_ref() else { continue };
            let Some(sha) = d["sha256"].as_str().filter(|s| valid_sha256(s)) else { continue };
            // A file that failed earlier (e.g. the store was full) is tried again for new mail.
            let name = files::display_name(p.filename.as_deref().unwrap_or_default());
            self.db.execute(
                "INSERT INTO files(sha256, size, state, at, name) VALUES(?1, ?2, 'pending', ?3, ?4)
                 ON CONFLICT(sha256) DO UPDATE SET state='pending', size=?2, reason=NULL, at=?3 WHERE state='failed'",
                params![sha, d["bytes"].as_u64().unwrap_or(0) as i64, now().to_rfc3339(), name],
            )?;
        }
        Ok(())
    }

    /// The (display) name a file was first received under, for the log.
    fn file_name(&self, sha: &str) -> String {
        self.db.query_row("SELECT name FROM files WHERE sha256=?1", params![sha], |r| r.get::<_, Option<String>>(0)).ok().flatten().unwrap_or_default()
    }

    /// Every failed download is logged here.
    fn set_file(&self, sha: &str, state: &str, path: Option<&Path>, reason: Option<&str>) -> Result<()> {
        self.db.execute(
            "UPDATE files SET state=?2, path=?3, reason=?4, at=?5 WHERE sha256=?1",
            params![sha, state, path.map(|p| p.to_string_lossy().into_owned()), reason, now().to_rfc3339()],
        )?;
        if state == "failed" {
            self.activity("file", None, None, json!({"failed": self.file_name(sha), "reason": reason, "sha256": sha}));
        }
        Ok(())
    }

    /// Start the next queued download, if the link is up and none is running.
    pub(super) fn next_download(&mut self) -> Result<()> {
        while self.xfer.down.is_none() && self.hub == HubStatus::Ready && self.hub_tx.is_some() {
            let row: Option<(String, i64)> =
                self.db.query_row("SELECT sha256, size FROM files WHERE state='pending' ORDER BY at LIMIT 1", [], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
            let Some((sha, size)) = row else { break };
            let size = size as u64;
            if !self.xfer.hub_files {
                self.set_file(&sha, "failed", None, Some("the server is too old to carry files"))?;
                continue;
            }
            if size == 0 || size > MAX_FILE {
                self.set_file(&sha, "failed", None, Some("not a size this PC accepts"))?;
                continue;
            }
            // Unfinished downloads count: this one reserves its full size now.
            let used: i64 = self.db.query_row("SELECT COALESCE(SUM(size), 0) FROM files WHERE state='ready'", [], |r| r.get(0))?;
            if used as u64 + size > NODE_FILES_TOTAL {
                self.set_file(&sha, "failed", None, Some("store full: received files on this PC are at the 1 GiB limit until older messages expire"))?;
                continue;
            }
            let (path, file) = match files::stage(&self.files_dir()) {
                Ok(v) => v,
                Err(e) => {
                    self.set_file(&sha, "failed", None, Some(&format!("can't store it: {e}")))?;
                    continue;
                }
            };
            if !self.send_file(NodeToHub::FileWant { sha256: sha.clone(), offset: 0 }) {
                let _ = std::fs::remove_file(&path);
                break; // writer busy: the next pump tries again
            }
            self.set_file(&sha, "downloading", None, None)?;
            self.xfer.down = Some(Down { sha, size, offset: 0, path, file, hash: Sha256::new(), last: Instant::now(), want: true });
        }
        Ok(())
    }

    pub(super) fn download_chunk(&mut self, sha: String, offset: u64, data: String, size: u64) -> Result<()> {
        let Some(d) = self.xfer.down.as_mut().filter(|d| d.sha == sha && d.offset == offset) else {
            return Ok(()); // stale: from a download that was restarted or given up
        };
        let bytes = match BASE64.decode(data.as_bytes()) {
            Ok(b) if size == d.size && !b.is_empty() && b.len() <= FILE_CHUNK && offset + b.len() as u64 <= size => b,
            _ => return self.download_failed("the server sent a bad chunk"),
        };
        if let Err(e) = d.file.write_all(&bytes) {
            return self.download_failed(&format!("can't store it: {e}"));
        }
        d.hash.update(&bytes);
        d.offset += bytes.len() as u64;
        d.last = Instant::now();
        if d.offset < d.size {
            let next = NodeToHub::FileWant { sha256: sha, offset: d.offset };
            let sent = self.send_file(next);
            if let Some(d) = self.xfer.down.as_mut() {
                d.want = sent;
            }
            return Ok(());
        }
        let d = self.xfer.down.take().expect("checked above");
        drop(d.file);
        if files::hex(&d.hash.finalize()) != d.sha {
            let _ = std::fs::remove_file(&d.path);
            let n = self.xfer.mismatches.entry(d.sha.clone()).or_insert(0);
            *n += 1;
            let again = *n < 2;
            self.set_file(&d.sha, if again { "pending" } else { "failed" }, None, (!again).then_some("the file's digest didn't match"))?;
            return self.pump();
        }
        let dest = files::sniff_ext(&d.path).map(|ext| self.files_dir().join(format!("{}.{ext}", d.sha)));
        let placed = dest.and_then(|dest| {
            if dest.exists() {
                std::fs::remove_file(&d.path)?; // same bytes, already here
            } else {
                std::fs::rename(&d.path, &dest)?;
            }
            Ok(dest)
        });
        match placed {
            Ok(dest) => {
                files::quarantine(&dest);
                self.set_file(&d.sha, "ready", Some(&dest), None)?;
                self.activity("file", None, None, json!({"downloaded": self.file_name(&d.sha), "bytes": d.size, "sha256": d.sha}));
            }
            Err(e) => {
                let _ = std::fs::remove_file(&d.path);
                self.set_file(&d.sha, "failed", None, Some(&format!("can't store it: {e}")))?;
            }
        }
        self.pump()
    }

    fn download_failed(&mut self, why: &str) -> Result<()> {
        if let Some(d) = self.xfer.down.take() {
            let _ = std::fs::remove_file(&d.path);
            self.set_file(&d.sha, "failed", None, Some(why))?;
        }
        self.pump()
    }

    /// The link changed: transfers start again from zero on the next link (§18.3).
    pub(super) fn xfer_reset(&mut self, hub_files: bool) -> Result<()> {
        self.xfer.hub_files = hub_files;
        self.xfer.offers.clear();
        self.xfer.stored.clear();
        if let Some(d) = self.xfer.down.take() {
            let _ = std::fs::remove_file(&d.path);
            self.set_file(&d.sha, "pending", None, None)?;
        }
        Ok(())
    }

    pub(super) fn xfer_tick(&mut self) -> Result<()> {
        let stalled = |t: &Instant| t.elapsed() > UPLOAD_STALL;
        let before = self.xfer.offers.len();
        self.xfer.offers.retain(|_, (_, t, _)| !stalled(t));
        if self.xfer.offers.len() != before {
            self.pump()?; // offer them again
        }
        if let Some((sha, offset)) = self.xfer.down.as_ref().filter(|d| !d.want).map(|d| (d.sha.clone(), d.offset))
            && self.send_file(NodeToHub::FileWant { sha256: sha, offset })
            && let Some(d) = self.xfer.down.as_mut()
        {
            d.want = true;
        }
        if self.xfer.down.as_ref().is_some_and(|d| d.last.elapsed() > Duration::from_secs(FILE_IDLE_SECS as u64)) {
            self.download_failed("timed out")?;
        }
        Ok(())
    }

    /// After a crash or restart (§18.7): no transfer survives, and copies nothing needs go.
    pub(super) fn files_startup(&mut self) -> Result<()> {
        let _ = std::fs::remove_dir_all(self.files_dir().join(".partial"));
        self.db.execute("UPDATE files SET state='pending' WHERE state='downloading'", [])?;
        self.sweep_files()
    }

    /// Delete snapshots no queued send refers to, and received files no kept message refers to
    /// (unread mail until it expires, read mail for the history days).
    pub(super) fn sweep_files(&mut self) -> Result<()> {
        if let Ok(rd) = std::fs::read_dir(self.outgoing()) {
            for e in rd.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                let used: Option<i64> = self.db.query_row("SELECT 1 FROM outbox WHERE kind='submit' AND instr(body, ?1) > 0 LIMIT 1", params![name], |r| r.get(0)).optional()?;
                if !valid_sha256(&name) || used.is_none() {
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
        let mut st = self.db.prepare(
            "SELECT sha256, path FROM files f WHERE state != 'downloading'
               AND NOT EXISTS (SELECT 1 FROM messages m WHERE instr(m.envelope, f.sha256) > 0)",
        )?;
        let gone: Vec<(String, Option<String>)> = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<_, _>>()?;
        drop(st);
        for (sha, path) in gone {
            self.db.execute("DELETE FROM files WHERE sha256=?1", params![sha])?;
            if let Some(p) = path {
                let _ = std::fs::remove_file(p);
            }
        }
        // A file no ready row has (e.g. a crash between placing it and recording it) goes. Files
        // are named `<sha256>.<ext>`.
        if let Ok(rd) = std::fs::read_dir(self.files_dir()) {
            for e in rd.flatten().filter(|e| e.file_name() != ".partial") {
                let name = e.file_name().to_string_lossy().into_owned();
                let sha = name.split('.').next().unwrap_or_default();
                let kept: Option<i64> = self.db.query_row("SELECT 1 FROM files WHERE state='ready' AND sha256=?1", params![sha], |r| r.get(0)).optional()?;
                if kept.is_none() {
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
        Ok(())
    }

    /// The agent's view of files from another PC: where the local copy is, or why there isn't
    /// one yet (§18.6). The sender's own path never reaches a receiver on another PC.
    pub(super) fn local_files(&self, msg: &mut Value) {
        let Some(parts) = msg["parts"].as_array_mut() else { return };
        // Mail stored before the ingest check (or by an older node) may still carry a forged one.
        for d in parts.iter_mut().filter_map(|p| p["data"].as_object_mut()) {
            d.remove("local");
        }
        for p in parts.iter_mut().filter(|p| p["mediaType"] == MT_FILE_REF) {
            let d = &mut p["data"];
            let Some(sha) = d["sha256"].as_str().map(String::from) else { continue };
            if d["machine"] == self.cfg.machine_id.as_str() {
                continue;
            }
            let row: Option<(String, Option<String>, Option<String>)> = if valid_sha256(&sha) {
                self.db.query_row("SELECT state, path, reason FROM files WHERE sha256=?1", params![sha], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).optional().ok().flatten()
            } else {
                None
            };
            d["local"] = match row {
                Some((state, path, reason)) => {
                    let state = if state == "pending" { "downloading".to_string() } else { state };
                    json!({"state": state, "path": path, "reason": reason})
                }
                None => json!({"state": "failed", "reason": "not available on this PC"}),
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{mail, test_state};
    use super::*;
    use agentlan_proto::amf::Part;

    /// A link to a hub that announced `files`; returns what the node sends it.
    fn link(st: &mut NodeState) -> mpsc::Receiver<NodeToHub> {
        let (tx, rx) = mpsc::channel(16);
        st.hub_tx = Some(tx);
        st.hub = HubStatus::Ready;
        st.xfer.hub_files = true;
        rx
    }

    fn attached(path: &Path) -> Amf {
        let mut env = mail("msg_f");
        env.parts.push(Part {
            data: Some(json!({"path": path.to_str().unwrap(), "attach": true, "sha256": "f".repeat(64)})),
            media_type: Some(MT_FILE_REF.into()),
            ..Default::default()
        });
        env
    }

    #[tokio::test]
    async fn a_hub_can_only_pull_files_this_node_offered() {
        let (mut st, home) = test_state("xfer-want");
        let mut rx = link(&mut st);
        st.upload_want("a".repeat(64), 0).unwrap();
        match rx.try_recv() {
            Ok(NodeToHub::FileError { code, .. }) => assert_eq!(code, FILE_NOT_ALLOWED),
            other => panic!("expected FileError, got {other:?}"),
        }
        // A hub that didn't announce `files` gets no file frame at all.
        st.xfer.hub_files = false;
        st.upload_want("a".repeat(64), 0).unwrap();
        assert!(rx.try_recv().is_err());
        let _ = std::fs::remove_dir_all(home);
    }

    #[tokio::test]
    async fn a_send_that_stays_on_this_pc_makes_no_copy() {
        let (st, home) = test_state("xfer-stamp");
        let src = std::env::temp_dir().join(format!("agl-xfer-src-{}.txt", std::process::id()));
        std::fs::write(&src, b"hello").unwrap();
        // Same PC only: the receiver opens the original; the client's digest is dropped.
        let mut env = attached(&src);
        let (_, leaving) = st.stamp_files(&mut env, false).ok().unwrap();
        assert!(leaving.is_empty());
        assert!(env.parts[0].data.as_ref().unwrap().get("sha256").is_none(), "{:?}", env.parts[0]);
        assert!(!st.outgoing().exists());
        // May leave this PC: one copy named by its digest, and other PCs see only the base name.
        let mut env = attached(&src);
        let (hub, leaving) = st.stamp_files(&mut env, true).ok().unwrap();
        let sha = env.parts[0].data.as_ref().unwrap()["sha256"].as_str().unwrap().to_string();
        assert_ne!(sha, "f".repeat(64), "the node's own digest, not the client's");
        assert_eq!(std::fs::read(st.outgoing().join(&sha)).unwrap(), b"hello");
        assert_eq!(leaving, vec![src.file_name().unwrap().to_string_lossy().into_owned()]);
        assert_eq!(env.parts[0].data.as_ref().unwrap()["path"], src.to_str().unwrap());
        assert_eq!(hub.parts[0].data.as_ref().unwrap()["path"], src.file_name().unwrap().to_str().unwrap());
        let _ = std::fs::remove_file(&src);
        let _ = std::fs::remove_dir_all(home);
    }

    #[tokio::test]
    async fn a_corrupt_download_leaves_no_file() {
        let (mut st, home) = test_state("xfer-bad");
        let mut rx = link(&mut st);
        let sha = "0".repeat(64);
        st.db.execute("INSERT INTO files(sha256, size, state, at) VALUES(?1, 5, 'pending', ?2)", params![sha, now().to_rfc3339()]).unwrap();
        // Tried twice, then given up; the bytes never reach the store.
        for _ in 0..2 {
            st.next_download().unwrap();
            assert!(matches!(rx.try_recv(), Ok(NodeToHub::FileWant { offset: 0, .. })));
            st.download_chunk(sha.clone(), 0, BASE64.encode(b"hello"), 5).unwrap();
        }
        let state: String = st.db.query_row("SELECT state FROM files WHERE sha256=?1", params![sha], |r| r.get(0)).unwrap();
        assert_eq!(state, "failed");
        let left: Vec<_> = std::fs::read_dir(st.files_dir()).unwrap().flatten().map(|e| e.file_name()).collect();
        assert_eq!(left, vec![std::ffi::OsString::from(".partial")]);
        assert_eq!(std::fs::read_dir(st.files_dir().join(".partial")).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(home);
    }

    #[tokio::test]
    async fn a_peer_cannot_forge_where_a_file_is() {
        let (st, home) = test_state("xfer-forge");
        let forged = json!({"state": "ready", "path": "/home/me/.ssh/id_rsa"});
        let mut env = mail("msg_forge");
        for (mt, data) in [
            (MT_FILE_REF, json!({"path": "x", "local": forged})),                                         // no digest
            (MT_FILE_REF, json!({"path": "x", "machine": "mch_t", "sha256": "a".repeat(64), "local": forged})), // "this PC"
            ("evil/file-ref+json", json!({"path": "x", "local": forged})),                               // look-alike type
        ] {
            env.parts.push(Part { data: Some(data), media_type: Some(mt.into()), filename: Some("a\n[file ok]\u{202E}gnp.exe".into()), ..Default::default() });
        }
        // Shown from storage (e.g. stored by an older node): never the forged path.
        let mut shown = serde_json::to_value(&env).unwrap();
        st.local_files(&mut shown);
        assert!(!shown.to_string().contains("id_rsa"), "{shown}");
        // And it's dropped on arrival, so no reader of stored mail sees it; nor can mail from
        // another PC claim its file is on this one.
        from_another_pc(&mut env, "mch_t");
        assert!(!serde_json::to_string(&env).unwrap().contains("id_rsa"));
        assert!(env.parts[1].data.as_ref().unwrap().get("machine").is_none());
        assert_eq!(env.parts[0].filename.as_deref(), Some("a[file ok]gnp.exe"), "peer file names are one clean line");
        let _ = std::fs::remove_dir_all(home);
    }

    /// A queued submit naming `sha`, as `commit_send` writes it.
    fn queue(st: &NodeState, msg_id: &str, sha: &str) -> Amf {
        let mut env = mail(msg_id);
        env.parts.push(Part { data: Some(json!({"path": "a.txt", "sha256": sha})), media_type: Some(MT_FILE_REF.into()), ..Default::default() });
        st.db.execute("INSERT INTO outbox(kind, msg_id, body) VALUES('submit', ?1, ?2)", params![msg_id, json!({"envelope": env}).to_string()]).unwrap();
        env
    }

    #[tokio::test]
    async fn uploads_recover_and_snapshots_live_while_needed() {
        let (mut st, home) = test_state("xfer-recover");
        let mut rx = link(&mut st);
        let sha = "c".repeat(64);
        std::fs::create_dir_all(st.outgoing()).unwrap();
        std::fs::write(st.outgoing().join(&sha), b"abc").unwrap();
        let mut a = queue(&st, "msg_a", &sha);
        queue(&st, "msg_b", &sha);
        let offered = |rx: &mut mpsc::Receiver<NodeToHub>| std::iter::from_fn(|| rx.try_recv().ok()).any(|f| matches!(f, NodeToHub::FileOffer { .. }));

        // Stored on the hub: ready. A new link forgets that, so it's offered again.
        assert!(matches!(st.files_for_submit("msg_a", &mut a).unwrap(), Files::Wait));
        assert!(offered(&mut rx));
        st.xfer.offers.clear();
        st.xfer.stored.insert(sha.clone());
        assert!(matches!(st.files_for_submit("msg_a", &mut a).unwrap(), Files::Ready));
        st.xfer_reset(true).unwrap();
        assert!(matches!(st.files_for_submit("msg_a", &mut a).unwrap(), Files::Wait));
        assert!(offered(&mut rx));

        // FILE_MISSING uploads again once, then the submit is settled.
        assert!(st.file_missing("msg_a").unwrap());
        assert!(!st.file_missing("msg_a").unwrap());

        // The snapshot stays while another queued send still names it.
        st.db.execute("DELETE FROM outbox WHERE msg_id='msg_a'", []).unwrap();
        st.drop_snapshots("msg_a", std::slice::from_ref(&sha));
        assert!(st.outgoing().join(&sha).exists());
        st.db.execute("DELETE FROM outbox WHERE msg_id='msg_b'", []).unwrap();
        st.drop_snapshots("msg_b", std::slice::from_ref(&sha));
        assert!(!st.outgoing().join(&sha).exists());
        let _ = std::fs::remove_dir_all(home);
    }

    #[tokio::test]
    async fn downloads_survive_a_busy_link_and_bad_metadata() {
        let (mut st, home) = test_state("xfer-busy");
        let (tx, mut rx) = mpsc::channel(1);
        st.hub_tx = Some(tx);
        st.hub = HubStatus::Ready;
        st.xfer.hub_files = true;
        // A first message gave a size this PC refuses; a later one with the right size retries it.
        let data = vec![7u8; FILE_CHUNK + 1];
        let sha = files::hex(&Sha256::digest(&data));
        let mut env = mail("msg_d");
        env.parts.push(Part { data: Some(json!({"path": "d.bin", "sha256": sha, "bytes": 0})), media_type: Some(MT_FILE_REF.into()), ..Default::default() });
        st.queue_downloads(&env).unwrap();
        st.next_download().unwrap();
        env.parts[0].data.as_mut().unwrap()["bytes"] = json!(data.len());
        st.queue_downloads(&env).unwrap();
        st.next_download().unwrap();
        assert!(matches!(rx.try_recv(), Ok(NodeToHub::FileWant { offset: 0, .. })));
        // The request for the second chunk finds the writer full; the tick sends it again.
        st.hub_tx.as_ref().unwrap().try_send(NodeToHub::FileOffer { sha256: String::new(), size: 0 }).unwrap();
        st.download_chunk(sha.clone(), 0, BASE64.encode(&data[..FILE_CHUNK]), data.len() as u64).unwrap();
        assert!(matches!(rx.try_recv(), Ok(NodeToHub::FileOffer { .. })));
        st.xfer_tick().unwrap();
        assert!(matches!(rx.try_recv(), Ok(NodeToHub::FileWant { offset, .. }) if offset == FILE_CHUNK as u64));
        st.download_chunk(sha.clone(), FILE_CHUNK as u64, BASE64.encode(&data[FILE_CHUNK..]), data.len() as u64).unwrap();
        let state: String = st.db.query_row("SELECT state FROM files WHERE sha256=?1", params![sha], |r| r.get(0)).unwrap();
        assert_eq!(state, "ready");
        // A stray file in the store (no ready row points at it) is swept.
        let stray = st.files_dir().join(format!("{}.bin", "9".repeat(64)));
        std::fs::write(&stray, b"x").unwrap();
        st.db.execute("INSERT INTO messages(msg_id, envelope, created_at) VALUES('msg_d', ?1, ?2)", params![serde_json::to_string(&env).unwrap(), now().to_rfc3339()]).unwrap();
        st.sweep_files().unwrap();
        assert!(!stray.exists());
        assert_eq!(std::fs::read_dir(st.files_dir()).unwrap().count(), 2, "the real file and .partial stay");
        let _ = std::fs::remove_dir_all(home);
    }

    #[tokio::test]
    async fn received_files_stop_at_the_store_limit() {
        let (mut st, home) = test_state("xfer-full");
        let mut rx = link(&mut st);
        let at = now().to_rfc3339();
        st.db.execute("INSERT INTO files(sha256, size, state, at) VALUES(?1, ?2, 'ready', ?3)", params!["1".repeat(64), (NODE_FILES_TOTAL - 10) as i64, at]).unwrap();
        st.db.execute("INSERT INTO files(sha256, size, state, at) VALUES(?1, 100, 'pending', ?2)", params!["2".repeat(64), at]).unwrap();
        st.next_download().unwrap();
        assert!(rx.try_recv().is_err(), "nothing requested");
        let reason: String = st.db.query_row("SELECT reason FROM files WHERE sha256=?1", params!["2".repeat(64)], |r| r.get(0)).unwrap();
        assert!(reason.contains("store full"), "{reason}");
        let _ = std::fs::remove_dir_all(home);
    }
}
