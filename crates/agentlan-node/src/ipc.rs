//! Local IPC server: JSON lines over a Unix socket / named pipe.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use agentlan_proto::ipc::{IpcError, IpcOut, IpcRequest, IpcResponse};
use anyhow::{Result, bail};
use interprocess::local_socket::tokio::{Listener, Stream, prelude::*};
use interprocess::local_socket::ListenerOptions;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Notify, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;

use crate::state::NCmd;

const MAX_LINE: usize = 2 << 20;
/// Open client connections (each live session holds one). Past this, new clients get a
/// BUSY error instead of waiting, so `agentlan node status` / `stop` never hang.
const MAX_CONNECTIONS: usize = 512;
/// Turned-away clients being told why, at most.
const MAX_REFUSING: usize = 32;
const REFUSE_WAIT: Duration = Duration::from_secs(2);
const OUTBOUND_QUEUE: usize = 1024;
const ACCEPT_BACKOFF: Duration = Duration::from_millis(200);
/// How long a stopping node waits for its client connections to close before dropping them.
const STOP_WAIT: Duration = Duration::from_secs(2);
/// At stop, how long a connection gets to deliver the replies already queued for it.
const DRAIN: Duration = Duration::from_secs(1);
static CONN: AtomicU64 = AtomicU64::new(1);

#[cfg(windows)]
mod win_acl {
    use std::ffi::c_void;
    use std::io;
    use std::ptr;

    use anyhow::{Context, Result};
    use interprocess::os::windows::security_descriptor::SecurityDescriptor;
    use widestring::{U16CStr, U16CString};
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, LocalFree};
    use windows_sys::Win32::Security::Authorization::ConvertSidToStringSidW;
    use windows_sys::Win32::Security::{
        GetSidSubAuthority, GetSidSubAuthorityCount, GetTokenInformation, PSID,
        TOKEN_APPCONTAINER_INFORMATION, TOKEN_INFORMATION_CLASS, TOKEN_MANDATORY_LABEL,
        TOKEN_QUERY, TOKEN_USER, TokenAppContainerSid, TokenIntegrityLevel, TokenUser,
    };
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    const SECURITY_MANDATORY_MEDIUM_RID: u32 = 0x2000;

    struct HandleGuard(HANDLE);
    impl Drop for HandleGuard {
        fn drop(&mut self) {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }

    struct LocalMemGuard(*mut c_void);
    impl Drop for LocalMemGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe {
                    LocalFree(self.0);
                }
            }
        }
    }

    fn query_token_info(token: HANDLE, class: TOKEN_INFORMATION_CLASS) -> io::Result<Vec<usize>> {
        let mut len: u32 = 0;
        unsafe { GetTokenInformation(token, class, ptr::null_mut(), 0, &mut len) };
        if len == 0 {
            return Err(io::Error::last_os_error());
        }
        let words = (len as usize).div_ceil(std::mem::size_of::<usize>());
        let mut buf = vec![0usize; words];
        if unsafe { GetTokenInformation(token, class, buf.as_mut_ptr().cast(), len, &mut len) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(buf)
    }

    fn token_below_medium_integrity(token: HANDLE) -> bool {
        let Ok(buf) = query_token_info(token, TokenIntegrityLevel) else {
            return false;
        };
        let label = unsafe { &*buf.as_ptr().cast::<TOKEN_MANDATORY_LABEL>() };
        let sid = label.Label.Sid;
        if sid.is_null() {
            return false;
        }
        let count = unsafe { *GetSidSubAuthorityCount(sid) };
        if count == 0 {
            return false;
        }
        let rid = unsafe { *GetSidSubAuthority(sid, u32::from(count - 1)) };
        rid < SECURITY_MANDATORY_MEDIUM_RID
    }

    pub(super) fn sid_to_string(sid: PSID) -> io::Result<String> {
        let mut sid_ptr: *mut u16 = ptr::null_mut();
        if unsafe { ConvertSidToStringSidW(sid, &mut sid_ptr) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let _sid_guard = LocalMemGuard(sid_ptr.cast());
        Ok(unsafe { U16CStr::from_ptr_str(sid_ptr) }.to_string_lossy())
    }

    fn token_app_container_sid(token: HANDLE) -> Option<String> {
        let buf = query_token_info(token, TokenAppContainerSid).ok()?;
        let info = unsafe { &*buf.as_ptr().cast::<TOKEN_APPCONTAINER_INFORMATION>() };
        if info.TokenAppContainer.is_null() {
            return None;
        }
        sid_to_string(info.TokenAppContainer).ok()
    }

    pub(super) struct TokenIdentity {
        pub user_sid: String,
        pub app_container_sid: Option<String>,
        pub low_il: bool,
    }

    /// Current process token's user SID, optional AppContainer SID, and Low-IL flag.
    pub(super) fn current_user_identity() -> io::Result<TokenIdentity> {
        let mut token: HANDLE = ptr::null_mut();
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let _token_guard = HandleGuard(token);

        let buf = query_token_info(token, TokenUser)?;
        let user = unsafe { &*buf.as_ptr().cast::<TOKEN_USER>() };
        let user_sid = sid_to_string(user.User.Sid)?;
        let app_container_sid = token_app_container_sid(token);
        let low_il = token_below_medium_integrity(token);
        Ok(TokenIdentity { user_sid, app_container_sid, low_il })
    }

    pub(super) fn sddl_for(id: &TokenIdentity) -> String {
        let mut sddl = format!("D:P(A;;GA;;;{})", id.user_sid);
        if let Some(ac) = &id.app_container_sid {
            sddl.push_str(&format!("(A;;GA;;;{ac})"));
        }
        if id.low_il {
            sddl.push_str("S:(ML;;NW;;;LW)");
        }
        sddl
    }

    /// Protected DACL granting Generic All exclusively to the current user's SID
    /// (plus the current AppContainer SID and Low-IL SACL when running inside a sandbox).
    pub(super) fn current_user_sd() -> Result<SecurityDescriptor> {
        let id = current_user_identity().context("querying current user SID for IPC named pipe")?;
        let sddl = sddl_for(&id);
        let wide = U16CString::from_str(&sddl)?;
        SecurityDescriptor::deserialize(&wide).context("building Windows named pipe security descriptor")
    }
}

pub fn listen(home: &Path) -> Result<Listener> {
    #[cfg(not(windows))]
    {
        let path = crate::node_dir(home).join("node.sock");
        if path.exists() {
            // A live node answers; a stale socket file from a crash does not.
            let alive = std::os::unix::net::UnixStream::connect(&path).is_ok();
            if alive {
                bail!("another agentlan node is already running for {}", home.display());
            }
            std::fs::remove_file(&path)?;
        }
    }
    let name = crate::ipc_name(home)?;
    let opts = ListenerOptions::new().name(name);
    #[cfg(windows)]
    let opts = {
        use interprocess::os::windows::local_socket::ListenerOptionsExt;
        opts.security_descriptor(win_acl::current_user_sd()?)
    };
    match opts.create_tokio() {
        Ok(l) => Ok(l),
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => bail!("another agentlan node is already running for {}", home.display()),
        Err(e) => Err(e.into()),
    }
}

pub async fn serve(listener: Listener, cmd: mpsc::UnboundedSender<NCmd>, stop: oneshot::Receiver<()>) -> Result<()> {
    serve_with(listener, cmd, MAX_CONNECTIONS, stop).await
}

/// Serve clients until `stop`, then close every client connection and wait until they're
/// closed. The node lets go of node.lock only after this returns, so whoever waits for that
/// lock knows no client still talks to this node.
async fn serve_with(listener: Listener, cmd: mpsc::UnboundedSender<NCmd>, max: usize, mut stop: oneshot::Receiver<()>) -> Result<()> {
    let slots = Arc::new(Semaphore::new(max));
    let refusing = Arc::new(Semaphore::new(MAX_REFUSING));
    let mut conns = JoinSet::new();
    // Dropped at stop: every connection handler sees it and closes its connection.
    let (closing_tx, closing) = watch::channel(());
    loop {
        let conn = tokio::select! {
            _ = &mut stop => break,
            Some(_) = conns.join_next(), if !conns.is_empty() => continue,
            c = listener.accept() => match c {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!("node: ipc accept failed: {e}");
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                    continue;
                }
            },
        };
        match slots.clone().try_acquire_owned() {
            Ok(permit) => {
                let (cmd, closing) = (cmd.clone(), closing.clone());
                conns.spawn(async move {
                    let _permit = permit;
                    handle(conn, cmd, closing).await;
                });
            }
            Err(_) => {
                tracing::warn!("node: {max} IPC connections open; turning a new client away");
                // Answer its first request (so it sees why) unless too many are being refused.
                if let Ok(r) = refusing.clone().try_acquire_owned() {
                    conns.spawn(async move {
                        let _r = r;
                        let _ = tokio::time::timeout(REFUSE_WAIT, refuse(conn, max)).await;
                    });
                }
            }
        }
    }
    drop(listener);
    drop(closing_tx);
    if tokio::time::timeout(STOP_WAIT, async { while conns.join_next().await.is_some() {} }).await.is_err() {
        tracing::warn!("node: some IPC connections didn't close in time; dropping them");
        conns.shutdown().await;
    }
    Ok(())
}

/// Reply BUSY to a turned-away client's first request, then close.
async fn refuse(conn: Stream, max: usize) {
    let mut rd = BufReader::new(&conn);
    let mut line = String::new();
    let id = match rd.read_line(&mut line).await {
        Ok(n) if n > 0 => serde_json::from_str::<serde_json::Value>(line.trim()).ok().and_then(|v| v["id"].as_u64()).unwrap_or(0),
        _ => 0,
    };
    let msg = format!("the agentlan node already has {max} connections open; close some agent sessions and try again");
    if let Ok(mut out) = serde_json::to_vec(&err(id, "BUSY", &msg)) {
        out.push(b'\n');
        let _ = (&conn).write_all(&out).await;
        let _ = (&conn).flush().await;
    }
}

async fn handle(conn: Stream, cmd: mpsc::UnboundedSender<NCmd>, mut closing: watch::Receiver<()>) {
    let id = CONN.fetch_add(1, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::channel::<IpcOut>(OUTBOUND_QUEUE);
    let kill = Arc::new(Notify::new());
    if cmd.send(NCmd::IpcOpen { conn: id, tx: tx.clone(), kill: kill.clone() }).is_err() {
        return;
    }
    // Replies go out while requests come in, both inside this one task: when it ends or is
    // dropped (the server's stop deadline), the connection closes, with nothing left
    // running on its own.
    let writing = async {
        let mut w = &conn;
        while let Some(out) = rx.recv().await {
            let mut line = match serde_json::to_vec(&out) {
                Ok(l) => l,
                Err(_) => continue,
            };
            line.push(b'\n');
            if w.write_all(&line).await.is_err() {
                break;
            }
        }
    };
    tokio::pin!(writing);
    // Read requests until EOF, the node cuts this client off (true) or the node stops.
    let reading = async {
        let mut rd = BufReader::new(&conn);
        let mut line = String::new();
        loop {
            line.clear();
            tokio::select! {
                _ = kill.notified() => return true,
                _ = closing.changed() => return false,
                r = rd.read_line(&mut line) => match r {
                    Ok(0) | Err(_) => return false,
                    Ok(_) => {}
                }
            }
            if line.len() > MAX_LINE {
                let _ = tx.try_send(err(0, "TOO_LARGE", "request line too large"));
                return false;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            match serde_json::from_str::<IpcRequest>(trimmed) {
                Ok(req) => {
                    if cmd.send(NCmd::Ipc { conn: id, req }).is_err() {
                        return false;
                    }
                }
                Err(e) => {
                    let rid = serde_json::from_str::<serde_json::Value>(trimmed).ok().and_then(|v| v.get("id").and_then(|i| i.as_u64())).unwrap_or(0);
                    let _ = tx.try_send(err(rid, "BAD_REQUEST", &e.to_string()));
                }
            }
        }
    };
    // Writing ends first only when the client can't be written to any more.
    let (killed, broken) = tokio::select! {
        k = reading => (k, false),
        _ = &mut writing => (false, true),
    };
    let _ = cmd.send(NCmd::IpcClose { conn: id });
    drop(tx);
    if killed || broken {
        return;
    }
    // Deliver the replies already queued, then close. Once the node is stopping, a client
    // that doesn't read gets DRAIN, not forever.
    tokio::select! {
        _ = &mut writing => {}
        _ = async {
            let _ = closing.changed().await;
            tokio::time::sleep(DRAIN).await;
        } => {}
    }
}

fn err(id: u64, code: &str, msg: &str) -> IpcOut {
    IpcOut::Response(IpcResponse { id, ok: false, result: None, error: Some(IpcError { code: code.into(), msg: msg.into() }) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_pipe_dacl_restricts_to_current_user() {
        use interprocess::os::windows::security_descriptor::{AsSecurityDescriptor, AsSecurityDescriptorExt};
        use widestring::U16CStr;
        use windows_sys::Win32::Foundation::LocalFree;
        use windows_sys::Win32::Security::Authorization::{ConvertSecurityDescriptorToStringSecurityDescriptorW, SDDL_REVISION_1};
        use windows_sys::Win32::Security::{
            ACCESS_ALLOWED_ACE, ACL_SIZE_INFORMATION, AclSizeInformation, DACL_SECURITY_INFORMATION, GetAce, GetAclInformation,
        };

        let desktop = win_acl::TokenIdentity { user_sid: "S-1-5-21-1-2-3-1001".into(), app_container_sid: None, low_il: false };
        assert_eq!(win_acl::sddl_for(&desktop), "D:P(A;;GA;;;S-1-5-21-1-2-3-1001)");

        let id = win_acl::current_user_identity().unwrap();
        assert!(id.user_sid.starts_with("S-1-"), "unexpected SID: {}", id.user_sid);

        let sd = win_acl::current_user_sd().unwrap();
        let mut sddl_ptr: *mut u16 = std::ptr::null_mut();
        let mut sddl_len: u32 = 0;
        let ok = unsafe {
            ConvertSecurityDescriptorToStringSecurityDescriptorW(
                sd.as_sd().cast_mut(),
                SDDL_REVISION_1,
                DACL_SECURITY_INFORMATION,
                &mut sddl_ptr,
                &mut sddl_len,
            )
        };
        assert_ne!(ok, 0, "ConvertSecurityDescriptorToStringSecurityDescriptorW failed: {}", std::io::Error::last_os_error());
        let sddl = unsafe { U16CStr::from_ptr_str(sddl_ptr) }.to_string_lossy();
        unsafe { LocalFree(sddl_ptr.cast()) };
        assert!(sddl.starts_with("D:P("), "expected protected DACL, got {sddl}");
        assert!(!sddl.contains("WD") && !sddl.contains("AN"), "unexpected public ACE in {sddl}");

        // Inspect binary DACL ACEs directly so well-known RID aliases (e.g. `-500` -> `LA` on
        // Windows CI runners) still compare cleanly against the exact trustee SID(s).
        let (dacl, defaulted) = sd.dacl().unwrap().expect("DACL present");
        assert!(!dacl.is_null() && !defaulted);
        let mut info = ACL_SIZE_INFORMATION::default();
        let info_ok = unsafe {
            GetAclInformation(dacl, (&raw mut info).cast(), std::mem::size_of::<ACL_SIZE_INFORMATION>() as u32, AclSizeInformation)
        };
        assert_ne!(info_ok, 0, "GetAclInformation failed: {}", std::io::Error::last_os_error());
        let mut trustees = Vec::with_capacity(info.AceCount as usize);
        for i in 0..info.AceCount {
            let mut ace_ptr = std::ptr::null_mut();
            let ace_ok = unsafe { GetAce(dacl, i, &mut ace_ptr) };
            assert_ne!(ace_ok, 0, "GetAce({i}) failed: {}", std::io::Error::last_os_error());
            let ace = unsafe { &*ace_ptr.cast::<ACCESS_ALLOWED_ACE>() };
            assert_eq!(ace.Header.AceType, 0, "expected ACCESS_ALLOWED_ACE_TYPE");
            assert_eq!(ace.Mask, 0x1000_0000, "expected GENERIC_ALL");
            let sid = win_acl::sid_to_string((&raw const ace.SidStart).cast_mut().cast()).unwrap();
            trustees.push(sid);
        }
        let mut expected = vec![id.user_sid.clone()];
        if let Some(ac) = &id.app_container_sid {
            expected.push(ac.clone());
        }
        assert_eq!(trustees, expected);

        let home = std::env::temp_dir().join(format!("agl-ipc-acl-{}", std::process::id()));
        std::fs::create_dir_all(&home).unwrap();
        let listener = listen(&home).unwrap();
        let name = crate::ipc_name(&home).unwrap();
        let accept = tokio::spawn(async move { listener.accept().await });
        let client = Stream::connect(name).await.unwrap();
        drop(client);
        assert!(accept.await.unwrap().is_ok());
        let _ = std::fs::remove_dir_all(&home);
    }

    #[tokio::test]
    async fn a_full_node_answers_busy_instead_of_hanging() {
        let home = std::env::temp_dir().join(format!("agl-ipc-busy-{}", std::process::id()));
        std::fs::create_dir_all(crate::node_dir(&home)).unwrap();
        let listener = listen(&home).unwrap();
        let name = || crate::ipc_name(&home).unwrap();
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let (_stop_tx, stop_rx) = oneshot::channel();
        let srv = tokio::spawn(serve_with(listener, cmd_tx, 1, stop_rx));
        let next_cmd = async |rx: &mut mpsc::UnboundedReceiver<NCmd>| tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap();

        let first = Stream::connect(name()).await.unwrap();
        assert!(matches!(next_cmd(&mut cmd_rx).await, NCmd::IpcOpen { .. }));

        let second = Stream::connect(name()).await.unwrap();
        (&second).write_all(b"{\"id\":7,\"op\":\"status\"}\n").await.unwrap();
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(5), BufReader::new(&second).read_line(&mut line)).await.unwrap().unwrap();
        let resp: IpcResponse = serde_json::from_str(line.trim()).unwrap();
        assert_eq!((resp.id, resp.ok, resp.error.unwrap().code.as_str()), (7, false, "BUSY"));

        drop(first);
        assert!(matches!(next_cmd(&mut cmd_rx).await, NCmd::IpcClose { .. }));
        let _third = Stream::connect(name()).await.unwrap();
        assert!(matches!(next_cmd(&mut cmd_rx).await, NCmd::IpcOpen { .. }), "a freed slot is reused");
        srv.abort();
        let _ = std::fs::remove_dir_all(&home);
    }

    #[tokio::test]
    async fn a_stopped_node_has_closed_every_client_connection() {
        let home = std::env::temp_dir().join(format!("agl-ipc-stop-{}", std::process::id()));
        std::fs::create_dir_all(crate::node_dir(&home)).unwrap();
        let listener = listen(&home).unwrap();
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let (stop_tx, stop_rx) = oneshot::channel();
        let srv = tokio::spawn(serve_with(listener, cmd_tx, 4, stop_rx));
        let client = Stream::connect(crate::ipc_name(&home).unwrap()).await.unwrap();
        assert!(matches!(tokio::time::timeout(Duration::from_secs(5), cmd_rx.recv()).await.unwrap().unwrap(), NCmd::IpcOpen { .. }));
        // Nobody cuts this client off (like one that connected while the node was already
        // stopping): stopping alone must close it, well before STOP_WAIT runs out.
        let t = std::time::Instant::now();
        stop_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), srv).await.unwrap().unwrap().unwrap();
        assert!(t.elapsed() < STOP_WAIT, "closed the connection, didn't wait for the timeout");
        let mut line = String::new();
        let n = tokio::time::timeout(Duration::from_secs(1), BufReader::new(&client).read_line(&mut line)).await;
        // A closed named pipe can read as an error rather than end of stream on Windows.
        assert!(matches!(n, Ok(Ok(0) | Err(_))), "the client sees the node gone: {n:?}");
        let _ = std::fs::remove_dir_all(&home);
    }

    #[tokio::test]
    async fn ipc_handle_exits_when_kill_notified() {
        let home = std::env::temp_dir().join(format!("agl-ipc-kill-{}", std::process::id()));
        std::fs::create_dir_all(crate::node_dir(&home)).unwrap();
        let listener = listen(&home).unwrap();
        let name = crate::ipc_name(&home).unwrap();
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();

        let (_closing, closing) = watch::channel(());
        let srv = tokio::spawn(async move {
            let conn = listener.accept().await.unwrap();
            handle(conn, cmd_tx, closing).await;
        });
        let _client = Stream::connect(name).await.unwrap();

        let kill = match tokio::time::timeout(Duration::from_secs(5), cmd_rx.recv()).await.unwrap().unwrap() {
            NCmd::IpcOpen { kill, .. } => kill,
            _ => panic!("expected IpcOpen"),
        };
        kill.notify_one();

        match tokio::time::timeout(Duration::from_secs(5), cmd_rx.recv()).await.unwrap().unwrap() {
            NCmd::IpcClose { .. } => {}
            _ => panic!("expected IpcClose"),
        }
        tokio::time::timeout(Duration::from_secs(5), srv).await.unwrap().unwrap();
        let _ = std::fs::remove_dir_all(&home);
    }
}
