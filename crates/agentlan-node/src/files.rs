//! File transfer helpers (PROPOSAL §18): the sender's open-once snapshot, the receiver's
//! private staging, naming by content, and the "came from outside" flag.

use std::fs::File;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use agentlan_proto::MAX_FILE;
use sha2::{Digest, Sha256};

/// What the sender's node learned from one open of an attached file.
#[derive(Debug, PartialEq)]
pub struct Snap {
    pub bytes: u64,
    /// Set only when a copy was made into `outgoing/` (the file may leave this PC).
    pub sha256: Option<String>,
}

/// Open `path` once and work only from that handle (§18.1 step 1): it must be a regular file
/// whose resolved location is outside `home` (where the machine and hub keys live). With
/// `outgoing`, copy it from the same handle into `outgoing/<sha256>`, failing as soon as the copy
/// passes [`MAX_FILE`]. Errors are an IPC code and a message for the agent.
pub fn snapshot(path: &Path, home: &Path, outgoing: Option<&Path>) -> Result<Snap, (&'static str, String)> {
    let shown = path.display();
    let bad = |m: String| ("INVALID", m);
    if !path.is_absolute() {
        return Err(bad(format!("attach needs absolute paths, got '{shown}'")));
    }
    // Checked before opening too: opening a pipe with no writer would block the node.
    if !std::fs::metadata(path).is_ok_and(|m| m.is_file()) {
        return Err(bad(format!("can't attach {shown}: not a file (zip a folder first)")));
    }
    let mut f = File::open(path).map_err(|e| bad(format!("can't attach {shown}: {e}")))?;
    let meta = f.metadata().map_err(|e| bad(format!("can't attach {shown}: {e}")))?;
    if !meta.is_file() {
        return Err(bad(format!("can't attach {shown}: not a file (zip a folder first)")));
    }
    let real = handle_path(&f).map_err(|e| bad(format!("can't attach {shown}: {e}")))?;
    let home = std::fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf());
    if inside(&real, &home) {
        return Err(bad(format!("can't attach {shown}: it is inside AgentLAN's own data folder")));
    }
    let Some(dir) = outgoing else {
        return Ok(Snap { bytes: meta.len(), sha256: None });
    };
    std::fs::create_dir_all(dir).and_then(|_| private(dir)).map_err(|e| bad(format!("can't copy {shown}: {e}")))?;
    let tmp = dir.join(format!(".tmp-{}", agentlan_proto::ids::msg_id()));
    let copied = (|| -> Result<(u64, String), (&'static str, String)> {
        let io = |e: io::Error| ("INVALID", e.to_string());
        let mut out = File::create_new(&tmp).map_err(io)?;
        let (mut h, mut buf, mut n) = (Sha256::new(), vec![0u8; 64 * 1024], 0u64);
        loop {
            let k = f.read(&mut buf).map_err(io)?;
            if k == 0 {
                break;
            }
            n += k as u64;
            if n > MAX_FILE {
                return Err(("TOO_LARGE", format!("is larger than the {} MiB limit", MAX_FILE >> 20)));
            }
            h.update(&buf[..k]);
            out.write_all(&buf[..k]).map_err(io)?;
        }
        if n == 0 {
            return Err(("INVALID", "is empty".into()));
        }
        out.sync_all().map_err(io)?;
        Ok((n, hex(&h.finalize())))
    })();
    let (bytes, sha) = match copied {
        Ok(v) => v,
        Err((code, e)) => {
            let _ = std::fs::remove_file(&tmp);
            return Err((code, format!("can't attach {shown}: {e}")));
        }
    };
    let dest = dir.join(&sha);
    if dest.exists() {
        let _ = std::fs::remove_file(&tmp); // same bytes, already queued by another send
    } else {
        std::fs::rename(&tmp, &dest).map_err(|e| bad(format!("can't copy {shown}: {e}")))?;
    }
    Ok(Snap { bytes, sha256: Some(sha) })
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn inside(p: &Path, dir: &Path) -> bool {
    // macOS and Windows file systems are usually case-insensitive: compare loosely there.
    if cfg!(any(target_os = "macos", windows)) {
        let (p, d) = (p.to_string_lossy().to_lowercase(), dir.to_string_lossy().to_lowercase());
        Path::new(&p).starts_with(Path::new(&d))
    } else {
        p.starts_with(dir)
    }
}

/// Where an open handle really points, after links (so a link swapped after the open can't
/// hide a file inside AgentLAN's data folder).
#[cfg(target_os = "macos")]
fn handle_path(f: &File) -> io::Result<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::AsRawFd;
    let mut buf = vec![0u8; libc::PATH_MAX as usize];
    if unsafe { libc::fcntl(f.as_raw_fd(), libc::F_GETPATH, buf.as_mut_ptr()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    let n = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    Ok(PathBuf::from(std::ffi::OsStr::from_bytes(&buf[..n])))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn handle_path(f: &File) -> io::Result<PathBuf> {
    use std::os::unix::io::AsRawFd;
    std::fs::read_link(format!("/proc/self/fd/{}", f.as_raw_fd()))
}

#[cfg(windows)]
fn handle_path(f: &File) -> io::Result<PathBuf> {
    use std::os::windows::ffi::OsStringExt;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::GetFinalPathNameByHandleW;
    let mut buf = vec![0u16; 32_768];
    let n = unsafe { GetFinalPathNameByHandleW(f.as_raw_handle() as _, buf.as_mut_ptr(), buf.len() as u32, 0) } as usize;
    if n == 0 || n > buf.len() {
        return Err(io::Error::last_os_error());
    }
    Ok(PathBuf::from(std::ffi::OsString::from_wide(&buf[..n])))
}

/// A private staging file for a download: a fresh random name, created exclusively, so a link
/// planted in `.partial/` is never followed.
pub fn stage(files_dir: &Path) -> io::Result<(PathBuf, File)> {
    let dir = files_dir.join(".partial");
    std::fs::create_dir_all(&dir)?;
    private(files_dir)?;
    let p = dir.join(agentlan_proto::ids::msg_id());
    let f = File::create_new(&p)?;
    Ok((p, f))
}

/// Owner-only access to a folder of file copies (the data folder itself may be readable by others).
pub fn private(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// The stored extension comes from the bytes, never from the message, so the same bytes always
/// get the same path.
pub fn sniff_ext(path: &Path) -> io::Result<&'static str> {
    let data = std::fs::read(path)?;
    let h = |sig: &[u8]| data.starts_with(sig);
    Ok(if h(b"\x89PNG\r\n\x1a\n") {
        "png"
    } else if h(b"\xff\xd8\xff") {
        "jpg"
    } else if h(b"GIF87a") || h(b"GIF89a") {
        "gif"
    } else if h(b"RIFF") && data.get(8..12) == Some(b"WEBP") {
        "webp"
    } else if h(b"%PDF-") {
        "pdf"
    } else if h(b"PK\x03\x04") || h(b"PK\x05\x06") {
        "zip"
    } else if std::str::from_utf8(&data).is_ok() {
        "txt"
    } else {
        "bin"
    })
}

/// A label for the sender's file type, guessed from the name's extension.
pub fn content_type(name: &str) -> &'static str {
    let ext = name.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase()).unwrap_or_default();
    match ext.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "pdf" => "application/pdf",
        "zip" => "application/zip",
        "json" => "application/json",
        "txt" | "log" => "text/plain",
        "md" => "text/markdown",
        "csv" => "text/csv",
        "html" | "htm" => "text/html",
        _ => "application/octet-stream",
    }
}

/// A peer's file name, safe to display: no control characters, at most 100 characters.
pub fn display_name(s: &str) -> String {
    let bidi = |c: &char| matches!(c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{200E}' | '\u{200F}');
    s.chars().filter(|c| !c.is_control() && !bidi(c)).take(100).collect()
}

/// Mark a received file as coming from outside, where the OS supports it (best effort).
pub fn quarantine(path: &Path) {
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::ffi::OsStrExt;
        let secs = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
        let val = format!("0081;{secs:x};AgentLAN;");
        let (Ok(p), Ok(name)) = (std::ffi::CString::new(path.as_os_str().as_bytes()), std::ffi::CString::new("com.apple.quarantine")) else {
            return;
        };
        unsafe { libc::setxattr(p.as_ptr(), name.as_ptr(), val.as_ptr().cast(), val.len(), 0, 0) };
    }
    #[cfg(windows)]
    {
        let mut ads = path.as_os_str().to_owned();
        ads.push(":Zone.Identifier");
        let _ = std::fs::write(PathBuf::from(ads), "[ZoneTransfer]\r\nZoneId=3\r\n");
    }
    #[cfg(not(any(target_os = "macos", windows)))]
    let _ = path;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("agl-files-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::canonicalize(d).unwrap()
    }

    #[test]
    fn snapshot_copies_only_when_asked_and_refuses_agentlans_own_files() {
        let d = tmp("snap");
        let (home, out) = (d.join("home"), d.join("home/node/outgoing"));
        std::fs::create_dir_all(&out).unwrap();
        let f = d.join("shot.png");
        std::fs::write(&f, b"hello").unwrap();
        // Same PC only: no copy, no digest.
        assert_eq!(snapshot(&f, &home, None).unwrap(), Snap { bytes: 5, sha256: None });
        assert_eq!(std::fs::read_dir(&out).unwrap().count(), 0);
        // May leave this PC: one copy named by its digest.
        let s = snapshot(&f, &home, Some(&out)).unwrap();
        let sha = s.sha256.unwrap();
        assert_eq!(sha, "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824");
        assert_eq!(std::fs::read(out.join(&sha)).unwrap(), b"hello");
        // A file inside AgentLAN's data folder, also through a link from outside.
        let key = home.join("node/machine.key");
        std::fs::write(&key, b"secret").unwrap();
        assert!(snapshot(&key, &home, None).unwrap_err().1.contains("data folder"));
        #[cfg(unix)]
        {
            let link = d.join("innocent.txt");
            std::os::unix::fs::symlink(&key, &link).unwrap();
            assert!(snapshot(&link, &home, Some(&out)).unwrap_err().1.contains("data folder"));
        }
        assert!(snapshot(&d, &home, None).unwrap_err().1.contains("not a file"));
        assert!(snapshot(Path::new("rel.txt"), &home, None).unwrap_err().1.contains("absolute"));
        // A pipe is refused without opening it (opening one with no writer would block the node).
        #[cfg(unix)]
        {
            let fifo = d.join("pipe");
            assert!(std::process::Command::new("mkfifo").arg(&fifo).status().unwrap().success());
            assert!(snapshot(&fifo, &home, Some(&out)).unwrap_err().1.contains("not a file"));
        }
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn a_file_over_the_limit_leaves_no_copy() {
        let d = tmp("big");
        let out = d.join("out");
        let f = d.join("big.bin");
        File::create(&f).unwrap().set_len(MAX_FILE + 1).unwrap();
        assert!(snapshot(&f, &d.join("home"), Some(&out)).unwrap_err().1.contains("limit"));
        assert_eq!(std::fs::read_dir(&out).unwrap().count(), 0);
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn stored_names_come_from_the_bytes_and_peer_names_are_only_displayed() {
        let d = tmp("sniff");
        for (bytes, ext) in [(&b"\x89PNG\r\n\x1a\nxx"[..], "png"), (b"%PDF-1.7", "pdf"), (b"plain text", "txt"), (b"\xff\xfe\x00", "bin")] {
            let p = d.join("x");
            std::fs::write(&p, bytes).unwrap();
            assert_eq!(sniff_ext(&p).unwrap(), ext);
        }
        assert_eq!(display_name("../x\u{7}\nCON"), "../xCON");
        assert_eq!(display_name(&"a".repeat(300)).len(), 100);
        // Staging never reuses or follows an existing name.
        let (p1, _) = stage(&d).unwrap();
        let (p2, _) = stage(&d).unwrap();
        assert_ne!(p1, p2);
        std::fs::remove_dir_all(d).unwrap();
    }
}
