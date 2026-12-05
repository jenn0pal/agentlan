//! `agentlan service`: keeps the server running in the background on the server PC, so it
//! starts at login and comes back after a crash (PROPOSAL §16). macOS: a launchd
//! LaunchAgent; Linux: a systemd user unit. Both are per user, no admin. Windows: not yet
//! (§16.4). One foreground process (`service run`) does the work; the OS manager owns it.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};

/// launchd label and systemd unit name.
pub const LABEL: &str = "dev.agentlan.agentlan";
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
const UNIT: &str = "agentlan.service";
const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(clap::Subcommand)]
pub enum ServiceCmd {
    /// Run the server in the background: starts at login, comes back after a crash
    /// (server PC; macOS and Linux)
    Install,
    /// Stop the service and remove it
    Uninstall,
    /// Restart it, e.g. so a new version takes effect
    Restart {
        /// Do nothing (and succeed) if the service isn't installed (for the installers)
        #[arg(long, hide = true)]
        if_installed: bool,
    },
    /// Whether it's installed and running, with versions and the log's location
    Status {
        #[arg(long)]
        json: bool,
    },
    /// The foreground process the OS service manager runs
    #[command(hide = true)]
    Run,
}

/// What the login item runs: this binary, for this home, with the installing shell's PATH
/// (a login item gets a minimal PATH, and worker wake starts agent CLIs by name).
#[derive(Debug, Clone, PartialEq)]
pub struct Def {
    pub exe: PathBuf,
    pub home: PathBuf,
    pub path_env: String,
}

pub fn log_path(home: &Path) -> PathBuf {
    home.join("service.log")
}

/// Where to read the service's output: the file on macOS, the journal on Linux.
fn log_hint(home: &Path) -> String {
    if cfg!(target_os = "linux") { "journalctl --user -u agentlan".into() } else { log_path(home).display().to_string() }
}

pub async fn cmd(c: ServiceCmd, home: &Path) -> Result<()> {
    match c {
        ServiceCmd::Run => run(home).await,
        ServiceCmd::Install => install(home).await,
        ServiceCmd::Uninstall => uninstall(),
        ServiceCmd::Restart { if_installed } => restart(if_installed).await,
        ServiceCmd::Status { json } => status(home, json).await,
    }
}

// ---------------------------------------------------------------- the service process

/// `service run`: what `agentlan up` does without the terminal parts. Always runs the
/// server; runs this PC's node in-process unless one is already running (an agent's
/// `connect` may have started it; an outdated idle one is replaced first, as in `up`).
/// SIGTERM (the manager stopping it) shuts the node down cleanly and exits 0; the server
/// stopping is an error, so the manager restarts it.
async fn run(home: &Path) -> Result<()> {
    agentlan_hub::load(home).context("this home has no AgentLAN server (run `agentlan up` once on the server PC)")?;
    let stamp = || chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ");
    println!("{} agentlan {VERSION} service starting (pid {}, home {})", stamp(), std::process::id(), home.display());
    let mut node_up = crate::node_running(home).await;
    if node_up {
        if let Some(n) = agentlan_node::refresh_outdated(home).await.note() {
            println!("{} {n}", stamp());
        }
        node_up = crate::node_running(home).await;
    }
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let hub_home = home.to_path_buf();
    let mut hub_task = tokio::spawn(async move { agentlan_hub::run_with_ready(&hub_home, None, Some(ready_tx)).await });
    let bound = tokio::select! {
        r = ready_rx => r.map_err(|_| anyhow!("the server stopped during startup"))?,
        r = &mut hub_task => {
            return match r { Ok(Err(e)) => Err(e), _ => Err(anyhow!("the server stopped during startup")) };
        }
        _ = tokio::time::sleep(Duration::from_secs(15)) => bail!("the server did not start listening"),
    };
    println!("{} server listening on {bound}", stamp());
    let joined = agentlan_node::load_config(home).is_ok();
    let mut node_task = if node_up {
        println!("{} this PC's node was already running; it keeps running", stamp());
        None
    } else if !joined {
        println!("{} this PC hasn't joined its own server, so no node runs here", stamp());
        None
    } else {
        let node_home = home.to_path_buf();
        println!("{} starting this PC's node", stamp());
        Some(tokio::spawn(async move { agentlan_node::run_opts(&node_home, agentlan_node::RunOpts { with_hub: true }).await }))
    };
    // launchd writes service.log for this process: keep it from growing forever.
    let log = log_path(home);
    tokio::spawn(async move {
        let mut every = tokio::time::interval(agentlan_proto::housekeeping_every());
        loop {
            every.tick().await;
            let log = log.clone();
            let _ = tokio::task::spawn_blocking(move || agentlan_node::trim_log(&log)).await;
        }
    });
    let stop = stop_signal();
    tokio::pin!(stop);
    loop {
        let node_done = async {
            match node_task.as_mut() {
                Some(t) => t.await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            r = &mut hub_task => {
                let e = match r { Ok(Err(e)) => e, Ok(Ok(())) => anyhow!("the server stopped"), Err(e) => anyhow!("the server task failed: {e}") };
                println!("{} {e:#}", stamp());
                return Err(e);
            }
            r = node_done => {
                // `agentlan node stop` stopped only the node; keep serving the other PCs.
                match r {
                    Ok(Ok(())) => println!("{} this PC's node stopped; the server keeps running", stamp()),
                    Ok(Err(e)) => println!("{} this PC's node stopped: {e:#}; the server keeps running", stamp()),
                    Err(e) => println!("{} this PC's node failed: {e}; the server keeps running", stamp()),
                }
                node_task = None;
            }
            _ = &mut stop => {
                println!("{} stopping", stamp());
                if let Some(mut t) = node_task.take() {
                    // Keep asking: a node still starting has no socket yet, and must not be
                    // cut off mid-start without its clean shutdown.
                    let deadline = Instant::now() + Duration::from_secs(5);
                    let mut asked = false;
                    while Instant::now() < deadline {
                        if !asked {
                            asked = matches!(tokio::time::timeout(Duration::from_secs(1), crate::call(home, agentlan_proto::ipc::IpcOp::Shutdown)).await, Ok(Ok(_)));
                        }
                        if tokio::time::timeout(Duration::from_millis(200), &mut t).await.is_ok() {
                            break;
                        }
                    }
                }
                hub_task.abort();
                println!("{} stopped", stamp());
                return Ok(());
            }
        }
    }
}

/// Resolves when the process is asked to stop: SIGTERM or SIGINT (Ctrl-C) on Unix.
async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

// ---------------------------------------------------------------- install, restart, status

/// Checks shared by `install` (and the reasons it refuses), before anything is touched.
fn plan(home: &Path) -> Result<Def> {
    if !cfg!(any(target_os = "macos", target_os = "linux")) {
        bail!("`agentlan service` supports macOS and Linux for now; Windows support comes once it's been tested on a real PC (keep `agentlan up` open there meanwhile)");
    }
    if !agentlan_hub::hub_dir(home).join("hub.json").exists() {
        bail!(
            "this PC doesn't run the AgentLAN server, so it doesn't need the service: other PCs start their node when an agent connects, and the server keeps their mail meanwhile. (On the server PC, run `agentlan up` once first.)"
        );
    }
    let exe = std::env::current_exe().context("finding this program's path")?;
    if is_build_dir(&exe) {
        bail!(
            "{} is a build output, which the next build replaces; install AgentLAN first (the one-line installer or `cargo install`), then run `agentlan service install` from there",
            exe.display()
        );
    }
    // Absolute, but symlinks kept: resolving them (e.g. /tmp → /private/tmp) can push the
    // node's socket path past the OS limit.
    let home = norm(home);
    for p in [&exe, &home] {
        if p.to_string_lossy().chars().any(|c| c.is_control()) {
            bail!("{} contains control characters; use a plain path", p.display());
        }
    }
    if exe.to_string_lossy().contains('$') {
        bail!("{} contains `$`, which the service manager may expand; install AgentLAN in a plain path", exe.display());
    }
    let path_env = std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin".into());
    Ok(Def { exe, home, path_env })
}

/// An absolute form of a path without resolving symlinks (how homes are compared).
fn norm(p: &Path) -> PathBuf {
    std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf())
}

/// A cargo build directory (`…/target/debug/agentlan`, `…/target/release/agentlan`).
fn is_build_dir(exe: &Path) -> bool {
    let parts: Vec<String> = exe.components().map(|c| c.as_os_str().to_string_lossy().into_owned()).collect();
    parts.windows(2).any(|w| w[0] == "target" && matches!(w[1].as_str(), "debug" | "release"))
}

async fn install(home: &Path) -> Result<()> {
    let def = plan(home)?;
    let current = os::installed()?;
    if let Some(cur) = &current
        && cur.home != def.home
    {
        bail!(
            "a service is already installed for {} (one per user); run `agentlan service uninstall` first to move it to {}",
            cur.home.display(),
            def.home.display()
        );
    }
    let ours_running = current.is_some() && os::state()?.running;
    if !ours_running {
        // An `agentlan up` in a terminal (or another server) holds the port: don't fight it.
        let listen = agentlan_hub::load(&def.home)?.listen;
        if std::net::TcpListener::bind(&listen).is_err() {
            bail!("the server's address {listen} is in use, probably by `agentlan up` in a terminal; stop it (Ctrl-C), then run `agentlan service install` again");
        }
    }
    let before = if ours_running { os::state()?.pid } else { None };
    os::write_and_start(&def)?;
    let ready = wait_ready(&def.home, before, Duration::from_secs(20)).await;
    let st = os::state()?;
    match ready {
        Ok(addr) => println!("✓ AgentLAN service installed and running (pid {}); the server listens on {addr}", st.pid.map(|p| p.to_string()).unwrap_or("?".into())),
        Err(e) => bail!("the service was installed but the server didn't answer: {e:#} (see {})", log_hint(&def.home)),
    }
    println!("  It starts at login and comes back after a crash. Log: {}", log_hint(&def.home));
    if let Some(note) = os::login_note() {
        println!("  {note}");
    }
    println!("  Join codes for other PCs: `agentlan hub invite`. Stop it: `agentlan service uninstall`.");
    Ok(())
}

fn uninstall() -> Result<()> {
    if !cfg!(any(target_os = "macos", target_os = "linux")) {
        bail!("`agentlan service` supports macOS and Linux for now");
    }
    match os::installed()? {
        None => println!("no AgentLAN service is installed"),
        Some(_) => {
            os::stop_and_remove()?;
            println!("✓ AgentLAN service stopped and removed; `agentlan up` runs the server in a terminal again");
        }
    }
    Ok(())
}

async fn restart(if_installed: bool) -> Result<()> {
    if !cfg!(any(target_os = "macos", target_os = "linux")) {
        if if_installed {
            return Ok(());
        }
        bail!("`agentlan service` supports macOS and Linux for now");
    }
    let Some(def) = os::installed()? else {
        if if_installed {
            return Ok(());
        }
        bail!("no AgentLAN service is installed (`agentlan service install` on the server PC)");
    };
    if let Ok(me) = std::env::current_exe()
        && me != def.exe
    {
        let msg = format!("the service runs {}, not this program ({}); run `{} service install` to switch it to this one", def.exe.display(), me.display(), me.display());
        if if_installed {
            // The installer just put a new version here: restarting the other one wouldn't upgrade anything.
            bail!("{msg}");
        }
        eprintln!("note: {msg}");
    }
    let before = os::state()?.pid;
    os::restart()?;
    let addr = wait_ready(&def.home, before, Duration::from_secs(20)).await.with_context(|| format!("the service didn't come back (see {})", log_hint(&def.home)))?;
    let v = node_version(&def.home).await;
    println!("✓ AgentLAN service restarted; the server listens on {addr}{}", v.map(|v| format!(", this PC's node runs {v}")).unwrap_or_default());
    Ok(())
}

async fn status(home: &Path, as_json: bool) -> Result<()> {
    let supported = cfg!(any(target_os = "macos", target_os = "linux"));
    let def = if supported { os::installed()? } else { None };
    let st = if def.is_some() { Some(os::state()?) } else { None };
    let h = def.as_ref().map(|d| d.home.clone()).unwrap_or_else(|| home.to_path_buf());
    let listen = agentlan_hub::load(&h).ok().map(|f| f.listen);
    let node = node_status(&h).await;
    let serving = match &listen {
        Some(l) => server_ok(&h, l, node.as_ref()).await,
        None => false,
    };
    // Not verified (this PC's node is stopped, or not connected to it): is the port open?
    let listening = match &listen {
        Some(l) if !serving => port_open(l).await,
        _ => serving,
    };
    let node_version = node.as_ref().and_then(|n| n["version"].as_str().map(String::from));
    let outdated = node_version.as_deref().is_some_and(|v| agentlan_node::version_older(v, VERSION));
    let v = json!({
        "supported": supported,
        "installed": def.is_some(),
        "exe": def.as_ref().map(|d| d.exe.display().to_string()),
        "home": h.display().to_string(),
        "running": st.as_ref().map(|s| s.running),
        "pid": st.as_ref().and_then(|s| s.pid),
        "server": listen.as_ref().map(|l| json!({"listen": l, "answering": serving, "listening": listening})),
        "node": node.as_ref().map(|n| json!({"version": n["version"], "pid": n["pid"], "withServer": n["withHub"]})),
        "log": def.as_ref().map(|d| log_hint(&d.home)),
        "loginNote": if def.is_some() { os::login_note() } else { None },
    });
    if as_json {
        println!("{v}");
        return Ok(());
    }
    if !supported {
        println!("`agentlan service` supports macOS and Linux for now; on Windows keep `agentlan up` open on the server PC");
        return Ok(());
    }
    let Some(def) = def else {
        println!("not installed{}", if listen.is_some() { " (on this server PC: `agentlan service install`)" } else { "" });
        return Ok(());
    };
    let st = st.unwrap_or_default();
    println!(
        "{} (pid {}), runs {}",
        if st.running { "● running" } else { "○ installed, not running" },
        st.pid.map(|p| p.to_string()).unwrap_or("-".into()),
        def.exe.display()
    );
    if let Some(l) = &listen {
        let state = match (serving, listening) {
            (true, _) => "answering",
            (false, true) if node.is_none() => "listening; not verified while this PC's node is stopped",
            (false, true) => "listening, but this PC's node isn't connected to it",
            (false, false) => "not answering",
        };
        println!("  server: {l} ({state})");
    }
    match &node {
        Some(n) => println!("  this PC's node: {} (pid {})", n["version"].as_str().unwrap_or("?"), n["pid"]),
        None => println!("  this PC's node: not running"),
    }
    if outdated {
        println!("  ↑ this program is {VERSION}, newer than what runs: `agentlan service restart`");
    }
    println!("  log: {}", log_hint(&def.home));
    if let Some(note) = os::login_note() {
        println!("  {note}");
    }
    Ok(())
}

/// The loopback address for a listen address (connect there to check the server answers).
fn loopback(listen: &str) -> String {
    match listen.parse::<std::net::SocketAddr>() {
        Ok(a) if a.ip().is_unspecified() => {
            if a.is_ipv6() {
                format!("[::1]:{}", a.port())
            } else {
                format!("127.0.0.1:{}", a.port())
            }
        }
        _ => listen.to_string(),
    }
}

/// Is this home's server really serving? If this PC joined it, its node must report the
/// server `ready`: a completed handshake with this server's key, which an unrelated
/// program on the port can't fake. Otherwise (no node here), the port must answer.
async fn server_ok(home: &Path, listen: &str, node: Option<&Value>) -> bool {
    if agentlan_node::load_config(home).is_ok() {
        return node.is_some_and(|n| n["hub"] == "ready");
    }
    port_open(listen).await
}

/// Something accepts connections on the server's port (not proof it's this server).
async fn port_open(listen: &str) -> bool {
    tokio::time::timeout(Duration::from_secs(1), tokio::net::TcpStream::connect(loopback(listen))).await.is_ok_and(|r| r.is_ok())
}

/// Until the manager runs a process (a new one, if `before` is given) and the server it
/// runs is serving (see [`server_ok`]).
async fn wait_ready(home: &Path, before: Option<u32>, max: Duration) -> Result<String> {
    let listen = agentlan_hub::load(home)?.listen;
    let t = Instant::now();
    loop {
        let st = os::state()?;
        let fresh = st.running && st.pid.is_some() && (before.is_none() || st.pid != before);
        if fresh && server_ok(home, &listen, node_status(home).await.as_ref()).await {
            return Ok(listen);
        }
        if t.elapsed() > max {
            bail!("the server on {listen} wasn't ready within {}s", max.as_secs());
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn node_status(home: &Path) -> Option<Value> {
    tokio::time::timeout(Duration::from_secs(2), crate::call(home, agentlan_proto::ipc::IpcOp::Status)).await.ok()?.ok()
}

async fn node_version(home: &Path) -> Option<String> {
    node_status(home).await?["version"].as_str().map(String::from)
}

// ---------------------------------------------------------------- definitions (pure)

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn xml(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&apos;")
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn unxml(s: &str) -> String {
    s.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'").replace("&amp;", "&")
}

/// The launchd LaunchAgent: run at load (login), restart after a crash but not after a
/// clean stop, output to `<home>/service.log`.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub fn render_plist(d: &Def) -> String {
    let args: String = [d.exe.to_string_lossy().into_owned(), "--home".into(), d.home.to_string_lossy().into_owned(), "service".into(), "run".into()]
        .iter()
        .map(|a| format!("\n    <string>{}</string>", xml(a)))
        .collect();
    let log = xml(&log_path(&d.home).to_string_lossy());
    let path = xml(&d.path_env);
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<!-- Written by `agentlan service install`; remove with `agentlan service uninstall`. -->
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{LABEL}</string>
  <key>ProgramArguments</key>
  <array>{args}
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key>
    <string>{path}</string>
  </dict>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <dict>
    <key>SuccessfulExit</key>
    <false/>
  </dict>
  <key>ThrottleInterval</key>
  <integer>10</integer>
  <key>StandardOutPath</key>
  <string>{log}</string>
  <key>StandardErrorPath</key>
  <string>{log}</string>
</dict>
</plist>
"#
    )
}

/// The exe, home and PATH back out of a plist this module wrote.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub fn parse_plist(s: &str) -> Option<Def> {
    let strings = |section: &str| -> Vec<String> {
        s.split_once(section)
            .map(|(_, rest)| rest.split("</array>").next().unwrap_or(""))
            .unwrap_or("")
            .split("<string>")
            .skip(1)
            .filter_map(|x| x.split_once("</string>").map(|(v, _)| unxml(v)))
            .collect()
    };
    let args = strings("<key>ProgramArguments</key>");
    let path = s.split_once("<key>PATH</key>").and_then(|(_, r)| r.split_once("<string>")).and_then(|(_, r)| r.split_once("</string>")).map(|(v, _)| unxml(v));
    match args.as_slice() {
        [exe, flag, home, svc, run] if flag == "--home" && svc == "service" && run == "run" => Some(Def { exe: exe.into(), home: home.into(), path_env: path.unwrap_or_default() }),
        _ => None,
    }
}

/// One systemd word: quoted, with `\` and `"` escaped and `%` doubled (specifiers). In
/// `ExecStart=` arguments `$` is doubled too (variables); `Environment=` takes `$` literally.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn sd_quote(s: &str, dollar: bool) -> String {
    let mut o = String::from("\"");
    for c in s.chars() {
        match c {
            '\\' => o.push_str("\\\\"),
            '"' => o.push_str("\\\""),
            '%' => o.push_str("%%"),
            '$' if dollar => o.push_str("$$"),
            c => o.push(c),
        }
    }
    o.push('"');
    o
}

/// Undo [`sd_quote`] for the words of one line.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn sd_words(line: &str, dollar: bool) -> Vec<String> {
    let mut words = Vec::new();
    let mut chars = line.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c == ' ' {
            chars.next();
            continue;
        }
        let mut w = String::new();
        if c == '"' {
            chars.next();
            while let Some(c) = chars.next() {
                match c {
                    '\\' => {
                        if let Some(n) = chars.next() {
                            w.push(n);
                        }
                    }
                    '"' => break,
                    '%' if chars.peek() == Some(&'%') => {
                        chars.next();
                        w.push('%');
                    }
                    '$' if dollar && chars.peek() == Some(&'$') => {
                        chars.next();
                        w.push('$');
                    }
                    c => w.push(c),
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == ' ' {
                    break;
                }
                w.push(c);
                chars.next();
            }
        }
        words.push(w);
    }
    words
}

/// The systemd user unit: started with the user's session (or at boot with linger),
/// restarted after a crash, output to the journal (`journalctl --user -u agentlan`).
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub fn render_unit(d: &Def) -> String {
    let exec = [d.exe.to_string_lossy().into_owned(), "--home".into(), d.home.to_string_lossy().into_owned(), "service".into(), "run".into()]
        .iter()
        .map(|a| sd_quote(a, true))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "# Written by `agentlan service install`; remove with `agentlan service uninstall`.\n\
         [Unit]\n\
         Description=AgentLAN server (and this PC's node)\n\
         Wants=network-online.target\n\
         After=network-online.target\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart={exec}\n\
         Environment={}\n\
         Restart=on-failure\n\
         RestartSec=5\n\
         TimeoutStopSec=15\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        sd_quote(&format!("PATH={}", d.path_env), false)
    )
}

/// The exe, home and PATH back out of a unit this module wrote.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub fn parse_unit(s: &str) -> Option<Def> {
    let exec = sd_words(s.lines().find_map(|l| l.strip_prefix("ExecStart="))?, true);
    let path = s.lines().find_map(|l| l.strip_prefix("Environment=")).map(|l| sd_words(l, false)).and_then(|w| w.into_iter().next()).and_then(|w| w.strip_prefix("PATH=").map(String::from));
    match exec.as_slice() {
        [exe, flag, home, svc, run] if flag == "--home" && svc == "service" && run == "run" => Some(Def { exe: exe.into(), home: home.into(), path_env: path.unwrap_or_default() }),
        _ => None,
    }
}

// ---------------------------------------------------------------- the OS managers

#[derive(Debug, Default)]
pub struct State {
    pub running: bool,
    pub pid: Option<u32>,
}

/// Run a manager command; its output, or an error with what it printed.
#[cfg_attr(not(any(target_os = "macos", target_os = "linux")), allow(dead_code))]
fn sh(prog: &str, args: &[&str]) -> Result<String> {
    let out = std::process::Command::new(prog).args(args).output().with_context(|| format!("running {prog}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(anyhow!("`{prog} {}` failed: {}", args.join(" "), String::from_utf8_lossy(&out.stderr).trim()))
    }
}

#[cfg(target_os = "macos")]
mod os {
    use super::*;

    fn uid() -> u32 {
        // SAFETY: getuid has no preconditions and can't fail.
        unsafe { libc::getuid() }
    }

    fn target() -> String {
        format!("gui/{}/{LABEL}", uid())
    }

    fn plist_path() -> Result<PathBuf> {
        let home = std::env::var_os("HOME").ok_or_else(|| anyhow!("HOME isn't set"))?;
        Ok(PathBuf::from(home).join("Library/LaunchAgents").join(format!("{LABEL}.plist")))
    }

    pub fn installed() -> Result<Option<Def>> {
        let p = plist_path()?;
        match std::fs::read_to_string(&p) {
            Ok(s) => Ok(Some(parse_plist(&s).ok_or_else(|| anyhow!("{} wasn't written by agentlan; move it away first", p.display()))?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("reading {}", p.display())),
        }
    }

    pub fn state() -> Result<State> {
        let Ok(out) = sh("launchctl", &["print", &target()]) else { return Ok(State::default()) };
        let field = |k: &str| out.lines().find_map(|l| l.trim().strip_prefix(k).map(|v| v.trim().to_string()));
        Ok(State { running: field("state = ").as_deref() == Some("running"), pid: field("pid = ").and_then(|p| p.parse().ok()) })
    }

    /// Write the plist and (re)load it: an already-loaded job is booted out first, so the
    /// new definition and binary take effect.
    pub fn write_and_start(d: &Def) -> Result<()> {
        let p = plist_path()?;
        std::fs::create_dir_all(p.parent().unwrap())?;
        let _ = sh("launchctl", &["bootout", &target()]);
        let tmp = p.with_extension("plist.tmp");
        std::fs::write(&tmp, render_plist(d))?;
        std::fs::rename(&tmp, &p)?;
        let domain = format!("gui/{}", uid());
        let ps = p.to_string_lossy().into_owned();
        // Right after a bootout, bootstrap can fail for a moment ("Input/output error").
        let mut last = None;
        for _ in 0..10 {
            match sh("launchctl", &["bootstrap", &domain, &ps]) {
                Ok(_) => return Ok(()),
                Err(e) => last = Some(e),
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        Err(last.unwrap()).context("loading the LaunchAgent (is this a logged-in desktop session?)")
    }

    pub fn restart() -> Result<()> {
        sh("launchctl", &["kickstart", "-k", &target()]).map(|_| ())
    }

    pub fn stop_and_remove() -> Result<()> {
        if let Err(e) = sh("launchctl", &["bootout", &target()]) {
            // Not loaded is fine; failing to stop a loaded job isn't (it would keep running).
            if sh("launchctl", &["print", &target()]).is_ok() {
                return Err(e).context("stopping the LaunchAgent");
            }
        }
        let p = plist_path()?;
        std::fs::remove_file(&p).with_context(|| format!("removing {}", p.display()))
    }

    pub fn login_note() -> Option<String> {
        Some("Runs while you're logged in to this Mac (it starts at login).".into())
    }
}

#[cfg(target_os = "linux")]
mod os {
    use super::*;

    fn unit_path() -> Result<PathBuf> {
        let base = match std::env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
            Some(x) => PathBuf::from(x),
            None => PathBuf::from(std::env::var_os("HOME").ok_or_else(|| anyhow!("HOME isn't set"))?).join(".config"),
        };
        Ok(base.join("systemd/user").join(UNIT))
    }

    fn systemctl(args: &[&str]) -> Result<String> {
        let mut a = vec!["--user"];
        a.extend_from_slice(args);
        sh("systemctl", &a)
    }

    pub fn installed() -> Result<Option<Def>> {
        let p = unit_path()?;
        match std::fs::read_to_string(&p) {
            Ok(s) => Ok(Some(parse_unit(&s).ok_or_else(|| anyhow!("{} wasn't written by agentlan; move it away first", p.display()))?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("reading {}", p.display())),
        }
    }

    pub fn state() -> Result<State> {
        // An unreachable user bus isn't "not running": say so instead.
        let out = systemctl(&["show", UNIT, "-p", "ActiveState", "-p", "MainPID"]).context("asking systemd about the service (`systemctl --user` must work in this shell)")?;
        let field = |k: &str| out.lines().find_map(|l| l.strip_prefix(k).map(|v| v.trim().to_string()));
        Ok(State { running: field("ActiveState=").as_deref() == Some("active"), pid: field("MainPID=").and_then(|p| p.parse().ok()).filter(|p| *p != 0) })
    }

    pub fn write_and_start(d: &Def) -> Result<()> {
        systemctl(&["show-environment"]).map_err(|_| {
            anyhow!("this system has no systemd user session (`systemctl --user` doesn't work; e.g. WSL without systemd), so the service can't be installed; keep `agentlan up` running instead")
        })?;
        let p = unit_path()?;
        std::fs::create_dir_all(p.parent().unwrap())?;
        let tmp = p.with_extension("service.tmp");
        std::fs::write(&tmp, render_unit(d))?;
        std::fs::rename(&tmp, &p)?;
        systemctl(&["daemon-reload"])?;
        systemctl(&["enable", UNIT])?;
        systemctl(&["restart", UNIT]).map(|_| ())
    }

    pub fn restart() -> Result<()> {
        systemctl(&["restart", UNIT]).map(|_| ())
    }

    pub fn stop_and_remove() -> Result<()> {
        systemctl(&["disable", "--now", UNIT]).context("stopping the service")?;
        let p = unit_path()?;
        std::fs::remove_file(&p).with_context(|| format!("removing {}", p.display()))?;
        let _ = systemctl(&["daemon-reload"]);
        Ok(())
    }

    /// Without linger, the user's services stop at logout.
    pub fn login_note() -> Option<String> {
        // SAFETY: getuid has no preconditions and can't fail.
        let uid = unsafe { libc::getuid() }.to_string();
        let linger = sh("loginctl", &["show-user", &uid, "-p", "Linger", "--value"]).ok()?;
        (linger.trim() != "yes").then(|| {
            "Runs while you're logged in. To keep it running after logout and start it at boot (e.g. a headless server PC): `loginctl enable-linger`".into()
        })
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
mod os {
    use super::*;
    pub fn installed() -> Result<Option<Def>> {
        Ok(None)
    }
    pub fn state() -> Result<State> {
        Ok(State::default())
    }
    pub fn write_and_start(_: &Def) -> Result<()> {
        bail!("not supported on this OS yet")
    }
    pub fn restart() -> Result<()> {
        bail!("not supported on this OS yet")
    }
    pub fn stop_and_remove() -> Result<()> {
        bail!("not supported on this OS yet")
    }
    pub fn login_note() -> Option<String> {
        None
    }
}

/// Whether the installed service is running this home's server (for `agentlan up`).
pub fn running_for(home: &Path) -> bool {
    let Ok(Some(d)) = os::installed() else { return false };
    d.home == norm(home) && os::state().is_ok_and(|s| s.running)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn def() -> Def {
        Def {
            exe: "/Users/a b/.local/bin/agentlan".into(),
            home: "/Users/a b/Library/Application Support/dev.agentlan.agentlan".into(),
            path_env: "/opt/homebrew/bin:/usr/bin:/odd&<dir>\"'%$x".into(),
        }
    }

    #[test]
    fn plist_round_trips_with_escaping() {
        let d = def();
        let s = render_plist(&d);
        assert!(s.contains("<string>/Users/a b/.local/bin/agentlan</string>"), "{s}");
        assert!(s.contains("/odd&amp;&lt;dir&gt;&quot;&apos;%$x"), "{s}");
        assert!(s.contains(&format!("<string>{}</string>", log_path(&d.home).display())), "{s}");
        assert!(s.contains("<key>SuccessfulExit</key>\n    <false/>"), "restart on crash, not on a clean stop: {s}");
        assert_eq!(parse_plist(&s), Some(d));
        assert_eq!(parse_plist("<plist><dict><key>ProgramArguments</key><array><string>/bin/sh</string></array></dict></plist>"), None);
    }

    #[test]
    fn unit_round_trips_with_escaping() {
        let d = def();
        let s = render_unit(&d);
        assert!(s.contains("ExecStart=\"/Users/a b/.local/bin/agentlan\" \"--home\" \"/Users/a b/Library/Application Support/dev.agentlan.agentlan\" \"service\" \"run\""), "{s}");
        assert!(s.contains("Environment=\"PATH=/opt/homebrew/bin:/usr/bin:/odd&<dir>\\\"'%%$x\""), "% doubled, $ literal in Environment=, quote escaped: {s}");
        assert!(s.contains("Restart=on-failure") && s.contains("WantedBy=default.target"), "{s}");
        assert_eq!(parse_unit(&s), Some(d));
        assert_eq!(parse_unit("[Service]\nExecStart=/bin/sh -c true\n"), None);
    }

    #[test]
    fn build_dirs_are_refused() {
        assert!(is_build_dir(Path::new("/w/agentlan/target/debug/agentlan")));
        assert!(is_build_dir(Path::new("/w/agentlan/target/release/agentlan")));
        assert!(!is_build_dir(Path::new("/Users/a/.local/bin/agentlan")));
        assert!(!is_build_dir(Path::new("/home/a/.cargo/bin/agentlan")));
    }

    #[test]
    fn loopback_for_listen_addresses() {
        assert_eq!(loopback("0.0.0.0:47820"), "127.0.0.1:47820");
        assert_eq!(loopback("[::]:47820"), "[::1]:47820");
        assert_eq!(loopback("192.168.1.5:47820"), "192.168.1.5:47820");
    }
}
