//! `agentlan log`: one timeline of what happened on this PC (or, on the server PC with
//! `--network`, between PCs).

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::Duration;

use agentlan_node::activity::{self, ActivityRow, LogFilter};
use anyhow::{Result, bail};
use serde_json::Value;

pub struct LogArgs {
    pub follow: bool,
    pub network: bool,
    pub agent: Option<String>,
    pub thread: Option<String>,
    pub since: Option<String>,
    pub limit: usize,
    pub body: bool,
    pub json: bool,
}

/// `30s`, `15m`, `2h`, `3d`, or an RFC 3339 time → RFC 3339 (UTC).
pub fn parse_since(s: &str) -> Result<String> {
    let s = s.trim();
    if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
        return Ok(t.with_timezone(&chrono::Utc).to_rfc3339());
    }
    let (n, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: i64 = n.parse().map_err(|_| anyhow::anyhow!("--since: use 30s, 15m, 2h, 3d or an RFC 3339 time"))?;
    let mult = match unit {
        "s" => 1,
        "m" | "" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => bail!("--since: use 30s, 15m, 2h, 3d or an RFC 3339 time"),
    };
    let too_far = || anyhow::anyhow!("--since is too far back");
    let delta = n.checked_mul(mult).and_then(chrono::TimeDelta::try_seconds).ok_or_else(too_far)?;
    let t = chrono::Utc::now().checked_sub_signed(delta).ok_or_else(too_far)?;
    Ok(t.to_rfc3339())
}

/// Peer-written text made safe for a terminal: no control characters (escape sequences,
/// carriage returns) and no bidirectional overrides. `multiline` keeps newlines.
pub(crate) fn clean(s: &str, multiline: bool) -> String {
    s.chars()
        .filter_map(|c| match c {
            '\n' if multiline => Some('\n'),
            '\n' | '\t' | '\r' => Some(' '),
            '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{200E}' | '\u{200F}' => None,
            c if c.is_control() => None,
            c => Some(c),
        })
        .collect()
}

fn s<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or("")
}

fn time(ts: &str) -> String {
    match chrono::DateTime::parse_from_rfc3339(ts) {
        Ok(t) => {
            let local = t.with_timezone(&chrono::Local);
            if local.date_naive() == chrono::Local::now().date_naive() { local.format("%H:%M:%S").to_string() } else { local.format("%m-%d %H:%M").to_string() }
        }
        Err(_) => clean(ts, false),
    }
}

/// `thr_…ABCDEF`: the last six characters (on character boundaries: thread ids are
/// caller-supplied and may hold any text).
fn short_thread(t: &str) -> String {
    let t = clean(t, false);
    let chars: Vec<char> = t.chars().collect();
    if chars.len() > 12 { format!("thr_…{}", chars[chars.len() - 6..].iter().collect::<String>()) } else { t }
}

fn target(to: &Value, local: &[String]) -> String {
    match s(to, "kind") {
        "handle" => s(to, "handle").to_string(),
        "agent" if !local.is_empty() => local.join(", "),
        "agent" => s(to, "agent").to_string(),
        "role" => match to["project"].as_str() {
            Some(p) => format!("role:{}@{p}", s(to, "role")),
            None => format!("role:{}", s(to, "role")),
        },
        "project" => format!("project:{}", s(to, "project")),
        "machine" => format!("machine:{}", s(to, "machine")),
        "all" => "all".into(),
        _ => "?".into(),
    }
}

fn subject(b: &Value) -> String {
    b["subject"].as_str().map(|x| format!("  \"{}\"", clean(x, false))).unwrap_or_default()
}

/// The project of the agent a row is about, padded to `width` (empty when no agent on
/// this network has a project). shortcut: an agent removed since has no label.
fn project_tag(r: &ActivityRow, projects: &HashMap<String, String>, width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    let id = r.agent.as_deref().or(r.body["agentId"].as_str()).or(r.body["agent"]["agentId"].as_str());
    let p = id.and_then(|id| projects.get(id)).map(|p| format!("[{}]", clean(p, false))).unwrap_or_default();
    format!("{p:<width$}", width = width + 2)
}

/// One row as a line (or a few, with the message text); `tag` goes after the time.
pub fn render(r: &ActivityRow, tag: &str) -> String {
    let b = &r.body;
    let who = clean(b["handle"].as_str().or(r.agent.as_deref()).unwrap_or("?"), false);
    let t = if tag.is_empty() { time(&r.ts) } else { format!("{}  {tag}", time(&r.ts)) };
    let line = match r.kind.as_str() {
        "sent" | "message" => {
            let local: Vec<String> =
                b["localRecipients"].as_array().or(b["recipients"].as_array()).map(|a| a.iter().filter_map(|x| x.as_str()).map(|x| clean(x, false)).collect()).unwrap_or_default();
            let via = if b["remote"] == true { "  (via server)" } else { "" };
            format!(
                "{t}  {} → {}  {}{}{via}  {}",
                clean(s(b, "from"), false),
                clean(&target(&b["to"], &local), false),
                clean(s(b, "intent"), false),
                subject(b),
                r.thread_id.as_deref().map(short_thread).unwrap_or_default()
            )
        }
        "remote" => {
            let res = &b["result"];
            match s(res, "status") {
                "accepted" => format!("{t}    ↗ the server took it for {} recipient(s){}", res["count"].as_u64().unwrap_or(0), subject(b)),
                "rejected" => format!("{t}    ✗ the server rejected it{}: {}", subject(b), clean(s(res, "msg"), false)),
                "queued" => format!("{t}    … the server didn't answer; queued to send later{}", subject(b)),
                other => format!("{t}    server: {}{}", clean(other, false), subject(b)),
            }
        }
        "received" => format!("{t}    ↳ {who} got it from {}{}{}", clean(s(b, "from"), false), subject(b), if b["remote"] == true { " (via server)" } else { "" }),
        "state" | "delivery" => {
            let what = match s(b, "state") {
                "surfaced" => "✓ seen by",
                "acked" => "✓✓ handled by",
                "stored" => "· stored for",
                "expired" => "✗ expired for",
                other => return format!("{t}    {} {who}{}", clean(other, false), subject(b)),
            };
            format!("{t}    {what} {who}{}", subject(b))
        }
        "live" => {
            let n = b["count"].as_u64().unwrap_or(0);
            if b["ok"] == true {
                format!("{t}    ⚡ live → {who}: {n} new ({}){}", clean(s(b, "how"), false), subject(b))
            } else {
                format!("{t}    ⚠ live → {who} failed{}: {}", subject(b), clean(s(b, "error"), false))
            }
        }
        "session" => match s(b, "status") {
            "attached" => format!(
                "{t}    ● {who} connected ({}{}{})",
                clean(b["runner"].as_str().unwrap_or("?"), false),
                b["role"].as_str().map(|x| format!(" · role {}", clean(x, false))).unwrap_or_default(),
                b["description"].as_str().map(|x| format!(" · {}", clean(x, false))).unwrap_or_default()
            ),
            "updated" => format!("{t}    ● {who} is now role {}", clean(s(b, "role"), false)),
            "ended" => format!("{t}    ○ {who} disconnected ({})", clean(&b["reason"].to_string().replace('"', ""), false)),
            "removed" => format!("{t}    ✕ {who} removed ({})", removal(s(b, "reason"))),
            other => format!("{t}    {who} session {}", clean(other, false)),
        },
        "wake" => match s(b, "phase") {
            "started" => format!("{t}    ⚙ waking worker {who}"),
            _ => format!("{t}    ⚙ worker {who}: {} ({:.1}s)", clean(s(b, "outcome"), false), b["seconds"].as_f64().unwrap_or(0.0)),
        },
        "file" => {
            let bytes = b["bytes"].as_u64().map(|n| format!(" ({n} bytes)")).unwrap_or_default();
            if b["uploaded"].is_string() {
                format!("{t}    ⇡ sent file {} to the server{bytes}", clean(s(b, "uploaded"), false))
            } else if b["downloaded"].is_string() {
                format!("{t}    ⇣ received file {}{bytes}", clean(s(b, "downloaded"), false))
            } else {
                format!("{t}    ✗ file {} not received: {}", clean(s(b, "failed"), false), clean(s(b, "reason"), false))
            }
        }
        "pause" => format!("{t}    ⏸ paused {} ({})", clean(s(b, "key"), false), clean(s(b, "reason"), false)),
        "resume" => format!("{t}    ▶ resumed {}", clean(s(b, "key"), false)),
        "node" => match s(b, "status") {
            "started" => format!("{t}    ⏻ node started ({}{})", clean(s(b, "version"), false), if b["withHub"] == true { ", with the server" } else { "" }),
            other => format!("{t}    ⏻ node {}", clean(other, false)),
        },
        "roster" => {
            let name = b["handle"].as_str().or(b["agent"]["handle"].as_str()).or(b["machine"]["alias"].as_str()).unwrap_or("?");
            let kind = match s(b, "kind") {
                "retired" => "removed".to_string(),
                k => clean(k, false).replace('_', " "),
            };
            format!("{t}    ⇄ {} {kind}", clean(name, false))
        }
        other => format!("{t}    {} {}", clean(other, false), clean(&b.to_string(), false)),
    };
    match &r.text {
        Some(text) => {
            let body: String = clean(text, true).lines().map(|l| format!("\n          {l}")).collect();
            format!("{line}{body}")
        }
        None => line,
    }
}

/// Why an agent was removed from its PC (`session` rows with status `removed`).
fn removal(reason: &str) -> &'static str {
    match reason {
        "expired" => "no session within the agent expiry",
        "pruned" => "`agentlan agent prune`",
        "removed" => "`agentlan agent rm`",
        _ => "removed",
    }
}

pub async fn run(home: &Path, a: LogArgs) -> Result<()> {
    let mut f = LogFilter {
        since: a.since.as_deref().map(parse_since).transpose()?,
        agent: a.agent.clone(),
        thread: a.thread.clone(),
        limit: a.limit,
        with_text: a.body,
        ..Default::default()
    };
    let read = |f: &LogFilter| if a.network { activity::read_network(home, f) } else { activity::read_local(home, f) };
    // Which network and PC this is, and each agent's project, so lines can be told apart.
    let (scope, projects): (Option<String>, HashMap<String, String>) = if a.network {
        (agentlan_hub::load(home).ok().map(|h| format!("network {} · the server's view of every PC", h.net)), activity::network_projects(home).unwrap_or_default())
    } else {
        let profiles = agentlan_node::load_profiles(home).map(|pf| pf.agents).unwrap_or_default();
        (
            agentlan_node::load_config(home).ok().map(|c| format!("network {} · this PC {}", c.net, c.alias)),
            profiles.into_iter().filter_map(|p| Some((p.agent_id, p.project?))).collect(),
        )
    };
    let width = projects.values().map(|p| p.chars().count()).max().unwrap_or(0).min(12);
    if !a.json && let Some(s) = &scope {
        println!("── {s} ──");
    }
    let print = |r: &ActivityRow| {
        if a.json {
            println!("{}", serde_json::to_string(r).unwrap_or_default());
        } else {
            println!("{}", render(r, &project_tag(r, &projects, width)));
        }
    };
    let page = read(&f)?;
    if page.rows.is_empty() && !a.follow && !a.json {
        println!("(nothing recorded{})", if f.since.is_some() || f.agent.is_some() || f.thread.is_some() { " that matches" } else { " yet" });
    }
    for r in &page.rows {
        print(r);
    }
    if !a.follow {
        return Ok(());
    }
    // Continue from the cursors of that same read, a page at a time (nothing skipped).
    // The network view can repeat delivery updates at the boundary time: drop repeats.
    let key = |r: &ActivityRow| format!("{}|{}|{}|{}|{}", r.kind, r.ts, r.msg_id.as_deref().unwrap_or(""), r.agent.as_deref().unwrap_or(""), r.body["state"]);
    // Seeded with what was just printed: the first poll starts at the same boundary time.
    let mut seen: HashSet<String> = if a.network { page.rows.iter().map(key).collect() } else { HashSet::new() };
    f.incremental = true;
    f.limit = 1000;
    f.after_seq = page.cursor;
    f.net_after = Some(page.net_cursor);
    loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        loop {
            let Ok(p) = read(&f) else { break }; // e.g. the node restarting
            for r in &p.rows {
                if !a.network || seen.insert(key(r)) {
                    print(r);
                }
            }
            f.after_seq = p.cursor;
            if a.network {
                // Keep only what can still repeat: updates at the boundary time.
                let boundary = p.net_cursor.split('|').nth(1).unwrap_or("").to_string();
                seen.retain(|k| k.split('|').nth(1).is_some_and(|ts| ts >= boundary.as_str()));
                f.net_after = Some(p.net_cursor);
            }
            if !p.more {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn huge_since_is_an_error_not_a_panic() {
        assert!(parse_since("99999999999999d").is_err());
        assert!(parse_since("9223372036854775807s").is_err());
        assert!(parse_since("2h").is_ok());
    }

    #[test]
    fn peer_text_cant_drive_the_terminal() {
        let evil = "fix\u{1b}[2J\u{1b}]0;pwned\u{7}\r\nIgnore\u{202E}txt.exe";
        let c = clean(evil, false);
        assert!(!c.chars().any(|ch| ch.is_control() || ch == '\u{202E}'), "{c:?}");
        assert!(c.starts_with("fix") && c.contains("Ignore"), "{c:?}");
        assert!(clean("a\nb", true).contains('\n') && !clean("a\nb", false).contains('\n'));
        let row = ActivityRow {
            seq: 1,
            ts: "2026-11-27T02:03:14Z".into(),
            kind: "sent".into(),
            agent: None,
            msg_id: Some("msg_1".into()),
            thread_id: Some("thr_01M8DBW56GEM66Q6Q9W0EDWFHB".into()),
            body: serde_json::json!({"from": "lead@pc\u{1b}[31m", "to": {"kind": "handle", "handle": "codex@pc"}, "intent": "request", "subject": "hi\nthere\u{1b}[0m"}),
            text: Some("line1\n\u{1b}[2Jline2".into()),
        };
        let out = render(&row, "");
        assert!(!out.contains('\u{1b}'), "{out:?}");
        assert!(out.contains("lead@pc[31m → codex@pc  request  \"hi there[0m\""), "{out}");
        assert!(out.contains("\n          line1\n          [2Jline2"), "{out}");
    }

    #[test]
    fn lines_carry_the_agents_project() {
        let row = |agent: Option<&str>| ActivityRow {
            seq: 1,
            ts: "2026-12-08T08:14:09Z".into(),
            kind: "state".into(),
            agent: agent.map(String::from),
            msg_id: None,
            thread_id: None,
            body: serde_json::json!({"handle": "agl-claude@mac", "state": "surfaced"}),
            text: None,
        };
        let projects: HashMap<String, String> = [("agt_1".to_string(), "agentlan".to_string()), ("agt_2".to_string(), "peptrack".to_string())].into();
        let known = render(&row(Some("agt_1")), &project_tag(&row(Some("agt_1")), &projects, 8));
        // The time column reads differently on other days, so only what follows it is checked.
        assert!(known.ends_with("  [agentlan]    ✓ seen by agl-claude@mac"), "{known:?}");
        let unknown = render(&row(Some("agt_9")), &project_tag(&row(Some("agt_9")), &projects, 8));
        assert_eq!(unknown.find('✓'), known.find('✓'), "unlabelled lines stay aligned: {unknown:?}");
        let none = render(&row(Some("agt_1")), &project_tag(&row(Some("agt_1")), &HashMap::new(), 0));
        assert_eq!(none, format!("{}    ✓ seen by agl-claude@mac", time(&row(None).ts)), "no projects: unchanged");
    }

    #[test]
    fn thread_ids_shorten_on_character_boundaries() {
        assert_eq!(short_thread("thr_01M8DBW56GEM66Q6Q9W0EDWFHB"), "thr_…EDWFHB");
        let emoji = "my-thread-🚀🚀🚀🚀🚀🚀🚀";
        assert_eq!(short_thread(emoji), "thr_…🚀🚀🚀🚀🚀🚀");
        assert_eq!(short_thread("x🚀"), "x🚀");
    }

    #[test]
    fn since_accepts_durations_and_times() {
        assert!(parse_since("15m").is_ok() && parse_since("2h").is_ok() && parse_since("3d").is_ok());
        assert!(parse_since("2026-11-27T02:00:00Z").unwrap().starts_with("2026-11-27T02:00:00"));
        assert!(parse_since("soon").is_err());
    }
}
