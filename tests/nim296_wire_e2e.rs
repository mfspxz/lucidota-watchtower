//! nim296 rows 78/79 wire/production-E2E (night lane M): the
//! watchtower binary as composition root — HTTP ingest into the
//! SQLite WAL telemetry store (78) with agent-registry projection
//! (79) in the same transaction, auth denial, lifecycle transition,
//! SIGKILL restart with store+projection preserved. HOME/DB/token
//! are temp-isolated (tailer watches empty temp dirs; the live
//! service and its data are never touched).
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};

fn tmpdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("watchtower-wire-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn http(port: u16, method: &str, path: &str, token: Option<&str>, body: Option<&str>) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n"
    );
    if let Some(t) = token {
        req += &format!("Authorization: Bearer {t}\r\n");
    }
    if let Some(b) = body {
        req += &format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            b.len()
        );
    }
    req += "\r\n";
    if let Some(b) = body {
        req += b;
    }
    stream.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();
    let status: u16 = resp
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    // Chunked transfer: strip chunk-size lines if present.
    (status, body)
}

fn json_body(body: &str) -> serde_json::Value {
    if let Ok(v) = serde_json::from_str(body) {
        return v;
    }
    // De-chunk: lines alternate size / payload.
    let mut payload = String::new();
    let mut lines = body.lines();
    while let Some(size) = lines.next() {
        if size.trim() == "0" {
            break;
        }
        if let Some(chunk) = lines.next() {
            payload.push_str(chunk);
        }
    }
    serde_json::from_str(&payload).unwrap_or_else(|_| panic!("body not JSON: {body}"))
}

struct Server {
    child: Child,
    port: u16,
}
impl Server {
    fn start(dir: &PathBuf, port: u16) -> Server {
        let child = Command::new(env!("CARGO_BIN_EXE_watchtower"))
            .env("HOME", dir)
            .env("WATCHTOWER_DB", dir.join("watchtower.sqlite"))
            .env("WATCHTOWER_TOKEN", "lane-m-throwaway-token")
            .env("WATCHTOWER_BIND", format!("127.0.0.1:{port}"))
            .env("WATCHTOWER_COOKIE_SECURE", "0")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let server = Server { child, port };
        for _ in 0..100 {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                let (status, _) = http(port, "GET", "/health", None, None);
                if status == 200 {
                    return server;
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        panic!("watchtower did not become healthy on {port}");
    }
}

#[test]
fn row78_79_ingest_projection_denial_sigkill_restart() {
    let dir = tmpdir("rows78-79");
    let port = free_port();
    let token = Some("lane-m-throwaway-token");
    let mut server = Server::start(&dir, port);

    // Auth denial: no token, no ingest, no state.
    let (status, _) = http(
        port,
        "POST",
        "/ingest",
        None,
        Some(r#"{"kind":"agent_created","agent_id":"lane-m-agent"}"#),
    );
    assert_eq!(status, 401, "unauthenticated ingest denied");
    let (status, _) = http(port, "GET", "/api/state", None, None);
    assert_eq!(status, 401, "unauthenticated state denied");

    // Ingest lifecycle: store (78) + projection (79) atomically.
    let (status, body) = http(
        port,
        "POST",
        "/ingest",
        token,
        Some(r#"{"kind":"agent_created","agent_id":"lane-m-agent","prompt":"wire proof","payload":{"role":"lane-m"}}"#),
    );
    assert_eq!(status, 200, "ingest: {body}");
    let stored = json_body(&body);
    let first_id = stored["stored_ids"][0].as_i64().unwrap();
    assert!(first_id >= 1, "{stored}");

    let (status, body) = http(
        port,
        "POST",
        "/ingest",
        token,
        Some(r#"{"kind":"task_assigned","agent_id":"lane-m-agent","task_id":"lane-m-task"}"#),
    );
    assert_eq!(status, 200, "ingest task: {body}");
    let second_id = json_body(&body)["stored_ids"][0].as_i64().unwrap();
    assert!(second_id > first_id, "hash-chained ids increase");

    let (status, body) = http(port, "GET", "/api/state", token, None);
    assert_eq!(status, 200, "state: {body}");
    let state = json_body(&body);
    let agents = state["agents"].as_array().unwrap();
    let agent = agents
        .iter()
        .find(|a| a["agent_id"] == "lane-m-agent")
        .unwrap_or_else(|| panic!("projection has lane-m-agent: {state}"));
    assert_eq!(agent["registered"], serde_json::json!(true), "{agent}");
    assert_eq!(agent["current_task"], serde_json::json!("lane-m-task"), "{agent}");

    // SIGKILL restart: WAL store + projection survive, ingest resumes.
    server.child.kill().unwrap();
    server.child.wait().unwrap();
    let mut server2 = Server::start(&dir, port);
    let (status, body) = http(port, "GET", "/api/state", token, None);
    assert_eq!(status, 200, "state after restart: {body}");
    let state2 = json_body(&body);
    assert!(
        state2["agents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["agent_id"] == "lane-m-agent"),
        "projection preserved after SIGKILL: {state2}"
    );
    let (status, body) = http(
        port,
        "POST",
        "/ingest",
        token,
        Some(r#"{"kind":"agent_terminated","agent_id":"lane-m-agent"}"#),
    );
    assert_eq!(status, 200, "ingest after restart: {body}");
    let third_id = json_body(&body)["stored_ids"][0].as_i64().unwrap();
    assert!(third_id > second_id, "chain continues after restart");

    server2.child.kill().unwrap();
    server2.child.wait().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
