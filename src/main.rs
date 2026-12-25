//! OPERATION WATCHTOWER — live engineering operations telemetry.
//!
//! Event-driven only: inotify file tails (ledger / blog / console exec-logs)
//! plus an HTTP POST /ingest boundary. No cron, no polling, no inference.
//! Every event is committed to SQLite WAL *before* it is broadcast over SSE;
//! SSE reconnects replay from Last-Event-ID out of the durable store.

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{Path as AxPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Json};
use axum::routing::{get, post};
use axum::Router;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::{broadcast, oneshot};

// ---------------------------------------------------------------------------
// Paths & constants
// ---------------------------------------------------------------------------

fn home() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| "/home/hatch".into()))
}
fn db_path() -> PathBuf {
    if let Ok(p) = std::env::var("WATCHTOWER_DB") {
        return PathBuf::from(p);
    }
    home().join("workspace/watchtower/data/watchtower.sqlite")
}
fn ledger_dir() -> PathBuf {
    home().join("ledger")
}
fn blog_path() -> PathBuf {
    home().join("workspace/OPERATION-LOUISIANA/BLOG.md")
}
fn agents_root() -> PathBuf {
    home().join("workspace/agents")
}
fn audit_state_dir() -> PathBuf {
    home().join("workspace/terminal-audit-state")
}
const PORT: u16 = 8791;
const INGEST_QUEUE_CAP: usize = 4096;
const BROADCAST_CAP: usize = 2048;
const CONSOLE_BACKFILL_BYTES: u64 = 32 * 1024;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Event model
// ---------------------------------------------------------------------------

/// Inbound event (POST /ingest body, or constructed by a tailer).
/// `prompt` carries the FULL original prompt text — never truncated.
#[derive(Debug, Clone, Deserialize)]
pub struct EventIn {
    pub source: Option<String>,
    pub kind: String,
    pub agent_id: Option<String>,
    pub parent_agent_id: Option<String>,
    pub task_id: Option<String>,
    /// Source-side timestamp (RFC3339) if the producer knows it.
    pub ts: Option<String>,
    /// FULL prompt text (agent_created / task_assigned). No length cap.
    pub prompt: Option<String>,
    /// "full" | "preview-only". Absent + prompt present => "full".
    pub prompt_completeness: Option<String>,
    pub payload: Option<Value>,
}

/// A committed event, as streamed and served.
#[derive(Debug, Clone, Serialize)]
pub struct StoredEvent {
    pub id: i64,
    pub received_ms: i64,
    pub emitted_ms: i64,
    pub source_ts: Option<String>,
    pub source: String,
    pub kind: String,
    pub agent_id: Option<String>,
    pub task_id: Option<String>,
    pub prompt: Option<String>,
    pub prompt_completeness: Option<String>,
    pub payload: Value,
    pub hash: String,
}

// ---------------------------------------------------------------------------
// Self-metering (the meter meters itself)
// ---------------------------------------------------------------------------

const LAT_BUCKETS: [i64; 9] = [1, 5, 10, 25, 50, 100, 250, 500, 1000];

#[derive(Default)]
pub struct Stats {
    pub lat_buckets: Mutex<[u64; 10]>,
    pub lat_count: AtomicU64,
    pub lat_sum_ms: AtomicI64,
    pub lat_max_ms: AtomicI64,
    pub queue_depth: AtomicUsize,
    pub queue_high_water: AtomicUsize,
    pub dropped_full: AtomicU64,
    pub alarms: Mutex<VecDeque<String>>,
    pub started_ms: AtomicI64,
}

impl Stats {
    fn record_latency(&self, ms: i64) {
        let ms = ms.max(0);
        self.lat_count.fetch_add(1, Ordering::Relaxed);
        self.lat_sum_ms.fetch_add(ms, Ordering::Relaxed);
        let mut cur = self.lat_max_ms.load(Ordering::Relaxed);
        while ms > cur {
            match self.lat_max_ms.compare_exchange_weak(
                cur,
                ms,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
        let mut b = self.lat_buckets.lock().unwrap();
        let mut placed = false;
        for (i, edge) in LAT_BUCKETS.iter().enumerate() {
            if ms <= *edge {
                b[i] += 1;
                placed = true;
                break;
            }
        }
        if !placed {
            b[9] += 1;
        }
    }
    fn alarm(&self, msg: String) {
        let mut a = self.alarms.lock().unwrap();
        a.push_back(msg);
        while a.len() > 50 {
            a.pop_front();
        }
    }
    fn percentile(&self, p: f64) -> i64 {
        let total: u64 = self.lat_count.load(Ordering::Relaxed);
        if total == 0 {
            return 0;
        }
        let target = (p * total as f64).ceil() as u64;
        let b = self.lat_buckets.lock().unwrap();
        let mut acc = 0u64;
        for (i, c) in b.iter().enumerate() {
            acc += c;
            if acc >= target {
                return if i < LAT_BUCKETS.len() {
                    LAT_BUCKETS[i]
                } else {
                    self.lat_max_ms.load(Ordering::Relaxed)
                };
            }
        }
        self.lat_max_ms.load(Ordering::Relaxed)
    }
}

fn self_cpu_rss() -> (f64, u64) {
    // /proc/self/stat: utime=field14, stime=field15 (clock ticks, 100 Hz here).
    let mut cpu_s = 0.0f64;
    if let Ok(s) = std::fs::read_to_string("/proc/self/stat") {
        if let Some(rparen) = s.rfind(')') {
            let fields: Vec<&str> = s[rparen + 2..].split_whitespace().collect();
            // fields[0] is state (overall field 3); utime overall 14 -> idx 11, stime 15 -> idx 12
            if fields.len() > 12 {
                let ut: f64 = fields[11].parse().unwrap_or(0.0);
                let st: f64 = fields[12].parse().unwrap_or(0.0);
                cpu_s = (ut + st) / 100.0;
            }
        }
    }
    let mut rss_kb = 0u64;
    if let Ok(s) = std::fs::read_to_string("/proc/self/status") {
        for line in s.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                rss_kb = rest
                    .trim()
                    .trim_end_matches(" kB")
                    .trim()
                    .parse()
                    .unwrap_or(0);
            }
        }
    }
    (cpu_s, rss_kb)
}

// ---------------------------------------------------------------------------
// Writer thread: sole owner of the SQLite connection.
// Insert -> project -> commit -> THEN broadcast. Store before acknowledgement.
// ---------------------------------------------------------------------------

struct Job {
    ev: EventIn,
    received_ms: i64,
    ack: Option<oneshot::Sender<Result<i64, String>>>,
}

pub struct AppState {
    tx: mpsc::SyncSender<Job>,
    bcast: broadcast::Sender<StoredEvent>,
    stats: Arc<Stats>,
    db: PathBuf,
    token: String,
    sessions: Mutex<HashMap<String, i64>>, // sha256(session id) -> expiry_ms
    cookie_secure: bool,
    session_ttl_secs: i64,
}

/// Auth token: env WATCHTOWER_TOKEN, else a 0600 token file under the data
/// dir (generated once from /dev/urandom). Prompt text is never served to a
/// client that has not presented it.
fn resolve_token() -> String {
    if let Ok(t) = std::env::var("WATCHTOWER_TOKEN") {
        if !t.trim().is_empty() {
            return t.trim().to_string();
        }
    }
    let f = db_path().parent().unwrap().join("token");
    if let Ok(t) = std::fs::read_to_string(&f) {
        if !t.trim().is_empty() {
            return t.trim().to_string();
        }
    }
    let mut buf = [0u8; 32];
    let _ = std::fs::File::open("/dev/urandom")
        .and_then(|mut fh| fh.read_exact(&mut buf));
    let mut hasher = Sha256::new();
    hasher.update(buf);
    hasher.update(now_ms().to_le_bytes());
    hasher.update(std::process::id().to_le_bytes());
    let tok = format!("{:x}", hasher.finalize());
    if let Some(parent) = f.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::write(&f, &tok);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600));
    }
    eprintln!("watchtower: generated auth token at {}", f.display());
    tok
}

/// Bearer master token from headers ONLY. Query tokens never accepted (row 78).
fn bearer_token(headers: &axum::http::HeaderMap) -> Option<String> {
    headers.get("authorization")?.to_str().ok()?
        .strip_prefix("Bearer ").map(|r| r.trim().to_string())
}
/// Session cookie name. Secure mode uses the `__Host-` prefix (browser
/// enforces Secure + Path=/ + no Domain, so a subdomain/co-hosted service
/// cannot toss a shadowing cookie with a Domain attribute). The prefix is
/// only valid with Secure, so the explicit plain-HTTP opt-out
/// (WATCHTOWER_COOKIE_SECURE=0) falls back to the unprefixed name and loses
/// that protection — named in the startup warning. Cookies are still
/// port-agnostic: a same-host service on another port receives the cookie
/// if the browser sends it there; __Host- does not change that.
/// The cookie never carries the master token; old wt_token cookies are dead.
fn session_cookie_name(secure: bool) -> &'static str {
    if secure { "__Host-wt_session" } else { "wt_session" }
}
fn session_id(headers: &axum::http::HeaderMap, secure: bool) -> Option<String> {
    let h = headers.get("cookie")?.to_str().ok()?;
    let prefix = format!("{}=", session_cookie_name(secure));
    let mut found: Option<String> = None;
    for part in h.split(';') {
        if let Some(v) = part.trim().strip_prefix(&prefix) {
            match &found {
                // Ambiguous duplicate cookies (tossing): fail closed.
                Some(prev) if prev != v => return None,
                _ => found = Some(v.to_string()),
            }
        }
    }
    found
}
fn ct_eq(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |x, (u, v)| x | (u ^ v)) == 0
}
fn session_key(id: &str) -> String { format!("{:x}", Sha256::digest(id.as_bytes())) }

impl AppState {
    fn mint_session(&self) -> String {
        let mut buf = [0u8; 32];
        std::fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut buf))
            .expect("urandom for session id");
        let id: String = buf.iter().map(|b| format!("{b:02x}")).collect();
        let now = now_ms();
        let mut m = self.sessions.lock().unwrap();
        m.retain(|_, exp| *exp > now);
        while m.len() >= 64 { // evict earliest-expiring
            let k = m.iter().min_by_key(|(_, e)| **e).map(|(k, _)| k.clone()).unwrap();
            m.remove(&k);
        }
        m.insert(session_key(&id), now + self.session_ttl_secs * 1000);
        id
    }
    fn session_valid(&self, id: &str) -> bool {
        let now = now_ms();
        let mut m = self.sessions.lock().unwrap();
        match m.get(&session_key(id)) {
            Some(exp) if *exp > now => true,
            Some(_) => { m.remove(&session_key(id)); false }
            None => false,
        }
    }
    fn revoke_session(&self, id: &str) -> bool {
        self.sessions.lock().unwrap().remove(&session_key(id)).is_some()
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Authz { Master, SessionReadOnly, ForbiddenSession, Unauthorized }

/// Authorization boundary: Bearer master = full access (incl. POST /ingest).
/// A browser session is READ-ONLY — safe methods plus POST /auth/logout
/// (revoking itself) — so a stolen/ridden session cookie cannot poison
/// telemetry through /ingest or reach any other write route.
fn authorize(st: &AppState, headers: &HeaderMap, method: &axum::http::Method, path: &str) -> Authz {
    if bearer_token(headers).map(|p| ct_eq(&p, &st.token)).unwrap_or(false) {
        return Authz::Master;
    }
    if session_id(headers, st.cookie_secure).map(|id| st.session_valid(&id)).unwrap_or(false) {
        let read_only = *method == axum::http::Method::GET
            || *method == axum::http::Method::HEAD
            || (*method == axum::http::Method::POST && path == "/auth/logout");
        return if read_only { Authz::SessionReadOnly } else { Authz::ForbiddenSession };
    }
    Authz::Unauthorized
}

async fn auth_mw(
    State(st): State<Arc<AppState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    match authorize(&st, req.headers(), req.method(), req.uri().path()) {
        Authz::Master | Authz::SessionReadOnly => next.run(req).await,
        Authz::ForbiddenSession => (StatusCode::FORBIDDEN,
            Json(json!({"error": "session is read-only; Bearer master token required for writes"}))).into_response(),
        Authz::Unauthorized => (StatusCode::UNAUTHORIZED,
            Json(json!({"error": "watchtower token required"}))).into_response(),
    }
}

/// Secure by default; explicit WATCHTOWER_COOKIE_SECURE=0 is the LAN-HTTP
/// opt-out and warns loudly at startup. Cookie = opaque id + Max-Age.
/// Any other value is a startup error, never silently Secure: an operator
/// who typed =false/=no believing they opted out (or =yes believing they
/// opted in) must not run under a posture they did not choose.
fn cookie_secure_env(v: Option<&str>) -> Result<bool, String> {
    match v.map(str::trim) {
        None | Some("") | Some("1") => Ok(true),
        Some("0") => Ok(false),
        Some(other) => Err(format!(
            "invalid WATCHTOWER_COOKIE_SECURE {other:?}: want 1 (Secure __Host- cookie, default) or 0 (explicit plain-HTTP opt-out)")),
    }
}
fn cookie_secure() -> bool {
    cookie_secure_env(std::env::var("WATCHTOWER_COOKIE_SECURE").ok().as_deref())
        .unwrap_or_else(|e| panic!("watchtower: {e}"))
}
fn session_cookie(id: &str, secure: bool, ttl_secs: i64) -> String {
    let mut c = format!("{}={id}; Path=/; HttpOnly; SameSite=Lax; Max-Age={ttl_secs}",
        session_cookie_name(secure));
    if secure { c.push_str("; Secure"); }
    c
}
/// Clear the live session cookie plus legacy/plain names, so a tossed or
/// stale wt_session/wt_token cannot shadow the __Host- cookie later.
fn clear_cookies(secure: bool) -> Vec<String> {
    let mut v = vec![format!("{}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0{}",
        session_cookie_name(secure), if secure { "; Secure" } else { "" })];
    for legacy in ["wt_session", "wt_token"] {
        if legacy != session_cookie_name(secure) {
            v.push(format!("{legacy}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"));
        }
    }
    v
}
fn cookie_headers(cookies: Vec<String>) -> HeaderMap {
    let mut h = HeaderMap::new();
    for c in cookies {
        if let Ok(v) = axum::http::HeaderValue::from_str(&c) {
            h.append(axum::http::header::SET_COOKIE, v);
        }
    }
    h
}

/// Mint: Bearer master ONLY — a session cannot mint/perpetuate sessions.
async fn auth_session(State(st): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    if !bearer_token(&headers).map(|p| ct_eq(&p, &st.token)).unwrap_or(false) {
        return (StatusCode::UNAUTHORIZED, cookie_headers(clear_cookies(st.cookie_secure)),
            Json(json!({"error": "master token required to mint session"}))).into_response();
    }
    let id = st.mint_session();
    let mut cookies = vec![session_cookie(&id, st.cookie_secure, st.session_ttl_secs)];
    cookies.extend(clear_cookies(st.cookie_secure).into_iter().skip(1));
    (StatusCode::OK, cookie_headers(cookies),
        Json(json!({"ok": true, "expires_in_secs": st.session_ttl_secs}))).into_response()
}

/// Revoke presented session server-side + clear cookie.
async fn auth_logout(State(st): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    let revoked = session_id(&headers, st.cookie_secure)
        .map(|id| st.revoke_session(&id)).unwrap_or(false);
    (StatusCode::OK, cookie_headers(clear_cookies(st.cookie_secure)),
        Json(json!({"ok": true, "revoked": revoked})))
}

fn host_resources() -> Value {
    let mut mem_total = 0u64;
    let mut mem_avail = 0u64;
    if let Ok(s) = std::fs::read_to_string("/proc/meminfo") {
        for line in s.lines() {
            if let Some(v) = line.strip_prefix("MemTotal:") {
                mem_total = v.trim().trim_end_matches(" kB").trim().parse().unwrap_or(0);
            }
            if let Some(v) = line.strip_prefix("MemAvailable:") {
                mem_avail = v.trim().trim_end_matches(" kB").trim().parse().unwrap_or(0);
            }
        }
    }
    let load = std::fs::read_to_string("/proc/loadavg")
        .unwrap_or_default()
        .split_whitespace()
        .take(3)
        .filter_map(|x| x.parse::<f64>().ok())
        .collect::<Vec<_>>();
    json!({
        "mem_total_mb": mem_total / 1024,
        "mem_available_mb": mem_avail / 1024,
        "loadavg": load,
    })
}

fn open_db(path: &Path) -> rusqlite::Result<Connection> {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS events(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            received_ms INTEGER NOT NULL,
            source_ts TEXT,
            source TEXT NOT NULL,
            kind TEXT NOT NULL,
            agent_id TEXT,
            task_id TEXT,
            prompt TEXT,
            prompt_completeness TEXT,
            payload TEXT NOT NULL,
            hash TEXT NOT NULL);
         CREATE INDEX IF NOT EXISTS idx_events_agent ON events(agent_id);
         CREATE INDEX IF NOT EXISTS idx_events_kind ON events(kind);
         CREATE TABLE IF NOT EXISTS agents(
            agent_id TEXT PRIMARY KEY,
            parent_agent_id TEXT,
            registered INTEGER NOT NULL DEFAULT 0,
            prompt TEXT,
            prompt_completeness TEXT NOT NULL DEFAULT 'missing',
            status TEXT NOT NULL DEFAULT 'observed',
            current_task TEXT,
            first_seen_ms INTEGER NOT NULL,
            last_seen_ms INTEGER NOT NULL,
            terminated_ms INTEGER);",
    )?;
    Ok(conn)
}

fn open_read_db(path: &Path) -> Option<Connection> {
    Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()
}

/// Apply the agent-projection side effects of one event (inside the same
/// transaction as the event insert, so projection can never diverge).
fn project(conn: &Connection, ev: &EventIn, source: &str, now: i64) -> rusqlite::Result<()> {
    // Ledger/blog entries name actors and prose, not managed agents: they do
    // not create agent rows. Everything else that names an agent is an
    // observed execution.
    if source == "ledger" || source == "blog" {
        return Ok(());
    }
    let aid = match &ev.agent_id {
        Some(a) if !a.is_empty() => a.clone(),
        _ => return Ok(()),
    };
    conn.execute(
        "INSERT INTO agents(agent_id, first_seen_ms, last_seen_ms) VALUES(?1, ?2, ?2)
         ON CONFLICT(agent_id) DO UPDATE SET last_seen_ms = MAX(last_seen_ms, excluded.last_seen_ms)",
        params![aid, now],
    )?;
    match ev.kind.as_str() {
        "agent_created" => {
            let completeness = match (&ev.prompt, &ev.prompt_completeness) {
                (Some(_), Some(c)) => c.clone(),
                (Some(_), None) => "full".to_string(),
                (None, Some(c)) => c.clone(),
                (None, None) => "missing".to_string(),
            };
            conn.execute(
                "UPDATE agents SET registered=1, status='created',
                    parent_agent_id = COALESCE(?2, parent_agent_id),
                    prompt = COALESCE(?3, prompt),
                    prompt_completeness = ?4
                 WHERE agent_id=?1",
                params![aid, ev.parent_agent_id, ev.prompt, completeness],
            )?;
        }
        "task_assigned" => {
            let title = ev
                .payload
                .as_ref()
                .and_then(|p| p.get("title"))
                .and_then(|t| t.as_str())
                .map(|s| s.to_string())
                .or_else(|| ev.task_id.clone());
            conn.execute(
                "UPDATE agents SET status='assigned', current_task = COALESCE(?2, current_task)
                 WHERE agent_id=?1",
                params![aid, title],
            )?;
            if let Some(p) = &ev.prompt {
                let completeness = ev
                    .prompt_completeness
                    .clone()
                    .unwrap_or_else(|| "full".to_string());
                conn.execute(
                    "UPDATE agents SET prompt=?2, prompt_completeness=?3 WHERE agent_id=?1",
                    params![aid, p, completeness],
                )?;
            }
        }
        "agent_terminated" => {
            conn.execute(
                "UPDATE agents SET status='terminated', terminated_ms=?2 WHERE agent_id=?1",
                params![aid, now],
            )?;
        }
        "task_completed" => {
            conn.execute(
                "UPDATE agents SET status='completed', terminated_ms=?2 WHERE agent_id=?1",
                params![aid, now],
            )?;
        }
        "task_blocked" => {
            conn.execute(
                "UPDATE agents SET status='blocked' WHERE agent_id=?1",
                params![aid],
            )?;
        }
        "task_started" | "task_reassigned" => {
            conn.execute(
                "UPDATE agents SET status='running' WHERE agent_id=?1",
                params![aid],
            )?;
        }
        _ => {}
    }
    Ok(())
}

/// Insert one event inside the caller's transaction; returns the stored form.
fn insert_event(
    conn: &Connection,
    last_hash: &mut String,
    ev: &EventIn,
    received_ms: i64,
) -> Result<StoredEvent, String> {
    let source = ev.source.clone().unwrap_or_else(|| "ingest".to_string());
    let payload = ev.payload.clone().unwrap_or(Value::Null);
    let completeness = match (&ev.prompt, &ev.prompt_completeness) {
        (Some(_), Some(c)) => Some(c.clone()),
        (Some(_), None) => Some("full".to_string()),
        (None, c) => c.clone(),
    };
    let canonical = json!({
        "received_ms": received_ms,
        "source_ts": ev.ts,
        "source": source,
        "kind": ev.kind,
        "agent_id": ev.agent_id,
        "task_id": ev.task_id,
        "prompt": ev.prompt,
        "prompt_completeness": completeness,
        "payload": payload,
    });
    let raw = canonical.to_string();
    let mut hasher = Sha256::new();
    hasher.update(last_hash.as_bytes());
    hasher.update(raw.as_bytes());
    let hash = format!("{:x}", hasher.finalize());
    conn.execute(
        "INSERT INTO events(received_ms, source_ts, source, kind, agent_id, task_id, prompt, prompt_completeness, payload, hash)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            received_ms,
            ev.ts,
            source,
            ev.kind,
            ev.agent_id,
            ev.task_id,
            ev.prompt,
            completeness,
            payload.to_string(),
            hash
        ],
    )
    .map_err(|e| format!("insert: {}", e))?;
    let id = conn.last_insert_rowid();
    project(conn, ev, &source, received_ms).map_err(|e| format!("project: {}", e))?;
    *last_hash = hash.clone();
    Ok(StoredEvent {
        id,
        received_ms,
        emitted_ms: 0,
        source_ts: ev.ts.clone(),
        source,
        kind: ev.kind.clone(),
        agent_id: ev.agent_id.clone(),
        task_id: ev.task_id.clone(),
        prompt: ev.prompt.clone(),
        prompt_completeness: completeness,
        payload,
        hash,
    })
}

/// Commit one job alone (fallback path). Broadcasts + acks after commit.
fn commit_single(
    conn: &mut Connection,
    last_hash: &mut String,
    job: Job,
    bcast: &broadcast::Sender<StoredEvent>,
    stats: &Arc<Stats>,
) {
    let saved = last_hash.clone();
    let res = (|| -> Result<StoredEvent, String> {
        let tx = conn.transaction().map_err(|e| format!("tx: {}", e))?;
        let stored = insert_event(&tx, last_hash, &job.ev, job.received_ms)?;
        tx.commit().map_err(|e| format!("commit: {}", e))?;
        Ok(stored)
    })();
    match res {
        Ok(mut stored) => {
            let emitted = now_ms();
            stored.emitted_ms = emitted;
            stats.record_latency(emitted - job.received_ms);
            let id = stored.id;
            let _ = bcast.send(stored);
            if let Some(ack) = job.ack {
                let _ = ack.send(Ok(id));
            }
        }
        Err(e) => {
            *last_hash = saved;
            let msg = format!(
                "watchtower: RECORDING FAILURE kind={} err={}",
                job.ev.kind, e
            );
            eprintln!("{}", msg);
            stats.alarm(msg.clone());
            let _ = bcast.send(StoredEvent {
                id: 0,
                received_ms: now_ms(),
                emitted_ms: now_ms(),
                source_ts: None,
                source: "watchtower".into(),
                kind: "alarm".into(),
                agent_id: None,
                task_id: None,
                prompt: None,
                prompt_completeness: None,
                payload: json!({"alarm": msg, "failed_kind": job.ev.kind}),
                hash: "ALARM".into(),
            });
            if let Some(ack) = job.ack {
                let _ = ack.send(Err(e));
            }
        }
    }
}

fn writer_loop(
    rx: mpsc::Receiver<Job>,
    bcast: broadcast::Sender<StoredEvent>,
    stats: Arc<Stats>,
    db: PathBuf,
) {
    let mut conn = match open_db(&db) {
        Ok(c) => c,
        Err(e) => {
            let msg = format!("watchtower: FATAL cannot open DB {}: {}", db.display(), e);
            eprintln!("{}", msg);
            stats.alarm(msg);
            return;
        }
    };
    let mut last_hash: String = conn
        .query_row(
            "SELECT hash FROM events ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap_or_else(|_| "GENESIS".to_string());

    // Startup reconciliation + one-time backfill (reads only; sources are
    // never written). Runs inside the writer so ordering stays total.
    backfill(&mut conn, &mut last_hash, &bcast, &stats);

    loop {
        let first = match rx.recv() {
            Ok(j) => j,
            Err(_) => return,
        };
        let mut batch: Vec<Job> = vec![first];
        // Group commit: drain everything already queued (bounded) into ONE
        // transaction. Store-before-ack is preserved — acks fire only after
        // commit — while the fsync cost is paid once per batch, not per event.
        while batch.len() < 256 {
            match rx.try_recv() {
                Ok(j) => batch.push(j),
                Err(_) => break,
            }
        }
        stats
            .queue_depth
            .fetch_sub(batch.len(), Ordering::Relaxed);
        if batch.len() == 1 {
            commit_single(&mut conn, &mut last_hash, batch.pop().unwrap(), &bcast, &stats);
            continue;
        }
        // Attempt the whole batch in one transaction, by reference.
        // Scoped so the transaction is fully dropped before any fallback.
        let saved_hash = last_hash.clone();
        let mut results: Vec<Result<StoredEvent, String>> = Vec::with_capacity(batch.len());
        let committed = {
            let mut committed = false;
            match conn.transaction() {
                Ok(tx) => {
                    let mut all_ok = true;
                    for job in batch.iter() {
                        match insert_event(&tx, &mut last_hash, &job.ev, job.received_ms) {
                            Ok(s) => results.push(Ok(s)),
                            Err(e) => {
                                results.push(Err(e));
                                all_ok = false;
                                break;
                            }
                        }
                    }
                    if all_ok {
                        committed = tx.commit().is_ok();
                    } // else: tx drops here -> rollback
                }
                Err(_) => {}
            }
            committed
        };
        if committed {
            for (job, res) in batch.into_iter().zip(results.into_iter()) {
                let mut stored = res.expect("batch committed");
                let emitted = now_ms();
                stored.emitted_ms = emitted;
                stats.record_latency(emitted - job.received_ms);
                let id = stored.id;
                let _ = bcast.send(stored);
                if let Some(ack) = job.ack {
                    let _ = ack.send(Ok(id));
                }
            }
        } else {
            // Batch failed: roll back and re-drive every job individually so
            // one bad event can never take its neighbours down with it.
            last_hash = saved_hash;
            for job in batch {
                commit_single(&mut conn, &mut last_hash, job, &bcast, &stats);
            }
        }
    }
}

/// Enqueue helper used by tailers (fire-and-forget) and backfill.
fn enqueue(
    tx: &mpsc::SyncSender<Job>,
    stats: &Arc<Stats>,
    ev: EventIn,
) -> Result<(), String> {
    let depth = stats.queue_depth.fetch_add(1, Ordering::Relaxed) + 1;
    let mut hw = stats.queue_high_water.load(Ordering::Relaxed);
    while depth > hw {
        match stats.queue_high_water.compare_exchange_weak(
            hw,
            depth,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(v) => hw = v,
        }
    }
    match tx.try_send(Job {
        ev,
        received_ms: now_ms(),
        ack: None,
    }) {
        Ok(_) => Ok(()),
        Err(mpsc::TrySendError::Full(job)) => {
            stats.queue_depth.fetch_sub(1, Ordering::Relaxed);
            stats.dropped_full.fetch_add(1, Ordering::Relaxed);
            Err(format!("queue full, dropped kind={}", job.ev.kind))
        }
        Err(mpsc::TrySendError::Disconnected(_)) => {
            stats.queue_depth.fetch_sub(1, Ordering::Relaxed);
            Err("writer disconnected".into())
        }
    }
}

// ---------------------------------------------------------------------------
// Backfill & reconciliation (run once inside the writer at startup).
// READ-ONLY on every source. A one-time read is not polling.
// ---------------------------------------------------------------------------

fn store_direct(
    conn: &Connection,
    last_hash: &mut String,
    ev: &EventIn,
    received_ms: i64,
) -> rusqlite::Result<i64> {
    let source = ev.source.clone().unwrap_or_else(|| "ingest".to_string());
    let payload = ev.payload.clone().unwrap_or(Value::Null);
    let completeness = match (&ev.prompt, &ev.prompt_completeness) {
        (Some(_), Some(c)) => Some(c.clone()),
        (Some(_), None) => Some("full".to_string()),
        (None, c) => c.clone(),
    };
    let canonical = json!({
        "received_ms": received_ms, "source_ts": ev.ts, "source": source,
        "kind": ev.kind, "agent_id": ev.agent_id, "task_id": ev.task_id,
        "prompt": ev.prompt, "prompt_completeness": completeness, "payload": payload,
    });
    let raw = canonical.to_string();
    let mut hasher = Sha256::new();
    hasher.update(last_hash.as_bytes());
    hasher.update(raw.as_bytes());
    let hash = format!("{:x}", hasher.finalize());
    conn.execute(
        "INSERT INTO events(received_ms, source_ts, source, kind, agent_id, task_id, prompt, prompt_completeness, payload, hash)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            received_ms, ev.ts, source, ev.kind, ev.agent_id, ev.task_id,
            ev.prompt, completeness, payload.to_string(), hash
        ],
    )?;
    let id = conn.last_insert_rowid();
    project(conn, ev, &source, received_ms)?;
    *last_hash = hash;
    Ok(id)
}

fn backfill(
    conn: &mut Connection,
    last_hash: &mut String,
    _bcast: &broadcast::Sender<StoredEvent>,
    stats: &Arc<Stats>,
) {
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap_or(0);
    let now = now_ms();
    if count == 0 {
        // --- Ledger: full historical read (one-time). ---
        let mut files: Vec<PathBuf> = Vec::new();
        if let Ok(rd) = std::fs::read_dir(ledger_dir()) {
            for e in rd.flatten() {
                let p = e.path();
                let name = e.file_name().to_string_lossy().to_string();
                if name.starts_with("ledger-") && name.ends_with(".jsonl") {
                    files.push(p);
                }
            }
        }
        files.sort();
        for f in files {
            if let Ok(text) = std::fs::read_to_string(&f) {
                let _ = conn.execute_batch("BEGIN");
                let mut n = 0usize;
                for line in text.lines() {
                    let line = line.trim();
                    if line.is_empty() {
                        continue;
                    }
                    let parsed: Value =
                        serde_json::from_str(line).unwrap_or_else(|_| json!({"raw": line}));
                    let ts = parsed
                        .get("ts")
                        .and_then(|t| t.as_str())
                        .map(|s| s.to_string());
                    let actor = parsed
                        .get("actor")
                        .and_then(|t| t.as_str())
                        .map(|s| s.to_string());
                    let ev = EventIn {
                        source: Some("ledger".into()),
                        kind: "ledger_entry".into(),
                        agent_id: actor,
                        parent_agent_id: None,
                        task_id: None,
                        ts,
                        prompt: None,
                        prompt_completeness: None,
                        payload: Some(json!({"entry": parsed, "file": f.file_name().unwrap().to_string_lossy(), "backfill": true})),
                    };
                    if store_direct(conn, last_hash, &ev, now).is_ok() {
                        n += 1;
                    }
                    if n % 1000 == 999 {
                        let _ = conn.execute_batch("COMMIT");
                        let _ = conn.execute_batch("BEGIN");
                    }
                }
                let _ = conn.execute_batch("COMMIT");
                eprintln!("watchtower backfill: ledger {} -> {} entries", f.display(), n);
            }
        }
        // --- Blog: split into heading blocks. ---
        if let Ok(text) = std::fs::read_to_string(blog_path()) {
            let mut blocks: Vec<String> = Vec::new();
            let mut cur = String::new();
            for line in text.lines() {
                if line.starts_with("## ") && !cur.trim().is_empty() {
                    blocks.push(std::mem::take(&mut cur));
                }
                cur.push_str(line);
                cur.push('\n');
            }
            if !cur.trim().is_empty() {
                blocks.push(cur);
            }
            let mut n = 0usize;
            for b in blocks {
                let ev = EventIn {
                    source: Some("blog".into()),
                    kind: "blog_entry".into(),
                    agent_id: None,
                    parent_agent_id: None,
                    task_id: None,
                    ts: None,
                    prompt: None,
                    prompt_completeness: None,
                    payload: Some(json!({"text": b, "backfill": true})),
                };
                if store_direct(conn, last_hash, &ev, now).is_ok() {
                    n += 1;
                }
            }
            eprintln!("watchtower backfill: blog -> {} blocks", n);
        }
        // --- Console exec-logs: last chunk of each known file. ---
        let logs = checkpoint_log_files();
        let mut n = 0usize;
        for p in &logs {
            if let Some(ev) = console_backfill_event(p) {
                if store_direct(conn, last_hash, &ev, now).is_ok() {
                    n += 1;
                }
            }
        }
        eprintln!("watchtower backfill: console -> {} file tails", n);
    }
    // --- Reconciliation: every agent dir on disk is an observed execution.
    // Platform-internal spawns expose no prompt file: prompt stays 'missing'
    // and the agent is listed as a telemetry gap, never silently absent.
    if let Ok(rd) = std::fs::read_dir(agents_root()) {
        let mut n = 0usize;
        for e in rd.flatten() {
            let p = e.path();
            if !p.is_dir() {
                continue;
            }
            let aid = e.file_name().to_string_lossy().to_string();
            let exists: bool = conn
                .query_row(
                    "SELECT COUNT(*) FROM agents WHERE agent_id=?1",
                    params![aid],
                    |r| r.get::<_, i64>(0),
                )
                .map(|c| c > 0)
                .unwrap_or(false);
            if !exists {
                let ev = EventIn {
                    source: Some("reconciliation".into()),
                    kind: "agent_observed".into(),
                    agent_id: Some(aid),
                    parent_agent_id: None,
                    task_id: None,
                    ts: None,
                    prompt: None,
                    prompt_completeness: Some("missing".into()),
                    payload: Some(json!({
                        "origin": "agents-dir-scan",
                        "note": "platform-internal execution observed on disk; no instrumented registration, no prompt artifact exposed",
                        "backfill": count == 0
                    })),
                };
                if store_direct(conn, last_hash, &ev, now).is_ok() {
                    n += 1;
                }
            }
        }
        if n > 0 {
            eprintln!("watchtower reconcile: {} observed agents registered as gaps", n);
        }
    }
    let _ = stats;
}

/// Console log file set, from the terminal-audit checkpoint (read-only).
fn checkpoint_log_files() -> Vec<PathBuf> {
    let cp = audit_state_dir().join("checkpoint.json");
    let mut out = Vec::new();
    if let Ok(text) = std::fs::read_to_string(&cp) {
        if let Ok(v) = serde_json::from_str::<Value>(&text) {
            if let Some(files) = v.get("files").and_then(|f| f.as_object()) {
                for k in files.keys() {
                    out.push(agents_root().join(k));
                }
            }
        }
    }
    out.sort();
    out
}

fn agent_id_from_console_path(p: &Path) -> Option<String> {
    // .../agents/<agent-uuid>/exec-logs/proc_x.log
    let comps: Vec<String> = p
        .components()
        .map(|c| c.as_os_str().to_string_lossy().to_string())
        .collect();
    for i in 0..comps.len().saturating_sub(1) {
        if comps[i] == "exec-logs" && i >= 1 {
            return Some(comps[i - 1].clone());
        }
    }
    None
}

fn console_backfill_event(p: &Path) -> Option<EventIn> {
    let mut f = std::fs::File::open(p).ok()?;
    let len = f.metadata().ok()?.len();
    let start = len.saturating_sub(CONSOLE_BACKFILL_BYTES);
    f.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf).to_string();
    Some(EventIn {
        source: Some("console".into()),
        kind: "console_line".into(),
        agent_id: agent_id_from_console_path(p),
        parent_agent_id: None,
        task_id: None,
        ts: None,
        prompt: None,
        prompt_completeness: None,
        payload: Some(json!({
            "file": p.to_string_lossy(),
            "text": text,
            "backfill": true,
            "truncated_head": start > 0,
            "file_bytes": len
        })),
    })
}

// ---------------------------------------------------------------------------
// Tailers: inotify-driven, read-only. NO polling — the notify watcher is the
// only trigger. Offsets live in the tailer thread.
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum TailKind {
    Ledger,
    Blog,
    Console,
}

enum TailMsg {
    Paths(Vec<PathBuf>),
    RefreshCheckpoint,
}

fn classify(p: &Path) -> Option<TailKind> {
    let name = p.file_name()?.to_string_lossy().to_string();
    if p.parent() == Some(&ledger_dir())
        && name.starts_with("ledger-")
        && name.ends_with(".jsonl")
    {
        return Some(TailKind::Ledger);
    }
    if p == blog_path() {
        return Some(TailKind::Blog);
    }
    if name.ends_with(".log") && p.components().any(|c| c.as_os_str() == "exec-logs") {
        return Some(TailKind::Console);
    }
    None
}

fn tailer_loop(tx: mpsc::SyncSender<Job>, stats: Arc<Stats>) {
    use notify::{RecursiveMode, Watcher};
    let (msg_tx, msg_rx) = mpsc::channel::<TailMsg>();
    let cp_path = audit_state_dir().join("checkpoint.json");
    let mut watcher = match notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
        if let Ok(event) = res {
            let mut paths = Vec::new();
            let mut refresh = false;
            for p in &event.paths {
                if *p == cp_path {
                    refresh = true;
                } else {
                    paths.push(p.clone());
                }
            }
            if refresh {
                let _ = msg_tx.send(TailMsg::RefreshCheckpoint);
            }
            if !paths.is_empty() {
                let _ = msg_tx.send(TailMsg::Paths(paths));
            }
        }
    }) {
        Ok(w) => w,
        Err(e) => {
            let msg = format!("watchtower: FATAL notify watcher: {}", e);
            eprintln!("{}", msg);
            stats.alarm(msg);
            return;
        }
    };
    let _ = watcher.watch(&ledger_dir(), RecursiveMode::NonRecursive);
    if let Some(parent) = blog_path().parent() {
        let _ = watcher.watch(parent, RecursiveMode::NonRecursive);
    }
    let _ = watcher.watch(&audit_state_dir(), RecursiveMode::NonRecursive);

    let mut offsets: HashMap<PathBuf, u64> = HashMap::new();
    let mut watched_dirs: HashSet<PathBuf> = HashSet::new();
    let mut watched_agent_dirs: HashSet<PathBuf> = HashSet::new();
    // Watch the agents root itself: agents created after boot are
    // incorporated live (roster + console), not just at the next boot.
    let _ = watcher.watch(&agents_root(), RecursiveMode::NonRecursive);

    // Initialise: tail from current EOF (backfill already covered history).
    let mut init_files: Vec<PathBuf> = checkpoint_log_files();
    if let Ok(rd) = std::fs::read_dir(ledger_dir()) {
        for e in rd.flatten() {
            let p = e.path();
            if classify(&p) == Some(TailKind::Ledger) {
                init_files.push(p);
            }
        }
    }
    init_files.push(blog_path());
    for p in &init_files {
        if let Ok(md) = std::fs::metadata(p) {
            offsets.insert(p.clone(), md.len());
        }
        if let Some(dir) = p.parent() {
            if watched_dirs.insert(dir.to_path_buf()) {
                let _ = watcher.watch(dir, RecursiveMode::NonRecursive);
            }
        }
    }
    // The checkpoint set is the auditor's view; the full console source set
    // is every agent's exec-logs dir. Watch them all (files at EOF —
    // pre-existing content is history, covered by backfill policy).
    if let Ok(rd) = std::fs::read_dir(agents_root()) {
        for e in rd.flatten() {
            let dir = e.path();
            if !dir.is_dir() {
                continue;
            }
            watched_agent_dirs.insert(dir.clone());
            let el = dir.join("exec-logs");
            if el.is_dir() {
                if watched_dirs.insert(el.clone()) {
                    let _ = watcher.watch(&el, RecursiveMode::NonRecursive);
                }
                if let Ok(rd2) = std::fs::read_dir(&el) {
                    for f in rd2.flatten() {
                        let p = f.path();
                        if p.extension().map(|x| x == "log").unwrap_or(false) {
                            if let Ok(md) = std::fs::metadata(&p) {
                                offsets.entry(p).or_insert(md.len());
                            }
                        }
                    }
                }
            }
        }
    }
    eprintln!(
        "watchtower tailer: {} files at EOF, {} dirs watched, {} agent dirs tracked",
        offsets.len(),
        watched_dirs.len(),
        watched_agent_dirs.len()
    );

    for msg in msg_rx.iter() {
        match msg {
            TailMsg::RefreshCheckpoint => {
                for p in checkpoint_log_files() {
                    if let Some(dir) = p.parent() {
                        if watched_dirs.insert(dir.to_path_buf()) {
                            let _ = watcher.watch(dir, RecursiveMode::NonRecursive);
                        }
                    }
                    offsets.entry(p.clone()).or_insert_with(|| {
                        std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0)
                    });
                }
            }
            TailMsg::Paths(paths) => {
                for p in paths {
                    // Live discovery: an agent dir (or its exec-logs subdir)
                    // created after boot joins the watch set immediately,
                    // and the agent joins the roster as an observed gap.
                    if p.is_dir() {
                        let is_agent_dir = p.parent() == Some(&agents_root());
                        let is_exec_logs = p.file_name().map(|n| n == "exec-logs").unwrap_or(false)
                            && p.parent()
                                .map(|pp| pp.parent() == Some(&agents_root()))
                                .unwrap_or(false);
                        if is_agent_dir {
                            if watched_agent_dirs.insert(p.clone()) {
                                let _ = watcher.watch(&p, RecursiveMode::NonRecursive);
                                let aid = p
                                    .file_name()
                                    .map(|n| n.to_string_lossy().to_string())
                                    .unwrap_or_default();
                                let ev = EventIn {
                                    source: Some("reconciliation".into()),
                                    kind: "agent_observed".into(),
                                    agent_id: Some(aid),
                                    parent_agent_id: None,
                                    task_id: None,
                                    ts: None,
                                    prompt: None,
                                    prompt_completeness: Some("missing".into()),
                                    payload: Some(json!({
                                        "origin": "agents-dir-live-discovery",
                                        "note": "agent appeared after boot; incorporated automatically, uninstrumented"
                                    })),
                                };
                                let _ = enqueue(&tx, &stats, ev);
                            }
                            let el = p.join("exec-logs");
                            if el.is_dir() && watched_dirs.insert(el.clone()) {
                                let _ = watcher.watch(&el, RecursiveMode::NonRecursive);
                                if let Ok(rd) = std::fs::read_dir(&el) {
                                    for f in rd.flatten() {
                                        let fp = f.path();
                                        if fp.extension().map(|x| x == "log").unwrap_or(false)
                                            && !offsets.contains_key(&fp)
                                        {
                                            offsets.insert(fp.clone(), 0);
                                            tail_file(&fp, TailKind::Console, &mut offsets, &tx, &stats);
                                        }
                                    }
                                }
                            }
                            continue;
                        }
                        if is_exec_logs {
                            if watched_dirs.insert(p.clone()) {
                                let _ = watcher.watch(&p, RecursiveMode::NonRecursive);
                                if let Ok(rd) = std::fs::read_dir(&p) {
                                    for f in rd.flatten() {
                                        let fp = f.path();
                                        if fp.extension().map(|x| x == "log").unwrap_or(false)
                                            && !offsets.contains_key(&fp)
                                        {
                                            offsets.insert(fp.clone(), 0);
                                            tail_file(&fp, TailKind::Console, &mut offsets, &tx, &stats);
                                        }
                                    }
                                }
                            }
                            continue;
                        }
                    }
                    let kind = match classify(&p) {
                        Some(k) => k,
                        None => continue,
                    };
                    if !offsets.contains_key(&p) {
                        // New file appearing via an inotify event is LIVE
                        // content, not history: ledger rotations and new
                        // exec logs are read from 0 so one-shot files (write
                        // once, close) are captured whole. Only the blog
                        // starts at EOF (its history is heading-structured
                        // and covered by backfill). Files discovered via
                        // checkpoint refresh still start at EOF — that path
                        // is discovery of pre-existing files, not creation.
                        let start = if kind == TailKind::Blog {
                            std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0)
                        } else {
                            0
                        };
                        offsets.insert(p.clone(), start);
                        if kind == TailKind::Blog {
                            continue;
                        }
                    }
                    tail_file(&p, kind, &mut offsets, &tx, &stats);
                }
            }
        }
    }
}

fn tail_file(
    p: &Path,
    kind: TailKind,
    offsets: &mut HashMap<PathBuf, u64>,
    tx: &mpsc::SyncSender<Job>,
    stats: &Arc<Stats>,
) {
    let off = offsets.get(p).copied().unwrap_or(0);
    let mut f = match std::fs::File::open(p) {
        Ok(f) => f,
        Err(_) => return,
    };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    if len < off {
        // Truncated/rotated in place: restart from 0 rather than miss data.
        offsets.insert(p.to_path_buf(), 0);
    }
    let off = offsets.get(p).copied().unwrap_or(0);
    if len == off {
        return;
    }
    if f.seek(SeekFrom::Start(off)).is_err() {
        return;
    }
    let mut buf = Vec::new();
    if f.read_to_end(&mut buf).is_err() {
        return;
    }
    offsets.insert(p.to_path_buf(), off + buf.len() as u64);
    match kind {
        TailKind::Ledger => {
            // Only whole lines are consumed; a partial trailing line is
            // re-read next time by rewinding the offset.
            let text = String::from_utf8_lossy(&buf);
            let mut consumed = 0usize;
            for line in text.split_inclusive('\n') {
                if !line.ends_with('\n') {
                    break;
                }
                consumed += line.len();
                let t = line.trim();
                if t.is_empty() {
                    continue;
                }
                let parsed: Value =
                    serde_json::from_str(t).unwrap_or_else(|_| json!({"raw": t}));
                let ev = EventIn {
                    source: Some("ledger".into()),
                    kind: "ledger_entry".into(),
                    agent_id: parsed
                        .get("actor")
                        .and_then(|a| a.as_str())
                        .map(|s| s.to_string()),
                    parent_agent_id: None,
                    task_id: None,
                    ts: parsed
                        .get("ts")
                        .and_then(|a| a.as_str())
                        .map(|s| s.to_string()),
                    prompt: None,
                    prompt_completeness: None,
                    payload: Some(json!({"entry": parsed, "file": p.file_name().unwrap().to_string_lossy()})),
                };
                if let Err(e) = enqueue(tx, stats, ev) {
                    stats.alarm(format!("watchtower tailer ledger: {}", e));
                }
            }
            if consumed < buf.len() {
                offsets.insert(p.to_path_buf(), off + consumed as u64);
            }
        }
        TailKind::Blog => {
            let text = String::from_utf8_lossy(&buf).to_string();
            if !text.trim().is_empty() {
                let ev = EventIn {
                    source: Some("blog".into()),
                    kind: "blog_entry".into(),
                    agent_id: None,
                    parent_agent_id: None,
                    task_id: None,
                    ts: None,
                    prompt: None,
                    prompt_completeness: None,
                    payload: Some(json!({"text": text})),
                };
                if let Err(e) = enqueue(tx, stats, ev) {
                    stats.alarm(format!("watchtower tailer blog: {}", e));
                }
            }
        }
        TailKind::Console => {
            let text = String::from_utf8_lossy(&buf).to_string();
            if !text.is_empty() {
                let ev = EventIn {
                    source: Some("console".into()),
                    kind: "console_line".into(),
                    agent_id: agent_id_from_console_path(p),
                    parent_agent_id: None,
                    task_id: None,
                    ts: None,
                    prompt: None,
                    prompt_completeness: None,
                    payload: Some(json!({"file": p.to_string_lossy(), "text": text})),
                };
                if let Err(e) = enqueue(tx, stats, ev) {
                    stats.alarm(format!("watchtower tailer console: {}", e));
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// HTTP layer
// ---------------------------------------------------------------------------

fn row_to_event(r: &rusqlite::Row) -> rusqlite::Result<StoredEvent> {
    let payload_s: String = r.get(9)?;
    Ok(StoredEvent {
        id: r.get(0)?,
        received_ms: r.get(1)?,
        emitted_ms: r.get(1)?,
        source_ts: r.get(2)?,
        source: r.get(3)?,
        kind: r.get(4)?,
        agent_id: r.get(5)?,
        task_id: r.get(6)?,
        prompt: r.get(7)?,
        prompt_completeness: r.get(8)?,
        payload: serde_json::from_str(&payload_s).unwrap_or(Value::Null),
        hash: r.get(10)?,
    })
}

const EVENT_COLS: &str =
    "id, received_ms, source_ts, source, kind, agent_id, task_id, prompt, prompt_completeness, payload, hash";

async fn ingest(State(st): State<Arc<AppState>>, Json(body): Json<Value>) -> impl IntoResponse {
    let items: Vec<EventIn> = if body.is_array() {
        match serde_json::from_value(body.clone()) {
            Ok(v) => v,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": format!("invalid event array: {}", e)})),
                )
            }
        }
    } else {
        match serde_json::from_value::<EventIn>(body) {
            Ok(v) => vec![v],
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": format!("invalid event: {}", e)})),
                )
            }
        }
    };
    let mut ids = Vec::new();
    for ev in items {
        if ev.kind.trim().is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "kind is required"})),
            );
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        let depth = st.stats.queue_depth.fetch_add(1, Ordering::Relaxed) + 1;
        let mut hw = st.stats.queue_high_water.load(Ordering::Relaxed);
        while depth > hw {
            match st.stats.queue_high_water.compare_exchange_weak(
                hw,
                depth,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(v) => hw = v,
            }
        }
        let job = Job {
            ev,
            received_ms: now_ms(),
            ack: Some(ack_tx),
        };
        match st.tx.try_send(job) {
            Ok(_) => match ack_rx.await {
                Ok(Ok(id)) => ids.push(id),
                Ok(Err(e)) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"error": format!("recording failed: {}", e), "stored_ids": ids})),
                    )
                }
                Err(_) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"error": "writer dropped ack"})),
                    )
                }
            },
            Err(mpsc::TrySendError::Full(_)) => {
                st.stats.queue_depth.fetch_sub(1, Ordering::Relaxed);
                st.stats.dropped_full.fetch_add(1, Ordering::Relaxed);
                let msg = "watchtower: ingest queue FULL — backpressure, event refused".to_string();
                st.stats.alarm(msg.clone());
                let _ = st.bcast.send(StoredEvent {
                    id: 0,
                    received_ms: now_ms(),
                    emitted_ms: now_ms(),
                    source_ts: None,
                    source: "watchtower".into(),
                    kind: "alarm".into(),
                    agent_id: None,
                    task_id: None,
                    prompt: None,
                    prompt_completeness: None,
                    payload: json!({"alarm": msg}),
                    hash: "ALARM".into(),
                });
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({"error": "queue full (backpressure)", "stored_ids": ids})),
                );
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                st.stats.queue_depth.fetch_sub(1, Ordering::Relaxed);
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": "writer disconnected"})),
                );
            }
        }
    }
    (StatusCode::OK, Json(json!({"stored_ids": ids})))
}

#[derive(Deserialize)]
struct SseQuery {
    last_id: Option<i64>,
}

async fn sse_handler(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<SseQuery>,
) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    // Subscribe BEFORE replaying so nothing committed in between is lost.
    let rx = st.bcast.subscribe();
    let mut last: i64 = q.last_id.unwrap_or(0);
    if let Some(h) = headers.get("last-event-id") {
        if let Ok(s) = h.to_str() {
            if let Ok(v) = s.parse::<i64>() {
                last = v;
            }
        }
    }
    let db = st.db.clone();
    let replay: Vec<StoredEvent> = open_read_db(&db)
        .and_then(|conn| {
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT {} FROM events WHERE id > ?1 ORDER BY id ASC LIMIT 20000",
                    EVENT_COLS
                ))
                .ok()?;
            let rows = stmt
                .query_map(params![last], row_to_event)
                .ok()?
                .filter_map(|r| r.ok())
                .collect::<Vec<_>>();
            Some(rows)
        })
        .unwrap_or_default();
    let mut max_sent = last;
    for e in &replay {
        max_sent = max_sent.max(e.id);
    }
    struct SseState {
        replay: VecDeque<StoredEvent>,
        rx: broadcast::Receiver<StoredEvent>,
        max_sent: i64,
        db: PathBuf,
    }
    let state = SseState {
        replay: replay.into(),
        rx,
        max_sent,
        db,
    };
    let stream = futures::stream::unfold(state, |mut s| async move {
        loop {
            if let Some(e) = s.replay.pop_front() {
                s.max_sent = s.max_sent.max(e.id);
                let ev = Event::default()
                    .id(e.id.to_string())
                    .event(e.kind.clone())
                    .data(serde_json::to_string(&e).unwrap_or_default());
                return Some((Ok(ev), s));
            }
            match s.rx.recv().await {
                Ok(e) => {
                    if e.id == 0 {
                        // Alarm pseudo-event: always shown, never counted.
                        let ev = Event::default()
                            .event("alarm")
                            .data(serde_json::to_string(&e).unwrap_or_default());
                        return Some((Ok(ev), s));
                    }
                    if e.id <= s.max_sent {
                        continue;
                    }
                    s.max_sent = e.id;
                    let ev = Event::default()
                        .id(e.id.to_string())
                        .event(e.kind.clone())
                        .data(serde_json::to_string(&e).unwrap_or_default());
                    return Some((Ok(ev), s));
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    // Recover the gap from the durable store — zero missed.
                    if let Some(conn) = open_read_db(&s.db) {
                        if let Ok(mut stmt) = conn.prepare(&format!(
                            "SELECT {} FROM events WHERE id > ?1 ORDER BY id ASC LIMIT 20000",
                            EVENT_COLS
                        )) {
                            if let Ok(rows) = stmt.query_map(params![s.max_sent], row_to_event) {
                                for r in rows.flatten() {
                                    s.replay.push_back(r);
                                }
                            }
                        }
                    }
                    if s.replay.is_empty() {
                        continue;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

#[derive(Deserialize)]
struct ReplayQuery {
    from: Option<i64>,
    to: Option<i64>,
    limit: Option<i64>,
    agent_id: Option<String>,
    kind: Option<String>,
}

async fn replay_handler(
    State(st): State<Arc<AppState>>,
    Query(q): Query<ReplayQuery>,
) -> impl IntoResponse {
    let to = q.to.unwrap_or(i64::MAX);
    let limit = q.limit.unwrap_or(1000).min(20000);
    let conn = match open_read_db(&st.db) {
        Some(c) => c,
        None => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "db unavailable"})),
            )
        }
    };
    // No explicit `from` => the LATEST `limit` events (snapshot seeding).
    let from = match q.from {
        Some(f) => f,
        None => {
            let max_id: i64 = conn
                .query_row("SELECT COALESCE(MAX(id),0) FROM events", [], |r| r.get(0))
                .unwrap_or(0);
            (max_id - limit).max(0)
        }
    };
    let sql = format!(
        "SELECT {} FROM events WHERE id > ?1 AND id <= ?2
         AND (?3 IS NULL OR agent_id = ?3) AND (?4 IS NULL OR kind = ?4)
         ORDER BY id ASC LIMIT ?5",
        EVENT_COLS
    );
    let mut stmt = match conn.prepare(&sql) {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": e.to_string()})),
            )
        }
    };
    let rows: Vec<StoredEvent> = stmt
        .query_map(params![from, to, q.agent_id, q.kind, limit], row_to_event)
        .map(|r| r.filter_map(|x| x.ok()).collect())
        .unwrap_or_default();
    (StatusCode::OK, Json(json!({"events": rows})))
}

async fn agent_events_handler(
    State(st): State<Arc<AppState>>,
    AxPath(aid): AxPath<String>,
    Query(q): Query<ReplayQuery>,
) -> impl IntoResponse {
    let limit = q.limit.unwrap_or(500).min(5000);
    let conn = match open_read_db(&st.db) {
        Some(c) => c,
        None => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "db unavailable"})),
            )
        }
    };
    let sql = format!(
        "SELECT {} FROM events WHERE agent_id = ?1 ORDER BY id ASC LIMIT ?2",
        EVENT_COLS
    );
    let mut stmt = match conn.prepare(&sql) {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": e.to_string()})),
            )
        }
    };
    let rows: Vec<StoredEvent> = stmt
        .query_map(params![aid, limit], row_to_event)
        .map(|r| r.filter_map(|x| x.ok()).collect())
        .unwrap_or_default();
    (StatusCode::OK, Json(json!({"events": rows})))
}

async fn state_handler(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    let conn = match open_read_db(&st.db) {
        Some(c) => c,
        None => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "db unavailable"})),
            )
        }
    };
    // Agents: registered first, then most recently seen. Cap the roster;
    // totals + gaps carry the full picture (nothing silently absent).
    let mut agents: Vec<Value> = Vec::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT agent_id, parent_agent_id, registered, prompt, prompt_completeness, status, current_task, first_seen_ms, last_seen_ms, terminated_ms
         FROM agents ORDER BY registered DESC, last_seen_ms DESC LIMIT 400",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok(json!({
                "agent_id": r.get::<_, String>(0)?,
                "parent_agent_id": r.get::<_, Option<String>>(1)?,
                "registered": r.get::<_, i64>(2)? == 1,
                "prompt": r.get::<_, Option<String>>(3)?,
                "prompt_completeness": r.get::<_, String>(4)?,
                "status": r.get::<_, String>(5)?,
                "current_task": r.get::<_, Option<String>>(6)?,
                "first_seen_ms": r.get::<_, i64>(7)?,
                "last_seen_ms": r.get::<_, i64>(8)?,
                "terminated_ms": r.get::<_, Option<i64>>(9)?,
            }))
        }) {
            agents = rows.filter_map(|r| r.ok()).collect();
        }
    }
    let total_agents: i64 = conn
        .query_row("SELECT COUNT(*) FROM agents", [], |r| r.get(0))
        .unwrap_or(0);
    let full_agents: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM agents WHERE registered=1 AND prompt_completeness='full'",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let preview_agents: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM agents WHERE prompt_completeness='preview-only'",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let unregistered: i64 = conn
        .query_row("SELECT COUNT(*) FROM agents WHERE registered=0", [], |r| {
            r.get(0)
        })
        .unwrap_or(0);
    let coverage_pct = if total_agents > 0 {
        (full_agents as f64) * 100.0 / (total_agents as f64)
    } else {
        100.0
    };
    // Named gaps (bounded list; counts above are exact).
    let mut gaps: Vec<Value> = Vec::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT agent_id, registered, prompt_completeness, status FROM agents
         WHERE NOT (registered=1 AND prompt_completeness='full')
         ORDER BY registered ASC, last_seen_ms DESC LIMIT 300",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            let reg: i64 = r.get(1)?;
            let comp: String = r.get(2)?;
            let reason = if reg == 0 {
                "unregistered execution: observed (disk/console) but never traversed the instrumented ingest boundary; no prompt artifact exposed by the platform"
            } else if comp == "preview-only" {
                "prompt is PREVIEW-ONLY in the source; full text not available"
            } else {
                "registered but no full prompt recorded"
            };
            Ok(json!({
                "agent_id": r.get::<_, String>(0)?,
                "registered": reg == 1,
                "prompt_completeness": comp,
                "status": r.get::<_, String>(3)?,
                "reason": reason,
            }))
        }) {
            gaps = rows.filter_map(|r| r.ok()).collect();
        }
    }
    let total_events: i64 = conn
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap_or(0);
    let max_id: i64 = conn
        .query_row("SELECT COALESCE(MAX(id),0) FROM events", [], |r| r.get(0))
        .unwrap_or(0);
    let counter = |sql: &str| -> i64 { conn.query_row(sql, [], |r| r.get(0)).unwrap_or(0) };
    let tests_passed = counter(
        "SELECT COALESCE(SUM(CASE WHEN json_extract(payload,'$.passed_count') IS NOT NULL THEN json_extract(payload,'$.passed_count') WHEN json_extract(payload,'$.passed') = 1 THEN 1 ELSE 0 END),0) FROM events WHERE kind='test_result'",
    );
    let tests_failed = counter(
        "SELECT COALESCE(SUM(CASE WHEN json_extract(payload,'$.failed_count') IS NOT NULL THEN json_extract(payload,'$.failed_count') WHEN json_extract(payload,'$.passed') = 0 THEN 1 ELSE 0 END),0) FROM events WHERE kind='test_result'",
    );
    let tokens_total = counter(
        "SELECT COALESCE(SUM(COALESCE(json_extract(payload,'$.tokens'), json_extract(payload,'$.total_tokens'), COALESCE(json_extract(payload,'$.input_tokens'),0) + COALESCE(json_extract(payload,'$.output_tokens'),0))),0) FROM events WHERE kind='token_usage'",
    );
    let cost_total: f64 = conn
        .query_row(
            "SELECT COALESCE((SELECT SUM(json_extract(payload,'$.cost_usd')) FROM events WHERE kind='cost'),0) + COALESCE((SELECT SUM(json_extract(payload,'$.cost_usd')) FROM events WHERE kind='token_usage'),0)",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0.0);
    let mut verdicts: Vec<Value> = Vec::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT COALESCE(json_extract(payload,'$.verdict'),'unknown') v, COUNT(*) FROM events WHERE kind='verification' GROUP BY v",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok(json!({"verdict": r.get::<_, String>(0)?, "count": r.get::<_, i64>(1)?}))
        }) {
            verdicts = rows.filter_map(|r| r.ok()).collect();
        }
    }
    let mut by_kind: Vec<Value> = Vec::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT kind, COUNT(*) FROM events GROUP BY kind ORDER BY COUNT(*) DESC",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok(json!({"kind": r.get::<_, String>(0)?, "count": r.get::<_, i64>(1)?}))
        }) {
            by_kind = rows.filter_map(|r| r.ok()).collect();
        }
    }
    let (cpu_s, rss_kb) = self_cpu_rss();
    let stats = &st.stats;
    let lat_count = stats.lat_count.load(Ordering::Relaxed);
    let lat_avg = if lat_count > 0 {
        stats.lat_sum_ms.load(Ordering::Relaxed) as f64 / lat_count as f64
    } else {
        0.0
    };
    (
        StatusCode::OK,
        Json(json!({
            "server_now_ms": now_ms(),
            "total_events": total_events,
            "max_event_id": max_id,
            "agents": agents,
            "agents_total": total_agents,
            "agents_roster_capped_at": 400,
            "coverage": {
                "total_agents": total_agents,
                "fully_instrumented": full_agents,
                "preview_only_prompts": preview_agents,
                "unregistered_observed": unregistered,
                "coverage_pct": coverage_pct,
                "gaps": gaps,
                "gaps_listed": gaps.len(),
            },
            "counters": {
                "tests_passed": tests_passed,
                "tests_failed": tests_failed,
                "verdicts": verdicts,
                "tokens_total": tokens_total,
                "cost_usd_total": cost_total,
                "events_by_kind": by_kind,
            },
            "host": host_resources(),
            "watchtower_self": {
                "uptime_ms": now_ms() - stats.started_ms.load(Ordering::Relaxed),
                "latency_ingest_to_stream_ms": {
                    "count": lat_count,
                    "avg": lat_avg,
                    "p50_upper_bucket": stats.percentile(0.50),
                    "p95_upper_bucket": stats.percentile(0.95),
                    "max": stats.lat_max_ms.load(Ordering::Relaxed),
                    "buckets_ms": LAT_BUCKETS,
                    "bucket_counts": *stats.lat_buckets.lock().unwrap(),
                },
                "queue_depth": stats.queue_depth.load(Ordering::Relaxed),
                "queue_capacity": INGEST_QUEUE_CAP,
                "queue_high_water": stats.queue_high_water.load(Ordering::Relaxed),
                "dropped_queue_full": stats.dropped_full.load(Ordering::Relaxed),
                "cpu_seconds": cpu_s,
                "rss_mb": (rss_kb as f64) / 1024.0,
                "alarms": stats.alarms.lock().unwrap().iter().cloned().collect::<Vec<_>>(),
            }
        })),
    )
}

/// Bind address: WATCHTOWER_BIND as IP or IP:port, default loopback only.
/// This listener is PLAIN HTTP — it never terminates TLS. Public/LAN HTTPS
/// means a TLS-terminating proxy in front (declare WATCHTOWER_BEHIND_TLS=1)
/// with this listener kept on loopback; binding non-loopback exposes the
/// Bearer token (and, in insecure-cookie mode, the session) in cleartext.
fn parse_bind(v: Option<&str>) -> Result<std::net::SocketAddr, String> {
    match v.map(str::trim).filter(|v| !v.is_empty()) {
        None => Ok(std::net::SocketAddr::from(([127, 0, 0, 1], PORT))),
        Some(v) => v.parse::<std::net::SocketAddr>()
            .or_else(|_| v.parse::<std::net::IpAddr>()
                .map(|ip| std::net::SocketAddr::new(ip, PORT)))
            .map_err(|_| format!("invalid WATCHTOWER_BIND {v:?}: want IP or IP:port")),
    }
}
/// Strict like WATCHTOWER_COOKIE_SECURE: =yes/=true previously parsed
/// silently false, so an operator who believed TLS was declared ran
/// with plain-HTTP warnings/posture they did not choose (residual 28).
fn behind_tls_env(v: Option<&str>) -> Result<bool, String> {
    match v.map(str::trim) {
        None | Some("") | Some("0") => Ok(false),
        Some("1") => Ok(true),
        Some(other) => Err(format!(
            "invalid WATCHTOWER_BEHIND_TLS {other:?}: want 1 (TLS proxy in front, loopback bind) or 0/unset (plain HTTP)")),
    }
}
fn behind_tls() -> bool {
    behind_tls_env(std::env::var("WATCHTOWER_BEHIND_TLS").ok().as_deref())
        .unwrap_or_else(|e| panic!("watchtower: {e}"))
}
/// Loud, honest transport warnings for the chosen bind/cookie/TLS combo.
fn transport_warnings(addr: std::net::SocketAddr, secure: bool, behind_tls: bool) -> Vec<String> {
    let mut w = Vec::new();
    if behind_tls && !addr.ip().is_loopback() {
        w.push(format!("WATCHTOWER_BEHIND_TLS=1 but bind {addr} is non-loopback:             direct plain-HTTP access bypasses the TLS proxy and exposes Bearer/session in cleartext"));
    }
    if !behind_tls && !addr.ip().is_loopback() {
        w.push(format!("plain-HTTP listener on non-loopback {addr} with no TLS:             Bearer token travels in cleartext; put a TLS proxy in front             (WATCHTOWER_BEHIND_TLS=1, loopback bind) or accept LAN exposure explicitly"));
        if secure {
            w.push("Secure __Host- session cookie will NOT be sent over plain-HTTP LAN                 addresses (localhost is the only exception): browser login will loop.                 Use HTTPS via proxy, localhost, or explicit WATCHTOWER_COOKIE_SECURE=0".into());
        } else {
            w.push("WATCHTOWER_COOKIE_SECURE=0: unprefixed session cookie in cleartext,                 no __Host- protection; LAN observers can steal/replay it until expiry/revoke".into());
        }
    }
    if !secure && addr.ip().is_loopback() && !behind_tls {
        w.push("WATCHTOWER_COOKIE_SECURE=0 on loopback: unprefixed session cookie,             no __Host- protection (acceptable only for local plain-HTTP use)".into());
    }
    if !secure && behind_tls {
        // Gap closed wave7: this combo previously warned about nothing
        // cookie-shaped. Behind a TLS proxy the browser will happily send
        // an unprefixed, non-Secure cookie over plain HTTP to the same
        // host, and co-hosted services can toss/shadow it — the proxy's
        // TLS does not restore __Host-/Secure protections.
        w.push("WATCHTOWER_COOKIE_SECURE=0 behind TLS proxy: unprefixed session cookie             without Secure, no __Host- protection; browsers may send it over             plain HTTP to this host and co-hosted services can toss/shadow it.             Drop the opt-out — HTTPS via proxy is exactly where Secure works".into());
    }
    w
}

async fn health() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({"ok": true, "service": "watchtower"})))
}

async fn dashboard() -> impl IntoResponse {
    Html(include_str!("../static/index.html"))
}

// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() {
    let stats = Arc::new(Stats::default());
    stats.started_ms.store(now_ms(), Ordering::Relaxed);
    let db = db_path();
    let (tx, rx) = mpsc::sync_channel::<Job>(INGEST_QUEUE_CAP);
    let (bcast, _) = broadcast::channel::<StoredEvent>(BROADCAST_CAP);

    let writer_stats = stats.clone();
    let writer_bcast = bcast.clone();
    let writer_db = db.clone();
    std::thread::Builder::new()
        .name("watchtower-writer".into())
        .spawn(move || writer_loop(rx, writer_bcast, writer_stats, writer_db))
        .expect("writer thread");

    let tailer_tx = tx.clone();
    let tailer_stats = stats.clone();
    std::thread::Builder::new()
        .name("watchtower-tailer".into())
        .spawn(move || tailer_loop(tailer_tx, tailer_stats))
        .expect("tailer thread");

    let token = resolve_token();
    let secure = cookie_secure();
    let addr = parse_bind(std::env::var("WATCHTOWER_BIND").ok().as_deref())
        .unwrap_or_else(|e| panic!("watchtower: {e}"));
    let tls = behind_tls();
    for w in transport_warnings(addr, secure, tls) {
        eprintln!("watchtower: WARNING {w}");
    }
    let ttl: i64 = std::env::var("WATCHTOWER_SESSION_TTL_SECS").ok()
        .and_then(|v| v.parse().ok()).filter(|v| *v > 0).unwrap_or(12 * 3600);
    eprintln!("watchtower: auth enabled (Bearer master = full access incl. /ingest;         {} session cookie = read-only, ttl {ttl}s, Secure={secure})",
        session_cookie_name(secure));
    let state = Arc::new(AppState {
        tx,
        bcast,
        stats,
        db,
        token,
        sessions: Mutex::new(HashMap::new()),
        cookie_secure: secure,
        session_ttl_secs: ttl,
    });
    let data_routes = Router::new()
        .route("/auth/session", post(auth_session))
        .route("/auth/logout", post(auth_logout))
        .route("/events", get(sse_handler))
        .route("/ingest", post(ingest))
        .route("/replay", get(replay_handler))
        .route("/api/state", get(state_handler))
        .route("/api/agents/{id}/events", get(agent_events_handler))
        .layer(axum::middleware::from_fn_with_state(state.clone(), auth_mw));
    let app = Router::new()
        .route("/", get(dashboard))
        .route("/health", get(health))
        .merge(data_routes)
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind watchtower port");
    eprintln!("watchtower listening on http://{addr} (plain HTTP listener; TLS {})",
        if tls { "terminates at upstream proxy" } else { "not terminated here" });
    axum::serve(listener, app).await.expect("serve");
}

#[cfg(test)]
mod auth_tests {
    use super::*;
    use axum::http::{HeaderMap, HeaderValue};

    fn state() -> AppState {
        AppState { tx: std::sync::mpsc::sync_channel(1).0, bcast: broadcast::channel(1).0,
            stats: Arc::new(Stats::default()), db: PathBuf::new(), token: "master".into(),
            sessions: Mutex::new(HashMap::new()), cookie_secure: true, session_ttl_secs: 3600 }
    }
    #[test]
    fn bearer_only_master_cookie_is_session() {
        let mut h = HeaderMap::new();
        h.insert("authorization", HeaderValue::from_static("Bearer master"));
        assert_eq!(bearer_token(&h).as_deref(), Some("master"));
        let mut h = HeaderMap::new();
        h.insert("cookie", HeaderValue::from_static("wt_token=master"));
        assert_eq!(session_id(&h, true), None, "old master-token cookie must be dead");
        assert_eq!(bearer_token(&HeaderMap::new()), None);
    }
    #[test]
    fn session_opaque_expiry_revoke() {
        let st = state();
        let id = st.mint_session();
        assert_ne!(id, st.token); assert_eq!(id.len(), 64);
        assert!(st.session_valid(&id));
        assert!(!st.session_valid("master"), "master token is not a session");
        // expiry: backdate stored expiry
        st.sessions.lock().unwrap().insert(session_key(&id), now_ms() - 1);
        assert!(!st.session_valid(&id), "expired session rejected + pruned");
        let id2 = st.mint_session();
        assert!(st.revoke_session(&id2));
        assert!(!st.session_valid(&id2), "revoked session rejected");
        assert!(!st.revoke_session(&id2));
        // store holds hash, not usable id
        let id3 = st.mint_session();
        assert!(!st.sessions.lock().unwrap().contains_key(&id3));
    }
    #[test]
    fn cookie_secure_default_shape() {
        let c = session_cookie("abc", true, 3600);
        assert_eq!(c, "__Host-wt_session=abc; Path=/; HttpOnly; SameSite=Lax; Max-Age=3600; Secure");
        let insecure = session_cookie("abc", false, 3600);
        assert!(insecure.starts_with("wt_session=abc;"), "__Host- requires Secure: {insecure}");
        assert!(!insecure.contains("Secure"));
        let clears = clear_cookies(true);
        assert!(clears[0].starts_with("__Host-wt_session=;") && clears[0].contains("Max-Age=0"));
        assert!(clears.iter().any(|c| c.starts_with("wt_session=;")), "legacy plain cleared");
        assert!(clears.iter().any(|c| c.starts_with("wt_token=;")), "legacy master cookie cleared");
        assert_eq!(cookie_secure_env(None), Ok(true), "Secure is the default");
        assert_eq!(cookie_secure_env(Some("1")), Ok(true));
        assert_eq!(cookie_secure_env(Some("0")), Ok(false));
        for bad in ["false", "no", "yes", "true", "2"] {
            assert!(cookie_secure_env(Some(bad)).is_err(),
                "typo'd opt-out/in must fail loud, not silently pick a posture: {bad}");
        }
    }
    #[test]
    fn host_cookie_parsing_fails_closed() {
        let mut h = HeaderMap::new();
        h.insert("cookie", HeaderValue::from_static("wt_session=tossed; __Host-wt_session=real"));
        assert_eq!(session_id(&h, true).as_deref(), Some("real"),
            "secure mode ignores unprefixed tossed cookie");
        assert_eq!(session_id(&h, false).as_deref(), Some("tossed"),
            "insecure mode reads only the unprefixed name");
        let mut h = HeaderMap::new();
        h.insert("cookie", HeaderValue::from_static("__Host-wt_session=a; __Host-wt_session=b"));
        assert_eq!(session_id(&h, true), None, "ambiguous duplicates fail closed");
        let mut h = HeaderMap::new();
        h.insert("cookie", HeaderValue::from_static("__Host-wt_session=a; __Host-wt_session=a"));
        assert_eq!(session_id(&h, true).as_deref(), Some("a"));
    }
    #[test]
    fn session_read_only_ingest_bearer_only() {
        use axum::http::Method;
        let st = state();
        let id = st.mint_session();
        let mut sess = HeaderMap::new();
        sess.insert("cookie", HeaderValue::from_str(&format!("__Host-wt_session={id}")).unwrap());
        assert_eq!(authorize(&st, &sess, &Method::GET, "/api/state"), Authz::SessionReadOnly);
        assert_eq!(authorize(&st, &sess, &Method::GET, "/events"), Authz::SessionReadOnly);
        assert_eq!(authorize(&st, &sess, &Method::HEAD, "/replay"), Authz::SessionReadOnly);
        assert_eq!(authorize(&st, &sess, &Method::POST, "/ingest"), Authz::ForbiddenSession,
            "stolen session cannot poison telemetry");
        assert_eq!(authorize(&st, &sess, &Method::POST, "/auth/session"), Authz::ForbiddenSession);
        assert_eq!(authorize(&st, &sess, &Method::PUT, "/api/state"), Authz::ForbiddenSession);
        assert_eq!(authorize(&st, &sess, &Method::POST, "/auth/logout"), Authz::SessionReadOnly,
            "session may revoke itself");
        let mut master = HeaderMap::new();
        master.insert("authorization", HeaderValue::from_static("Bearer master"));
        assert_eq!(authorize(&st, &master, &Method::POST, "/ingest"), Authz::Master);
        assert_eq!(authorize(&st, &HeaderMap::new(), &Method::POST, "/ingest"), Authz::Unauthorized);
        assert_eq!(authorize(&st, &HeaderMap::new(), &Method::GET, "/api/state"), Authz::Unauthorized);
    }
    #[test]
    fn bind_defaults_loopback_and_transport_warnings() {
        assert_eq!(parse_bind(None).unwrap().to_string(), "127.0.0.1:8791");
        assert_eq!(parse_bind(Some("0.0.0.0")).unwrap().to_string(), "0.0.0.0:8791");
        assert_eq!(parse_bind(Some("127.0.0.1:9999")).unwrap().port(), 9999);
        assert!(parse_bind(Some("not-an-ip")).is_err());
        assert_eq!(behind_tls_env(None), Ok(false));
        assert_eq!(behind_tls_env(Some("0")), Ok(false));
        assert_eq!(behind_tls_env(Some("1")), Ok(true));
        for bad in ["yes", "true", "false", "no", "2"] {
            assert!(behind_tls_env(Some(bad)).is_err(),
                "BEHIND_TLS={bad} must fail loud, not silently parse false");
        }
        let lan = parse_bind(Some("0.0.0.0")).unwrap();
        let w = transport_warnings(lan, true, false);
        assert!(w.iter().any(|x| x.contains("cleartext")), "{w:?}");
        assert!(w.iter().any(|x| x.contains("login will loop")), "{w:?}");
        let w = transport_warnings(lan, false, false);
        assert!(w.iter().any(|x| x.contains("no __Host- protection")), "{w:?}");
        let lo = parse_bind(None).unwrap();
        assert!(transport_warnings(lo, true, true).is_empty(), "loopback behind TLS proxy is the clean shape");
        assert!(transport_warnings(lo, true, false).is_empty());
        assert!(!transport_warnings(lan, true, true).is_empty(), "non-loopback bypasses proxy");
        // Wave7 gap: insecure cookie behind TLS warned about nothing.
        let w = transport_warnings(lo, false, true);
        assert!(w.iter().any(|x| x.contains("behind TLS proxy") && x.contains("no __Host- protection")),
            "insecure cookie behind TLS must warn: {w:?}");
        let w = transport_warnings(lan, false, true);
        assert!(w.iter().any(|x| x.contains("behind TLS proxy")), "{w:?}");
        assert!(w.iter().any(|x| x.contains("bypasses the TLS proxy")), "{w:?}");
        // Every insecure-cookie combo warns; only secure combos can be silent.
        for addr in [lo, lan] {
            for tls in [false, true] {
                assert!(!transport_warnings(addr, false, tls).is_empty(),
                    "insecure cookie must always warn: addr={addr} tls={tls}");
            }
        }
    }
}

#[cfg(test)]
mod nim296_tests {
    use super::*;
    fn ev(kind: &str, agent: Option<&str>, source: Option<&str>) -> EventIn {
        EventIn { source: source.map(|s| s.into()), kind: kind.into(),
            agent_id: agent.map(|s| s.into()), parent_agent_id: None, task_id: None,
            ts: None, prompt: None, prompt_completeness: None, payload: None }
    }
    fn tmpdb(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("nim296-wt-{tag}-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&p);
        p
    }
    #[test]
    fn c1_r078_wal_db_insert_and_projection() {
        let path = tmpdb("c1");
        let conn = open_db(&path).unwrap();
        let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0)).unwrap();
        assert_eq!(mode.to_lowercase(), "wal");
        let mut last = String::new();
        let stored = insert_event(&conn, &mut last, &ev("agent_created", Some("a1"), None), 1000).unwrap();
        assert_eq!(stored.source, "ingest");
        assert_eq!(stored.hash.len(), 64);
        project(&conn, &ev("agent_created", Some("a1"), None), "ingest", 1000).unwrap();
        let (registered, status): (i64, String) = conn.query_row(
            "SELECT registered, status FROM agents WHERE agent_id='a1'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!((registered, status.as_str()), (1, "created"));
        let _ = std::fs::remove_file(&path);
    }
    #[test]
    fn c2_r078_ledger_source_creates_no_agent_and_hash_chains() {
        let path = tmpdb("c2");
        let conn = open_db(&path).unwrap();
        let mut last = String::new();
        let e1 = insert_event(&conn, &mut last, &ev("agent_created", Some("ghost"), Some("ledger")), 1000).unwrap();
        project(&conn, &ev("agent_created", Some("ghost"), Some("ledger")), "ledger", 1000).unwrap();
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM agents", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 0, "ledger prose must not mint agents");
        last = e1.hash.clone();
        let e2 = insert_event(&conn, &mut last, &ev("task_started", Some("a2"), None), 2000).unwrap();
        assert_ne!(e1.hash, e2.hash);
        // Same event from genesis hashes differently than chained: chain binds order.
        let mut genesis = String::new();
        let e2g = insert_event(&conn, &mut genesis, &ev("task_started", Some("a2"), None), 2000).unwrap();
        assert_ne!(e2.hash, e2g.hash);
        let _ = std::fs::remove_file(&path);
    }
    #[test]
    fn c1_r079_projection_lifecycle_transitions() {
        // Row 79 claimed `agent_registry_projection`; actual symbol is
        // project() — lifecycle transitions are the real surface.
        let path = tmpdb("c1b");
        let conn = open_db(&path).unwrap();
        for (kind, want) in [("agent_created","created"),("task_started","running"),
                             ("task_blocked","blocked"),("task_completed","completed")] {
            project(&conn, &ev(kind, Some("a1"), None), "ingest", 1000).unwrap();
            let status: String = conn.query_row(
                "SELECT status FROM agents WHERE agent_id='a1'", [], |r| r.get(0)).unwrap();
            assert_eq!(status, want, "{kind}");
        }
        let _ = std::fs::remove_file(&path);
    }
    #[test]
    fn c2_r079_anonymous_and_empty_agent_create_no_row() {
        let path = tmpdb("c2b");
        let conn = open_db(&path).unwrap();
        project(&conn, &ev("agent_created", None, None), "ingest", 1000).unwrap();
        project(&conn, &ev("agent_created", Some(""), None), "ingest", 1000).unwrap();
        project(&conn, &ev("agent_created", Some("x"), Some("blog")), "blog", 1000).unwrap();
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM agents", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 0);
        let _ = std::fs::remove_file(&path);
    }
}
