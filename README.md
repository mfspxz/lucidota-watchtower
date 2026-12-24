# OPERATION WATCHTOWER — The Cute City Shitty Today!

Permanent live-telemetry infrastructure for the Cute City estate. The newspaper
(**The Cute City Shitty Today!**) is the presentation layer; Watchtower is the
infrastructure underneath it: event-driven ingest → durable SQLite WAL journal →
SSE → browser. **Zero inference in the telemetry path. No cron. No polling. No
agent babysitting agents.**

- Local URL: http://127.0.0.1:8791/ (auth token required for all data endpoints)
- Service: `watchtower.service` (systemd, `Restart=always`, enabled at boot)
- Design: [Figma — The Cute City Shitty Today! — Watchtower Newspaper](https://www.figma.com/design/wq8qzFPEtWVQASsMOjl24r)
  (desktop unfolded broadsheet + phone pages 1 / 2 / 3–6, OG Cute City tokens:
  paper `#f6f3ec`, ink `#1c1a16`, accent `#a83a18`, Georgia/ui-serif display)
- Coverage & measured acceptance results: [COVERAGE.md](COVERAGE.md)

## Architecture

```
process → execution hook → durable journal → SSE → browser state → component
```

Event sources (all READ-ONLY on the estate's records):

| Source | Mechanism | Events |
|---|---|---|
| `POST /ingest` | instrumented boundary (HTTP) | any pushed kind: `agent_created`, `task_assigned`, `instruction`, `model_request`, `model_response`, `tool_call`, `tool_result`, `command`, `test_result`, `verification`, `token_usage`, `cost`, `file_modified`, `git_commit`, `error`, `retry`, `cancelled`, `task_started`, `task_completed`, `task_blocked`, `task_reassigned`, `agent_terminated` |
| Ledger `~/ledger/ledger-*.jsonl` | inotify tail | `ledger_entry` |
| Blog `~/workspace/OPERATION-LOUISIANA/BLOG.md` | inotify tail | `blog_entry` |
| Console `~/workspace/agents/*/exec-logs/*.log` (set from `~/workspace/terminal-audit-state/checkpoint.json`) | inotify tail | `console_line` |
| Reconciliation (startup scan of `~/workspace/agents/`) | one-time read per boot | `agent_observed` — marks platform-internal executions as **UNINSTRUMENTED gaps**, never as live events |
| Watchtower itself | internal | `alarm` (recording failure / backpressure — surfaced, never silent) |

Every event is inserted into SQLite (WAL, `synchronous=FULL`) and hash-chained
(`sha256(prev_hash ‖ canonical_json)`) **before** the ingest caller is
acknowledged and before SSE broadcast. SSE reconnects replay from
`Last-Event-ID` out of the journal; a lagged subscriber recovers its gap from
the journal too — zero missed events by construction.

## Event schema (JSON)

```json
{
  "source": "ingest | ledger | blog | console | reconciliation | watchtower",
  "kind": "agent_created",
  "agent_id": "lane-reattack-01",
  "parent_agent_id": "muse-main",
  "task_id": "order-004-battery",
  "ts": "2026-11-29T23:20:00-06:00",
  "prompt": "FULL original prompt text — no length cap, stored whole",
  "prompt_completeness": "full | preview-only",
  "payload": { "any": "producer-defined structured data" }
}
```

Stored events add: `id` (monotonic), `received_ms`, `emitted_ms`, `hash`.
Prompt rules (binding): `agent_created` / `task_assigned` carry the **full**
prompt; where a source only exposes a preview, the event must say
`prompt_completeness: "preview-only"` and the UI labels it a telemetry gap —
a preview is never presented as the full prompt.

Counter conventions: `test_result` payload `{passed: bool}` or
`{passed_count: n, failed_count: m}`; `verification` payload `{verdict: "..."}`;
`token_usage` payload `{tokens|total_tokens|input_tokens+output_tokens, cost_usd?}`;
`cost` payload `{cost_usd: n}`.

## Endpoints

| Route | Auth | Purpose |
|---|---|---|
| `GET /` | no (shell only — contains no data) | the newspaper |
| `GET /health` | no | liveness |
| `GET /events?last_id=N` | yes | SSE stream; honours `Last-Event-ID` |
| `POST /ingest` | Bearer master only (session cookie is read-only, 403) | single event or array; 200 only after durable commit; 503 on backpressure (alarm emitted) |
| `GET /replay?from&to&limit&agent_id&kind` | yes | historical editions; no `from` ⇒ latest `limit` events |
| `GET /api/state` | yes | snapshot: agents (projection), coverage + named gaps, counters, self-metering (latency histogram, queue, CPU/RSS), host resources |
| `GET /api/agents/{id}/events` | yes | one agent's full event history (prompts & instructions verbatim) |

Auth: `Authorization: Bearer <token>` = full access incl. `POST /ingest`.
Browser login mints an opaque, server-side, expiring/revocable session in an
HttpOnly `__Host-wt_session` cookie (Secure, Path=/, no Domain) that is
**read-only** (GET/HEAD + logout); it cannot ingest or mint sessions.
Query tokens and master-token cookies are refused. Token: env
`WATCHTOWER_TOKEN` or generated once into `data/token` (mode 0600).

Transport honesty: the listener is plain HTTP and never terminates TLS.
It binds loopback by default (`WATCHTOWER_BIND` overrides, IP or IP:port).
For HTTPS, terminate TLS at a proxy in front, keep the bind on loopback,
and set `WATCHTOWER_BEHIND_TLS=1`. Binding non-loopback without TLS exposes
the Bearer token in cleartext and, with the Secure cookie, browser login
loops on LAN addresses; `WATCHTOWER_COOKIE_SECURE=0` is the explicit
plain-HTTP opt-out (unprefixed cookie, no `__Host-` protection, loud
startup warning). Public exposure (`watchtower.cutecity.cc`) is blocked
on the Cloudflare connector — see COVERAGE.md.

## Operations

```sh
systemctl status watchtower        # supervision: systemd only
journalctl -u watchtower -f        # service log
sqlite3 data/watchtower.sqlite 'SELECT COUNT(*) FROM events;'
```

The roster is a **projection of the event stream** — new agents appear
automatically as their events arrive; no list is maintained by hand or by any
agent. If the browser disconnects, recording continues. If the process dies,
systemd restarts it and replay resumes from the journal. If the stream is
down, the page says **DISCONNECTED** — falsely LIVE is a named defect class.
