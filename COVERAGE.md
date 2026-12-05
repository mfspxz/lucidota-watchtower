# WATCHTOWER — COVERAGE & MEASURED ACCEPTANCE

Measured 2026-11-29/30 (CST) against the live service. Nothing in this file is
aspirational: every number below was read off the running system or the journal.
Design: [Figma file](https://www.figma.com/design/wq8qzFPEtWVQASsMOjl24r) —
"The Cute City Shitty Today! — Watchtower Newspaper" (desktop broadsheet +
phone pages 1 / 2 / 3–6, OG Cute City tokens from the live site's stylesheet:
paper `#f6f3ec`, ink `#1c1a16`, accent `#a83a18`, ui-serif/Georgia display).

## Service state at measurement

- URL: **http://127.0.0.1:8791/** (binds 0.0.0.0:8791; token auth on all data endpoints)
- systemd: `watchtower.service` — **active, enabled**, `Restart=always`, `RestartSec=2`
- Journal: **30,281 events**, ids **1..30281, sequence gaps = 0**, sha256 hash-chained
- Agents observed: **6,905** · fully instrumented: **1** · **coverage 0.0145%** (see gaps — the number is honest, not flattering)

## Event types captured, per source

| Source | Mechanism | Kinds captured | Prompt completeness |
|---|---|---|---|
| `POST /ingest` | HTTP, store-before-ack | `agent_created`, `task_assigned`, `instruction`, `task_started`, `task_completed`, `task_blocked`, `task_reassigned`, `agent_terminated`, `model_request`, `model_response`, `tool_call`, `tool_result`, `command`, `test_result`, `verification`, `token_usage`, `cost`, `file_modified`, `git_commit`, `error`, `retry`, `cancelled` (open vocabulary) | **FULL** — whole text stored, no cap; verified verbatim (2,644-char prompt round-tripped byte-identical) |
| Ledger `~/ledger/ledger-*.jsonl` | inotify tail, read-only | `ledger_entry` (23,162 backfilled) | n/a — ledger entries are evidence records, not agent prompts |
| Blog `BLOG.md` | inotify tail, read-only | `blog_entry` (19 backfill blocks + **2 live appends observed during the run**) | n/a |
| Console `~/workspace/agents/*/exec-logs/*.log` (all agent dirs: 4,067 watched; checkpoint set is a subset) | inotify tail, read-only | `console_line` (418 backfill tails, last 32 KB per file; 22 live events in window) | **MISSING** — exec logs contain command output, not prompts |
| Reconciliation (agents-dir scan at boot) | one-time read per boot | `agent_observed` (6,666) | **MISSING** — platform exposes no prompt artifact for these executions; their `*-context-*.txt` files are conversation-context dumps, **not** task prompts, and are never presented as prompts |
| Watchtower internal | — | `alarm` (recording failure / queue-full backpressure) | n/a |

## What is NOT captured, and why (named gaps, never silently absent)

1. **Platform-internal agent lifecycles (6,904 of 6,905 observed agents).**
   Muse's own subagent spawns happen above the VM; no hook inside the guest
   can see creation/prompt/termination. They are observed only as disk
   artifacts (agent dirs, exec logs) and enter as `agent_observed` —
   rendered **UNINSTRUMENTED**, never as live events, never with invented
   states or prompts. Coverage stays <100% until producers (or a platform
   bridge) push lifecycle events to `/ingest`. This is the dominant gap and
   it is a platform boundary, not a Watchtower defect.
2. **Console source: checkpoint subset dormant, live capture PROVEN.**
   The terminal-audit collector that writes `checkpoint.json` was stopped by
   the operator's Nov 29 kill-all-jobs order (newest checkpoint-tracked log
   ~13.8 h old at first measurement) — but the platform writes exec-logs for
   active agents independently of that collector, and those flow live:
   **22 live `console_line` events from 2 agents** were captured in the
   measurement window after a new-file handling fix (one-shot logs —
   write-once, close — are now read from offset 0 on first sight instead of
   being skipped at EOF). The watch set was then extended beyond the
   checkpoint's 441 dirs to **every agent exec-logs dir (4,067 dirs watched,
   6,903 agent dirs tracked)**, and agent dirs created after boot are
   incorporated live (watch + roster) via an agents-root watch. Writing is
   bursty — silence between agent commands is the source's nature, not a
   tailer failure.
3. **Ledger live-append is armed but unexercised:** `ledger-0001.jsonl` has
   not been appended since 2026-11-29 15:43 UTC (predates boot), so 0 live
   ledger events were observed. The mechanism is identical to the blog tail,
   which was observed live (2 appends). No ledger append was fabricated to
   "prove" it — the ledger is read-only evidence.
4. **Per-agent tool-output files** (`~/workspace/agents/*/tool-output/`) are
   an adjacent, uninstrumented source: named here, not tailed (outside the
   brief's source set).
5. **Token/cost counters read 0 for estate traffic** because no producer
   emits `token_usage`/`cost` events yet. The counters are real (the
   acceptance lane's events moved them); absent data shows as 0/UNKNOWN,
   never invented.
6. **Public exposure `watchtower.cutecity.cc` is BLOCKED:** the Cloudflare
   connector is disconnected (operator-side). Local deployment + token auth
   is live; the tunnel is the named blocker. No attempt was made to route
   around it.
7. **Host-reboot recovery: NOT executed from this lane.** Rebooting the
   shared host would have terminated all other operator work mid-flight.
   Evidence instead: unit is `enabled` (`multi-user.target.wants` symlink
   present), `Restart=always` proven by kill test (below), journal on
   persistent disk, replay-from-cursor proven. Boot recovery is therefore
   **expected but UNMEASURED** — recorded as a recovery gap, not papered over.
8. **Display bounds (journal itself is complete):** `/api/state` returns the
   400 most-recent agents and 300 named gaps per response; totals are exact.
   Full history is always available via `/replay` and `/api/agents/{id}/events`.
9. **First build attempt failed** under the 3 GB `systemd-run` scope during
   parallel dependency compilation (rustc killed); the incremental unscoped
   rebuild succeeded. Noted because build conditions are part of the record.

## §8 proof run — measured results (acceptance.py, live service)

| # | Check | Result |
|---|---|---|
| 1 | Synthetic lifecycle create→assign→instruction→command→test→tokens→verify→complete, watched on SSE | **PASS** — 8/8 events arrived; **end-to-end latency p95 = 23.0 ms, mean 17.8 ms, max 23.0 ms** (target <250 ms). Samples: 23.0, 22.6, 20.1, 13.0, 15.7, 13.9, 14.2, 19.7 ms |
| 2 | Disconnect → 3 events posted while away → reconnect with Last-Event-ID | **PASS** — all 3 replayed, **0 duplicates** |
| 3 | `kill -9` the service process | **PASS** — systemd restarted it in **2.1 s**; journal intact (max id preserved); post-restart ingest + stream resumed |
| 4 | Event for an unregistered agent | **PASS** — appears in coverage gaps as unregistered, with reason text; full-prompt round-trip for the registered lane also PASS |
| 5 | Ledger/blog/console flow from real files | **PASS** — blog live (2 appends), console live (22 events from 2 agents post-fix; 418 backfill tails; checkpoint subset dormant per gap #2), ledger backfill (23,162) + tail armed, no appends in window (gap #3) |
| 6 | Journal sequence integrity | **PASS** — 30,281 events, ids contiguous, **0 gaps** |
| 7 | Auth | **PASS** — `/api/state` without token → 401; with token → 200. Prompt text is never served unauthenticated |
| 8 | DISCONNECTED rendering | **PASS by mechanism + endpoint proof** — service stopped → `/events` connection refused (the exact EventSource error path that raises the DISCONNECTED banner + per-section STALE chips in the page; JS syntax-checked). A human eyeball on the rendered banner was not possible from this subagent (no browser control) — stated plainly |

## Ratified design requirements — verification

| Requirement | Status |
|---|---|
| Newspaper never compromises observability | Panes are append-only DOM streams; no decoration gates data |
| Cards expand beyond 16 automatically | Roster is a stream projection — 6,905 agents in the projection; UI chunks dynamically (4/page phone, grid desktop). No fixed slot count exists in code |
| Prompts verbatim, untruncated | Verified byte-identical round-trip; preview-only sources are labelled gaps, never dressed as full |
| Reading position preserved | Panes append only when pinned to bottom, else a "↓ new" chip; agent re-renders preserve scroll + expanded cards. Implemented + code-verified; not browser-automated (no browser control in this lane) |
| STALE on disconnect | DISCONNECTED banner + STALE chips driven by EventSource open/error — real signals only |
| Historical editions replayable | `/replay?from&to` verified: range 100–104 returned exactly ids 101–104 semantics (id > from, ≤ to); no-`from` returns latest N |
| Same canonical stream, desktop + mobile | One `EventSource('/events…')`; layout is CSS-only |
| Every indicator driven by a real signal | Stream dot ← EventSource state; coverage/counters ← journal aggregates; latency ← writer-side ingest→emit histogram; queue ← channel depth; alarms ← writer alarm log. No decorative lights |

## Self-metering (the meter meters itself)

- Writer-side ingest→stream latency histogram in `/api/state`
  (`watchtower_self.latency_ingest_to_stream_ms`) — per-process-lifetime;
  the post-kill-restart sample set was young at measurement (n=1, 74 ms,
  recorded during restart reconciliation under host load ~7.3). The
  acceptance end-to-end p95 (23 ms) is the headline figure.
- Queue: capacity 4,096, high-water 1 during acceptance, **0 dropped**.
- Footprint at measurement: **RSS ≈ 16 MB**, CPU ≈ 14 s cumulative over the
  first ~10 min (dominated by the one-time 30k-event backfill).
- Durability: SQLite WAL + `synchronous=FULL`, group-commit batching
  (≤256 events/transaction; acks only after commit; a failed batch re-drives
  every job individually — one bad event cannot take its neighbours down).
  Found by measurement: per-event fsync starved ingest behind live console
  traffic (30 s ack timeout); group commit fixed it (p95 23 ms after).

## Permanence

systemd supervision only — no cron, no hook, no agent-keeper. If Muse stops,
Watchtower continues: it reads files and sockets, not agent goodwill. If the
browser disconnects, recording continues; if the process dies, supervision
restarts it and replay resumes from the journal; if the stream is down, the
page says DISCONNECTED — falsely LIVE is a named defect class.

## §8 re-verification — 2026-12-01 (this side chat, estate-completion order)

Service found DOWN: the systemd unit had been lost in a VM replacement (unit
not found; journal intact on disk, last write 2026-11-30 05:39, WAL 8.3 MB).
Unit reinstalled from the tree copy, daemon-reload, enabled, started
2026-12-01 23:12 UTC. Health OK; tailers live (7,256 agent dirs tracked).

Three consecutive acceptance.py runs against the live service:

| Run | Condition | p95 | Max | t2 reconnect | t3 kill -9 restart | t5 sequence |
|---|---|---|---|---|---|---|
| 1 | first start after restore (initial reconciliation + WAL recovery in flight) | 8,750.7 ms — FAIL vs 250 ms target, driven by ONE first-event sample (agent_created, 8,750.7 ms); other 7 samples 24.8–54.7 ms | 8,750.7 ms | PASS, 0 dupes | PASS, 3.4 s, journal intact | PASS, 0 gaps |
| 2 | warm | **65.5 ms PASS** | 65.5 ms | PASS, 0 dupes | PASS, 3.1 s, journal intact | PASS, 0 gaps (30,688 events) |
| 3 | immediately after `systemctl restart` (cold) | **184.8 ms PASS** | 184.8 ms | PASS | PASS, 3.8 s, journal intact | PASS, 0 gaps (30,701 events) |

Verdict: §8 gate MET in steady state and on cold restart (runs 2–3, every
sample < 250 ms). Run 1's single 8.75 s first-event sample is recorded, not
hidden: it coincided with first-start reconciliation/WAL recovery and did
not reproduce on a plain restart. Cause attribution beyond that is UNKNOWN.
Host-reboot recovery remains UNMEASURED (gap #7 unchanged — rebooting the
shared host terminates all other operator work; unit is enabled and the
journal is on persistent disk).
