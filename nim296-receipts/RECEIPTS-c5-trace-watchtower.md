# C5 TRACE integration receipt — watchtower (2 slots, 2026-12-24)

No NIM fired. Source: nim-third-1000 quarantine/results.jsonl usable TRACE, mapped to C5
slots by ledger source_job; binding re-verified per slot by job id across ledger, calls.csv,
binding-manifest (staged sha recomputed), staged prompt Job ID + Registry identity
(row/registry_id/owner), and content job_id/registry_id — see probe. Adjudication vs full
local source (transport/production anchor + source-mechanism anchor per slot); excerpt-bound
CUSTODY_BLOCKED resolved where full source exists. Cargo deferred: MemAvailable <800MB
build floor at probe time; python probe is the test artifact for this lane.

Probe: `nim296-receipts/probe_c5_trace_watchtower.py --self-test` (negative controls: permuted row, bogus anchor).

| slot | job | adjudication | status | blocker/residual |
|---|---|---|---|---|
| C5-R078 | LUC-NIM-1000-0073 | PROVEN | integrated | journal_mode |
| C5-R079 | LUC-NIM-1000-0074 | DISPROVEN | integrated | fn project |

Totals: {'integrated': 2} adjudication {'PROVEN': 1, 'DISPROVEN': 1}.
