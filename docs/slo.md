# SLOs

What this queue promises the agents and services that put work on it, how each promise is measured, and when someone gets paged.

The users are producers (an API enqueueing an agent run) and workers (processes that lease runs, do them, and ack). They care about three things:
- an enqueue is answered quickly;
- an enqueue is answered at all;
- **a job the queue acknowledged is never lost.**

The first two are ordinary SLOs with an error budget. The third is not a budget: the target is zero, and one occurrence is an incident.

## SLIs

All server-side SLIs come from `GET /metrics` on every node. Only the leader answers writes, so summing over all nodes counts each request once. Redirects (`code="not_leader"`, HTTP 421) are left out: the client re-sends them to the leader at once, and the re-sent request is counted.

| SLI | Good events / valid events | Source |
|---|---|---|
| **Enqueue latency** | enqueues answered within 250 ms / all answered enqueues | `raftq_request_duration_seconds{op="enqueue"}`; bucket `le="0.25"` over `_count` |
| **Enqueue availability** | enqueues with a definite answer (`code="ok"`) / all enqueues except redirects | `raftq_requests_total{op="enqueue"}` |
| **Job loss** | canary jobs found on read-back / canary jobs the cluster acknowledged | `raftq_canary_lost_total`, `raftq_canary_verified_total` from `raftq canary` |

Notes on the definitions:
- **Latency counts timeouts.** A request that hits the 5 s server timeout is observed as 5 s, so it's a bad event, not a missing one.
- **`code="retry"` is bad for availability.** It means the leader stepped down with the request in flight. The client can safely retry (same `X-Request-Seq`), but the user waited for nothing.
- **Job loss is measured black-box.** The server can't see its own lost writes: a replica that lost a committed entry doesn't know it. So `raftq canary` enqueues a marked job every 5 s and reads it back with a linearizable read after a minute. This catches loss from any cause: a Raft bug, a disk that lies about fsync, an operator restoring the wrong data directory.
- **Job loss in tests.** The simulator checks the same property on every seed: every job a client saw acked must be `acked` in every replica's final state (see the README).

## Objectives

| SLO | Target | Window | Error budget |
|---|---|---|---|
| Enqueue latency | 99.5% of enqueues under 250 ms | 28 days | 0.5% of enqueues |
| Enqueue availability | 99.9% of enqueues get a definite answer | 28 days | 0.1% of enqueues |
| Job loss | **0 acknowledged jobs lost** | always | none |

Why these numbers:
- **250 ms.** The 3-node demo on one laptop (`raftq demo`, local disk) measured enqueue p99 of 34 to 42 ms across five runs, each with a leader killed mid-run. Those p99s include the failover. The slowest single enqueue in those runs, waiting out the election, was 612 ms. 250 ms leaves several times the p99 as headroom for a slower disk. A real deployment should re-derive the threshold from its own disk's fsync latency.
- **0.5% budget for latency.** Each leader failover makes enqueues slow for about the election time (0.35 to 0.55 s in the demo). At steady load, one failover a day costs well under 0.5% of a day's enqueues. A budget that a single routine failover would blow would page on routine events.
- **No budget for job loss.** A lost acknowledged job is a correctness failure, not a degradation. "We lose 0.001% of agent runs" isn't a promise anyone can build on.

## Alerts

Multi-window, multi-burn-rate alerts (the Google SRE Workbook, chapter 5). A burn rate of 1 spends the budget exactly over the window. Each alert needs both its long and short window over the threshold: the long window shows the burn is real, the short one shows it's still happening.

Recording rules:

```yaml
groups:
- name: raftq-sli
  rules:
  - record: raftq:enqueue_slow:ratio_rate5m
    expr: |
      1 - sum(rate(raftq_request_duration_seconds_bucket{op="enqueue",le="0.25"}[5m]))
        / sum(rate(raftq_request_duration_seconds_count{op="enqueue"}[5m]))
  - record: raftq:enqueue_failed:ratio_rate5m
    expr: |
      sum(rate(raftq_requests_total{op="enqueue",code!~"ok|not_leader"}[5m]))
        / sum(rate(raftq_requests_total{op="enqueue",code!="not_leader"}[5m]))
  # ...the same two rules for 30m, 1h, 6h and 3d windows (rate(...[30m]) etc.)
```

| Alert | Condition | Severity | What it means |
|---|---|---|---|
| `RaftqEnqueueLatencyBudgetBurnFast` | slow ratio > 14.4 × 0.005 over 1h **and** 5m | page | 2% of the month's latency budget gone in an hour |
| `RaftqEnqueueLatencyBudgetBurnSlow` | slow ratio > 6 × 0.005 over 6h **and** 30m | page | 5% gone in six hours |
| `RaftqEnqueueLatencyBudgetBurnTicket` | slow ratio > 1 × 0.005 over 3d **and** 6h | ticket | on course to miss the SLO |
| `RaftqEnqueueAvailabilityBurnFast` | failed ratio > 14.4 × 0.001 over 1h **and** 5m | page | |
| `RaftqEnqueueAvailabilityBurnSlow` | failed ratio > 6 × 0.001 over 6h **and** 30m | page | |
| `RaftqJobLost` | `increase(raftq_canary_lost_total[15m]) > 0` | page, sev-1 | an acknowledged job is gone; start an incident |
| `RaftqCanaryBlind` | `increase(raftq_canary_verified_total[15m]) == 0` | ticket | the job-loss SLI isn't being measured |

Example for the fast latency burn:

```yaml
- alert: RaftqEnqueueLatencyBudgetBurnFast
  expr: |
    raftq:enqueue_slow:ratio_rate1h > (14.4 * 0.005)
    and
    raftq:enqueue_slow:ratio_rate5m > (14.4 * 0.005)
  labels: {severity: page}
  annotations:
    summary: "Enqueue p99.5 latency burning budget 14x"
    runbook: "docs/runbook.md#raftqenqueuelatencybudgetburnfast"
```

The cause-based alerts (no leader, flapping leader, slow fsync, peer-list mismatch, and so on) are in the [runbook](runbook.md). They fire before users notice and point at the component. The SLO alerts above fire on what users notice, whatever the cause.

## What isn't covered

- **Lease and ack latency.** These are measured (`op="lease"`, `op="ack"`) but have no SLO yet. Workers poll, and a slow lease mostly costs throughput, not user-visible latency.
- **Queue wait time** (enqueue to lease) depends on how many workers there are, not on this service. It has a cause alert (`RaftqBacklogGrowing`) but no SLO.
- **The SLO numbers come from one laptop.** They're a starting point to re-measure on real hardware, not a measured fleet baseline.
