# raft-replicated-job-queue

**A replicated job queue for AI agent runs, on Raft written from scratch in Go. A deterministic simulator kills, partitions and duplicates messages to it across thousands of seeds, and catches each of 8 deliberately injected bugs from its seed.**

[governed-agents](https://github.com/wshuv-o/governed-agents) runs agents from a Postgres queue: workers claim runs with `FOR UPDATE SKIP LOCKED`, hold a lease, and dead-letter a run after 3 attempts. That queue is exactly as available as one Postgres primary. This repo is the same idea without the single primary. Three replicas agree on every enqueue, lease and ack through Raft, and any one of them can die without losing an acknowledged job.

The queue is the easy part. The point of the repo is the evidence that it's correct:
- **a simulator** that runs the real Raft and queue code against a network that drops, delays, duplicates and reorders messages, plus partitions and crashes that keep only what was fsync'd, all driven by one seed;
- **a linearizability checker** over every client's history;
- **queue invariants** checked against every replica's final state;
- **switchable bugs**, each caught by the checkers, with the seed that catches it;
- **on-call material**: a runbook, SLOs with burn-rate alerts, and postmortems of real bugs hit while building it.

It uses the standard library only: no Raft library, no Prometheus client, no dependencies.

```
producers / workers ──HTTP──► any node ──421 + leader_url──► leader
   X-Client-Id, X-Request-Seq        │
   (retry the same seq after a       │  Propose(command, stamped with the leader's clock)
    timeout or a leader change)      ▼
                              ┌──────────────── Raft (package raft) ────────────────┐
                              │ election: randomized 300-600 ms timeouts,           │
                              │   vote only for an up-to-date log, CheckQuorum     │
                              │ replication: AppendEntries with conflict hints,    │
                              │   commit only an entry of the current term (no-op) │
                              │ storage: fsync before any vote or ack leaves       │
                              │ snapshots: compact behind a retained tail          │
                              │ reads: ReadIndex (quorum heartbeat, no clocks)     │
                              └──────────────────────┬──────────────────────────────┘
                                                     │ committed entries, in order
                                                     ▼
                              queue state machine (package queue), on every replica:
                              enqueue · lease (visibility timeout) · ack · nack ·
                              max attempts → dead-letter · per-client dedupe table
```

## What it guarantees, and what checks it

| Guarantee | How | Checked by |
|---|---|---|
| **An acknowledged job is never lost**, through crashes, partitions and leader changes | Raft commit (majority fsync'd) before the client hears ok | Simulator: every acked job must be `acked` in every replica's final state, and every enqueued job present. Demo: verified after killing the leader |
| **Every operation is linearizable**: enqueue, lease, ack, nack, and reads of a job | Writes go through the log; reads use ReadIndex | `lincheck` (Wing & Gong with memoization, as in Porcupine) over every seed's full history, against a queue model written separately from the real one |
| **A retried request is applied once**, even after a leader change | `(client id, seq)` session table in the replicated state; a duplicate replays the stored result | Simulator: no request may create two jobs; job count must equal enqueue count. Demo: 0 duplicates |
| **A job is never leased to two workers at once** | Leases carry a token; ack and nack must present the current token before expiry | Simulator: for each job, a new lease never starts while the previous one is valid and unreleased |
| **Each job is acked successfully at most once** | Ack clears the token | Simulator: ok-acks per job ≤ 1 |
| **Election safety and state machine safety** (Raft §5) | Raft | Simulator: at most one leader per term; no two replicas apply different entries at the same index; a node told to overwrite a committed entry fails the run |
| **Only fsync'd state survives a crash** | Storage writes are buffered and synced before any message leaves; the file WAL checksums every record | Simulator's storage keeps a volatile and a durable copy, and a crash drops the volatile one. File storage: torn-tail and replay tests |
| **A seed replays exactly** | One seeded generator; no map iteration on paths that use it | `TestDeterminism` compares a digest of the full history and final state, for 20 seeds × every configuration |

## Measured

All on one laptop: Intel i7-10750H, 24 GB RAM, Windows 11 Pro, Go 1.27.4, `GOFLAGS=-p=1` (the machine was also running a long EEG-processing job).

**Tests.** `go test ./...`: 25 tests plus 8 pinned-bug subtests, all pass in 22 s wall time, including compilation.
- **Simulator, default 500 seeds:** 4.9 s, 52,440 client operations linearizability-checked, 7,577 s of simulated time, 3,692 crashes, 5,139 partitions, 3,260 terms with a leader.
- **Simulator, `RAFTQ_SEEDS=10000`:** 95 s, **1,049,070 operations checked**, 151,702 s (42 hours) simulated, 76,517 crashes, 108,022 partitions, 66,083 terms with a leader, 107,340 snapshots, 0 failures.
- **Race detector:** `go test -race ./...` with 30 seeds passes on Linux (Go 1.27.4 in WSL; Windows has no cgo toolchain here). 98 s.
- **Static checks:** `go vet`, staticcheck v0.8.2 and govulncheck v1.7.0 are clean. govulncheck flagged GO-2026-6859 (`net/http`) on Go 1.27.3; moving to 1.27.4 cleared it.

**Each simulated seed:**
- 3 or 5 nodes and 3 or 4 clients, 30 operations per client;
- 8 s of faults, then the network heals and all nodes restart;
- faults: drops 0 to 10%, duplicates 0 to 5%, 1 to 13 ms delays with 0 to 5% of messages delayed by another 50 to 400 ms (which reorders them);
- partitions that isolate the leader or split the cluster at random, and crashes and restarts, every 20 to 1,200 ms;
- snapshots every 8 to 60 entries, AppendEntries batches of 1 to 8 entries.

The largest clean seed in the 10,000-seed run used 17,381 events. A run fails as `message-storm` past 3,000,000 events or 200,000 queued, which a [postmortem](docs/postmortems/2026-11-19-bug-hunt-memory-runaway.md) explains.

**Failover (`raftq demo`).** Three OS processes on localhost, file storage with fsync, 4 producers and 4 workers, 12 s of load. The leader is killed with `TerminateProcess` at 4 s and restarted from its data directory 3 s later. Five runs:

| Run | New leader after kill | Longest gap between enqueues | Enqueue p50 / p99 / max | Enqueued / acked | Terms used | Snapshots sent |
|---|---|---|---|---|---|---|
| 1 | 450 ms | 458 ms | 8.1 / 37.8 / 515 ms | 4,425 / 2,182 | 2 | 36 |
| 2 | 348 ms | 350 ms | 11.7 / 41.6 / 377 ms | 3,164 / 1,562 | 2 | 26 |
| 3 | 343 ms | 367 ms | 8.8 / 34.0 / 408 ms | 3,962 / 1,959 | 2 | 28 |
| 4 | 358 ms | 372 ms | 16.0 / 39.1 / 425 ms | 2,832 / 1,405 | 2 | 16 |
| 5 | 514 ms | 554 ms | 15.2 / 37.0 / 612 ms | 2,918 / 1,440 | 3 | 16 |

Every run, verified afterwards with linearizable reads through the leader:
- **0 acknowledged jobs lost;**
- **0 enqueued jobs missing;**
- **0 duplicate jobs;**
- all three replicas, including the restarted one, converged to the same state hash.

"Longest gap" is the longest time between two successful enqueues anywhere in the run, which is the real write outage. Failover time is mostly the election timeout (300 to 600 ms), so it can only be cut by shortening that, at the cost of more spurious elections on a slow disk.

## The injected bugs, and what catching them looked like

Each bug is a switch: in `raft.Bugs`, `queue.Bugs`, or the simulator's request handling. `TestInjectedBugsAreCaught` replays each one's pinned seed and requires the same kind of failure. `go test ./sim/ -run TestHuntBugs` with `RAFTQ_HUNT=2000` re-finds them (2,000 seeds × 8 bugs took 171 s).

| Bug (switch) | What's wrong | Pinned seed | Caught by | Seeds that catch it | What the failure said |
|---|---|---|---|---|---|
| `VoteIgnoresLog` | Grants votes without the "candidate's log is at least as up-to-date" check (§5.4.1) | 1 | state machine safety | 1,439 / 2,000 | `n1 applied a different entry at index 12 (term 8) than another node did`. Most other catches (1,111) are a follower refusing with `told to overwrite committed entry`: a stale node won an election and tried to overwrite committed entries |
| `CommitPrevTerm` | Leader commits an earlier term's entry by counting replicas (Figure 8, §5.4.2) | 1,859 | state machine safety | 3 / 20,000 | `n5 applied a different entry at index 26 (term 19) than another node did` (5 nodes) |
| `CommitPrevTermNoNoop` | The same, and new leaders don't append a no-op | 1,006 | state machine safety | 5 / 2,000 safety, 187 / 2,000 in all | `n3 applied a different entry at index 26 (term 11)` |
| `SkipNoop` | New leaders don't append a no-op (safe, but…) | 7 | liveness | 194 / 2,000 | `clients did not finish within 60s of the network healing`: ReadIndex can't serve until the leader commits in its own term, and no write came |
| `FollowerReads` | Any node answers reads from its own state | 1 | linearizability | 663 / 2,000 | `not linearizable`: a client read `get(job=1) -> not found` from a lagging node after job 1 had been enqueued and leased |
| `StaleLeaderReads` | The leader answers reads without the ReadIndex quorum check | 6 | linearizability | 95 / 2,000 | `get(job=6) -> not found` from a node that believed it was leader (deposed, or not yet caught up), after another client's enqueue of job 6 had completed |
| `AckBeforeFsync` | Votes and acks are sent before the fsync; storage syncs on a 50 ms timer | 20 | committed entry overwritten | 91 / 2,000 | `node 2 told to overwrite committed entry 50 (term 19) with term 24`. 2 other seeds failed election safety: two leaders in one term, from a vote forgotten in a crash and cast again |
| `NoDedupe` | A retried request is applied again instead of replaying its result | 1 | queue invariant | 1,804 / 2,000 | `request (client 3, seq 1) created two jobs: 2 and 4`: a retry after a leader change double-enqueued |

**Two of these are hard to hit, and that's worth knowing.** `CommitPrevTerm` is the Raft paper's Figure 8 bug. With the no-op entry that every new leader appends, the window for it is one round trip. The leader has to count an old-term entry as committed, then lose leadership before its own no-op reaches a majority. It took 20,000 seeds to see it 3 times; the first was seed 1,859. Without the no-op (`CommitPrevTermNoNoop`), the window grows to the gap between client writes, and 5 of 2,000 seeds catch it as a safety failure (the rest of its 187 catches are the no-op-less liveness failure below). Turning off the no-op on its own (`SkipNoop`) is safe but breaks liveness: a new leader can't serve linearizable reads until a client happens to write, and the simulator's 60-second progress bound catches that.

## Design notes

**Why ReadIndex, not leader leases.** A lease read is served by a leader that believes no one else can be leader until its lease runs out. That belief rests on bounded clock drift and bounded pauses: a GC pause or a VM stall longer than the lease, and two nodes serve reads. ReadIndex makes no timing assumption. The leader records its commit index, confirms with one heartbeat round to a majority that it's still leader *after* the read arrived (each heartbeat carries a sequence number, so acks of older heartbeats don't count), and serves the read once that index is applied. It costs one round trip per batch of reads. The simulator delays messages by hundreds of milliseconds on purpose, so a timing-based scheme would be one of the first things it broke. `StaleLeaderReads` in the table above is what skipping the confirmation looks like.

**Time in a replicated state machine.** Lease expiry needs a clock, but replicas must agree exactly. So the leader stamps each command with its wall-clock time when proposing it. The state machine uses `max(previous, stamped)`, so time never runs backwards across a leader change, and replicas never read their own clocks. The linearizability model takes the applied time from the response and only requires it to be monotonic.

**Idempotency without unbounded memory.** Each client has one outstanding request and a sequence number. The state machine stores only the last sequence and result per client, so a retry gets the original answer. That's Raft dissertation §6.3. Retrying until a definite answer also means every operation in the simulator's history has a known outcome, which keeps the linearizability check simple and exact.

**One goroutine owns a replica.** The Raft node is a deterministic state machine with no goroutines or timers of its own, in the etcd style. The server's loop does Tick/Step/Propose, then fsync, then send, then apply. The simulator drives the same code from its event queue. Everything the simulator checks is the code that runs in the server; only the transport and the file storage differ.

**Compaction keeps a tail.** A snapshot is taken at the applied index, but the last `CompactKeep` entries stay in the log. Without the tail, every follower that was a few entries behind at compaction time needed the whole state machine, re-sent on every heartbeat. That caused [leader flapping in the demo](docs/postmortems/2026-11-19-snapshot-storm.md).

## Run it

```bash
go test ./...                                       # unit tests, 500 simulator seeds, pinned bug seeds
RAFTQ_SEEDS=10000 go test ./sim/ -run TestSimulator -v
RAFTQ_HUNT=2000 go test ./sim/ -run TestHuntBugs -v  # find the first seed that catches each bug
RAFTQ_DEBUG_SEED=42 RAFTQ_VERBOSE=1 go test ./sim/ -run TestDebugSeed -v   # replay one seed with a trace

make cluster                                        # 3 nodes on 127.0.0.1:7101-7103 until Ctrl-C
make demo                                           # load, kill the leader, verify, print numbers
go run ./cmd/raftq canary                           # black-box job-loss probe for the SLO
```

API (any node; non-leaders answer `421` with `leader_url`):

```bash
curl -XPOST localhost:7101/v1/jobs -H 'X-Client-Id: 7' -H 'X-Request-Seq: 1' -d '{"payload":"run agent 42","max_attempts":3}'
curl -XPOST localhost:7101/v1/lease -H 'X-Client-Id: 8' -H 'X-Request-Seq: 1' -d '{"worker":"w1","visibility_ms":30000}'
curl -XPOST localhost:7101/v1/jobs/1/ack -H 'X-Client-Id: 8' -H 'X-Request-Seq: 2' -d '{"token":1}'   # or /nack
curl localhost:7101/v1/jobs/1       # linearizable (ReadIndex)
curl localhost:7101/v1/stats        # counts by status, linearizable
curl localhost:7101/status          # this node's local view: role, term, commit/applied index, state hash
curl localhost:7101/metrics         # Prometheus text format
```

Metrics include:
- `raftq_term`, `raftq_is_leader`, `raftq_commit_index`, `raftq_applied_index`;
- `raftq_leader_changes_total`, `raftq_elections_started_total`;
- `raftq_queue_jobs{status}`, `raftq_queue_depth`, `raftq_oldest_pending_job_age_seconds`;
- `raftq_request_duration_seconds{op}` and `raftq_requests_total{op,code}`;
- `raftq_fsync_duration_seconds`, `raftq_snapshots_sent_total`, `raftq_transport_errors_total{peer}`;
- `raftq_unknown_sender_messages_total`, `raftq_wal_torn_tail_bytes`.

## On call

- [`docs/runbook.md`](docs/runbook.md): each alert, what it means, and the first commands to run.
- [`docs/slo.md`](docs/slo.md): SLIs and SLOs for enqueue latency and availability, and zero acknowledged-job loss (measured black-box by `raftq canary`), with multi-window burn-rate alerts.
- Postmortems of real bugs hit while building this:
  - [Split brain from a partial peer list](docs/postmortems/2026-11-19-partial-peer-list.md): a node configured with only itself elected itself leader. Caught on the first simulator run, by state machine safety.
  - [A 2.9 GB runaway that was really a leader hot loop](docs/postmortems/2026-11-19-bug-hunt-memory-runaway.md): the leader answered stale rejections by resending forever. Includes a wrong first diagnosis and a wrong first fix.
  - [Leader flapping after a restart (snapshot storm)](docs/postmortems/2026-11-19-snapshot-storm.md): 5,324 snapshots in one 12 s run. The simulator couldn't see it, because its messages have no size.
- Dev notes on two more:
  - [the simulator wasn't deterministic](docs/dev-notes/nondeterministic-seed.md) (Go map iteration);
  - [failover took up to 3.4 s](docs/dev-notes/slow-failover.md): refused votes reset the election timer.

## Limits

- **No membership changes.** The peer list is fixed at startup: no joint consensus, no single-server changes. Adding or replacing a node means stopping the cluster.
- **No PreVote.** A node that was partitioned comes back with a higher term and forces an election. CheckQuorum is in (an isolated leader steps down); PreVote isn't.
- **The simulator checks safety, not performance.** Messages have no size and the network no bandwidth. The snapshot storm and the slow failover were both invisible to it, and were found by the 3-node demo. Its liveness check is only "clients finish within 60 s of healing".
- **`CommitPrevTerm` is caught by 1 or 2 seeds in 20,000.** The checks can catch it, but the default 500-seed run doesn't find it from scratch: only the pinned seed catches it in CI.
- **The demo is one laptop, on localhost.** Failover and latency numbers on real networks and disks will differ. The SLO thresholds in `docs/slo.md` are a starting point, not a fleet baseline.
- **Clock-based leases.** Lease expiry uses the leader's wall clock, stamped into each command. A leader whose clock is far ahead could expire leases early. `max()` stops time from going backwards but not from jumping forwards.
- **Leader-only throughput.** Every write and linearizable read goes through the leader, and there's an fsync per loop iteration. The demo did 236 to 369 enqueues a second, plus about half as many leases and acks, which isn't a benchmark.
- **The state machine keeps every job forever**, including acked ones, and the session table never expires clients. Both grow without bound. A real deployment needs retention and session expiry, replicated as commands.
- **One queue, FIFO by id.** No priorities, delays, topics or per-tenant fairness. Workers must ack `canary:` payloads without running them.
- **A follower that lost acknowledged entries isn't repaired automatically.** The leader can't tell that from a stale reply. The node shows up as lagging, and the runbook says what to do.
- **File storage replay drops the retained tail.** After a restart, a node keeps only what follows its snapshot. That's correct, but a slow follower right after a restart may need a snapshot.
- **The SLO's canary probe exists, but the burn-rate rules haven't run against a real Prometheus.**

## License

MIT
