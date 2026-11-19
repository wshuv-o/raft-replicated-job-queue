# Postmortem: the 3-node cluster changed leader every second after a node restart (snapshot storm)

**Date:** 2026-11-19, during development · **Severity if in production:** sev-2. Writes kept succeeding through client retries, but tail latency went over a second and there were 20+ elections in 13 s · **Status:** fixed · **Blameless:** the author wrote the compaction and the transport.

## Summary

The failover demo passed: nothing lost, nothing duplicated. But it reported a longest gap between successful enqueues of up to 1.6 s, three times the measured failover time. The node logs showed why: after the killed node came back, leadership changed every 0.5 to 1 s until the end of the run.

The cause was log compaction. A snapshot dropped every applied entry, so any follower even a few entries behind could only catch up from the whole snapshot. The leader re-sent that 626 KB snapshot on every heartbeat and every reply. The snapshots clogged the HTTP transport, heartbeats behind them timed out, followers stopped hearing from the leader, and they called elections. One 12 s run sent **5,324 snapshots**.

The simulator couldn't see this. Its messages have no size and its network no bandwidth, so a 626 KB message costs it the same as a heartbeat. The postmortem is about that blind spot as much as about the bug.

## Impact

No production impact. In the demo:
- **Correctness held** (0 lost, 0 duplicated, replicas converged), because clients retry with idempotency keys;
- **availability and latency didn't:** max enqueue latency of 1.2 to 1.6 s, and 10+ leader changes per run.

On a real network with real snapshot sizes (a queue with millions of retained jobs), this would turn every compaction into an outage. The `RaftqLeaderFlapping` alert would fire, but its listed likely causes didn't include this one.

## Detection

A number in the demo's own output that didn't add up. Three runs, all `PASS`:

| Run | New leader after kill | Longest gap between enqueues | Max enqueue latency |
|---|---|---|---|
| 1 | 512 ms | 1,221 ms | 1.23 s |
| 2 | 467 ms | 474 ms | 0.50 s |
| 3 | 334 ms | 1,589 ms | 1.62 s |

If failover takes 0.3 to 0.5 s, a 1.6 s gap means something else stalled writes. The node logs from one run:

```
17:58:14.77  n3 became leader in term 1
17:58:19.10  n1 became leader in term 2        <- the planned kill of n3
17:58:22.18  n3 listening ...                  <- n3 restarted
17:58:23.69  n1 stepped down in term 3
17:58:25.25  n3 became leader in term 7
17:58:28.02  n3 stepped down in term 8
17:58:28.34  n2 became leader in term 8
  ... every 0.5-1 s ...
17:58:36.09  n2 became leader in term 25
```

The other two runs reached terms 11 and 12 the same way. There was no flapping in the 4 s before the kill.

## Timeline

All on 2026-11-19 (local time; from the demo data directories).
- **17:57:40, 17:57:57, 17:58:14:** three demo runs start, all `PASS`; two show the long gap.
- **17:58 to 18:00:** the node logs show continuous step-downs after each restart. Each node has a 625,977-byte snapshot file.
- **18:00:22:** hypothesis: snapshots are being sent where entries should be. A demo run with a new `raftq_snapshots_sent_total` counter: **5,324 snapshots sent**, final term 20.
- **18:02:43, 18:02:59, 18:03:16:** the fix (below) and three new runs: 2 elections each (the initial one and the failover), final terms 2 to 6, 31 to 34 snapshots per run.

## Root cause

Three things combined:

1. **Compaction kept no tail.** `Compact(applied)` dropped every entry up to the applied index. Followers are almost always a few entries behind the leader. Any follower behind at the moment of compaction (every 1,000 entries, every 2 to 3 s at demo load) had `next ≤ snapshot index`. From then on the leader could only send it the full snapshot.
2. **The snapshot was re-sent on every send opportunity.** `sendAppend` sent the snapshot whenever entries weren't available: every heartbeat (50 ms) and every reply from the follower. A snapshot of a 4,000-job queue is about 626 KB on disk, and more in flight, since it's base64 inside JSON.
3. **The transport batched snapshots with heartbeats under a 500 ms timeout.** A POST carrying several snapshots plus heartbeats timed out, so the heartbeats in the same batch were lost too. A follower that hears nothing for 300 to 600 ms starts an election. There's no PreVote, so its higher term deposes a healthy leader. The new leader compacts, and the cycle repeats.

**Why the simulator missed it.** Every message in the simulator costs one event, whatever its size, and delivery delay doesn't depend on size. The simulator ran 32,000+ snapshots across 3,000 seeds and none of this showed. It checks safety (nothing lost, nothing linearizability-violating), and safety held here too. What broke was performance-dependent liveness, which the simulator doesn't model.

## Fix

- **Keep a tail.** New `raft.Config.CompactKeep`: compaction snapshots at the applied index but keeps that many entries before it in the log. The server keeps 1,000 (equal to `SnapshotEvery`). The simulator draws 0 to 30 per seed, so both the no-tail and tail paths are exercised. A follower a few entries behind now gets entries.
- **Throttle snapshots.** The leader sends a given follower a snapshot at most once per two heartbeat intervals (100 ms), not on every heartbeat and reply. `raft.Node.SnapshotsSent` counts them, exported as `raftq_snapshots_sent_total`.
- **Send snapshots alone.** The transport posts a snapshot separately, with a 5 s timeout and only the newest one if several are queued, so it can't starve the heartbeats batched with it.

## Tests that guard it

- `raft.TestCompactKeepAndSnapshotThrottle`:
  - with `CompactKeep=0`, a follower behind the snapshot gets exactly 1 snapshot over two heartbeat intervals (it was one per heartbeat and per reply);
  - with `CompactKeep=10`, a follower 5 entries behind gets 0 snapshots and catches up from the log.
- `sim.TestSimulator` now runs with a random `CompactKeep` per seed: 3,000 seeds pass.
- **The demo prints the snapshot count and final term**, so a regression shows in its output, not only in the logs. After the fix: final terms 2, 2 and 6; 31, 32 and 34 snapshots.

## What's still open

- **No PreVote.** A follower that misses heartbeats for any reason still deposes a healthy leader. With PreVote, it would first check that it could win, and the damage here would have been much smaller.
- **Slow failovers.** Two of the three post-fix runs needed several election rounds after the kill (final terms 5 and 6, failover about 1.7 s). I first wrote this off here as ordinary split votes. It wasn't: it was a separate bug in election-timer handling, found the same evening and fixed ([dev note](../dev-notes/slow-failover.md)).
- **The simulator still treats bandwidth as free.** Adding message sizes and a per-link bandwidth to its network model is the real fix for the blind spot. Not done.

## Lessons

- **"PASS" isn't the only output worth reading.** The correctness check passed. The latency and gap numbers next to it held the bug.
- **A simulator checks what it models.** This one models loss, delay, reordering, duplication, partitions and crashes. It doesn't model size, bandwidth or CPU, so it can't find bugs that live there. The 3-node demo on real sockets is a separate test for a reason.
- **Count the expensive operations.** One counter (`raftq_snapshots_sent_total`) turned a hypothesis into a fact in a single run.
