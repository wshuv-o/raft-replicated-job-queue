# Runbook

For whoever is on call for the queue. Each alert says what it means, how bad it is, and the first commands to run. The SLO alerts are defined in [slo.md](slo.md); the alerts here are cause-based.

Commands assume the local 3-node layout from `raftq cluster` (nodes 1 to 3 on `127.0.0.1:7101` to `7103`). Substitute your hosts.

## First five minutes, whatever fired

```bash
# Who leads, in which term, and how far each node has got
for p in 7101 7102 7103; do curl -s localhost:$p/status; echo; done
```

Read the output like this:
- **One node `"role":"leader"`, all in the same `term`, `commit_index` close together.** The cluster is healthy; look at the client side or at the disk.
- **No leader.** Go to [RaftqNoLeader](#raftqnoleader).
- **Terms differ a lot, or keep climbing.** Go to [RaftqLeaderFlapping](#raftqleaderflapping).
- **One node's `applied_index` far behind the others.** Go to [RaftqReplicaLagging](#raftqreplicalagging).
- **`state_hash` differs between nodes with the same `applied_index`.** The replicas have diverged. Treat it like [RaftqJobLost](#raftqjoblost): stop and escalate. Raft should make this impossible.

```bash
# The queue as the leader sees it (linearizable read)
curl -s localhost:7101/v1/stats      # follows no redirect; try each port, or read leader_url from the 421 body
# Recent leadership changes and fsync problems
grep -E "became leader|stepped down|fsync|snapshot" data/n*.log | tail -50
```

Things not to do while you investigate:
- **Don't delete or copy a node's data directory** to "fix" it. A node restored from an old copy can vote as if it had never seen newer entries: that's the stale-log election bug the simulator tests for, done by hand.
- **Don't start a replacement node with a different `-peers` list.** See [RaftqPeerListMismatch](#raftqpeerlistmismatch).
- **Don't restart all three nodes at once.** Restart one, wait until it's caught up (`applied_index` matches), then the next.

---

## RaftqJobLost

`increase(raftq_canary_lost_total[15m]) > 0`. **Page, sev-1.**

**Meaning.** The canary enqueued a job, the cluster said ok, and a minute later a linearizable read can't find it. The queue broke its one hard promise. The agent runs enqueued around that time may be gone too.

**First commands.**

```bash
grep LOST canary.log                                    # job id and enqueue time
for p in 7101 7102 7103; do curl -s localhost:$p/status; echo; done   # do state_hash values agree?
grep -E "became leader|stepped down|installed snapshot" data/n*.log    # leadership around the enqueue time
```

**What to do.**
1. Open an incident. Tell the teams that enqueue work that jobs submitted around the loss time may have to be resubmitted. Enqueues are idempotent per `(X-Client-Id, X-Request-Seq)`, so a resubmit with a new sequence number is safe if the job is really missing.
2. Freeze changes: no deploys, no restarts beyond what's needed to keep serving.
3. Preserve evidence: copy (don't move) every node's data directory and log.
4. Check the usual suspects, in order:
   - **A node restored from a backup or an old disk image.** Its `hardstate` file will have a lower term than the others.
   - **A disk or VM that acknowledges fsync without persisting.** Look for a node crash or host reboot just before the loss, then `raftq_wal_torn_tail_bytes > 0` on that node.
   - **A code change.** Run the simulator against the deployed commit: `RAFTQ_SEEDS=20000 go test ./sim/ -run TestSimulator`.

## RaftqNoLeader

`max(raftq_is_leader) == 0` for 30 s. **Page.**

**Meaning.** No node can win an election, so every write and every linearizable read fails. Usually fewer than 2 of the 3 nodes are up, or they can't reach each other.

**First commands.**

```bash
for p in 7101 7102 7103; do curl -s -m 1 localhost:$p/status || echo "node on $p down"; done
curl -s localhost:7101/metrics | grep raftq_transport_errors_total   # which peers this node can't reach
```

**What to do.**
- **A node is down.** Start it with its own data directory and the same `-peers` list. It rejoins and catches up from the leader's log or snapshot.
- **All nodes are up but none leads.** Check the network between them: the transport errors counter per peer shows who can't reach whom.
- **Terms climb fast with no winner (split votes).** Each election timeout is drawn from 300 to 600 ms. If fsync takes longer than that, nodes time out before they can answer votes. Check [RaftqFsyncSlow](#raftqfsyncslow).

## RaftqLeaderFlapping

`increase(raftq_leader_changes_total[10m]) > 3`. **Page if it's also burning the latency SLO; otherwise ticket.**

**Meaning.** Leadership keeps moving. Each change costs roughly 0.4 to 1.7 s without writes (measured in the demo), and in-flight requests come back `503 leadership_changed`. Clients retry them safely, but they wait.

**Likely causes**, most common first:
1. **Snapshots flooding the links.** If `rate(raftq_snapshots_sent_total[5m])` on the leader is more than a few per minute, followers are being sent the whole state machine instead of log entries, and heartbeats starve behind it. That's what happened in [this postmortem](postmortems/2026-11-19-snapshot-storm.md). Check that `CompactKeep` hasn't been set to 0, and how big the snapshot file in the data directory is.
2. **Slow fsync on the leader.** A leader stuck in fsync stops sending heartbeats, and the followers elect someone else. Check `raftq_fsync_duration_seconds`.
3. **CPU starvation.** The node's loop is starved. On a shared box, that's the neighbour.
4. **A node that keeps getting partitioned and rejoining.** There's no PreVote (see the README's Limits), so a node that was cut off returns with a higher term and forces an election.

**First commands.**

```bash
for p in 7101 7102 7103; do curl -s localhost:$p/metrics | grep -E "^raftq_(term|elections_started_total|leader_changes_total|snapshots_sent_total) "; done
curl -s localhost:7101/metrics | grep raftq_fsync_duration_seconds
```

A node whose `raftq_elections_started_total` climbs much faster than the others' is the one timing out: look at its disk and its network.

## RaftqReplicaLagging

`max(raftq_commit_index) - min(raftq_applied_index) > 1000` for 5 m. **Ticket.**

**Meaning.** One node is far behind. With 3 nodes, the cluster still has a quorum, but losing one more node now means no leader.

**What to do.**
- **The lagging node is reachable.** Check whether it's stuck in a snapshot loop: `grep "installed snapshot" data/nX.log` shows the same snapshot being installed over and over. That means the snapshot can't be sent within the transport's 5 s snapshot timeout. Check the size of the `snapshot` file and the link between the nodes.
- **It isn't reachable.** Go to [RaftqPeerUnreachable](#raftqpeerunreachable).
- **It's reachable, not installing snapshots, and its `last_index` never moves.** It may have lost entries it had already acknowledged: a disk that lied about fsync, or a data directory restored from a backup or VM snapshot. The leader deliberately doesn't auto-repair this ([postmortem](postmortems/2026-11-19-bug-hunt-memory-runaway.md)). Treat the node as untrustworthy: stop it, move its data directory aside, and restart it empty. It then rebuilds from the leader's snapshot. Before doing that, check `RaftqJobLost`: entries that counted its acknowledgement may not be on a majority any more.

## RaftqFsyncSlow

`histogram_quantile(0.99, sum by (le, instance) (rate(raftq_fsync_duration_seconds_bucket[5m]))) > 0.05`. **Ticket; page if leaders are flapping.**

**Meaning.** Making a batch durable takes over 50 ms at p99. Every write waits for the leader's fsync and a quorum's fsync, so enqueue latency follows.

**What to do.**
- Find the noisy neighbour on the disk (backups, log shipping, another database).
- **Don't turn off fsync to make this go away.** The simulator's `AckBeforeFsync` bug is exactly that change, and it loses committed jobs when a node crashes (see the README).

## RaftqPeerUnreachable

`rate(raftq_transport_errors_total[5m]) > 1` for 5 m, per `{instance, peer}`. **Ticket.**

**Meaning.** This node can't deliver Raft messages to that peer. If it's the leader, that peer is falling behind. If it's every node toward one peer, that peer is down or partitioned.

**First commands.**

```bash
curl -s -m 1 localhost:7102/status          # is the peer up at all?
```

Raft retransmits on its own, so there's nothing to replay once the link is back.

## RaftqPeerListMismatch

`increase(raftq_unknown_sender_messages_total[5m]) > 0`. **Page.**

**Meaning.** A node received Raft traffic from an id that isn't in its own `-peers` list. The nodes disagree about who is in the cluster. That's how split brain starts: a node that believes the cluster is smaller than it is can win elections with too few votes. This happened in development ([postmortem](postmortems/2026-11-19-partial-peer-list.md)). The node now drops such messages, which keeps it safe but out of date.

**What to do.**
1. Compare the `-peers` flag on every node's command line. They must be identical.
2. Fix the odd one out and restart it.
3. There's no membership change protocol (see Limits), so you can't add or remove a node live. To change the set of nodes, stop the cluster, change every node's `-peers`, and start again.

## RaftqWALTornTail

`raftq_wal_torn_tail_bytes > 0`. **Ticket.**

**Meaning.** On its last start, the node found a half-written record at the end of its write-ahead log and cut it off. That's expected after a crash or power loss in the middle of a write: the record was never fsync'd, so no one was told it was durable. If it happens without a crash, suspect the disk.

## RaftqBacklogGrowing

`raftq_oldest_pending_job_age_seconds > 300` for 10 m. **Ticket to the team that owns the workers.**

**Meaning.** Jobs wait more than five minutes before any worker leases them. The queue itself is fine; there aren't enough workers, or they're failing. A rise in `raftq_queue_jobs{status="dead"}` means jobs are failing their max attempts and moving to the dead-letter state.

```bash
curl -s localhost:7101/metrics | grep -E "raftq_queue_(jobs|depth)|raftq_requests_total\{op=\"(lease|ack|nack)\""
```
