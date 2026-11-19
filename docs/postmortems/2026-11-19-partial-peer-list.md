# Postmortem: a node that believed it was alone elected itself leader (split brain)

**Date:** 2026-11-19, during development · **Severity if in production:** sev-1 (acknowledged writes lost) · **Status:** fixed · **Blameless:** the author wrote both the bug and this document.

## Summary

The first run of the simulator failed on seed 2. A node elected itself leader of term 2 without receiving a single vote, while the real leader of term 1 was still serving. The two leaders wrote different entries at the same log index. The cause: the node had been started with a peer list containing only itself, so its quorum was 1. Raft did exactly what its configuration told it to.

## Impact

No production impact: this was caught in the simulator before anything ran outside it. In production, the same mistake (a node started with an incomplete `-peers` list) would have caused split brain. Two leaders accept writes, and the writes of one of them are later thrown away, after clients were told they had succeeded.

## Detection

The state machine safety check in the simulator. Every replica records a digest of each log entry it applies; two different digests at the same index fail the run. The message:

```
seed 2: FAIL state-machine-safety nodes=3 ops=15 events=800 sim=1.1s crashes=0 partitions=1 terms=2
t=1114ms: n1 applied a different entry at index 11 (term 2) than another node did
```

The trace (simulated time, ms):

```
   193 n3 LEADER term 1 (last 1 commit 0)
   900 PARTITION [0 1 1]                      n1 cut off from n2 and n3
  1114 n1 LEADER term 2 (last 11 commit 11)   no vote messages exchanged
  1114 FAIL n1 applied a different entry at index 11 (term 2) than another node did
```

What gave it away: n1 became leader and committed its own no-op in the same instant, with no `Vote` or `VoteResp` messages in the verbose trace. Only a node with a quorum of 1 can do that.

## Timeline

All on 2026-11-19; the order is exact, wall-clock times weren't recorded.

1. The Raft core, queue state machine, checker and simulator were written, and `go vet` passed.
2. The first run of `TestSimulator` (`RAFTQ_SEEDS=20`) failed on seed 2, after 1.1 s of simulated time.
3. The verbose trace (`RAFTQ_DEBUG_SEED=2 RAFTQ_VERBOSE=1`) showed n1 winning without votes.
4. Reading `sim.start` found the cause in a few minutes.
5. The fix and two guards went in; 3,000 seeds then passed.

## Root cause

`sim.setup` created and started the nodes in one loop:

```go
for i := 1; i <= o.Nodes; i++ {
    n := &node{id: i, store: raft.NewMemStorage()}
    s.nodes = append(s.nodes, n)
    s.start(n)            // start() builds Peers from len(s.nodes)
}
```

`start` derived each node's peer list from the nodes created *so far*. So n1 got `Peers=[1]`, n2 got `[1,2]` and n3 got `[1,2,3]`. With `Peers=[1]`, n1's quorum was 1: any election it started, it won.

It stayed hidden for the first 900 ms because n3 happened to time out first and win term 1. n1 then took n3's AppendEntries and behaved like a healthy follower, **even though n3 wasn't in n1's configuration**. Only when the partition cut n1 off did it time out, start its own election, and win it alone.

There were two separate problems:
1. **The wrong peer list.** A simulator bug, but the same shape as a real operator mistake.
2. **The Raft node accepted messages from a sender outside its configuration.** That made the misconfiguration silent: n1 looked healthy until the moment it became dangerous.

## Fix

- **Simulator:** create every node first, then start them (`sim/sim.go`, `setup`).
- **Raft, configuration check:** `raft.NewNode` rejects a peer list that doesn't contain the node itself, or that has duplicates or non-positive ids.
- **Raft, message filter:** `Node.Step` drops any message from a sender that isn't in the peer list, and counts it in `UnknownSenders`.
- **Operations:** the counter is exported as `raftq_unknown_sender_messages_total`, and `RaftqPeerListMismatch` pages on any increase ([runbook](../runbook.md#raftqpeerlistmismatch)).

## Tests that guard it

- `raft.TestUnknownSenderIgnoredAndBadConfigRejected`: a node with `Peers=[1]` that receives an AppendEntries from node 3 at term 5 must stay at term 0 and count the message; a config that omits the node's own id must be rejected.
- `sim.TestSimulator`: every seed now starts nodes with the full peer list. A recurrence of the setup bug made seed 2 fail state machine safety within 1.1 simulated seconds, so the default 500 seeds would catch it immediately.

## What went well

- The state machine safety check caught it on the first run, with a precise index and term, 1.1 simulated seconds in.
- The seed reproduced exactly (this was before the determinism problem in the [dev note on nondeterminism](../dev-notes/nondeterministic-seed.md), which this seed didn't touch). So the trace could be replayed with more detail.

## What went badly

- Nothing in the Raft layer objected to an obviously inconsistent cluster: a node with one peer receiving traffic from two others.

## Lessons

- **Raft's safety is conditional on every node agreeing who the voters are.** That makes the peer list part of the safety argument, not deployment trivia.
- **Validate it at both ends:** when a node starts (it contains itself), and on every message (the sender is a member).
