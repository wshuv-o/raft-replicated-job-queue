# Dev note: failover took up to 3.4 s because a losing candidate kept resetting the winner's timer

**Date:** 2026-11-19 · **Status:** fixed in `raft.Node.Step` · **Guarded by:** `raft.TestRefusedVoteDoesNotResetElectionTimer`

## What I saw

After the [snapshot-storm fix](../postmortems/2026-11-19-snapshot-storm.md), the demo's leader kills still took 0.7 to 1.7 s to recover in most runs, and every run needed 2 to 4 terms. With 2 surviving nodes and election timeouts of 300 to 600 ms, one round should usually be enough. I had first called this "split votes". To check, I added a `campaigning in term N (last log I, term T)` log line. The next three demo runs:

```
run A  node 2 elected in term 2,   393 ms after the kill
run B  node 1 elected in term 9, 3,351 ms after the kill
         n3 campaigning in term 2 (last log 1411)   <- n3 is 260 entries behind
         n3 campaigning in term 3 (last log 1411)
         ... terms 4 to 8, the same ...
         n1 campaigning in term 9 (last log 1671)   <- n1 finally gets to try
         n1 became leader in term 9
run C  node 2 elected in term 3,   712 ms after the kill
```

## Cause

In run B, n3 was behind, so n1 correctly refused its votes: n3's log wasn't up to date. But every refused request still carried a higher term. On any higher term, `Step` called `becomeFollower`, which reset n1's election timer and drew a new random timeout. So each time n3 tried and lost, n1, the only node that could win, was pushed back another 300 to 600 ms. n3 was itself re-randomizing between attempts, so whenever it happened to time out first, n1 lost its turn again. Seven times in a row here.

Raft's Figure 2 says a follower resets its timer when it hears from the current leader or **grants** a vote. A refused vote doesn't count. etcd applies the same rule.

The simulator had no way to flag this: it checks safety, plus a 60 s liveness bound after the network heals. A 3 s election passes both.

## Fix

On a higher-term `RequestVote`, adopt the term as before, but restore the election timer's elapsed count and timeout unless the vote was granted.

## Result

Five demo runs before and after (12 s of load, leader killed at 4 s):

| | New leader after the kill | Longest gap between enqueues | Terms used |
|---|---|---|---|
| Before | 719 to 1,272 ms | 769 to 1,330 ms | 3 to 4 |
| After | 343 to 514 ms | 350 to 554 ms | 2 to 3 |

`TestSimulator` still passes 3,000 seeds. The injected-bug seeds were re-hunted and re-pinned afterwards, since the change alters election timing in every seed.
