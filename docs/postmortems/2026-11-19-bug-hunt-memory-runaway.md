# Postmortem: a bug-hunting run grew to 2.9 GB, and the cause was a leader loop that would also melt a real server

**Date:** 2026-11-19, during development · **Severity:** medium. It threatened another user's long-running job on a shared machine, and it uncovered a hot loop in the Raft leader that production code would have hit too · **Status:** fixed · **Blameless:** the author wrote the loop, the harness without limits, and the first wrong diagnosis.

## Summary

A background run of the bug hunt (2,000 seeds × every injected bug) grew by about 500 MB a minute until it was killed at 2.9 GB. The machine also runs a long EEG-processing job, and earlier Go test runs there had hit out-of-memory.

The real cause took three attempts to find. In one injected-bug configuration (`AckBeforeFsync`), a follower lost entries it had already acknowledged. The leader's handling of the follower's rejection re-sent the same doomed request forever. Every heartbeat started another such loop, and the simulated network's duplication forked them. The event queue doubled roughly every 100 simulated milliseconds.

The same leader code runs in the real server. On a disk that loses acknowledged writes, it would have spun the leader's CPU and network the same way. The fix is in Raft itself: stale rejections are now ignored rather than answered.

## Impact

- Memory pressure on a shared machine: free RAM was 9.2 GB of 24 GB while the run was at 1.5 GB and still climbing. It was killed before anything else was affected.
- The hunt's results were lost and had to be re-run several times.
- **Latent production impact.** Any follower that came back with less than it had acknowledged would have triggered the loop on the real server. Causes include a lying disk, a VM snapshot restore, or a data directory restored from backup. Raft's safety is already gone in that situation; this bug added a resource meltdown on top.

## Detection

By looking, not by alerting:
- the hunt's output was piped through `grep`, which buffered everything until the end, so there was no progress to see;
- `tasklist` showed `sim.test.exe` at 1.37 GB about 20 minutes in.

A per-minute monitor then showed:

| Sample | Memory |
|---|---|
| 1 | 1.53 GB |
| 2 | 2.03 GB |
| 3 | 2.55 GB |
| 4 | 2.94 GB (killed with `Stop-Process`) |

## Timeline

All on 2026-11-19, in order.

1. **The run.** The full hunt started in the background, as required after the [nondeterminism fix](../dev-notes/nondeterministic-seed.md). Memory climbed as above, and the run was killed at 2.94 GB.
2. **First diagnosis (wrong).** A timing pass over seeds 1..300 of every bug found one slow seed: `VoteIgnoresLog` seed 252, 19.4 s and 11,998,069 events (the largest clean seed has about 17,000). I wrote that up as the cause and added a per-run bound: a run fails as `message-storm` past 200,000 queued or 3,000,000 processed events. The bounded hunt then finished in 170 s.
3. **Checking the diagnosis.** Before this postmortem was final, I measured seed 252 alone: peak queue 3,378 events, 18 MB of memory. Busy, but not the cause. The first diagnosis was retracted.
4. **Reproducing for real.** I re-ran the hunt with the bounds disabled. It logged memory after every seed, and a watchdog killed the process at 2.5 GB.
   - The first six configurations showed no growth at all.
   - The watchdog fired 505 s in, inside the `AckBeforeFsync` configuration, during a single seed.
   - The bounded hunt identified it: the only `message-storm` there was **seed 1116**.
5. **Measuring seed 1116.** Raising the event limit step by step:

   | Event limit | Peak queued events | Simulated time reached |
   |---|---|---|
   | 1,000,000 | 49,276 | 2,613 ms |
   | 2,000,000 | 98,350 | 2,717 ms |
   | 4,000,000 | 196,369 | 2,821 ms |

   The queue doubles about every 100 simulated ms while simulated time barely advances. Left alone, a run like this never finishes and never stops allocating.
6. **The trace.** A verbose trace of seed 1116 showed the loop (below).
7. **First fix (wrong).** I treated "the follower asks for entries it already acknowledged" as proof that it had lost them: count it, resynchronize, and fail the simulation as `acked-entries-lost`. The *correct* implementation then failed on seed 1, after 8.2 simulated seconds. A false alarm: a stale rejection looks exactly the same. Reverted.
8. **Final fix**, below. 3,000 clean seeds then passed, and the full no-bounds hunt was re-run under the watchdog.

## Root cause

In seed 1116, node n3 crashed at 1,038 ms holding entries up to index 13. With `AckBeforeFsync` on, it had acknowledged index 13 to the leader *before* fsyncing it. It restarted at 1,276 ms with its log ending at 12. The leader still had `match[n3] = 13` and `next[n3] = 14`.

```
App     1->3 t1 prev=13/1 n=2 commit=30     "here's 14-15, after your 13"
AppResp 3->1 t1 ok=false hint=13            "I don't have 13; send from 13"
App     1->3 t1 prev=13/1 n=2 commit=30     same request again
AppResp 3->1 t1 ok=false hint=13
... (all at simulated t=2433 ms, hundreds of thousands of times)
```

The leader's rejection handler was:

```go
hint := m.Hint
if hint <= n.match[from] {
    hint = n.match[from] + 1   // "can't be right, they acknowledged that"
}
n.next[from] = min(hint, n.lastIndex()+1)
n.sendAppend(from)             // resend, every time
```

`hint=13` is at or below `match=13`, so `next` went straight back to 14, and the leader re-sent exactly the request that had just been rejected. Each rejection produced one new request, so a loop never ends once started. New loops started all the time: every heartbeat (every 50 ms), every commit broadcast and every ReadIndex round sends another AppendEntries to n3. The simulated network duplicates a few percent of messages, and each duplicate forks one loop into two. Over the real HTTP transport there's no duplication, but each heartbeat would still add a permanent loop: about 20 more per second, each running at network round-trip speed.

Why the clamp was there: with reordering, a rejection can be **stale**. It answers an older request and arrives after a newer success has already raised `match`. Clamping protects `next` from such answers. But it can't tell a stale rejection from a follower that really lost data, and answering either kind with a resend is what makes a loop.

## Fix

- **Raft** (`raft/raft.go`, `handleAppResp`): a rejection whose hint is at or below `match` is ignored. No state change, no resend; only `StaleRejections` is counted. That's what etcd's Raft does. Replication then moves on through the normal heartbeat and response path, so no loop can form.
- **Known consequence, accepted:** a follower that really lost acknowledged entries now stays behind instead of being repaired: its rejections are always "stale". That's the right failure: the node shows up in `RaftqReplicaLagging`, and an operator decides. The leader can't safely repair it automatically, because entries it counted that follower's ack for may no longer be on a majority.
- **Simulator bounds kept:** more than 200,000 queued or 3,000,000 processed events fails the run as `message-storm`. A broken implementation will find other ways to misbehave, and a run must not take the machine with it.
- **Long runs are watched:** output goes straight to a file (no `grep` in the pipe), memory is logged after every seed, and a watchdog kills the process at 2.5 GB.

## Tests that guard it

- `raft.TestStaleRejectionIgnoredWithoutResend`: a leader whose follower has `match ≥ 4` receives a rejection with `hint=3`. It must send nothing, and leave `match` and `next` as they were.
- `sim.TestInjectedBugsAreCaught/AckBeforeFsync` replays the pinned seed for that bug, and `TestSimulator`'s log reports the most events any clean seed used (17,448 over 3,000 seeds) against the 3,000,000 bound.
- The full hunt with bounds disabled finishes under the watchdog (numbers in the README).

## Lessons

- **Check a diagnosis by reproducing it alone before writing it down.** The first explanation (seed 252) was plausible and wrong. It survived until one measurement in isolation. If the bound had been the whole fix, the real loop would still be in the leader.
- **A fix needs the clean run too, not only the failing one.** The first fix made the failing seed pass and broke a correct seed. The 3,000 clean seeds caught that within seconds.
- **Every "on reply, send again" path needs to be checked for termination**, with duplicated and reordered replies in mind. A request/response pair that can regenerate itself becomes a storm as soon as anything duplicates messages. A retry storm in production works the same way.
- **A test harness for broken code needs resource limits**, the same as a sandbox for untrusted code.
- **On a shared machine, watch memory during long runs, and don't buffer their output.**
